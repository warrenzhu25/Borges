# Arroyo 深度架构指南：从源码拆解云原生 Rust 流计算引擎（附实战 PR 切入点）

> 本文面向已经熟悉分布式系统或 Flink 等传统流计算引擎、希望直接读懂 Arroyo 源码架构并参与上游贡献的工程师。
> 文中所有结构体、Trait、文件路径、常量与控制流均直接对照 [ArroyoSystems/arroyo](https://github.com/ArroyoSystems/arroyo) 主分支源码核实，不省略关键边界，也不回避架构取舍。

---

## 目录

1. [设计哲学：为什么是“云原生流计算”而不是另一个 Flink？](#1-设计哲学为什么是云原生流计算而不是另一个-flink)
   - [1.1 传统流计算引擎的三道结构性门槛](#11-传统流计算引擎的三道结构性门槛)
   - [1.2 Arroyo 的核心取舍与显式边界](#12-arroyo-的核心取舍与显式边界)
   - [1.3 端到端架构总览](#13-端到端架构总览)
   - [1.4 核心数据结构与源码索引](#14-核心数据结构与源码索引)
2. [SQL 到物理流图：如何在 DataFusion 之上长出“流语义”？](#2-sql-到物理流图如何在-datafusion-之上长出流语义)
   - [2.1 用 `PlaceholderUdf` 无侵入接入流式时间窗口](#21-用-placeholderudf-无侵入接入流式时间窗口)
   - [2.2 `LogicalPlan` 重写流水线与 `ArroyoExtension`](#22-logicalplan-重写流水线与-arroyoextension)
   - [2.3 算子融合：`ChainingOptimizer` 如何消灭无意义的跨 Task 拷贝](#23-算子融合chainingoptimizer-如何消灭无意义的跨-task-拷贝)
3. [Worker 执行引擎：Arrow 向量化、Barrier 对齐与网络 Shuffle](#3-worker-执行引擎arrow-向量化barrier-对齐与网络-shuffle)
   - [3.1 物理图实例化：`SubtaskNode` 与 `QueueNode` 的切换](#31-物理图实例化subtasknode-与-queuenode-的切换)
   - [3.2 多路输入与背压：`InQReader` 与有界队列](#32-多路输入与背压inqreader-与有界队列)
   - [3.3 Chandy-Lamport 对齐 Checkpoint 的真实执行路径](#33-chandy-lamport-对齐-checkpoint-的真实执行路径)
   - [3.4 跨 Worker 网络层：`NetworkManager` 与 Arrow IPC](#34-跨-worker-网络层networkmanager-与-arrow-ipc)
4. [云原生状态后端：用 Parquet + 对象存储替代 RocksDB](#4-云原生状态后端用-parquet--对象存储替代-rocksdb)
   - [4.1 异步刷盘：`TableManager`、`BackendWriter` 与 `BackendFlusher`](#41-异步刷盘tablemanagerbackendwriter-与-backendflusher)
   - [4.2 两张核心状态表的物理布局与关键不变量](#42-两张核心状态表的物理布局与关键不变量)
   - [4.3 `arroyo-state-protocol`：对象存储上的分布式 Checkpoint 状态机与 GC](#43-arroyo-state-protocol对象存储上的分布式-checkpoint-状态机与-gc)
5. [控制面演进：为什么引入 `WorkerJobController`（worker-leader）？](#5-控制面演进为什么引入-workerjobcontrollerworker-leader)
6. [端到端 Exactly-Once：Kafka Source 与 Iceberg 两阶段提交（2PC）](#6-端到端-exactly-oncekafka-source-与-iceberg-两阶段提交2pc)
   - [6.1 `KafkaSourceFunc` 的偏移量持久化模型](#61-kafkasourcefunc-的偏移量持久化模型)
   - [6.2 `TwoPhaseCommitterOperator`：分片写与 Subtask 0 聚合提交](#62-twophasecommitteroperator分片写与-subtask-0-聚合提交)
   - [6.3 `IcebergTable` 的确定性事务 ID 与幂等重放](#63-icebergtable-的确定性事务-id-与幂等重放)
7. [横向对比：Arroyo vs Flink vs RisingWave（及对存储引擎集成的启示）](#7-横向对比arroyo-vs-flink-vs-risingwave及对存储引擎集成的启示)
8. [源码级 PR 实战指南：两个真实未认领 Bug 深度拆解](#8-源码级-pr-实战指南两个真实未认领-bug-深度拆解)
   - [8.1 本地开发与编译提速技巧](#81-本地开发与编译提速技巧)
   - [8.2 切入点 #1：Issue #1229（Kafka Source 连续重启两次丢数据）](#82-切入点-1issue-1229kafka-source-连续重启两次丢数据)
   - [8.3 切入点 #2：Issue #1231（Checkpoint GC 边界越界导致恢复失败）](#83-切入点-2issue-1231checkpoint-gc-边界越界导致恢复失败)

---

## 1. 设计哲学：为什么是“云原生流计算”而不是另一个 Flink？

### 1.1 传统流计算引擎的三道结构性门槛

Apache Flink 奠定了现代有状态流计算的理论基石（事件时间、Watermark、Chandy-Lamport 分布式快照、两阶段提交 Sink），但在云原生环境下长期运行 Flink 集群，工程团队几乎都会撞上三堵相同的墙：

1. **JVM 内存与 GC 墙**：高吞吐算子在堆上频繁创建短生命周期对象，一旦遇到流量尖峰或大窗口攒批，Full GC 动辄引发数百毫秒到数秒的 STW 停顿，直接触发下游背压甚至心跳超时假死。
2. **本地磁盘 RocksDB 与对象存储的“两张皮”**：Flink 为突破堆内存限制，把大状态放进本地 RocksDB，再用增量快照同步到 S3。结果是 Worker 强依赖本地高速 SSD（StatefulSet / 绑定 PV），节点漂移、扩缩容或重分片（Rescaling）时必须下载并重组海量 SST 文件，恢复时间长且运维极重。
3. **重型中心化控制面**：每个作业或集群需要常驻 JobManager 维护海量 RPC、元数据与调度状态，面对上千条轻量级 Serverless 管道（比如 Cloudflare Pipelines 这种多租户场景）时，中心化控制面本身就成了扩展瓶颈。

### 1.2 Arroyo 的核心取舍与显式边界

Arroyo（Apache 2.0 协议，由 ArroyoSystems 开源，2025 年被 Cloudflare 收购用于驱动 Cloudflare Pipelines）没有试图在 Rust 里“逐行复刻一个 Flink”，而是做了一组非常克制的云原生取舍：

- **站在 Apache Arrow / DataFusion 肩膀上**：所有算子间流转的数据都是列式 `arrow::array::RecordBatch`，表达式求值、聚合与部分物理计划直接复用 `datafusion 54.1.0` 和 `arrow / parquet 58.4.0`，把精力集中在“增量流语义”和“分布式状态容错”上。
- **彻底放弃本地 RocksDB，用 Parquet + 对象存储做状态后端**：Worker 进程本身是无状态（Stateless）的；运行期热状态留在 Rust 原生内存中，Checkpoint 时由后台异步线程直接将增量状态编码为 Zstd 压缩的 Parquet 文件写到 S3/GCS/R2（`object_store 0.13.2`）。
- **控制面下沉（`worker-leader` 模式）**：将作业级 Checkpoint 协调、心跳管理、GC 和失败恢复逻辑抽离到 Worker 侧的 `WorkerJobController`，把中心化 `arroyo-controller` 瘦身为纯调度与元数据面，以支撑数千条并行管道。

**同样必须坦诚记录的架构边界（Trade-offs）**：
- **状态工作集受限于内存**：因为没有本地 RocksDB 溢写层，Arroyo 的 `ExpiringTimeKeyTable` 和 `GlobalKeyedTable` 高度契合“有界 TTL 窗口聚合 / 滑动窗口 / 流式 ETL / 湖仓写入”，但**不适合**维护数十 TB、无过期时间的全量维度表点查或超大双流无界 Join（这类场景更适合 RisingWave 的 Hummock 或 Flink + RocksDB）。
- **无本地状态盘意味着冷启动全量拉取**：节点重启或扩缩容时，Worker 需要从对象存储并行读取目标 Key 区间对应的 Parquet 文件重建内存视图，网络带宽和对象存储吞吐直接决定恢复速度。

### 1.3 端到端架构总览

```
  SQL / DDL / UDF (Rust dylib 或 Python)
                 │
                 ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  arroyo-planner (DataFusion 54.1.0 + 流式 LogicalPlan 重写器)         │
  │  SQLParser (ArroyoDialect) -> PlaceholderUdf (hop/tumble/session)   │
  │  -> ArroyoRewriter (Aggregate/Join/Window/Watermark Extension)      │
  │  -> PlanToGraphVisitor -> ChainingOptimizer -> LogicalProgram (DAG) │
  └──────────────────────────────────┬──────────────────────────────────┘
                                     │ gRPC / 控制面调度
                                     ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  arroyo-controller (调度 / 状态机)  <──>  WorkerJobController        │
  │  - Embedded / Kubernetes 调度器          (worker-leader, 作业级主控)  │
  │  - 仅负责拉起 Worker 与代际初始化          - 定时发 Checkpoint 触发    │
  │                                          - 收集各 Subtask 元数据     │
  │                                          - 驱动 2PC Commit 与 GC    │
  └──────────────────────────────────┬──────────────────────────────────┘
                                     │ TaskAssignment + ControlMessage
                                     ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  arroyo-worker (单个 Worker 进程，Tokio 异步运行时)                    │
  │                                                                     │
  │  ┌──────────────┐   BatchSender/Receiver   ┌─────────────────────┐  │
  │  │ SourceNode   │ ───────────────────────► │ ChainedOperator     │  │
  │  │ (Kafka 等)   │  ArrowMessage::Data      │ [Proj -> Filter ->  │  │
  │  │              │  ArrowMessage::Signal    │  Window/Agg -> ...] │  │
  │  └──────┬───────┘  (Barrier / Watermark)   └──────────┬──────────┘  │
  │         │                                             │             │
  │         │             NetworkManager (TCP / TLS)      │             │
  │         │        ◄── 跨 Worker Arrow IPC Shuffle ──►  │             │
  │         ▼                                             ▼             │
  │  ┌───────────────────────────────────────────────────────────────┐  │
  │  │  TableManager ──(1M mpsc)──► BackendFlusher (异步后台任务)     │  │
  │  │  - GlobalKeyedTable (KV + BlobRef)                            │  │
  │  │  - ExpiringTimeKeyTable (按时间与 Hash 分片的 ParquetTimeFile)  │  │
  │  └──────────────────────────────┬────────────────────────────────┘  │
  └─────────────────────────────────┼───────────────────────────────────┘
                                    │ object_store 0.13.2 (S3/R2/GCS/本地)
                                    ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  对象存储 + arroyo-state-protocol (无中心数据库强依赖的协议层)          │
  │  - GenerationManifest / EpochRecord (条件写抢占防脑裂)                │
  │  - CheckpointManifest + CommittedMarker + Zstd Parquet 状态文件      │
  └─────────────────────────────────────────────────────────────────────┘
                                    │ TwoPhaseCommitterOperator
                                    ▼
                     Iceberg / Delta Lake / Kafka / Parquet
```

### 1.4 核心数据结构与源码索引

| 核心类型 | 源码路径 | 架构职责 |
|---|---|---|
| `ArroyoSchemaProvider` | `crates/arroyo-planner/src/lib.rs` | 扩展 DataFusion `ContextProvider`，注册流表、连接器、UDF 与时间窗口占位函数 |
| `WindowDetectingVisitor` | `crates/arroyo-planner/src/plan/mod.rs` | 遍历 DataFusion `LogicalPlan`，校验并传播流式窗口定义 |
| `ChainingOptimizer` | `crates/arroyo-datastream/src/optimizers.rs` | 将无 Shuffle 边界的连续逻辑算子融合成 `OperatorChain`，减少调度与拷贝 |
| `Program` / `SubtaskNode` | `crates/arroyo-worker/src/engine.rs` | 将 `LogicalGraph` 实例化为物理 `petgraph::DiGraph`，分配有界队列与网络通道 |
| `OperatorNode` / `ArrowOperator` | `crates/arroyo-operator/src/operator.rs` | 算子运行时抽象：`SourceNode` 负责源端拉取，`ChainedOperator` 串联多算子执行 |
| `InQReader` | `crates/arroyo-operator/src/inq_reader.rs` | 基于 `FuturesUnordered<StreamFuture<St>>` 的多路输入流多路复用器 |
| `NetworkManager` / `Senders` | `crates/arroyo-worker/src/network_manager.rs` | 跨 Worker 的 TCP/TLS 数据面传输，用 Arrow IPC 编解码数据、bincode 编解码信号 |
| `TableManager` / `BackendFlusher` | `crates/arroyo-state/src/tables/table_manager.rs` | 算子状态管理器与异步 Parquet 刷盘后台循环 |
| `GlobalKeyedTable` / `GlobalKeyedView` | `crates/arroyo-state/src/tables/global_keyed_map.rs` | 全局 KV 状态表（支持 `BlobRef` 外部大对象），常用于 Kafka Offset 与 2PC 元数据 |
| `ExpiringTimeKeyTable` | `crates/arroyo-state/src/tables/expiring_time_key_map.rs` | 带事件时间 TTL 的列式状态表，支撑窗口聚合、时间 Join 与扩缩容重分片 |
| `resolve_candidate` / `cleanup_leader_checkpoints` | `crates/arroyo-state-protocol/src/{resolve,gc}.rs` | 对象存储 Checkpoint 协议的恢复状态机与安全垃圾回收 |
| `WorkerJobController` | `crates/arroyo-worker/src/job_controller/controller.rs` | 下沉到 Worker 的作业级主控（`worker-leader`），驱动 Checkpoint、Commit 与 GC |
| `TwoPhaseCommitterOperator` | `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/two_phase_committer.rs` | 面向文件系统/湖仓的通用两阶段提交算子，支持 `PerSubtask` 与 `PerOperator` 两种提交策略 |
| `IcebergTable` | `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs` | 基于 REST Catalog 与确定性 SHA-256 `transaction_id` 的幂等 Iceberg 提交实现 |

---

## 2. SQL 到物理流图：如何在 DataFusion 之上长出“流语义”？

把一个面向批处理的 SQL 引擎（DataFusion）改造成流计算引擎，最难的不是执行单个表达式，而是**如何在不分叉维护整个 DataFusion 源码树的前提下，塞进时间窗口、Watermark、更新流（Retraction/Updating）与状态 TTL**。Arroyo 在 `crates/arroyo-planner` 中的解法非常值得借鉴。

### 2.1 用 `PlaceholderUdf` 无侵入接入流式时间窗口

在 `crates/arroyo-planner/src/lib.rs` 中，`ArroyoSchemaProvider::new()` 并没有去修改 DataFusion 的 SQL 解析器来硬编码 `TUMBLE` / `HOP` / `SESSION` 语法，而是先利用 `sqlparser::dialect::ArroyoDialect` 解析 SQL，然后向 DataFusion 注册了一组 **仅在计划期存在的占位标量函数 `PlaceholderUdf`**（例如 `hop(Interval, Interval) -> window_arrow_struct()`）。

- 这样 DataFusion 原生的 SQL 绑定器（Binder）和类型推导器就能顺利通过校验，把 `GROUP BY hop(interval '5 seconds', interval '1 minute')` 当成普通的标量函数调用塞进 `LogicalPlan`。
- `PlaceholderUdf::invoke_with_args` 的实现直接是 `unimplemented!("PlaceholderUdf should never be called")`——它根本不允许活到执行期，而是在下一阶段的规划重写中被彻底替换掉。

### 2.2 `LogicalPlan` 重写流水线与 `ArroyoExtension`

拿到 DataFusion 生成的标准 `LogicalPlan` 后，`arroyo-planner` 启动一系列 `TreeNodeVisitor` 与 `TreeNodeRewriter`（位于 `crates/arroyo-planner/src/plan/` 与 `src/rewriters.rs`）：

1. **窗口识别与一致性校验（`WindowDetectingVisitor`）**：自顶向下、再自底向上遍历整棵计划树。例如遇到 Join 节点时，分别检测左右两棵子树的窗口定义，如果左右窗口不一致，直接在规划期抛出 `can't handle mixed windowing between left and right`；如果单独调用了窗口函数却没有在 `GROUP BY` 中按窗口分组，同样直接报错。
2. **自定义流式扩展节点（`crates/arroyo-planner/src/extension/`）**：把批处理算子改写为实现 DataFusion `UserDefinedLogicalNode` 的 `ArroyoExtension` 节点，包括：
   - `TableSourceExtension` / `SinkExtension`（对接连接器与 `_timestamp` 事件时间列注入）
   - `WatermarkNodeExtension`（在源端或投影后插入 Watermark 生成器）
   - `AggregateExtension` / `UpdatingAggregateExtension`（有界时间窗口聚合 vs 持续更新聚合）
   - `JoinExtension` / `LookupExtension`（时间窗口流-流 Join / 外部维表 Lookup Join）
   - `KeyCalculationExtension` / `ProjectionExtension`（计算 Shuffle Key 与列裁剪）
3. **翻译为流图（`PlanToGraphVisitor`）**：在 `crates/arroyo-planner/src/builder.rs` 中，把改写后的 DataFusion `LogicalPlan` 递归翻译为 `arroyo_datastream::logical::LogicalProgram`（底层是一个 `petgraph::DiGraph<LogicalNode, LogicalEdge>`）。每个节点携带序列化后的 Protobuf 配置（包含供算子内部复用 DataFusion 物理表达式的 `PhysicalPlan` 片段），每条边标明 `LogicalEdgeType`（`Forward`、`Shuffle`、`LeftJoin`、`RightJoin` 等）以及对应的 `ArroyoSchema`。

### 2.3 算子融合：`ChainingOptimizer` 如何消灭无意义的跨 Task 拷贝

如果每个 SQL 算子（Projection、Filter、KeyCalculation、Watermark）都独立跑成一个 Tokio Task，中间用 `mpsc` 队列串联，不仅会产生大量异步调度开销，还会打散 CPU 缓存局部性。

因此在生成最终 `LogicalProgram` 之前，`arroyo-datastream/src/optimizers.rs` 中的 `ChainingOptimizer` 会沿着 `Forward` 边将连续的无 Shuffle 算子合并成一个 `OperatorChain`。在 Worker 运行期，整条链表现为单个 `OperatorNode::Chained(ChainedOperator)`：上游算子通过 `ChainedCollector` 同步/直接将 `RecordBatch` 递给链上的下一个算子，**零队列跳转、零跨任务唤醒**。

---

## 3. Worker 执行引擎：Arrow 向量化、Barrier 对齐与网络 Shuffle

### 3.1 物理图实例化：`SubtaskNode` 与 `QueueNode` 的切换

在 `crates/arroyo-worker/src/engine.rs` 中，`Program::from_logical` 负责把逻辑流图（`LogicalGraph`）结合调度器下发的 `Vec<TaskAssignment>`，展开成带并行度的物理图 `DiGraph<SubtaskOrQueueNode, PhysicalGraphEdge>`：

- 每个逻辑节点按并行度展开为多个 `SubtaskNode`，每个 Subtask 拥有独立的 `TaskInfo`（包含 `job_id`、`operator_id`、`task_index`、`parallelism`）以及专属的 `TableManager`。
- 启动执行前，物理图的节点处于 `SubtaskOrQueueNode::SubtaskNode` 状态；一旦 Worker 将该 Subtask spawn 成独立的 Tokio Task，节点就会通过 `take_subtask()` 原地置换成 `SubtaskOrQueueNode::QueueNode`——只保留一个 `Sender<ControlMessage>` 句柄，供控制面后续向该 Subtask 投递 `Checkpoint`、`Commit`、`LoadCompacted` 或 `Stop` 指令。
- 所有 Subtask 在真正开始拉取数据前，会在同一个 `tokio::sync::Barrier`（`ready.wait().await`）处同步，确保整张本地物理图完成 `on_start` 状态恢复后再统一放行流量。

### 3.2 多路输入与背压：`InQReader` 与有界队列

物理图中的每条边在本地由 `batch_bounded` 创建的**有界异步队列**（`BatchSender` / `BatchReceiver`）连接。当下游算子处理变慢时，有界队列填满，上游 `send().await` 自动挂起，背压沿着 DAG 逐级反推直至源端（如 Kafka Consumer 暂停 `recv()`），不会导致内存无限膨胀。

面对多上游输入（例如 Shuffle 后的多个分区，或双流 Join 的左右两侧），`crates/arroyo-operator/src/inq_reader.rs` 封装了一个非常精巧的 `InQReader<St>`：

- 内部持有 `FuturesUnordered<StreamFuture<St>>`。
- 每次 `poll_next` 弹出 `(item, remaining_stream)`，**把刚读出一条消息的输入通道暂时从轮询集合中“拿出来”**；处理完毕后再决定是否把 `remaining_stream` 重新 `push` 回去。
- 为什么要这么设计？答案就在下面的 **Chandy-Lamport Barrier 对齐** 里。

### 3.3 Chandy-Lamport 对齐 Checkpoint 的真实执行路径

Arroyo 实现的是经典的**对齐式（Aligned）Chandy-Lamport 分布式快照**，源码位于 `crates/arroyo-operator/src/operator.rs`：

```
  WorkerJobController
     │ 1. 向所有 Source 发送 ControlMessage::Checkpoint(barrier)
     ▼
  SourceNode (如 KafkaSourceFunc)
     │ 2. 把当前偏移量写入 TableManager，触发 run_checkpoint() 异步刷盘
     │ 3. 向下游所有出边广播 SignalMessage::Barrier(barrier)
     ▼
  下游 ChainedOperator (假设有 3 个上游输入通道 In0, In1, In2)
     │ 4. In0 先收到 Barrier(epoch=N)：
     │    - 记录 CheckpointCounter 已收到 In0
     │    - 不再把 In0 放回 InQReader（即“阻塞”In0，暂不消费它后续属于 epoch=N+1 的数据！）
     │ 5. 继续从 In1, In2 消费属于 epoch=N 的在途 RecordBatch
     │ 6. 当 In1、In2 也都收到 Barrier(epoch=N)（全部对齐）：
     │    - 依次对链上所有算子执行 handle_checkpoint()
     │    - 向所有出边广播 Barrier(epoch=N)
     │    - 将所有被阻塞的输入通道重新 push 回 InQReader，恢复正常数据流
```

这种基于 `InQReader` 拿进拿出的实现极其干净：不需要在用户态开辟额外的“对齐缓冲区”来缓存 Barrier 之后的数据，而是直接利用上游有界队列（以及跨 Worker TCP 接收窗口）天然阻塞已对齐通道，同时继续排空未对齐通道。

### 3.4 跨 Worker 网络层：`NetworkManager` 与 Arrow IPC

当物理图的上下游 Subtask 被调度到不同 Worker 进程时，边两侧接入 `crates/arroyo-worker/src/network_manager.rs` 中的 `NetworkManager`：

- 底层支持纯 `TcpStream` 或 `tokio-rustls` 双向 TLS（`NetworkStream` 枚举）。
- 每条跨进程逻辑通道由四元组 `Quad`（源算子、源 Subtask、目标算子、目标 Subtask）唯一标识。
- **双轨序列化**：
  - `MessageType::Data`：使用 Apache Arrow 原生的 **Arrow IPC**（`IpcDataGenerator` / `read_record_batch`）直接把列式内存缓冲区打成字节流，避免逐行反序列化；
  - `MessageType::Signal`（Watermark、CheckpointBarrier、EndOfData）：体积极小，直接用 `bincode` 编解码。

---

## 4. 云原生状态后端：用 Parquet + 对象存储替代 RocksDB

这是 Arroyo 与 Flink、RisingWave 差异最大的核心模块，分布在 `crates/arroyo-state` 和 `crates/arroyo-state-protocol` 两个 crate 中。

### 4.1 异步刷盘：`TableManager`、`BackendWriter` 与 `BackendFlusher`

Arroyo 绝对不允许对象存储的网络 I/O 阻塞算子主循环。在 `crates/arroyo-state/src/tables/table_manager.rs` 中，每个 Subtask 的状态写入采用严格的生产者-消费者解耦：

1. **主线程（算子执行流）**：通过 `TableManager` 获取内存视图（`GlobalKeyedView` 或 `ExpiringTimeKeyView`）。每次状态更新在修改内存哈希表/BTreeMap 的同时，向 `BackendWriter` 持有的有界通道（`mpsc::channel(1024 * 1024)`）异步投递一条 `StateMessage::TableData`。
2. **后台刷盘任务（`BackendFlusher`）**：独立运行在 Tokio 后台任务中，持续从队列消费 `TableData`，将其累积到各表的 `TableEpochCheckpointer`（内部为 Arrow `RecordBatch` 缓冲）。
3. **Checkpoint 触发**：当算子完成 Barrier 对齐后，向队列投递 `StateMessage::Checkpoint(cp)`。`BackendFlusher` 收到后，立即封口当前 Epoch 的所有 `checkpointer.finish(&cp)`，压缩成 Zstd Parquet 并并发 `PUT` 到对象存储，完成后通过 `control_tx` 向主控汇报 `ControlResp::CheckpointCompleted(SubtaskCheckpointMetadata)`。

### 4.2 两张核心状态表的物理布局与关键不变量

Arroyo 将所有流算子的状态抽象为两种物理表（均落盘为 Zstd 压缩的 Parquet 文件）：

#### 1. `GlobalKeyedTable`（`crates/arroyo-state/src/tables/global_keyed_map.rs`）
- **物理 Schema**：极简两列 `key: Binary, value: Binary`，由 `bincode` 序列化。
- **外部大对象优化（`BlobRef`）**：针对大体积状态（例如某些大缓冲区或复杂中间结构），提供 `put_blob()` 接口。它把大块 `Bytes` 零拷贝拼接成独立的 Blob 对象随 Checkpoint 一并写入对象存储，Parquet 表里只存一个轻量级 `BlobRef { path, offset, len }`，恢复时再按需并发拉取（`MAX_CONCURRENT_BLOB_READS = 16`），避免大对象把 bincode 和所有 Subtask 内存撑爆。
- **⚠️ 极其关键的设计不变量（也是 Issue #1229 的根源）**：
  源码 `GlobalKeyedView::put_blob` 注释中明确写道：
  > *"As with values, which this table only keeps for the epoch they are inserted in, a blob belongs to the checkpoint that wrote it and must be put again on each checkpoint that should contain it."*
  也就是说，**`GlobalKeyedTable` 是全量 Epoch 快照语义，而非增量保留语义**——如果某个 Key 在当前 Epoch 没有被重新 `insert()`，它就会在本次 Checkpoint 中消失！所有使用 `GlobalKeyedTable` 的算子（如 Kafka Source）**必须在每次 Checkpoint 时把需要存活的完整状态重新写入一遍**。

#### 2. `ExpiringTimeKeyTable`（`crates/arroyo-state/src/tables/expiring_time_key_map.rs`）
- **定位**：专门服务于时间窗口聚合、滑动窗口与带过期时间的流 Join。
- **物理布局**：按事件时间 `timestamp` 和 Key 的 64 位哈希值（`SchemaWithHashAndOperation`）组织为一系列 `ParquetTimeFile`。
- **天然支持过期淘汰与弹性扩缩容**：
  - 恢复时根据 `watermark - retention` 计算 `cutoff`，直接跳过所有最大时间戳小于 `cutoff` 的历史 Parquet 文件，根本无需下载；
  - 扩缩容（Rescaling）改变并行度时，新的 Subtask 根据自身负责的 64 位 Key Hash 区间（`range_for_server` / `server_for_hash_array`）过滤读取跨分片的 Parquet 文件，无需离线重算或人工停机导数；
  - **后台 Compaction**：为了防止高频 Checkpoint 产生海量零碎的 Generation-0 小 Parquet 文件，`ParquetBackend::compact_operator`（`crates/arroyo-state/src/parquet.rs`）会在 Checkpoint 提交后异步将多个 Generation-0 文件合并压缩，再通过 `ControlMessage::LoadCompacted` 通知各 Subtask 切换元数据引用。

### 4.3 `arroyo-state-protocol`：对象存储上的分布式 Checkpoint 状态机与 GC

早期版本的 Arroyo 强依赖中心化 Postgres 来记录每一次 Checkpoint 的状态流转；在新引入的 `crates/arroyo-state-protocol` 中，Arroyo 把 Checkpoint 协议直接做到了对象存储（S3/R2/GCS）之上，利用对象存储的条件写（Conditional Put）实现防脑裂的状态机：

- **四个核心协议对象**：
  1. `GenerationManifest`：记录某一代（`Generation`）Worker Leader 的基准检查点（`base_checkpoint_ref`）与最新候选检查点；
  2. `CheckpointManifest`：记录本次 Epoch 所有算子的 Parquet 数据文件清单，以及指向父节点的 `parent_checkpoint_ref`；
  3. `EpochRecord`：通过条件写抢占某一 `Epoch` 的归属权——如果旧 Leader（僵尸代际）试图提交同一个 Epoch，条件写失败，立刻识别出自己已被架空（`Orphaned`）；
  4. `CommittedMarker`：当所有 2PC Sink 完成外部提交后写入，标志着该 Checkpoint 彻底进入 `Ready`（Canonical）状态。
- **纯函数恢复状态机（`resolve_candidate`，`crates/arroyo-state-protocol/src/resolve.rs`）**：
  恢复时不需要猜，直接根据 `(CheckpointManifest, EpochRecord, CommittedMarker, ParentCheckpointStatus)` 推导出确定性动作：
  - `Ready`：正常从该 Checkpoint 恢复；
  - `ReplayCommit`：Epoch 已抢占成功，但外部 Sink 还没写完 `CommittedMarker`，启动后必须先重放外部提交；
  - `StopOrphaned`：当前代际已是僵尸，立刻自我了断（`RetireWorkerLeader`）；
  - `FallbackToBase` / `Failed(ParentNotReadyCanonical)`：候选不可用或父链断裂。
- **安全 GC（`cleanup_leader_checkpoints`，`crates/arroyo-state-protocol/src/gc.rs`）**：
  清理旧 Checkpoint 时分两阶段：先遍历整条可达链，把仍被保留 Epoch 引用的共享 Parquet 文件加入 `protected_files`（防止误删增量复用的文件），再并发删除孤立数据文件（`MAX_CONCURRENT_DELETES = 32`），最后**按从旧到新的逆序删除 `CheckpointManifest`**——确保即使 GC 中途崩溃，可达链条也不会从中间断开。

---

## 5. 控制面演进：为什么引入 `WorkerJobController`（worker-leader）？

如果你查看 `crates/arroyo-controller/src/states/`，会发现一大批以 `leader_*` 开头的状态机文件（`leader_running.rs`、`leader_rescaling.rs`、`leader_checkpoint_stopping.rs` 等），而真正干脏活累活的 `WorkerJobController` 已经搬到了 `crates/arroyo-worker/src/job_controller/controller.rs`。

**为什么要做这次重大的架构演进？**
在传统模式（以及 Flink 经典架构）中，中心 Controller 要与所有作业的所有 Worker 维持高频心跳、为每个作业定时发起 Checkpoint、汇总每个 Subtask 的状态元数据、协调 2PC Commit 并触发 GC。当平台托管上千条低流量管道时，中心 Controller 的 CPU、数据库连接池和网络都会不堪重负。

引入 `worker-leader` 模式后：
- 中心 `arroyo-controller` 退居二线，只负责拉起/销毁 Worker Pod，以及在故障时递增 `generation` 编号；
- 每个作业的 0 号（或指定）Worker 进程内部直接启动一个 `WorkerJobController`：
  - 启动时调用 `initialize_generation()` 对接 `arroyo-state-protocol`，如果发现自己的 `generation` 落后（`StaleGeneration`）或指向孤立检查点（`StopOrphaned`），直接返回 `RetireWorkerLeader` 优雅退出；
  - 作业运行期间，所有 Checkpoint 定时触发、元数据汇总、2PC Commit、指标聚合以及异步 Checkpoint 清理（保留最近 `CHECKPOINTS_TO_KEEP = 10` 个，每次至少攒够 `CLEAN_AT_LEAST = 3` 个再批清理）全部在作业内部闭环完成，**中心控制面几乎零负载**。

---

## 6. 端到端 Exactly-Once：Kafka Source 与 Iceberg 两阶段提交（2PC）

流计算最容易“纸上谈兵”的环节就是端到端精准一次（Exactly-Once）。我们直接看 Arroyo 里最常用的两条链路源码：`KafkaSourceFunc` 和 `IcebergTable`。

### 6.1 `KafkaSourceFunc` 的偏移量持久化模型

在 `crates/arroyo-connectors/arroyo-connector-kafka/src/source/mod.rs` 中：
- 创建 `rdkafka::StreamConsumer` 时显式关闭自动提交：`enable.auto.commit = false`。
- 分区分配采用确定性静态取模：`partition_idx % parallelism == task_index`，不使用 Kafka Consumer Group 的 Rebalance 协议（避免 Rebalance 期间的重复/乱序与 Checkpoint 冲突）。
- 消费循环中，每条消息反序列化后记录 `offsets.insert(msg.partition(), msg.offset())`；收到 `ControlMessage::Checkpoint` 时，将 `offset + 1`（下一条待消费偏移量）写入状态表 `"k"`（`GlobalKeyedTable`），同时异步向 Kafka Broker `commit` 一份偏移量——源码注释写得很清楚：**向 Kafka 提交偏移量仅用于外部监控 Lag 指标，失败不致命，真正的恢复依据永远是状态表 `"k"`**。

### 6.2 `TwoPhaseCommitterOperator`：分片写与 Subtask 0 聚合提交

在 `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/two_phase_committer.rs` 中，Arroyo 把所有需要事务提交的湖仓/文件 Sink（Parquet、Delta Lake、Iceberg）统一抽象为 `TwoPhaseCommitter` Trait，并内置了两张 `GlobalKeyedTable`：
- `"r"`（`DataRecovery`）：记录未写完的在途文件状态，用于崩溃恢复；
- `"p"`（`PreCommit`，开启 `uses_two_phase_commit = true`）：记录本次 Checkpoint 已经上传到 S3、等待原子挂载的文件清单。

最精妙的设计是 `CommitStrategy` 枚举：
- `CommitStrategy::PerSubtask`：适合普通对象存储文件 Sink，每个 Subtask 各自把自己的在途文件 rename/finalize 即可；
- `CommitStrategy::PerOperator`：适合 **Iceberg / Delta Lake** 这种有全局单一元数据表（Catalog / `_delta_log`）的目标！在 Checkpoint 阶段，所有并行 Subtask 并发把 Parquet 数据文件写到对象存储，各自把 `PreCommit` 元数据汇报给 `WorkerJobController`；等到全部算子完成快照后，Controller 下发 `Commit` 消息，**仅由 `task_index == 0` 的 Subtask 一次性收集所有分片的 `"p"` 数据，发起单次 Iceberg 事务提交**——彻底避免了多 Subtask 并发抢写 Iceberg Catalog 引发的乐观锁冲突风暴！

### 6.3 `IcebergTable` 的确定性事务 ID 与幂等重放

如果 Subtask 0 刚把事务提交给 Iceberg REST Catalog，还没来得及写 `CommittedMarker` 就宕机了，重启后的 `ReplayCommit` 会再次触发提交，怎么保证数据不被重复挂进 Iceberg 表里？

看 `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs` 中的 `transaction_id()`：

```rust
fn transaction_id(task_info: &TaskInfo, epoch: u32, table_uuid: Uuid) -> String {
    let mut h = Sha256::new();
    h.update("arroyo-txid-v1");
    h.update([0]);
    h.update(&task_info.job_id);
    h.update([0]);
    h.update(&task_info.operator_id);
    h.update([0]);
    h.update(epoch.to_be_bytes());
    h.update([0]);
    h.update(table_uuid.as_bytes());
    // 取前 16 字节编码为 "tx-<32 hex>"
}
```

每次提交 Iceberg Snapshot 时，Arroyo 都会把这个确定性的 `tx-...` 写入 Snapshot Summary 的 `arroyo.commit-id` 属性中。崩溃重放时，只需检查目标表的最近 Snapshot 是否已经带有相同的 `arroyo.commit-id`——**无需扫描任何 Parquet 数据文件，O(1) 完成幂等判重**。

---

## 7. 横向对比：Arroyo vs Flink vs RisingWave（及对存储引擎集成的启示）

| 维度 | Apache Flink | RisingWave | Arroyo |
|---|---|---|---|
| **语言与内存模型** | Java/Scala (JVM + 堆外 RocksDB) | Rust (原生内存 + 自研 LSM Hummock) | Rust (原生内存 + Arrow 列式批处理) |
| **核心定位** | 全能型通用有状态流计算底座 | 流式数据库（物化视图 / 在线查询） | 云原生无状态流 ETL / 窗口聚合 / 湖仓写入 |
| **状态后端** | 本地 RocksDB + 异步上传 S3 | S3 原生共享存储 LSM-Tree (Hummock) | 内存热视图 + 异步 Zstd Parquet 写 S3 |
| **扩缩容与恢复** | 重（需重分配/下载 RocksDB SST） | 轻（共享存储按 VNode 快速切分） | 轻（按 64-bit Hash 过滤读取 Parquet） |
| **超大状态（TB 级非窗口）** | 强（本地盘溢写） | 强（分层缓存 + S3 LSM） | **弱（热状态需驻留内存，依赖时间 TTL）** |
| **与 DataFusion / Arrow 生态融合度** | 低（JVM 体系） | 中（自研执行引擎，部分复用 Arrow） | **极高（直接基于 DataFusion 54 + Arrow 58）** |
| **控制面扩展性** | 中（重型 JobManager） | 中（Meta Node） | 高（`WorkerJobController` 下沉到作业侧） |

**对流式存储引擎（如 Borges）集成嵌入式 ETL 的直接启发**：
1. **复用 DataFusion 的正确姿势**：不要自己从零写 SQL 解析器和表达式引擎，像 Arroyo 一样用 `PlaceholderUdf` + `UserDefinedLogicalNode` + `TreeNodeRewriter` 就能在不分叉 DataFusion 的前提下长出流式窗口与元数据列。
2. **Iceberg 幂等提交范式**：Arroyo 的“确定性 `transaction_id` 写入 Iceberg Snapshot Summary”方案非常简洁可靠，非常适合在轻量级 Kafka-to-Iceberg 嵌入式管道中直接采用（可进一步将 Partition Offset 一并写入 Snapshot Summary，实现零外部状态存储的原子提交）。
3. **清晰划定边界**：嵌入式流处理只做“无状态 ETL + 有界时间窗口 + 直接写 Iceberg”；一旦涉及复杂多流 Join、回撤流（Retraction）和分布式 Shuffle，应当交给 Arroyo 这样具备完整 Chandy-Lamport Barrier 与 `ExpiringTimeKeyTable` 的专职流引擎。

---

## 8. 源码级 PR 实战指南：两个真实未认领 Bug 深度拆解

如果你想直接给 `ArroyoSystems/arroyo` 提一个高含金量、直击核心引擎/数据一致性的 PR，下面这两个经过源码核实的真实未认领 Issue 是绝佳切入点。

### 8.1 本地开发与编译提速技巧

查看根目录 `Cargo.toml` 可以发现，Arroyo 专门配置了 `default-members`，**刻意排除了 Redis/RabbitMQ/Kinesis/MQTT 等重型 Connector**，以便日常开发快速编译：

```bash
# 仅编译默认成员（速度快得多，切勿一开始就 --workspace）
cargo check

# 精准运行单个 crate 的单元测试（秒级反馈）
cargo test -p arroyo-state-protocol
cargo test -p arroyo-connector-kafka --lib
```

---

### 8.2 切入点 #1：Issue #1229（Kafka Source 连续重启两次丢数据）

- **Issue 现象**：*Kafka source loses messages after two restarts with no input in between*（数据丢失级 Bug，价值极高）。
- **源码定位**：
  - `crates/arroyo-connectors/arroyo-connector-kafka/src/source/mod.rs`（`get_consumer` 第 101–150 行，`run_int` 第 158 行与第 245–257 行）
  - `crates/arroyo-state/src/tables/global_keyed_map.rs`（第 532 行关于 `GlobalKeyedTable` 仅保留当前 Epoch 写入 Key 的不变量）
- **完整根因链路**：
  1. 正常运行期间，消费到 offset=100，Checkpoint 1 将 `{partition: 0 -> offset: 101}` 写入 `GlobalKeyedTable("k")`。
  2. **第 1 次重启**：`get_consumer()` 从 `"k"` 恢复出 `offset = 101`，并正确 `consumer.assign(...)` 到 101。**但是**，回到 `run_int()` 第 158 行时，代码新建了一个空的局部变量：`let mut offsets = HashMap::new();`——**并没有把刚从 `"k"` 恢复出来的初始偏移量同步进 `offsets`！**
  3. 此时如果上游 Topic 暂时没有新消息进来，就触发了 Checkpoint 2：
     ```rust
     // arroyo-connector-kafka/src/source/mod.rs:249-257
     let s = ctx.table_manager.get_global_keyed_state("k").await?;
     for (partition, offset) in &offsets {
         s.insert(*partition, KafkaState { partition: *partition, offset: *offset + 1 }).await;
         ...
     }
     ```
     由于 `offsets` 是空的，循环一次都没执行，`s.insert(...)` 一次都没调用。而我们在第 4.2 节已经验证过：**`GlobalKeyedTable` 不会自动继承上一个 Epoch 的 Key**！于是 Checkpoint 2 把一张**空表**写进了 `"k"`！
  4. **第 2 次重启**：`get_consumer()` 读到 `"k"` 为空，`has_state == false`，退回到 `self.offset_mode.get_offset()`（默认 `Offset::End` / Latest）——**重启窗口期内产生的所有消息永久丢失！**
- **修复方向与单测建议**：
  - 让 `get_consumer()` 同时返回已恢复的 `HashMap<i32, KafkaState>`（注意语义区分：恢复的 `s.offset` 已经是“下一条待读偏移量”，而 `offsets` 里存的是“最近一条已读偏移量”，写 Checkpoint 时会 `+ 1`，切忌出现 off-by-one 重复消费或漏掉 1 条消息！最干净的做法是统一让内存 map 存 `next_offset` 并在收到新消息时存 `msg.offset() + 1`，恢复时直接写入 `s.offset`，Checkpoint 时直接写 `next_offset` 无需再 `+ 1`）。
  - 在 `crates/arroyo-connectors/arroyo-connector-kafka/src/source/test.rs` 补充单元测试，模拟“消费 → CP1 → 重启 → 无输入 → CP2 → 重启 → 生产新消息”场景，验证 0 丢失且 0 重复。

---

### 8.3 切入点 #2：Issue #1231（Checkpoint GC 边界越界导致恢复失败）

- **Issue 现象**：*`arroyo-state-protocol`: `cleanup_leader_checkpoints` allows `new_min_epoch == head.epoch`, breaking recovery with `ParentNotReadyCanonical`*（新状态协议的核心安全 Bug）。
- **源码定位**：
  - `crates/arroyo-state-protocol/src/gc.rs`（第 139–145 行与第 157–162 行）
  - `crates/arroyo-state-protocol/src/resolve.rs`（第 75–81 行）
- **完整根因链路**：
  1. 在 `gc.rs` 的 `classify_checkpoint_history()` 中，边界检查写成了严格小于：
     ```rust
     // arroyo-state-protocol/src/gc.rs:139-145
     if head && owner.epoch < new_min_epoch {
         return Err(ProtocolError::CheckpointGcMinEpochBeyondHead {
             head_epoch: owner.epoch,
             new_min_epoch,
         }.into());
     }
     ```
  2. 当调用方传入 `new_min_epoch == head.epoch` 时，校验被放行！
  3. 紧接着遍历到 `head` 的父节点 `parent`（其 `parent.epoch < head.epoch == new_min_epoch`），满足 `if manifest.epoch < *new_min_epoch`，于是 `parent` 被放进 `old_checkpoints`，它的 `committed_marker`、`epoch_record` 和 `manifest` 全部被物理删除！
  4. 随后恢复时，`resolve_candidate()`（`resolve.rs:75-81`）检查 `head` 的 `parent_checkpoint_ref`：虽然 `head` 自身还在，但它的父检查点已经被删掉了，导致 `parent_status != ParentCheckpointStatus::ReadyCanonical`，直接报错 **`ResolveFailure::ParentNotReadyCanonical`**，作业无法恢复！
- **修复方向与单测建议**：
  - 仔细核查 `resolve.rs` / `workflow.rs` 对父检查点可达性的不变量要求（即只要 `head` 存在 `parent_checkpoint_ref`，GC 必须至少保留一个完整的有效父节点，或显式拒绝 `new_min_epoch >= head.epoch` 当 `head` 依赖 parent 时——需同步确认 `ProtocolError` 语义及所有调用方如 `WorkerJobController` 的传参）。
  - 在 `crates/arroyo-state-protocol/src/gc.rs`（或协议集成测试）中补充针对 `new_min_epoch == head.epoch` 的边界测试用例，确保调用 GC 后 `resolve_generation_manifest` 依然能够成功恢复。
