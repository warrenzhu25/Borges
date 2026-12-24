# Borges 嵌入式 DataFusion 流式 ETL 技术设计方案（v2 · 三方红队共识版）

> **目标读者**：Borges 核心开发者与架构评审者。
> **文档状态**：v2（已吸纳三方高强度红队评审收敛出的 10 项 P0 架构修正：Iceberg 接管 Fencing Snapshot、Table Properties 持久化 Checkpoint、UUID 不可变数据文件、增量 `Partial/Final` 窗口聚合、分层内存配额、经 `broker-io-rt` 代理的锁域隔离、以及 `ReadCommitted` 语义）。
> **核心目标**：在不破坏 Borges 作为高性能 Kafka 协议流式存储引擎的 P99 延迟与稳定性的前提下，原生嵌入基于 Apache DataFusion 的轻量级流式 ETL（无状态过滤/投影/JSON 提取 + 有界滚动窗口聚合），精准一次（Exactly-Once）直写 Apache Iceberg，用 **1 套系统** 替代传统 `Kafka + Kafka Connect + 轻量 Flink -> Iceberg` 三套组件。

---

## 目录

1. [产品定位、语义承诺与显式边界](#1-产品定位语义承诺与显式边界)
   - [1.1 能力边界（做什么 / 不做什么）](#11-能力边界做什么--不做什么)
   - [1.2 四大核心 Challenge：竞品解法 vs Borges 取舍](#12-四大核心-challenge竞品解法-vs-borges-取舍)
   - [1.3 为什么不直接照搬 Arroyo 的 Exactly-Once？](#13-为什么不直接照搬-arroyo-的-exactly-once)
   - [1.4 坦诚回答：单进程内“所有内存都记账”到底可不可行？](#14-坦诚回答单进程内所有内存都记账到底可不可行)
2. [整体架构与 Crate 划分](#2-整体架构与-crate-划分)
3. [核心难题一：Tokio 运行时隔离、锁域隔离与内存硬上限](#3-核心难题一tokio-运行时隔离锁域隔离与内存硬上限)
4. [核心难题二：内部零回环消费者、Kafka 事务隔离与缓存保护](#4-核心难题二内部零回环消费者kafka-事务隔离与缓存保护)
5. [核心难题三：默认拒绝（Default-Deny）SQL 校验器与毒丸 DLQ](#5-核心难题三默认拒绝default-deny-sql-校验器与毒丸-dlq)
6. [核心难题四：增量有界滚动窗口（Partial/Final）与确定性 Watermark](#6-核心难题四增量有界滚动窗口partialfinal与确定性-watermark)
7. [核心难题五：端到端 Exactly-Once 写入 Iceberg v2 与严密防脑裂](#7-核心难题五端到端-exactly-once-写入-iceberg-v2-与严密防脑裂)
8. [控制面生命周期、多租户安全与依赖版本矩阵](#8-控制面生命周期多租户安全与依赖版本矩阵)
9. [分阶段落地路线与验收红线（P0 → P1 → P2）](#9-分阶段落地路线与验收红线p0--p1--p2)

---

## 1. 产品定位、语义承诺与显式边界

### 1.1 能力边界（做什么 / 不做什么）

在流式数据栈中，约 **80% 的生产管道** 本质上是“流式入湖 ETL”：从 Kafka Topic 读 JSON/二进制事件 → 过滤脏数据/脱敏 → 展开嵌套字段 → 按 1–5 分钟做滚动预聚合 → 落盘为分区化 Iceberg 表。

Borges 的 **Option A（嵌入式轻量 DataFusion ETL）** 严格划定能力与语义边界：

| 维度 | ✅ 明确支持（In Scope） | ❌ 明确拒绝（Out of Scope，交给 Arroyo / RisingWave / Flink） |
|---|---|---|
| **无状态 ETL（P0）** | `SELECT`、`WHERE`、字段重命名、JSON 提取、安全类型转换（`TRY_CAST`）、计算列 | 外部动态库 UDF、Python UDF、微批 `LIMIT`（破坏重放确定性） |
| **有状态聚合（P1）** | **单流有界滚动窗口**（`date_bin` 常量步长 `1s..=1h` + `allowed_lateness`，单 Owner 负责全部分区或按 `_partition` 分区局部聚合） | 无界全量 `GROUP BY`、`DISTINCT`/`DISTINCT ON`、双流 Join、CEP、Retraction 回撤流、全局 `ORDER BY` |
| **输出目标与语义** | **Iceberg v2 表：端到端 Exactly-Once**；**DLQ / Late-DLQ Topic：At-Least-Once + 确定性幂等去重键** | 第三方 JDBC/Redis/ES 事务 Sink；派生 Topic 事务 Sink（留待后续里程碑） |
| **隔离等级承诺** | `--role=all` 单进程模式为 **尽力而为（Best-Effort）隔离**；生产级强隔离（独立地址空间/OOM/CPU 硬隔离）通过 **`--role=pipeline-worker` 独立进程** 保证 | 不宣称单进程内可免疫第三方库 `panic = abort` 或全局分配器 OOM |

> **铁律**：`borges-pipeline` 与 `borges-lakehouse`（原始 Topic 5 列无损归档压缩）**彻底解耦**。任何用户 SQL 异常、Catalog 抖动或管道熔断，绝不得阻塞原始数据的 `Produce`、`Fetch` 或 `StreamsetFlusher`。

### 1.2 四大核心 Challenge：竞品解法 vs Borges 取舍

在流式存储中嵌入计算引擎，本质上要同时面对 **CPU 调度隔离、内存防 OOM、端到端 Exactly-Once 防脑裂、毒丸与 SQL 安全** 四个难题。以下是主流流引擎与 Borges 的架构取舍对比：

| 核心 Challenge | Apache Flink | ksqlDB (Kafka Streams) | Arroyo | RisingWave | **Borges (Option A)** |
|---|---|---|---|---|---|
| **1. CPU 调度与隔离** | 独立集群进程 + TaskSlot；同 JVM 受 GC 互相影响 | 独立集群进程；同 JVM 多 Query 共享线程池与堆，易互相拖死 | 独立 Worker 进程，纯 Tokio + Arrow，无 Broker 混布问题 | 独立 Compute Node，自研多线程协作调度 | `--role=all` 三层 Runtime 分离 + Broker 读代理彻底隔离锁域；`--role=pipeline-worker` 一键拆独立进程实现硬隔离 |
| **2. 内存记账与防 OOM** | 本地 RocksDB 溢写 + Managed Memory（强依赖本地 SSD） | 本地 RocksDB + Kafka Changelog Topic（依赖本地盘） | 热态驻内存 + 异步 Zstd Parquet 写 S3（大窗口吃内存，依赖 TTL） | S3 原生 LSM（Hummock）+ 内存/盘/S3 三级分层缓存 | 两级分层 `MemoryPool` 显式记账五大内存大头 + 增量 `Partial` 聚合 + 非 `tmpfs` 本地盘溢写 + 单管道熔断 |
| **3. 端到端 Exactly-Once** | Chandy-Lamport 对齐 Barrier + 外部 Checkpoint + 2PC Sink | Kafka 事务（EOS v2，仅限 Kafka→Kafka；入湖需额外 Kafka Connect） | Chandy-Lamport Barrier + 对象存储条件写协议（`EpochRecord`）+ Subtask 0 确定性 `tx_id` 2PC | Barrier Checkpoint + Hummock 全局版本快照 + 幂等/2PC Sink | **零外部状态库**：接管 Fencing Snapshot + Iceberg Table Properties 原子存 Offset/Epoch + 随机 UUID 文件 |
| **4. 毒丸（DLQ）与 SQL 安全** | 代码级 `try/catch` / SideOutput；SQL 全开放，无界聚合可打爆盘 | `DeserializationExceptionHandler`；无界聚合照跑 | `BadData::Drop/Fail`；支持完整流 SQL（含双流 Join） | 完整流 SQL 与物化视图 | Default-Deny `LogicalPlan` 白名单 + `TRY_CAST`/错行二分进 DLQ（At-Least-Once + 去重键）+ 坏行比例熔断器 |

### 1.3 为什么不直接照搬 Arroyo 的 Exactly-Once？

Borges 的技术栈（Rust + Tokio + DataFusion + Arrow + Parquet + 对象存储）与 **Arroyo** 最接近，我们明确**借鉴了 Arroyo 最精华的两部分**（① 确定性 `tx_id` 幂等提交与租约代际 Fencing；② 用紧凑的 **S3 Zstd Parquet 快照 + 本地 NVMe 热副本** 持久化未关闭窗口状态，彻底摒弃重型 RocksDB），但**刻意没有照搬它的多阶段分布式编排层**（全图 Chandy-Lamport 对齐 Barrier + 对象存储 `CheckpointManifest`/`EpochRecord`/`CommittedMarker` 状态协议）：

- **Arroyo 为什么必须做 Chandy-Lamport + 独立状态协议 + 2PC？**
  Arroyo 要支持任意深度的多算子有状态 DAG 和跨机器网络 Shuffle（如双流 Join、多级窗口、多目标 Sink）。数据跨机器 Shuffle 后，必须用全局 Barrier 对齐多台机器的状态切面，再用 2PC 协调“远程状态表”与“外部 Sink 提交”的原子性。
- **Borges 如何做到“既不重放 1 小时源流，又不需要 Chandy-Lamport / RocksDB”？**
  Borges 主动收敛为“单阶段无状态 ETL / 单流有界滚动窗口 → 单一 Iceberg 目标表”。每到 `commit_interval`（30s），在提交已关闭窗口数据的**同一笔 Iceberg 原子事务**中，顺手将内存里紧凑的未关闭窗口 **`Partial` 聚合态**（10 万 Key 仅 ~5–10 MiB）落一份 Zstd Parquet 到 S3（同时保留本地 NVMe 热副本），把它的 URI 原子写进 **Iceberg Table Properties（`borges.pipeline.<uuid>.state_uri`）**：
  - **本机重启**：直接加载本地 NVMe 热副本（`< 50 ms`），只需重放最近 `< 30s` 的增量 Kafka Offset（绝不重放 1 小时！）；
  - **跨节点故障接管 / 急速扩缩容**：新节点从 S3 拉取单个 5–10 MiB 的 `state_uri` Parquet（`~100 ms`），同样只需补跑最近 `< 30s` 增量数据——**既保住了本地热状态，又完全不影响无状态秒级扩缩容！**
- **必须坦诚面对的 2 个边界**：
  1. **仅保证单一目标表原子性**：一条管道若需同时精准一次写入两张独立的表，单表 Table Properties 无法覆盖，需升级为 Multi-Table Transaction 或 2PC；
  2. **依赖目标表具备原子 CAS 能力**：若下游为无 Catalog 的裸 S3 文件，仍需退回 Borges 原生 `TableSnapshot` 或 Arroyo 式对象存储条件写协议。

### 1.4 坦诚回答：单进程内“所有内存都记账”到底可不可行？

**结论：单进程内做到“100% 绝对精确、零盲区记账”在工程上不可行；但做到“90%+ 大头显式记账 + 预留安全余量 + 独立进程兜底”完全可行，也是 ClickHouse / DataFusion / RisingWave 的标准做法。**

- **为什么 100% 记账不可行？**
  1. 标准库 `Vec`/`HashMap`、第三方库（`serde_json`、`reqwest`/TLS、`zstd-sys` C 堆、`opendal` 内部缓冲）以及分配器碎片（15–30%）都不会向 DataFusion `MemoryPool` 报备；
  2. 如果通过拦截全局 `#[global_allocator]` 在超限时返回 null，Rust 标准库绝大多数路径遇到分配失败会直接 **`abort` 杀死整个进程**（而非返回 `Err`），反而把同进程的 Kafka Broker 一起拖死。
- **工程上真正可行的三道防线**：
  1. **显式记账五大线性增长大头（覆盖 90%+ 内存）**：DataFusion 算子（原生）、窗口 `Partial` 聚合态、微批解码 `RecordBatch` 缓冲、Parquet `DataFileWriter` 行组缓冲、Fetch 预读缓冲——全部在分配前申请分层 `MemoryReservation`，超额直接返回 `ResourcesExhausted` 优雅熔断单条管道；
  2. **预留 Headroom**：将嵌入式 ETL 总上限压在 `min(cgroup 内存 20%, 512 MiB)`，给未记账的碎片与 C 库留出充裕安全垫；
  3. **OS 级硬边界兜底**：对内存敏感或重型生产管道，直接切到 `--role=pipeline-worker` 独立进程 + cgroup `memory.max`，由操作系统提供 100% 物理隔离。

---

## 2. 整体架构与 Crate 划分

新增独立 crate `crates/borges-pipeline`，通过 Cargo optional feature **`embedded-etl`**（**默认关闭**，避免纯 Broker 构建拉入 DataFusion / Iceberg 依赖）接入 `borges-broker`：

> **决策理由（为什么做成可选 Crate + 角色开关，而不是直接写进 `borges-broker` 或一开始就拆独立项目？）**
> - **放弃方案 A（直接硬编码进 `borges-broker`）**：DataFusion + Iceberg + `opendal` 会让编译时间翻倍、二进制体积暴增，且纯 Kafka 存储用户被迫背负无用依赖。
> - **放弃方案 B（完全独立 repo 强耦合 TCP 消费）**：失去了小规模部署“单二进制零运维”和热数据“零 TCP 回环拷贝”的核心卖点。
> - **最终选择**：同一 workspace 独立 crate + `embedded-etl` feature + `--role=all | broker | pipeline-worker`，做到**中小规模零回环单进程、大规模零代码改动拆进程**。

```
                      Kafka Clients (Produce / Fetch)
                                    │
                                    ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  Runtime 1: broker-io-rt (高优 I/O + 控制面租约心跳)                  │
  │  - Kafka TCP Protocol (borges-broker)                               │
  │  - PartitionActor + WAL io_uring (borges-wal)                       │
  │  - TailCache (512 MiB) + WarmSegmentCache (256 MiB) + Streamset     │
  │  - PipelineFetchProxy (有界 mpsc 代理读请求，彻底隔离锁域)            │
  │  - PipelineLeaseManager (RaftMetaStore 租约续期，永不被计算阻塞)      │
  └──────────────────────────┬──────────────────────────────────────────┘
                             │ 有界 mpsc / oneshot (仅传 Bytes 切片)
                             ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  Runtime 2: pipeline-io-rt (轻量异步 I/O：Catalog / S3 / 调度)       │
  │  Runtime 3: pipeline-compute-rt (DedicatedExecutor：DataFusion+Zstd)│
  │  (生产大流量可通过 `--role=pipeline-worker` 无缝拆分为独立无状态进程)  │
  │                                                                     │
  │  SourceConsumer ─► Decoder/Bisect DLQ ─► DataFusion (Partial/Final) │
  │                                               │                     │
  │                                               ▼                     │
  │                                    Iceberg DataFileWriter (UUID)    │
  │                                    + Atomic Catalog Commit          │
  └───────────────────────────────────────────────┬─────────────────────┘
                                                  ▼
                         Iceberg v2 (Table Properties 存 Checkpoint/Epoch
                                     + Fencing Snapshot + Parquet DataFiles)
```

---

## 3. 核心难题一：Tokio 运行时隔离、锁域隔离与内存硬上限

### 3.1 为什么同为 Tokio 也必须拆 Runtime，而且不能只拆成“两个”？

Borges 本身基于 Tokio，但把 DataFusion 直接放进 `broker-io-rt` 会因为 Arrow 向量化内核（单批 5–20 ms 同步 CPU 计算）引发 Tokio 协作式调度饥饿，直接打穿 Broker 2–3 ms P50 / 38 ms P99。

同时，三方评审指出了单纯“双 Runtime”潜藏的 **三个致命陷阱**，v2 设计逐一封堵：

1. **避免优先级反转（锁域完全隔离）**：
   - 如果低优先级（`nice +10`）的 DataFusion 线程直接调用 `StorageManager::fetch`，在持有 `TailCache` / `WarmSegmentCache` 或 `PartitionActor` 内部状态锁时被内核抢占，反而会卡死高优 Broker 线程！
   - **解法**：`pipeline-*` 线程**严禁直接接触任何 Broker 内部锁或 WAL 句柄**。所有内部读请求统一通过有界 `mpsc` 发送给运行在 `broker-io-rt` 上的 `PipelineFetchProxy`，由 Broker 侧完成读取后仅返回已分离的 `Bytes`（若从大块 `TailCache` slab 切出小切片且需要跨批持有，立即拷贝分离，避免一根小切片钉死整块已淘汰的数 MiB 内存）。
2. **避免计算阻塞 S3 I/O 与租约心跳（`DedicatedExecutor` 模式）**：
   - 在 4 核机器上，如果把 DataFusion 向量化计算、Zstd 压缩、S3 HTTP 请求和 `RaftMetaStore` 租约续期混在同一个 1 线程的 `pipeline-df-rt` 里，一次 200 ms 的 Parquet 压缩就会导致心跳超时、触发假死切主与脑裂！
   - **解法**：
     - 租约续期心跳运行在 `broker-io-rt`（独立进程模式下运行在轻量 `pipeline-io-rt`）；
     - S3 / Iceberg REST Catalog 网络 I/O 运行在轻量 `pipeline-io-rt`；
     - DataFusion `ExecutionPlan` 轮询与 Zstd 压缩运行在专用计算运行时 `pipeline-compute-rt`（显式配置 **`SessionConfig::with_target_partitions(compute_threads)`**，避免默认按 `num_cpus` 扇出导致内存池碎片化；不人为把 `max_blocking_threads` 压死在 4，防止 DataFusion `SpillManager` 阻塞死锁）。
   - Linux 下可选在 `pipeline-compute-rt` 线程启动钩子中调用 `#[cfg(target_os = "linux")] libc::setpriority(PRIO_PROCESS, 0, 10)`（容忍容器 seccomp 返回 `EPERM`）；优雅关闭时必须在主 OS 线程调用 `shutdown_timeout`（严禁在异步上下文内 drop Tokio Runtime 引发 panic）。
3. **全口径分层内存池（杜绝 `FairSpillPool` 盲区 OOM）**：
   - DataFusion 自带的 `FairSpillPool` **完全管不到** 窗口缓存、`arrow_json` 解码缓冲、Parquet `DataFileWriter` 行组缓冲（默认行组可达 1M 行）以及分区 Fan-out Writer 内存；且所有管道共享单个 `FairSpillPool` 时，一条异常管道会挤爆健康管道触发误熔断。
   - **解法**：实现**两级分层 `MemoryPool`**（全局硬上限 = `min(cgroup 内存上限 20%, 512 MiB)`，每条管道独立子配额）；**强制将窗口聚合状态、解码缓冲、Fetch 预读缓冲和 Parquet Writer 在途字节全部注册进该管道的 `MemoryReservation`**；显式限制 Parquet `max_row_group_size` 与单管道最大并发活跃分区 Writer 数。
   - **安全 Spill 目录**：每条管道独立的 `DiskManager`（受全局磁盘配额约束）；启动时调用 `statfs` 校验目录文件系统 **`f_type != TMPFS_MAGIC`**（严禁落到吃内存的 `/tmp` `tmpfs`）并避开 WAL 所在盘，启动时自动清理上次 `SIGKILL` 遗留的孤立溢写文件。
   - **异常隔离**：校验 Cargo release profile 不启用 `panic = "abort"`；任何管道触发 panic（`JoinError::is_panic()`）或自身配额连续 3 次 `ResourcesExhausted` 后，**丢弃并重建全部内存态**（绝不复用 `AssertUnwindSafe` 污染态），仅将当前管道置为 `FAILED`。

> **决策理由（为什么选“三层 Tokio Runtime + Broker 代理读”，而不是共用单 Runtime 或简单双 Runtime？）**
> - **放弃方案 A（共用 `broker-io-rt`）**：Arrow 向量化 `poll_next()` 同步吃 CPU 5–20 ms，在 Tokio 协作调度下会直接饿死 WAL 回调和 Kafka TCP 响应，把 Broker P99 从 38 ms 打穿到数百毫秒。
> - **放弃方案 B（简单双 Runtime，计算线程直接调 `StorageManager`）**：① 低优计算线程持有 Broker 内部锁时会引发**优先级反转**反过来卡死 Broker；② 4 核机器上计算与 S3/心跳挤在同一线程时，Parquet 压缩会阻塞租约续期导致假死切主。
> - **最终选择与代价**：`broker-io-rt` 代理读与心跳 + `pipeline-io-rt` 管网络 + `pipeline-compute-rt` 管计算；代价是每次内部读多了一次同进程 `mpsc` 消息传递（微秒级），换来锁域与调度域彻底解耦。

---

## 4. 核心难题二：内部零回环消费者、Kafka 事务隔离与缓存保护

抽象统一接口 `PartitionSource`（支持进程内直读、跨 Broker 远端分区代理读，以及 `--role=pipeline-worker` 独立进程的 Kafka 协议读）：

```rust
#[async_trait]
pub trait PartitionSource: Send + Sync {
    async fn fetch_batches(
        &self,
        topic_id: &str,          // 不可变 Topic UUID，防止删表重建静默串数据
        partition: i32,
        next_offset: i64,        // 明确语义：左闭右开，下一条待读 Offset (exclusive committed)
        max_bytes: usize,
        options: FetchOptions,   // isolation_level = ReadCommitted, bypass_warm_cache_insert = true
    ) -> Result<SourceFetchOutcome>; // 含 high_watermark / lso / OffsetOutOfRange / NotLeader
}
```

### 关键正确性与保护契约

1. **严格遵守 Kafka 事务与可见性边界**：
   - 只读取不超过 **`LSO`（Last Stable Offset，无事务时等于 `HWM`）** 的已提交记录；自动过滤 Aborted 事务数据与 Control Batch（Commit/Abort 标记帧，绝不误判为毒丸进 DLQ）；
   - 正确过滤 `record.offset < next_offset` 的批次前半段记录（应对从 `RecordBatch v2` 中间恢复）；正确处理 Tombstone（`value = None`）；
   - 遵守 **KIP-74**：即使单条 `RecordBatch` 超过 `max_bytes`（4 MiB），作为首批也必须返回以保证前进不卡死，同时在解压层设置**最大解压后字节上限**（防 Zstd/LZ4 解压炸弹）。
2. **保留完整四级读链，保护 `WarmSegmentCache` 与 S3 带宽**：
   - 读层次严格保持：`TailCache → 未刷盘 WAL 段 → WarmSegmentCache（只查不插）→ ObjectStore`（绝不跳过未刷盘 WAL 直读 S3 导致漏读）；
   - `bypass_warm_cache_insert = true` 的准确语义是：**命中则直接复用、未命中则直读 S3 且不写入 `WarmSegmentCache`**，既不冲刷在线消费者热缓存，也不制造重复 S3 GET；
   - 为冷回溯（`earliest`）配置独立的 `object_store` 连接池并发信号量与带宽限速，并配合每管道有界预读缓冲，防止冷回溯抢占 `StreamsetFlusher` PUT 带宽；
   - **Retention 越界硬失败（Fail-Closed）**：若 `next_offset` 已被 Kafka 保留策略清理导致 `OffsetOutOfRange`，**严禁静默重置为 `earliest` 或 `latest`**，直接置管道为 `FAILED(OffsetOutOfRange)` 告警。

> **决策理由（为什么选“Pull 拉模式 + 只查不插缓存 + Fail-Closed”，而不是 Push 推送或普通 Fetch？）**
> - **放弃方案 A（`PartitionActor` 顺手 Push 给 ETL）**：只要某条 ETL 下游 Iceberg 抖动或变慢，背压会直接沿着 Push 通道反推卡死在线 `Produce` 写入路径，违反“计算绝不影响存储”铁律。
> - **放弃方案 B（冷回溯直接走普通 `WarmSegmentCache` 写入）**：一条从 `earliest` 回溯 10 GiB 的 ETL 几秒内就会把 `256 MiB` 共享热缓存冲刷干净，导致在线实时消费者缓存命中率归零。
> - **放弃方案 C（`OffsetOutOfRange` 自动重置到 `latest`）**：会在用户毫无察觉的情况下静默丢弃整段历史数据，违背入湖审计正确性；必须 Fail-Closed 告警由运维显式决定重跑起点。

---

## 5. 核心难题三：默认拒绝（Default-Deny）SQL 校验器与毒丸 DLQ

### 5.1 默认拒绝的 `StreamingPlanValidator`

注册管道时，使用严格受限的规划专用 `SessionStateBuilder`：
- 关闭 `information_schema`、清空全部默认 `table_factories`、`table_functions`（彻底移除 `generate_series`、`range`、`parquet_metadata` 等 DoS/信息泄露向量）和 `ObjectStoreRegistry`；
- 解析阶段使用 `SQLOptions` 禁用全部 DDL / DML / 多语句，限制 SQL 字节长度与 AST 深度，仅接受单条 `Statement::Query`；
- **对优化前与优化后的 `LogicalPlan` 均调用 `LogicalPlan::apply_with_subqueries`**（防止 `ScalarSubquery` / `InSubquery` / `Exists` 绕过 `inputs()` 遍历）：
  - **白名单节点**：`TableScan`（仅绑定当前源 Topic）、`Filter`、`Projection`、`SubqueryAlias`、`Values`、`EmptyRelation`，以及受控 `Aggregate`（仅当 `group_expr` 穿透别名后包含常量步长 `1s <= interval <= 1h`、`months == 0`、常量 origin 的 `date_bin(interval, event_time, origin)`，且禁止外层再套无界 `Aggregate`）；
  - **一律拒绝**：`Limit`（微批边界不确定，严禁用于无状态流）、`Distinct` / `DistinctOn`、`Join`、`CrossJoin`、`Sort`、`Window`、`Union`、`Unnest`、`RecursiveQuery`、`Extension`、`Copy`；
  - **函数白名单**：仅允许确定性、有界输出的标量/聚合函数，明确禁用 `now()`、`random()`、`uuid()`、`current_date()` 等非确定性函数以及 `repeat` / `array_repeat` 等内存放大函数。

### 5.2 行级毒丸隔离（DLQ）与安全边界

- **解码期与执行期双层容错**：
  - 原始信封模式将 `_value` 存为 `Binary`（或逐行校验 UTF-8 错行进 DLQ），`_timestamp` 统一宽化为 **`Timestamp(Microsecond, UTC)`** 以直接对齐 Iceberg v2；
  - 针对 DataFusion 执行期整批失败（如 `CAST`、`json_get_*` 异常）：优先在规划期改写为 `TRY_CAST` + 错误掩码；若仍触发批次级错误，执行**有界递归二分定位（Binary-Split Bisection）**隔离坏行送入 DLQ，并设置 **坏行比例熔断器**（如连续坏行率 > 50% 直接切换为 `FAILED`，防止 Schema 突变引发毒丸风暴把 Broker WAL 写量翻倍）。
- **明确语义与隐私保护**：
  - 文档明确声明 DLQ 为 **At-Least-Once**，每条 DLQ 记录携带确定性去重键 `(pipeline_id, source_topic_id, partition, offset, error_kind)`，且重放阶段对 `offset < committed_offsets[p]` 的旧记录**抑制重复发往 DLQ**；
  - `<source_topic>.dlq` 继承源 Topic ACL，禁止将任何 `*.dlq` 作为管道输入（防死循环），并支持 `include_raw_payload = false`（脱敏场景默认不把未脱敏原始报文复制进 DLQ）。

> **决策理由（为什么做 Default-Deny SQL 白名单 + DLQ 坏行熔断，而不是放开全部 DataFusion SQL？）**
> - **放弃方案 A（开放完整 DataFusion SQL）**：批处理引擎默认的 `GROUP BY`（无界状态）、全局 `ORDER BY`、`LIMIT`（微批边界不确定）、`now()`/`random()`（重放不一致）和 `generate_series`（内存炸弹）在无限流上必然引发静默算错或 OOM。
> - **放弃方案 B（遇到脏数据直接整条管道报错停止，或无限制写 DLQ）**：单条脏 JSON 停管道会造成高频半夜告警；无限制写 DLQ 在上游改 Schema 时会把 Broker WAL 写量翻倍拖垮存储。
> - **最终选择**：白名单默认拒绝 + 错行二分进 DLQ（明确声明 At-Least-Once + 去重键）+ 坏行率 > 50% 自动熔断，在可用性与稳定性之间取得工程平衡。

---

## 6. 核心难题四：增量有界滚动窗口（Partial/Final）与确定性 Watermark

针对 v1 缓存原始行导致 1 小时窗口占 36 GB 内存、以及 `safe_replay_offsets` 乱序丢数据的致命缺陷，v2 全面升级为 **增量状态 + 全量最小重放边界**：

1. **微批增量聚合（`AggregateMode::Partial` → 关窗 `Final`）**：
   - 将编译后的窗口计划拆分为前置段（`Filter` / `Projection` + `AggregateMode::Partial`）与关窗段（`AggregateMode::Final` + 窗口后 `HAVING` / `Projection`），物理扫描叶节点通过 DataFusion `DataSourceExec` + `MemorySourceConfig`（替代已废弃的 `MemoryExec`）注入；
   - 每个微批到达后立即做 `Partial` 预聚合，内存中只保留每个未关闭窗口的紧凑聚合中间态（而非原始 `RecordBatch`），且所有中间态受管道 `MemoryReservation` 严格记账与上限保护。
2. **所有权模型**：
   - P1 阶段，每条窗口聚合管道由 **单个持租约 Worker** 负责全部分区（保证全局聚合与全局 Watermark 语义正确）；或仅当 `GROUP BY` 显式包含 `_partition` 时允许跨 Worker 按分区水平切分。
3. **确定性 Watermark 与异常时间戳防御**：
   - **单调推进且先分桶后推进**：每个微批先按**上一轮 `watermark`** 对批内所有行分桶/判迟到（防止单批跨多分钟冷回溯时自己把批内前段数据判为迟到），再更新 `max_seen_event_time[p]`，并做单调钳位 `watermark = max(prev_watermark, candidate)`；
   - **异常时间戳钳位**：Kafka 消息时间戳可能为 `-1` 或 `2099` 年；超过 `[processing_time - max_past_skew, processing_time + max_future_skew]` 或负值的记录直接路由 DLQ，绝不污染 Watermark 或把某个未来窗口钉死在内存里；
   - **精确 Idle 定义**：仅当某分区**已追平当前 `HWM/LSO` 且持续 `idle_timeout` 无新数据**时才标记 Idle（冷回溯/重放期间严禁触发 Idle）；当所有分区全部 Idle 时，按处理时间推进 Watermark 确保最后一个窗口能按时关闭。
4. **紧凑窗口状态快照（本地 NVMe 热副本 + S3 Parquet 持久化，彻底告别“重启重放 1 小时”）**：
   - 每个 `commit_interval`（默认 `30s`），将所有未关闭窗口的紧凑 `Partial` 聚合态序列化为单个 Zstd Parquet 文件（UUID 命名，如 `pipelines/<uuid>/state/ckpt-<uuid>.parquet`，同时写一份本地 NVMe 热副本）；
   - 将该状态文件的 URI（`borges.pipeline.<uuid>.state_uri`）连同精确的 `committed_offsets`、`last_committed_window_end` 与 `watermark` **原子写入同一笔 Iceberg Table Properties 提交**；
   - **恢复效果**：
     - **同机重启**：校验本地热副本与 `state_uri` 一致后 `< 50 ms` 直接加载，最多只重放最近 `< 30s` 的未提交 Kafka 数据；
     - **跨机接管 / 弹性扩缩容**：新节点从 S3 拉取单个几 MB 的 `state_uri` Parquet（`~100 ms`），同样只需重放最近 `< 30s` 数据，完全不破坏无状态扩缩容！

> **决策理由（为什么选“微批 `Partial` + 本地/S3 双份 Parquet 状态快照”，而不是重放 1 小时源流或引入 RocksDB？）**
> - **放弃方案 A（不存窗口态、重启重放 1 小时 Kafka）**：生产环境下 1 小时高吞吐窗口重放耗时动辄数分钟甚至十几分钟，恢复 SLA 完全不可接受。
> - **放弃方案 B（嵌入本地 RocksDB 存窗口态）**：强绑定本地盘，跨机扩缩容与故障接管时搬迁 SST 文件极重。
> - **最终选择**：借鉴 Arroyo/RisingWave 的云原生状态思路，只对压缩后的紧凑 `Partial` 中间态每 30s 拍一次 Parquet 快照（本地 NVMe 留热副本加速同机重启 + S3 存持久副本保障跨机无状态接管），并用 Iceberg 原子提交指针替代独立 Checkpoint 数据库——**本机毫秒级恢复、跨机百毫秒级接管、最多只补跑 30 秒增量**。

---

## 7. 核心难题五：端到端 Exactly-Once 写入 Iceberg v2 与严密防脑裂

针对三方评审发现的 **TOCTOU 脑裂窗口**、**Snapshot Summary 跨 Compaction 丢失**、**确定性文件名覆盖** 和 **原生 `AsyncArrowWriter` 缺 `field_id`** 四大 P0 漏洞，v2 采用严密的 **Table Properties + Fencing Snapshot + UUID 数据文件** 协议：

### 7.1 数据文件写入（原生 Iceberg v2 合规）
- 严禁裸用 `AsyncArrowWriter`；必须通过 `iceberg` crate 的 **`ParquetWriterBuilder` + `DataFileWriter` + 分区 Fan-out Writer** 写入，自动注入 Iceberg v2 必需的 `PARQUET:field_id`、列级统计信息（`lower_bounds` / `upper_bounds` / `null_value_counts`）并按 `default_partition_spec` 分区写文件；
- 每个 Parquet 文件使用**全新随机 UUID** 命名并开启条件创建（`If-None-Match: *`），**绝不用 `tx_id` 命名文件**，彻底杜绝重试覆盖已提交文件的风险；同时在对象存储桶配置 `AbortIncompleteMultipartUpload` 生命周期规则清理崩溃残留分片上传；
- **文件滚动与 Checkpoint 解耦**：单文件达 `64 MiB` 滚动切新文件时**不提前提交 Offset**；仅当达到 `commit_interval`（默认 `30s`）或触发 Checkpoint Barrier 时，将本周期内全部已封口的数据文件连同 Offset 一次性原子提交。

### 7.2 持久化载体与接管 Fencing 协议
- **Checkpoint 持久化到 Iceberg Table Properties**（而非仅写进容易被 Compaction / `expire_snapshots` 洗掉的 `Snapshot Summary`），按服务端不可变 UUID `pipeline_id` 命名空间存储：
  - `borges.pipeline.<uuid>.epoch`: 当前合法 Fencing 代际；
  - `borges.pipeline.<uuid>.tx_id`: 128-bit（32 hex）逻辑事务 ID = `sha256(pipeline_id, canonical_btreemap(start_offsets, end_offsets))[0..16]`（**不含 `epoch`**，确保切主重放幂等）；
  - `borges.pipeline.<uuid>.offsets`: 规范化 JSON（每个分区下一条待读的 exclusive Offset）；
  - `borges.pipeline.<uuid>.state_uri`: 未关闭窗口紧凑 `Partial` 聚合态的不可变 S3 Parquet 快照 URI + `last_committed_window_end` + `watermark`（同机保留本地 NVMe 热副本，重启最多只补跑 `< 30s` 增量）。
  *(当分区数超过 256 时，改为在 Table Properties 中存指向不可变对象存储 Sidecar JSON 文件的 URI，避免 `metadata.json` 膨胀。)*
- **接管强制 Fencing Snapshot（消灭 TOCTOU）**：
  1. 新 Worker 在 `RaftMetaStore` 递增拿到 `epoch = N` 后、**开始读任何数据或写任何 DLQ 之前**，先向 Iceberg REST Catalog 提交一次 **Fencing Snapshot**（推进 `main` 分支的 `snapshot-id` 并将 Table Property `epoch` 原子更新为 `N`）；
  2. **彻底关闭 Iceberg 客户端的自动冲突重试 / Rebase**，每次提交显式附带 `assert-ref-snapshot-id(main, expected_parent_id)`；
  3. 任何旧僵尸 Worker（`epoch < N`）的滞后提交都会因 `snapshot-id` 不匹配收到 `409 Conflict`；收到 `409` 后强制重新加载 Table Metadata + 校验 Raft Lease，发现 `epoch` 已推进则立即自我退位，绝不盲目 Rebase 造成重复数据！
- **空输出批（All-Filtered / All-DLQ）处理**：
  - 当整个 `commit_interval` 内所有记录都被 `WHERE` 过滤或进了 DLQ、产出 0 个 Parquet 文件时，仍需按有界心跳周期（如每 5 分钟或 Lag 达阈值）更新 Table Properties 推进 `offsets`，防止长时间不推进导致重启撞上 `OffsetOutOfRange`。
- **HTTP 超时未知状态恢复**：
  - 沿 `main` 的 `parent-snapshot-id` 链完整回溯至发起请求前的精确 `expected_parent_id`（而非只查“最新几条”），对比目标 `tx_id` / `offsets` 确认是否已生效；若 `expected_parent_id` 已不在主链（被过期或回滚），直接停机告警人工介入。

> **决策理由（为什么选“Fencing Snapshot + Table Properties + UUID 文件”，而不是仅靠 Snapshot Summary 或确定性文件名？）**
> - **放弃方案 A（Offset 只存 `Snapshot Summary`）**：Iceberg 的 `rewrite_data_files`（Compaction）或 `expire_snapshots` 不会把自定义 Summary 继承到新快照，一旦触发维护作业，管道 Offset 会凭空丢失导致全量重读或丢数据。
> - **放弃方案 B（按 `tx_id` 命名 Parquet 文件 + 仅在 Raft 递增 `epoch`）**：① HTTP 超时重试时重算出的 Parquet 会静默覆盖已被线上 Snapshot 引用的文件导致表损坏；② 新 Leader 尚未提交首次数据时，旧僵尸 Worker 仍能拿旧 `parent_snapshot_id` 绕过检查提交成功（TOCTOU 脑裂）。
> - **最终选择**：切主先提交 Fencing Snapshot 推进 `main` 指针 + Table Properties 持久存 Checkpoint + 随机 UUID 不可变文件，从协议层彻底堵死脑裂与覆盖竞态。

---

## 8. 控制面生命周期、多租户安全与依赖版本矩阵

- **控制面 API 与持久元数据**：在 `RaftMetaStore` 中持久化 Pipeline 定义（`CREATE / ALTER / PAUSE / RESUME / DROP / LIST PIPELINE`），`--role=pipeline-worker` 除连接 `--bootstrap-servers` 外，通过 `--control-addr` 接入 `RaftMetaStore` 租约 RPC 端点，确保独立进程模式下同样拥有完整 `pipeline_epoch` Fencing。
- **多租户权限与凭据保护**：每条 Pipeline 绑定创建者 Principal，在注册与运行期均校验源 Topic 读、DLQ 写与目标 Catalog/Warehouse 写权限；Iceberg REST / S3 凭据加密存储且日志自动脱敏；对用户提供的 REST Catalog / S3 URL 做 SSRF 白名单校验。
- **单一无冲突依赖矩阵（P0 编译前必须用 `cargo tree -d` 锁死）**：
  - 由于 `iceberg` / `iceberg-catalog-rest` 内部绑定了特定主版本的 `arrow` / `parquet` 并使用 `opendal` 作为 `FileIO`，且 `json_get_str` 来自独立的 `datafusion-functions-json` crate，**P0 启动前必须一次性做最小编译 Spike**，把 `datafusion`（`default-features = false` 按需开启 feature）、`datafusion-functions-json`、`iceberg`、`iceberg-catalog-rest`、`arrow`、`parquet`、`object_store` 与 `opendal` 对齐到同一套 `arrow`/`parquet` 主版本（并统一 `opendal` 与 `object_store` 的 S3 Endpoint / TLS / 凭据配置），确保 workspace 中不出现重复的双版本 `arrow` 或 TLS 冲突。

---

## 9. 分阶段落地路线与验收红线（P0 → P1 → P2）

- **P0（无状态 ETL MVP + 严密隔离与 Fencing 基座）**：
  - 编译 Spike 锁死依赖矩阵；搭建 `crates/borges-pipeline`（`embedded-etl` 默认关闭的 optional feature）；
  - 实现三层 Runtime 分离（`broker-io-rt` 代理读 + 心跳、`pipeline-io-rt`、`pipeline-compute-rt`）与两级分层 `MemoryPool` + 非 `tmpfs` `DiskManager`；
  - 实现 Default-Deny `StreamingPlanValidator`（纯无状态 `Filter` / `Projection` / JSON 提取 / `TRY_CAST`）、`ReadCommitted` 消费、DLQ 熔断与去重键；
  - 实现 Fencing Snapshot + Table Properties Checkpoint + UUID Parquet 文件提交（先支持 Borges 原生 `TableSnapshot` + Iceberg REST Catalog）；
  - **P0 基准与混沌验收红线**：4 核 `16p-4k` 压测中，开启 2 条无状态 ETL 管道（含 1 条实时尾读 + 1 条冷回溯 + 毒丸注入），在线 Broker `Produce` 吞吐下降 `< 10%`、P99 恶化 `< 15%`、在线消费者 `WarmSegmentCache` 命中率不掉崖。
- **P1（增量滚动窗口 + 全场景混沌验证）**：
  - 实现 `AggregateMode::Partial / Final` 增量滚动窗口、确定性 Watermark（含 `HWM` 对齐 Idle 与异常时间戳钳位）及 `safe_replay_offsets`；
  - 混沌测试覆盖：每一处提交边界崩溃注入、僵尸 Worker 延迟 409 提交、Snapshot 过期/Compaction 穿插、全过滤空批、乱序事件窗口重放、解压炸弹与磁盘耗尽，逐行比对参考结果确保 **0 重复、0 丢失**。
- **P2（独立进程拆解与生产观测）**：
  - 完整落地 `--role=broker | pipeline-worker | all` 角色切换与多 Broker 远端分区代理；
  - 暴露统一命名规范的 Prometheus 指标（`borges_pipeline_state`、`borges_pipeline_epoch`、`borges_pipeline_lag_offsets`、`borges_pipeline_dlq_records_total`、`borges_pipeline_late_records_total`、`borges_pipeline_open_windows_bytes`、`borges_pipeline_memory_used_bytes`、`borges_pipeline_df_spill_bytes`、`borges_pipeline_iceberg_commit_ms`、`borges_pipeline_commit_failures_total`）。
