# Borges 架构、实现与验证体系完整工程手册（Kindle 单页合集版）

本文是 **Borges**（基于 Rust、兼容 Kafka 协议、以 S3 为单一事实源的存算分离流存储与湖仓引擎）全部 8 篇专题技术博客的单页完整合集。全文采用纯散文与列表排版，无 ASCII 架构图、无宽表格、无 LaTeX 公式，专为 Kindle 与长文深度审阅优化。

所有架构描述、类型与模块名、压测数据与测试覆盖指标均严格对照 Borges 主线源码（提交 `6da1f47`）核实。

## 全书目录

1. 第一篇：为什么再造一个 Kafka？Borges 的存算分离架构与竞品全景权衡
2. 第二篇：写入路径深度解剖：从 TCP 帧到 DirectSync WAL、Pipelined FIFO 与 Mode A/B 权衡
3. 第三篇：消费路径与三层读加速：长轮询、冷热无缝切换、Singleflight 与 Rendezvous 协调器
4. 第四篇：极速扩缩容的秘密：3 节点持久化 OpenRaft 元数据集群与无状态秒级接管
5. 第五篇：流批一体底座：后台 Parquet 压缩、两阶段 GC 与 Fail-Closed 防丢设计
6. 第六篇：兼容真实 Kafka 生态的坑与防线：协议边界、SASL/TLS、Topic 级 ACL 与解压炸弹防护
7. 第七篇：如何确保测试不是“假绿”？Borges 的七层验证体系与元测试实战
8. 第八篇：从踩坑到实测：Borges 性能优化历程、红队自查与真实压测数据

---


## 第一篇：为什么再造一个 Kafka？Borges 的存算分离架构与竞品全景权衡

在云原生时代，消息队列几乎是每一套分布式系统的主动脉。Apache Kafka 统治这个领域十余年，围绕它生长出了极其庞大的客户端、连接器与流处理生态。但只要你在生产环境运维过跨可用区（Multi-AZ）的 Kafka 或 Redpanda 集群，一定对下面这几件事刻骨铭心：

- **跨可用区流量账单比机器还贵**：为了保证 3 副本高可用，每一份写入数据都要在 Broker 之间通过跨 AZ 网络再复制两份。在主流公有云上，跨 AZ 流量往往占到整套消息集群成本的六成到八成。
- **扩缩容是一场漫长的数据搬家**：传统 Kafka 与 Redpanda 都把分区数据死死绑在本地磁盘上。每当业务突发流量需要加一台 Broker，或者某台机器故障需要替换时，集群必须进行数小时的 Partition Reassignment（分区重平衡与全量数据拷贝），期间磁盘 IO 和网络带宽被打满，线上延迟剧烈抖动。
- **数据孤岛与重复存储**：流数据在 Kafka 里存一份，下游为了做分析又要拉一套 Kafka Connect / Flink 同步到对象存储写 Parquet / Iceberg，同一份数据在网络上跑两遍、在磁盘上存两份，运维链路极长。

**Borges** 正是为了正面解决这三大痛点而诞生的——它是一个用 Rust 编写、原生兼容 Kafka 协议、以对象存储（S3）为唯一真实数据源（Single Source of Truth）的存算分离流存储引擎，同时在底层无缝打通 Parquet 湖仓格式。

这篇文章不罗列空洞的特性清单，而是把 Borges 最核心的架构抉择摊开来讲清楚：**我们为什么选择这套架构？我们与 Apache Kafka、Redpanda、WarpStream、AutoMQ 的本质区别是什么？我们为了换取极速扩缩容与低成本，主动放弃了什么？**

---

## 一、四种主流架构路线的本质分歧

在动手写第一行代码之前，我们把业界所有兼容 Kafka 协议的流存储引擎按“数据面怎么落盘、控制面怎么达成一致”拆成了四条路线：

### 1. 传统 Shared-Nothing 本地多副本（Apache Kafka KRaft / Redpanda）
- **做法**：每个分区由 3 个 Broker 组成副本组（Kafka 用 ISR，Redpanda 用 per-partition Raft），数据直接写各自本地 NVMe 盘。
- **优点**：极致低延迟（亚毫秒到数毫秒 P99），因为本地盘写入不经过对象存储的几十毫秒 RTT。
- **代价**：高昂的跨 AZ 复制流量费；Broker 是重状态节点，扩缩容必须搬迁 TB 级数据；在 Redpanda 这种 per-partition Raft 架构下，当分区数达到上万个时，维护上万个 Raft 状态机的心跳与选主本身就是沉重负担。

### 2. 纯无状态直写 S3（WarpStream）
- **做法**：Agent（Broker）完全无本地持久化磁盘，所有写入在内存中攒批，直接 PUT 到 S3，只有 S3 返回 200 OK 且元数据提交成功后才向客户端返回 ACK。
- **优点**：彻底消除跨 AZ 复制费（公有云同 Region 访问 S3 通常免跨 AZ 流量费），Agent 100% 无状态，可以像无状态 Web 服务一样在几秒钟内弹性扩缩容，甚至直接跑在 Spot 抢占式实例上。
- **代价**：端到端写入延迟受限于 S3 单次 PUT 的 RTT（通常 50ms 到 250ms，P99 更高），无法满足对个位数毫秒延迟敏感的在线交易或实时风控场景；高频小流量写入还会带来高昂的 S3 PUT API 请求费用。

### 3. 本地共享盘/EBS WAL + S3 分层（AutoMQ）
- **做法**：用云盘（如 AWS EBS / 共享块存储）充当低延迟持久化 WAL，后台异步把数据合并上传到 S3。当 Broker 宕机时，另一台 Broker 把原节点的云盘重新挂载（Re-attach）过来恢复未上传的尾巴。
- **优点**：兼顾了较低写入延迟与 S3 长期低成本存储。
- **代价**：强依赖特定公有云的块存储管控 API（挂载/卸载 EBS 通常需要数秒到数十秒，且受跨 AZ 挂载限制，在裸金属或跨云环境难以移植）。

### 4. Borges 的选择：双模式持久化 + 3 节点轻量 Raft 控制面 + 无状态数据节点
Borges 没有把用户锁死在“只能极低延迟但很贵”或“只能高延迟但便宜”的二选一里，而是采用了**控制面与数据面彻底解耦**的分层设计：

- **控制面（Metadata Plane）**：固定由 **3 个（或 5 个）轻量级 OpenRaft 节点**组成，底层使用嵌入式单文件 ACID 数据库 `redb` 持久化，只存极小的元数据（Topic 配置、分区归属、S3 Streamset 段索引、Consumer Group Offset、Producer 幂等状态与 Broker 租约）。它**完全不经过任何一条数据流字节**。
- **数据面（Data Plane）**：任意数量的**无状态数据 Broker**（`--no-raft-voter`）。它们不参与 Raft 投票，只通过极简 HTTP/RPC 向控制面汇报心跳、领取分区租约，并在本地运行高性能的 `PartitionActor` 与多级缓存。
- **持久化双模式（Mode A vs Mode B）**：
  - **Mode A（`--sync-s3-acks`，类 WarpStream 零盘无状态模式）**：写入先聚合进内存 Streamset，真实 PUT 到 S3 并通过 Raft 原子提交元数据索引后才给客户端 ACK。RPO 严格为 0，单机任意 `SIGKILL` 零数据丢失，且数据节点彻底无状态，实现秒级极速扩缩容。
  - **Mode B（默认本地 DirectSync WAL + 异步 S3 分级模式）**：写入先走本地 4 核分片 DirectSync WAL（带 `pwritev` / `io_uring` 与组提交）立刻返回毫秒级 ACK，后台 `StreamsetFlusher` 异步把多个分区的连续批次打包成大号 Streamset 上传 S3 并推进 Raft 元数据。适合对个位数毫秒 P50 延迟有硬要求的场景。

---

## 二、为什么是“3 节点控制面 + 无状态数据节点”，而不是给每个分区跑 Raft？

这是我们在设计初期被问得最多的问题：既然已经引入了 Raft，为什么不干脆像 Redpanda 或 TiKV 那样用 Multi-Raft（每个分区一个 Raft 组）？

答案藏在**扩缩容复杂度**和**故障域隔离**里：

- **第一，避免状态机数量爆炸**：如果一个集群有 10,000 个分区，Multi-Raft 意味着要调度 10,000 个独立的选主定时器、日志压缩任务和快照传输。而在 Borges 里，无论你有 10 个分区还是 10,000 个分区，整个集群永远只有 **1 个 Raft 组（3 个节点）**。元数据体量极小（每个 S3 Streamset 段索引只有几十字节），3 个普通 2 核 4G 的小节点就能轻松支撑极高的元数据吞吐。
- **第二，把数据搬迁从扩缩容路径上彻底抹掉**：在 Multi-Raft 里，新增一台数据节点必须把旧节点的 Raft Log 和本地数据全量拷贝过来才能成为新副本。而在 Borges 里，所有冷/温历史数据已经在 S3 上，新启动的 Broker #4 只需要向 3 节点控制面注册心跳，控制面用确定性的 Rendezvous 哈希把一部分分区的租约重新指派给 Broker #4，Broker #4 立刻就能对外服务——**零字节数据迁移，接管耗时仅取决于一次元数据同步与按需 S3 Range GET**。
- **第三，故障隔离更干净**：数据节点因为突发大流量 OOM 或被云厂商 Spot 回收时，绝对不会拖垮控制面 Raft 的选主和心跳；反之，即使控制面发生 Leader 切换，已经持有有效租约的数据节点也能在租约窗口内平稳运行，并在控制面切主后无缝重连。

---

## 三、Borges 主动放弃了什么？（设计边界与诚实取舍）

好的架构不是什么都做，而是清楚什么不做，从而把核心路径做到极致。Borges 当前明确做出以下取舍：

- **不做跨分区分布式事务（Kafka Transactions / `InitProducerId` 仅支持幂等去重）**：真实生产环境中超过 90% 的业务只需要单分区幂等写入（Idempotent Producer，防止网络重试产生重复消息）与至少一次（At-Least-Once）消费。完整的 Kafka 2PC 事务需要引入独立事务协调器、控制标记（Control Batch）以及 Read-Committed 隔离级别过滤，会大幅增加读路径与存储层复杂度。Borges 完整实现了单分区幂等去重（`producer_id` + `producer_epoch` + `base_sequence`），但明确不为极少数跨分区 2PC 事务买单。
- **不做本地副本同步复制（Local ISR）**：数据持久化高可用要么交给对象存储（Mode A，S3 天然自带 11 个 9 的跨 AZ 持久性），要么在 Mode B 下接受本地盘单副本的极短异步窗口（毫秒到秒级刷 S3）。这彻底省去了 Broker 之间复杂的副本拉取状态机与跨 AZ 流量账单。
- **不把计算引擎硬塞进存储核心路径**：虽然我们在 `docs/04_embedded_datafusion_etl_design.md` 中规划了未来可选的轻量级 DataFusion 嵌入式流式 ETL，但主线核心引擎始终保持纯粹的“Kafka 协议接入 + 分层存储 + 后台 Parquet 湖仓转换”，确保核心 Broker 进程常驻内存仅 18–250 MiB，极易运维和推理。

---

## 四、整体 Crate 模块划分

为了保证每一层职责边界清晰、能够独立做确定性仿真测试和变异测试，Borges 的 Rust Workspace 严格拆分为 5 个核心 crate：

- **`crates/borges-proto`**：纯 Kafka 线协议编解码与记录批（RecordBatch）引擎。负责帧切分、CRC32C 校验、偏移量原地修补（`patch_offsets`）、五种压缩编解码器（None / Gzip / Snappy / LZ4 / Zstd）以及解压炸弹（64 MiB 上限）防护。
- **`crates/borges-wal`**：本地预写日志引擎。支持 `pwritev`、`DirectSync`（`O_DIRECT` + `fdatasync`）以及预分配固定大小环形池（Ring Pool），避免文件系统元数据扩文件锁竞争，并带有逐字节截断与撕裂写（Torn Write）自恢复机制。
- **`crates/borges-storage`**：核心存储与控制面引擎。包含分区 Actor（`PartitionActor`）、热尾缓存（`TailCache`）、温段缓存（`WarmSegmentCache`）、Singleflight 去重器、Streamset 打包上传器（`StreamsetFlusher`）、两阶段 GC 与 Fail-Closed 孤儿清扫器、以及基于 OpenRaft + `redb` 的持久化元数据集群（`PersistentRaftMetaStore`）。
- **`crates/borges-lakehouse`**：后台湖仓转换引擎。负责将冷数据 Streamset 异步转换为带精确时间戳保真的 Apache Parquet 文件并更新表索引，使消费端在 Streamset 被 GC 回收后仍能无缝穿透读取 Parquet。
- **`crates/borges-broker`**：网络接入与协议分发层。包含 TCP/TLS 监听器、SASL/PLAIN 认证与 Topic 级 ACL、单连接 Pipelined Produce FIFO 调度器、Rendezvous Consumer Group 协调器、Prometheus `/metrics` 与 `/readyz` 探针。压测与差分验证工具则独立剥离在 **`crates/borges-bench`** 中，不污染主 Broker 二进制。

下一篇，我们将沿着一条 `Produce` 请求的完整生命周期，深入剖析 Borges 的写入路径是如何兼顾 **单连接严格 FIFO 语义** 与 **数万 batches/s 级落盘吞吐** 的。


---


## 第二篇：写入路径深度解剖：从 TCP 帧到 DirectSync WAL、Pipelined FIFO 与 Mode A/B 权衡

对于消息队列来说，写入路径（`Produce`）是决定吞吐上限、尾延迟（P99 / P99.9）以及数据不丢不乱序的命脉。但在实际工程里，写入路径存在一个极其经典的矛盾：**正确性要求严格顺序，性能要求极致批量并发。**

这一篇我们完整拆解一条 Kafka `Produce` 请求进入 Borges 之后的每一微秒，重点讲清楚我们在这条路径上做过的四个关键设计权衡——包括一次由真实压测揪出的 2.68 倍吞吐回归与两阶段 Pipelined FIFO 修复。

---

## 一、单连接并发的陷阱与两阶段 Pipelined Produce FIFO

在 Kafka 协议里，高性能客户端（如 `franz-go`、`librdkafka`、`kafka-clients`）都会开启 `max.in.flight.requests.per.connection = 5` 甚至更高，也就是说客户端会在同一条 TCP 连接上连续把 5 个 `Produce` 请求打进管道（Pipelining），不等第一个回包就发第二个。

这里隐藏着一个极其容易踩的坑：

- **如果服务端把每条连接读到的请求直接无脑 `tokio::spawn` 并发执行**：后发的 `seq=1` 可能比先发的 `seq=0` 先到达分区锁或 WAL，导致幂等生产者直接报错 `OUT_OF_ORDER_SEQUENCE_NUMBER (45)`，或者非幂等消息在分区里发生乱序！
- **如果服务端为了保序，简单地把每条连接改成“严格一问一答、等上一个请求完全落盘再处理下一个”**：正确性确实 100% 没问题了，但吞吐会惨遭腰斩！我们自己在做 P0-1 硬化时亲眼测到了这个代价：把单连接改成全串行后，16 连接 × `in_flight=5` 的 `16p-4k` DirectSync 写入吞吐从高并发直接跌到了 **9,702 batches/s**，`1000p-512b` 跌到了 **10,406 batches/s**。因为每条连接同一时刻只能有 1 个请求进入 DirectSync WAL 的 group commit，80 个在飞批次被硬生生压成了 16 个。

**Borges 怎么同时保住“100% 严格顺序”和“满血 Group Commit 吞吐”？**

答案是把 `Produce` 的执行拆成**两个阶段（Two-Stage Pipelined Enqueue）**：

1. **阶段一：在连接读循环里严格按 TCP 帧到达顺序同步入队（`PartitionHandle::enqueue_produce`）**。
   - 连接读循环从 TCP 缓冲区切出完整帧，做完认证、Topic 写权限 ACL 校验和 Leader 租约校验后，**按到达顺序**把每个分区的批次 `send` 进对应 `PartitionActor` 的有界 FIFO 邮箱（`mpsc::channel(1024)`），立刻拿到一个 `oneshot::Receiver`，**不等 WAL `fdatasync` 或 S3 PUT 完成**，直接继续读下一帧！
   - 因为入队动作本身是在单连接的读循环里按顺序完成的，所以同一个分区收到的 `seq=0, 1, 2, 3, 4` 在 `mpsc` 通道里的物理顺序 **100% 绝对有序**，绝无超车可能。
2. **阶段二：落盘异步并发合并，响应按 `FuturesOrdered` 严格 FIFO 回写**。
   - 所有已经入队的 `oneshot::Receiver` 被推进该连接的 `FuturesOrdered`（最多 `MAX_IN_FLIGHT = 16`）等待落盘完成。
   - 底层各个 `PartitionActor` 独立并行地从自己的邮箱里 `try_recv()` 批量捞出连续的多个 `Produce` 请求（`MAX_PART_COALESCE = 32`），一口气送进 WAL group commit 或 S3 Streamset！
   - 落盘完成后，`FuturesOrdered` 严格按照请求到达的 FIFO 顺序把响应取出，并通过 `now_or_never()` 把已经就绪的相邻响应合并进同一个 `coalesced` 缓冲区，**一次 `write_all` 系统调用批量发回客户端**。对于 `Produce(acks=0)`，则遵循 Kafka 线协议静默返回空字节，绝不在 TCP 流上输出任何响应帧。

**跨 API 的因果一致性怎么保？**
如果客户端在一条连接上混发了不同种类的请求，比如 `CreateTopics -> Produce` 或者 `Produce -> Fetch / OffsetCommit / DeleteTopics`：
- 当连接收到 `Produce`，而前面还有未完成的非 `Produce` 有状态请求（如 `CreateTopics`）时，先等那个有状态请求结束再入队 `Produce`。
- 当连接上还有在飞的 `Produce`（通过精确的 `in_flight_produces` 计数器追踪），而下一帧来了任意非 `Produce` 请求时，先 drain 完所有在飞 `Produce` 响应再执行该请求。
- 对于正常的纯 Producer 连接和纯 Consumer 连接，这个屏障触发次数为 **0（零开销）**；对于混发连接，则 100% 保证 Create-Then-Produce、Read-Your-Own-Writes 和 Produce-Then-Delete 绝不竞态！

**实测效果**：这一项改造落地后，在保持全部 77 项单测与 3 节点 154 项 `franz-go` 一致性测试全绿的前提下：
- `16p-4k` 闭环吞吐从 9,702 飙升至 **25,994 batches/s（103.3 MiB/s，提升 2.68 倍）**，P50 延迟从 9.19ms 降至 **3.03ms（降低 67%）**；
- `1000p-512b` 闭环吞吐从 10,406 飙升至 **44,989 batches/s（提升 4.32 倍）**，P50 从 8.68ms 降至 **1.67ms（降低 81%）**！

---

## 二、`PartitionActor`：无锁单分区状态机与幂等去重

传统多线程 Broker 往往给每个分区加一把 `RwLock` 或 `Mutex`，高并发下锁争用和缓存行抖动严重。Borges 采用的是 **Per-Partition Actor 模型**：每个活跃分区对应一个独立的轻量级 Tokio 任务 `PartitionActor`，独占该分区的 `next_offset`、`producer_states`（幂等状态表）和热尾缓存 `TailCache`。

当 `PartitionActor` 醒来收到一个 `Produce` 请求时，会立刻执行以下流水线：

1. **微批量合并（Coalescing）**：先用 `try_recv()` 非阻塞拉取邮箱里排队的所有后续 `Produce`（上限 32 个），遇到非 `Produce` 命令（如 `PlanFetch`）则暂存到 `deferred_cmds` 队列保证相对顺序不乱。在 Mode A 同步 S3 模式下，如果只收到 1 个请求，还会做一个极短的 1ms 微窗口等待，让同分区的并发写入搭上同一班 S3 PUT，避免两笔请求错峰导致双倍 S3 RTT 与双倍 API 费用。
2. **协议校验与幂等序列号检查**：逐个检查记录批的压缩编解码器（拒绝未知编解码器返回错误码 76）、CRC32C 完整性以及解压后体积（超过 64 MiB 返回 `MESSAGE_TOO_LARGE (10)` 防止客户端无限重试风暴）。如果 `producer_id >= 0`，就在本批的临时状态 `pending_pstates` 与持久化状态 `producer_states` 上校验 `producer_epoch` 和 `base_sequence`：
   - 重复的已提交序列号直接幂等返回原 `base_offset`（零重复落盘）；
   - 跳号或乱序返回 `OUT_OF_ORDER_SEQUENCE_NUMBER (45)`；
   - 旧 Epoch 返回 `INVALID_PRODUCER_EPOCH (47)`。
3. **原地 Offset 修补（Zero-Deserialization Patching）**：Borges 不会把 Kafka RecordBatch 拆成一条条 Rust `Vec<Record>` 再重新序列化——那会把 CPU 全耗在内存拷贝上。我们只解析 61 字节的 RecordBatch 头，验证完整性后直接原地覆写 `base_offset` 并重算硬件加速的 CRC32C 校验和，整块 `Bytes` 零拷贝透传到存储层！

---

## 三、本地 WAL 引擎：为什么用分片 DirectSync + 预分配环形池？

在 Mode B（低延迟本地持久化 + 异步 S3 分级）下，很多人一开始会直接写普通的 `append-only` 文件，每批调用一次 `fsync`。但这在 Linux 上会遇到三个致命性能墙：

- **文件大小增长带来的文件系统元数据锁**：在 `ext4` / `xfs` 上，每次向文件末尾追加新块都需要更新 inode 的 `i_size` 与 extent 树，`fdatasync` 退化成完整的元数据 `fsync`，延迟飙升且多核扩展性极差。
- **单全局 WAL 锁争用**：如果所有分区抢同一个 WAL 文件句柄，4 个 CPU 核有 3 个在等锁。
- **Page Cache 抖动**：走普通缓冲 IO 写入大量流数据，一旦触发内核 `dirty_background_ratio` 集中回写，P99.9 延迟会出现数百毫秒甚至秒级的毛刺。

Borges 的 `crates/borges-wal` 用三招根治了这些问题：

1. **预分配固定大小环形池（Ring Pool）**：启动时一次性预分配固定大小的 WAL 文件（例如默认 640 MiB）并填零占位。正常运行期间文件尺寸永不增长，写入只是在固定偏移量上做 4 KiB 对齐的覆盖写，彻底消除了文件系统元数据更新开销！
2. **多 Shard 分片与 Group Commit**：通过 `--wal-shards 4`（与 Broker CPU 核数对齐），按 `(topic, partition)` 哈希路由到独立 WAL Shard，每个 Shard 内部有专门的组提交线程，把同一毫秒内到达的多个分区的帧拼成一次向量写（`pwritev`）+ 一次 `O_DIRECT` / `fdatasync`，把单次磁盘刷盘成本摊薄到几十个批次上。
3. **崩溃恢复与撕裂写（Torn Write）免疫**：每一帧 WAL 都带魔数、单调递增的 Generation（世代号）、4 KiB 扇区对齐填充与 CRC32C。进程异常 `SIGKILL` 重启恢复时，扫描器逐帧校验 CRC 与 Generation；一旦遇到半截写入的撕裂帧或旧世代残留数据，立刻干净截断，绝不把脏数据放进内存。我们还专门在单测里做了全量逐字节前缀截断和单字节位翻转测试，并用 `cargo-mutants` 杀光了 4 KiB 填充与世代回绕边界上的变异体。

---

## 四、S3 Streamset 上传的三大隐蔽坑与优雅解法

无论是 Mode A（同步等 S3）还是 Mode B（后台异步刷 S3），把多个分区的数据打包成一个大对象（Streamset，`.bst` 文件）写进 S3 时，有三个非常隐蔽的工程坑：

1. **坑一：并发 S3 PUT 导致的元数据乱序提交**。
   为了打满云上对象存储带宽，`StreamsetFlusher` 允许多个 S3 PUT 请求并发在飞。但如果批次 #2 比批次 #1 先传完 S3 并先调了 Raft `commit_streamset`，元数据里就会出现一段空洞或旧偏移被新偏移覆盖！
   **解法**：我们在 `StreamsetFlusher` 中引入了**链式 `oneshot` 顺序提交屏障（Chained Commit Barrier）**——多个 S3 PUT 的网络传输完全并发执行（零吞吐损失），但每个上传任务在调用 `commit_streamset` 前必须等待前一个提交任务的 `oneshot` 放行。既吃满了 S3 并发带宽，又 100% 保证了元数据索引严格按提交顺序推进。
2. **坑二：跨 Epoch 或偏移空洞误合并**。
   如果某分区刚发生 Leader 切换（Lease Epoch 变化）或中间存在偏移空洞，绝不能把不同 Epoch 的批次塞进同一个段索引。`StreamsetFlusher` 会在打包前检测 Epoch 变化与连续性，遇到变化自动切分新段。
3. **坑三：上传时的冗余大内存拷贝**。
   过去打包 Streamset 会把几十个 `Bytes` 拼接成一个新的几兆字节 `Vec<u8>` 再交给 HTTP 客户端。现在我们直接利用 `object_store::PutPayload::from_iter`，把已经存在的 `Bytes` 切片列表零拷贝组装成多段分散载荷发往 S3，大幅降低了高峰期的内存分配与 GC 压力。

在 Mode A 下，如果客户端的延迟预算能接受 S3 单次 PUT 的 RTT（本地 SeaweedFS 约数毫秒，公有云 S3 约 30–60ms），你可以直接关闭本地盘持久依赖，换取 **RPO = 0 且完全无状态** 的极致弹性；而如果业务需要个位数毫秒 P50 延迟，默认 Mode B 就能直接给出 **1.6–3.0ms P50、数万 batches/s** 的表现，同时后台静默完成 S3 分级与湖仓归档。


---


## 第三篇：消费路径与三层读加速：长轮询、冷热无缝切换、Singleflight 与 Rendezvous 协调器

如果说写入路径的核心挑战是“如何又快又稳地把数据落下去”，那么消费路径（`Fetch` + Consumer Group）的核心挑战就是：**如何让成百上千个消费者，既能以亚毫秒级延迟追尾读取刚刚写入的热数据，又能在回溯数小时甚至数天前的历史冷数据时，不把 Broker 内存撑爆、不把 S3 打挂、且完全感知不到底层数据已经从内存流转到了 S3 Streamset 甚至 Parquet 湖仓文件？**

这一篇我们完整剖析 Borges 的消费路径、三层读架构与无状态 Consumer Group 协调机制。

---

## 一、三层读架构：一次 `Fetch` 如何无缝穿透热、温、冷三层？

在 Borges 里，一条消息从写入到最终过期淘汰，会顺次经过四个物理存储位置，但对 Kafka 消费者而言，看到的永远是一条连续、不可变的偏移量流：

1. **热层（L1：Per-Partition `TailCache` 内存尾缓存）**
   - 刚刚写入的批次在落盘后立刻放进对应分区的内存环形队列 `TailCache`（受单分区与全局内存上限保护）。
   - 绝大多数实时消费（Chase-the-Tail）都在 L1 直接命中：`PartitionActor` 收到 `PlanFetch` 命令后，发现请求的 `fetch_offset` 在 `TailCache` 范围内，直接零拷贝返回 `Bytes` 切片。
   - 在实机压测中（1,000 分区、512B 批次），热层 Fetch 吞吐可达 **4,356.4 MiB/s（783 万 batches/s）**，P50 延迟仅 **1.20ms**，P99 仅 **2.38ms**。

2. **温层（L2：全局受限 `WarmSegmentCache` 读穿缓存）**
   - 当消费者回溯历史数据，请求的 `fetch_offset` 已经滑出内存 `TailCache`，就会触发冷读路径。
   - 此时 Broker 不会每次都去重新请求 S3：我们先查进程级的 `WarmSegmentCache`（全局严格封顶 **256 MiB**，LRU 淘汰）。即使一台 Broker 上同时挂了 10,000 个分区并发冷读，全局 256 MiB 的硬天花板也确保 Broker 永远不会 OOM。
   - 在实机 S3 三层压测中，温层命中吞吐稳定在 **872 MiB/s** 左右。

3. **冷层（L3a：S3 Streamset 字节范围拉取）**
   - 如果温层未命中，Broker 根据 Raft 元数据里的段索引（记录了每个 `(topic, partition)` 在某个 `.bst` 对象中的精确 `[byte_offset, byte_len]`），直接向 S3 发起 HTTP **Byte-Range GET**，只拉取所需分区的数据段，而不是把整个包含几十个分区的 Streamset 全部下载下来。
   - 在实机压测中，一台刚启动、本地 WAL 完全为空的无状态 Broker #2 从 SeaweedFS S3 冷拉 528 MiB（126,689 个 batch），吞吐达到了 **954.8 MiB/s（240,258 batches/s）**，P50 仅 **12.3ms**。

4. **归档湖仓层（L3b：Iceberg/Parquet 自动兜底回溯）**
   - 当后台 `LakehouseCompactor` 把较老的 S3 Streamset 压缩成列式 Parquet 文件，且两阶段 GC 已经安全删掉了原始 `.bst` 对象后，如果此时有一个消费者把 Offset 重置到很早之前，会发生什么？
   - 在传统系统里，数据已经从消息队列过期，消费者只能报错或改写 Spark 任务去读数仓。而在 Borges 里，冷读器（`ColdReader`）发现 Streamset 索引已回收但 Parquet 索引覆盖了该偏移范围时，会自动读取 Parquet 行组、按原始时间戳和偏移量实时重编码成标准 Kafka RecordBatch 返回！我们在测试套件中专门有 `unified_fetch_falls_back_to_parquet_after_streamset_gc` 和四读路径自差分测试，确保从热层、温层、冷 Streamset、冷 Parquet 读出来的数据逐字节完全一致。

---

## 二、冷读解耦与两个关键防雪崩设计

在实现冷热无缝切换的过程中，我们专门踩并填平了两个在生产环境中极易引发雪崩的深坑：

### 1. 绝不在 `PartitionActor` 内部阻塞等 S3 网络 IO
早期版本如果直接在 `PartitionActor` 的消息循环里 `await` S3 的 GET 请求，一旦某个冷消费者触发了 50ms 的公有云 S3 读取，**整个分区的实时写入（`Produce`）和热读都会被一起卡死 50ms！**

我们的解法是 **Plan-and-Execute 彻底解耦**：
- `PartitionActor` 收到 `PlanFetch` 后，**只做微秒级内存判断**，立刻返回一个 `FetchPlan` 枚举：`Hot(result)` 或 `Cold { high_watermark, tail_start, tail_batches }`，然后马上继续服务下一条实时 `Produce`！
- 真正的 S3 Range GET、Parquet 解码与缓存填充，全部在 `PartitionActor` 之外的调用方异步任务里执行（`fetch_cold_and_merge`），并把冷段数据和热尾缓存平滑拼接。**无论冷读多慢，热写入延迟纹丝不动。**

### 2. Singleflight 请求合并 + 16 MiB 单次冷拉封顶
想象一个经典故障场景：某台 Broker 宕机重启或者新建了一个 Consumer Group，10 个消费者线程同时从同一个冷 S3 段开始拉取数据。如果没有保护，10 个请求会同时把同一个 32 MiB 的 S3 段拉 10 遍，不仅把带宽和内存瞬间打满，还会付 10 倍的 S3 GET 费用。

Borges 引入了两重保护：
- **Per-Segment Singleflight 去重器**：以 `(s3_key, byte_range)` 为键，同一时刻对同一冷段的并发拉取只会发出 **1 次真实 S3 GET**，其余 9 个协程挂在 `broadcast` / `Notify` 上共享这 1 次拉取的结果，零重复流量、零雷鸣羊群（Thundering Herd）。
- **单次冷拉内存上限与 `max_bytes` 严格约束**：Broker 端强制将单次 `Fetch` 响应封顶在 `64 MiB`，单次冷段拉取也受严格上限保护；同时精确区分单分区和多分区 `Fetch` 的 `log_start_offset` 与 `last_stable_offset`，当客户端请求的偏移量小于 `log_start_offset` 或大于 `high_watermark` 时，严格返回 Kafka 标准错误码 `1 (OFFSET_OUT_OF_RANGE)`，让 `franz-go` / `librdkafka` 按配置的 `auto.offset.reset` 策略优雅恢复。

---

## 三、零轮询长轮询（Race-Free Long Polling）

当消费者已经追平最新进度（`fetch_offset == high_watermark`）时，Kafka 客户端会带着 `max_wait_ms`（比如 500ms）和 `min_bytes > 0` 发来长轮询请求。

如果用简单的 `sleep(10ms)` 轮询检查 `high_watermark`，空转浪费 CPU 不说，还会白白引入平均 5ms 的消费端到端延迟；如果用 `tokio::sync::Notify` 没写好顺序，又会出现经典的“检查完为空 -> 刚好新消息写入触发 `notify_waiters()` -> 协程才开始 `notified().await`”的**唤醒丢失（Lost Wakeup）竞态**，导致消费者硬生生干等完 500ms 才醒来。

Borges 使用了 **`tokio::sync::watch::Receiver<i64>`**（订阅分区的 `high_watermark`）实现绝对无竞态长轮询：
- 先调用 `handle.subscribe_hwm()` 拿到当前水位观察者，再在 `while *hwm_rx.borrow_and_update() <= part.fetch_offset` 循环里等待 `tokio::time::timeout_at(deadline, hwm_rx.changed())`。
- 只要在 `subscribe` 和 `changed().await` 之间有任何新批次提交把 `high_watermark` 推进了，`watch` 通道就会标记为已变更，下一次 `changed().await` 会**立刻返回**，绝不可能丢失唤醒！实时消费端到端唤醒延迟控制在微秒级。

---

## 四、无状态 Consumer Group 协调器：Rendezvous 哈希与世代 Fencing

在 Kafka 里，Consumer Group（`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`LeaveGroup`、`OffsetCommit`、`OffsetFetch`）需要选出一台 Broker 当某个 `group_id` 的 Coordinator。

传统 Kafka 把 `__consumer_offsets` 拆成 50 个内部 Topic 分区，靠这 50 个分区的 Leader 来当协调器。但在 Borges 的存算分离架构下，我们根本不需要额外维护 50 个内部数据分区：

1. **Rendezvous（最高随机权重，HRW）哈希确定性路由**：
   - 给定 `group_id` 和当前控制面 Raft 里的存活 Broker 列表 `alive_brokers`，任何一台 Broker 都能在本地用纯数学函数 `select_group_coordinator(group_id, &alive)` 算出同一个 Coordinator Broker ID。
   - **为什么不用普通 `hash(group_id) % N`？** 因为节点扩缩容（例如 3 台扩到 4 台）时，取模哈希会导致 75% 的 Consumer Group 全部换 Coordinator 引发大面积 Rebalance；而 Rendezvous 哈希满足最小扰动特性，扩缩容时**只有约 `1/N`（25%）的 Group 需要迁移**，其余 75% 纹丝不动！
2. **严格的 `NOT_COORDINATOR (16)` 与世代 Fencing**：
   - 如果客户端发往了非当前 Coordinator 的节点，或者本节点失去了控制面租约，Broker 立刻返回 `16 (NOT_COORDINATOR)` 引导客户端重新 `FindCoordinator`。
   - 所有的已提交 Offset 都持久化在 3 节点 Raft 元数据中（支持 `OffsetFetch(topics=null)` 拉取整个 Group 的全量已提交 Offset），即使 Coordinator 宕机重启，新 Coordinator 接管后 Offset 零丢失。
   - 在 `SyncGroup` 和 `OffsetCommit` 路径上，我们对 `generation_id` 与 `member_id` 做严格校验：旧世代（僵尸消费者）或未加入组的成员尝试提交 Offset 或同步分区分配时，立刻返回 `22 (ILLEGAL_GENERATION)` 或 `25 (UNKNOWN_MEMBER_ID)`，彻底杜绝僵尸消费者覆盖最新消费位点。

我们在 `crates/borges-broker/src/coordinator.rs` 上专门跑了 72 个 `cargo-mutants` 变异测试，并把全部 15 个安全关键存活变异体一一补齐了回归单测，确保协调器在成员超时驱逐、离开、重入和世代 Fencing 上严丝合缝。


---


## 第四篇：极速扩缩容的秘密：3 节点持久化 OpenRaft 元数据集群与无状态秒级接管

在第一篇里我们提到，Borges 最核心的架构野心之一就是让消息集群像无状态 Web 服务一样做到**秒级扩缩容**，同时在任意数据节点或控制面节点遭遇 `SIGKILL` 断电时，绝对不产生脑裂（Split-Brain）或脏写。

这一篇我们掀开 Borges 控制面的引擎盖，讲清楚三个关键问题：
- 为什么我们选择了成熟的 **OpenRaft + `redb`**，而不是自己手写 Raft？
- 控制面和数据面之间是如何通过 **Lease（租约）+ Epoch Fencing** 彻底杜绝僵尸 Broker 写脏 S3 的？
- 当集群从 3 节点弹性扩容到 4 节点再缩回 3 节点时，底层到底发生了什么，为什么完全不需要数据迁移？

---

## 一、为什么用 OpenRaft + `redb`，绝不手写 Raft？

分布式共识协议（Raft / Paxos）看起来论文只有十几页，但在真实生产里，日志截断、任期回退、成员变更（Joint Consensus）、快照安装与网络分区下的边界条件极其凶险。自己从零手写 Raft 几乎必然会埋下极难复现的隐蔽 Bug。

因此，Borges 的控制面直接采用 Rust 生态经过广泛生产验证的 **`openraft`** 作为共识内核，自己只实现存储适配器（`RedbRaftStorage`）和业务状态机（`RaftMetaState`），并且**把 `openraft` 官方自带的存储一致性测试套件（`openraft_official_storage_suite`）直接接进了我们的 `cargo test --workspace`**，每次提交都会用官方最严苛的协议用例拷打我们的存储适配层。

在底层持久化引擎的选择上，我们没有用 RocksDB（C++ 编译慢、内存占用大、配置项上百个），而是选择了纯 Rust、零外部 C 依赖、单文件 COW B-Tree ACID 数据库 **`redb`**：
- **单事务原子快照（Atomic Snapshot）**：在早期的原型里，如果快照元数据和快照体分两次写盘，刚好在中间断电就会导致重启后状态机损坏。现在我们把 `KEY_SNAP_META` 和 `KEY_SNAP_DATA` 放进同一个 `redb` 写事务中原子提交，并加上单调递增的 `last_log_id` 守卫，彻底消除半截快照问题。
- **增量状态机复制 + 全量 S3 灾备恢复**：控制面变更（如 `CommitStreamset`、`CreateTopic`、`CommitOffset`）作为极轻量的 Raft Log 同步到 3 个控制面节点，同时支持把控制面快照备份到 S3（带 Schema 版本号强校验，防止误加载不兼容版本）。
- **在线平滑替换损坏的控制面节点**：哪怕 3 个控制面节点里有一台机器彻底报废丢盘，Borges 支持在线触发控制器替换（`three_node_raft_online_controller_replacement_with_snapshot_catchup`），新节点加入后自动通过快照追平并恢复 3 节点多数派健康度。

---

## 二、为什么只用 3 个控制面节点，而且它们不参与数据面流量？

很多刚接触存算分离架构的同学会疑惑：“如果我有 50 台数据 Broker，只靠 3 台控制面节点，它们不会成为性能瓶颈吗？”

算一笔简单的账就明白了：
- 数据面的一条 4 KiB 消息并不是发一条就写一次 Raft！
- 在 Mode B（或 Mode A 组提交）下，数据节点会把成百上千条消息打包成一个几兆到几十兆字节的 **Streamset 对象** 上传到 S3，整个过程数据字节直接走“客户端 -> 数据节点 -> S3”，**1 字节都不经过控制面**。
- 直到整个 Streamset 上传成功，数据节点才向 3 节点控制面发送一条**只有几百字节的 `CommitStreamset` 元数据请求**（记录 S3 文件名、各分区起止 Offset、字节区间、最大时间戳和 Producer 幂等状态）。
- 也就是说，数据面 1 GB/s 的吞吐，折算到控制面可能仅仅是每秒几十到几百次轻量级元数据写入——3 台普通 2 核小机器轻轻松松扛下十倍以上的规模！
- 而且，为了把高频读元数据（比如每次 `Fetch` / `Metadata` 请求查分区归属）彻底从 Raft 路径上剥离，每个数据节点都在本地维护了一份实时同步的只读元数据镜像，只有在关键写操作或强制线性读（带 5 秒超时的 `ensure_linearizable`）时才需要走控制面共识。

---

## 三、Lease Fencing：如何彻底杜绝“僵尸 Broker”写脏数据？

在分布式系统里，最可怕的故障不是机器宕机，而是**“假死”**：假设 Broker #1 负责分区 P0（租约世代 `epoch = 1`），突然 Broker #1 遭遇了 15 秒的 GC 停顿或网络分区（但进程还没死）。

1. 10 秒后，控制面的 `HeartbeatTracker` 发现 Broker #1 租约过期，立刻把 Broker #1 踢出存活列表，并把分区 P0 重新分配给 Broker #2，同时把控制面世代推进到 `epoch = 2`（注意：我们对新注册的 Broker 专门加了宽限期，避免刚上线还没来得及发第一次心跳就被误杀；且心跳超时驱逐任务严格绑定当前 Raft Term，只有真 Leader 才会发起 `client_write` 驱逐，避免旧 Leader 干扰）。
2. 此时 Broker #2 接管了 P0，开始写入 Offset 100..200 并提交到 S3。
3. 就在这时，失联 15 秒的“僵尸”Broker #1 突然苏醒了！它手里还攥着自己旧内存里的 Offset 100..150，试图继续把它上传的 Streamset 提交给控制面！

**Borges 如何让僵尸 Broker #1 的脏写 100% 必败？**
靠的是**三道连环 Fencing（栅栏）防线**：

- **第一道防线（本地租约预检）**：每个数据节点基于发出心跳的本地单调时间点 `t_send`（而不是收到回包的时间，防止网络慢包虚增租约寿命！）计算本地租约是否依然有效。一旦本地租约过期，Broker #1 自己就会主动拒绝新的 `Produce`/`Fetch`，直接给客户端返回 `6 (NOT_LEADER_OR_FOLLOWER)`。
- **第二道防线（控制面 `lease_epoch` 强校验）**：就算 Broker #1 时钟漂移或卡在网络发包瞬间，它的 `CommitStreamset` 请求里必须携带自己领到的 `(broker_id, lease_epoch = 1)`。3 节点 Raft 状态机在 `apply` 时会做原子比对：当前 P0 的合法 Leader 已经是 `(Broker #2, epoch = 2)`，直接拒绝并报错 `StaleLeaseEpoch`！僵尸 Broker 传上 S3 的那份孤儿 `.bst` 文件永远不会被写进元数据索引，消费者一字节都读不到，稍后会被 Fail-Closed 孤儿清扫器安全删除。
- **第三道防线（Broker 重生防撞）**：如果同一台 `broker_id` 进程崩溃重启并带着新 `incarnation_id` 回来，控制面会递增世代号，老进程残留的任何在飞 RPC 都会因为世代不匹配被当场拦截。

---

## 四、3 -> 4 -> 3 无状态极速扩缩容全流程实测

现在我们可以把整个扩缩容过程连起来看——当业务高峰来临，运维（或自动扩缩容控制器）拉起一台全新的无状态数据节点 Broker #4（`--no-raft-voter`，本地空盘，只指向同一套 S3 Bucket 和 3 节点控制面）：

1. **毫秒级注册**：Broker #4 启动后向控制面注册心跳，进入存活列表。
2. **确定性重路由**：控制面使用 Rendezvous 哈希对全集群分区重新计算归属，大约 `1/4` 的分区租约平滑转移给 Broker #4（其余 `3/4` 分区不受任何影响），相关分区世代号 `epoch` 递增。
3. **零数据搬迁秒级接管**：
   - 客户端在收到旧 Leader 的 `NOT_LEADER_OR_FOLLOWER` 后，刷新一次 `Metadata`，立刻把这 `1/4` 分区的读写切到 Broker #4。
   - 写入直接在 Broker #4 上顺着 Raft 元数据里的最新 `next_offset` 往下写，无需拷贝任何历史数据！
   - 消费如果读新数据直接命中 Broker #4 的热缓存，如果读历史数据则无缝穿透到 S3 Streamset / Parquet（并受 Singleflight 与 256 MiB 温缓存保护）。
4. **优雅缩容（Draining）**：当高峰过去，给 Broker #4 发送 `SIGTERM`：Broker #4 立刻把 `/readyz` 探针置为 503（通知负载均衡摘流），刷完本地未提交批次后主动注销租约，3 个原有节点在几百毫秒内无损接回全部分区。

这套流程不只是画在 PPT 上的设计——我们把它写进了自动化实机测试 `benchmarks/run_stateless_autoscale_e2e.sh`（每天在 Nightly CI 实机跑 3->4->3 扩容缩容并用 `OrderedHistoryOracle` 验证零丢失、零重复、且确有流量真实由 Broker #4 接管），并且专门写了 `bench-autoscale-handover` 压测工具，在模拟 **50ms 高 RTT + 10ms 抖动的真实公有云 S3** 环境下反复验证冷接管延迟，确保云上弹性扩缩容真正可用、可量化。


---


## 第五篇：流批一体底座：后台 Parquet 压缩、两阶段 GC 与 Fail-Closed 防丢设计

在传统的数据架构里，消息队列（Kafka）和湖仓（S3 + Parquet / Iceberg）是两套彼此割裂的系统：上游先往 Kafka 写一份，中间再养一套 Flink 或 Kafka Connect 集群把 Kafka 里的数据读出来、反序列化、攒批、写 Parquet 到 S3。这不仅让存储和网络成本翻倍，更带来了两条独立数据管道的运维噩梦。

Borges 的做法是**原生零 ETL（Zero-ETL）流批一体**：底层 S3 已经是消息队列的真实持久化存储，那么在后台静默把老化的 Streamset（`.bst`）压缩转换成 Apache Parquet，并让 Kafka 消费者在原始 Streamset 回收后无缝穿透读取 Parquet，一切都水到渠成。

但这里面有三个非常尖锐的工程权衡：
- 为什么不直接在写入路径同步写 Parquet，而要先写 Streamset 再异步压缩？
- 删除旧 Streamset 的 GC 过程怎样保证**绝不会把正在冷读的消费者脚下的地板抽掉**？
- 孤儿对象清扫器遇到 S3 或元数据短暂故障时，怎样保证**绝对不误删有效数据**？

---

## 一、为什么先写 Streamset 再异步转 Parquet，而不是直接写 Parquet？

有人会问：“既然最终都要存 Parquet，为什么不在 `Produce` 刷 S3 的时候直接生成 Parquet 文件，省掉一次读写转换？”

这是一个典型的吞吐、延迟与列式存储物理特性的冲突：

- **写入延迟与小文件爆炸**：消息队列的写入追求几十毫秒到几秒的可见性，每批数据通常只有几百 KiB 到几 MiB，而且混杂了几十个不同 Topic 的分区。如果直接按 Topic 写 Parquet，要么攒十几分钟导致端到端延迟不可接受，要么每几秒写出成千上万个几百 KiB 的小 Parquet 文件，把下游 DuckDB / DataFusion / Spark 的查询性能彻底拖垮（S3 LIST 与 Footer 读取开销爆炸）。
- **CPU 与 Schema 耦合**：Parquet 编码需要做列式转置、字典编码、RLE/Zstd 压缩，CPU 消耗远高于直接透传 Kafka 原始 RecordBatch 字节。把列式转换留在热写路径里，会让核心 Broker 的 P99 写延迟和 CPU 占用大幅恶化。

**Borges 的两阶段存储流转**：
1. **第一阶段（热写聚合 Streamset `.bst`）**：`StreamsetFlusher` 把同一时间窗口内多个 Topic/Partition 的原始 Kafka RecordBatch 零拷贝拼成一个大号 Streamset 对象（`.bst`）上传 S3，在 Raft 元数据里记录每个分区的精确 `[byte_offset, byte_len]` 与 `max_timestamp_ms`。单次 S3 PUT 摊薄了所有分区的 API 成本，写入延迟最低，且消费者按 Byte-Range GET 立即可读。
2. **第二阶段（后台异步 `LakehouseCompactor` 转 Parquet）**：后台压缩任务（既支持 Broker 内嵌循环，也支持通过独立 Compactor Worker 选项隔离 CPU/内存资源）定期扫描达到压缩阈值的冷 Streamset，按 `(topic, partition)` 聚合解码成大号列式 Apache Parquet 文件，**完整保留每条消息的精确 `offset`、`timestamp`、`key`、`value` 与 `headers`**，并通过 Raft 元数据原子提交 Parquet 覆盖索引。

这样一来，分析引擎（DuckDB、DataFusion、Trino、Spark）可以直接零拷贝扫描 S3 上的大号 Parquet 文件；而实时写入路径永远保持极致轻量与低延迟。

---

## 二、两阶段垃圾回收（Two-Phase GC）：防止抽掉冷读消费者的地板

当一份 Streamset 的所有分区数据都已经安全写入 Parquet（或者已经超过 Topic 配置的 `retention.ms` 保留期），我们需要把老的 `.bst` 文件从 S3 删掉以节省存储费。

这里有一个极其隐蔽的分布式并发 Bug：
> 时刻 T0：冷消费者 A 查了元数据，得知 Offset 0..1000 在 `streamset-42.bst` 里，正准备发起 S3 Range GET。
> 时刻 T1：Compactor 把 `streamset-42.bst` 转成了 Parquet，并立刻从 S3 物理删除了 `streamset-42.bst`。
> 时刻 T2：消费者 A 的 S3 GET 撞上了 `404 NoSuchKey`！

**Borges 的两阶段 GC（Two-Phase GC）彻底消除了这个竞态**：
1. **Phase 1：逻辑摘除（Mark / Prune Metadata）**：
   - 元数据状态机先把符合条件（已由 Parquet 完整覆盖，或 `max_timestamp_ms` 超过 `retention.ms`）的 Streamset 从活跃分区索引中逻辑移除，并推进 `log_start_offset`（若是保留期淘汰），同时将该对象移入**待回收队列（Pending GC Queue）**，打上 `eligible_delete_after = now + grace_period` 的宽限期时间戳。
   - 从这一刻起，任何新的冷读请求都会自动路由去读新的 Parquet 索引（或返回 `OFFSET_OUT_OF_RANGE`），不会再有人拿到旧 `.bst` 的引用。
2. **Phase 2：宽限期后物理删除（Physical S3 Delete）**：
   - 后台 GC 循环只物理删除已经超过宽限期（确保所有在 T0 之前已经开始读该对象的在飞 HTTP 请求全部结束）的 `.bst` 文件。
   - 在元数据层面，我们还修复了“已裁剪段复活（Pruned-Segment Resurrection）”边界：一旦段被裁剪，即使旧的重复提交或滞后消息到达，状态机也绝不允许它重新复活。

---

## 三、精确 `retention.ms` 淘汰与时间戳保真

在早期的原型和很多开源竞品的简化实现中，消息过期往往只是粗糙地拿“文件上传到 S3 的墙钟时间”来算，或者在转 Parquet 时丢失了 Kafka 消息原有的事件时间戳。

Borges 在这方面做了两项关键补齐：
- **`max_timestamp_ms` 真实提取**：`StreamsetFlusher` 在打包每个分区的 RecordBatch 时，会解析批次头部记录的真实 `max_timestamp` 并随 `CommitStreamset` 一并持久化到 `SegmentEntry.max_timestamp_ms` 中。基于时间的 `retention.ms` 淘汰和 `ListOffsets(timestamp)`（按时间戳定位偏移量，支持 `-2` 最早、`-1` 最新以及任意正毫秒时间戳）都基于真实消息时间戳工作，绝不糊弄。
- **Parquet 时间戳保真**：`crates/borges-lakehouse` 在写入和回读 Parquet 时严格保留原始毫秒级时间戳，确保即使原始 Streamset 已经被 GC 删掉，消费者回溯读 Parquet 拿到的每一条记录的时间戳、Offset 和字节内容依然与当初写入时一模一样。

---

## 四、Fail-Closed 孤儿对象清扫器：宁可多留一天，绝不误删一字节

在存算分离架构下，还有一类必然存在的垃圾文件：**孤儿对象（Orphan S3 Objects）**。例如，某个 Broker 把 `streamset-99.bst` 成功 PUT 到了 S3，但在调用 Raft `CommitStreamset` 之前进程被 `SIGKILL` 杀死了，或者因为租约过期被 `StaleLeaseEpoch` 拒绝了。这份文件已经躺在 S3 上，但 Raft 元数据里永远不会有它的记录。

清扫孤儿对象的思路很直观：列出 S3 上所有前缀为 `.bst` 且创建时间超过安全年龄（避免误删正在上传中的文件）的对象，减去 Raft 元数据中活跃索引 + 待 GC 队列里的集合，剩下的就是孤儿，可以删掉。

**但这里有一个致命陷阱（Fail-Open 灾难）**：
如果清扫器在拉取 Raft 元数据活跃集合时，因为网络抖动或控制面切主拿到了一份**空列表或错误**，而代码不小心把它当成了“当前没有任何活跃文件”，那么清扫器就会在几秒钟内把整个生产集群的 S3 数据全部删光！

因此，Borges 的孤儿清扫器严格执行 **Fail-Closed（故障即安全中止）铁律**：
- 任何元数据读取失败、不完整或线性化校验超时，清扫器**立即中止本轮扫描，一条对象也不删**；
- 扫描过滤器严格限定只处理 `.bst` 后缀对象，绝不碰 Parquet 文件、控制面快照或同一 Bucket 下的其他用户文件；
- 我们在 `crates/borges-storage` 中专门固化了回归测试 `orphan_s3_sweeper_fails_closed_on_metadata_error`：强制注入元数据报错，断言 S3 上已存在的有效对象 100% 完好无损。


---


## 第六篇：兼容真实 Kafka 生态的坑与防线：协议边界、SASL/TLS、Topic 级 ACL 与解压炸弹防护

“兼容 Kafka 协议”是市面上最容易说出口、也最容易在真实业务上线第一天翻车的承诺。

很多自研流存储引擎自己写个 Demo 跑通 `Produce` 和 `Fetch` 就宣布兼容 Kafka 了，结果客户一接上真实的 `franz-go`、`librdkafka`、`kcat` 或 Java `kafka-clients`，五分钟之内就会撞上各种莫名其妙的超时、断连、死循环重试或静默错位。

这一篇记录我们在用真实客户端和 **Apache Kafka 4.0.0 KRaft 差分测试** 反复拷打 Borges 之后，踩过的所有协议边界深坑，以及我们在生产安全防线上做出的全部加固。

---

## 一、真实 Kafka 客户端最容易踩穿的 7 个协议细节

1. **`Produce(acks=0)` 绝不能回写任何字节**
   - 不少实现以为 `acks=0` 只是“不刷盘就回个 OK”。错！根据 Kafka 线协议规范，当 `acks == 0` 时客户端根本不会去读响应帧；如果服务端多写了一个响应包，客户端下一条请求的响应解析就会彻底错位，直接把整条 TCP 连接撕裂！
   - Borges 在 `finish_produce_request` 中严格对 `acks == 0` 返回空 `Bytes::new()`，写循环检测到空字节完全跳过 `write_all`，同时依然保证单连接上排在它后面的 `acks=1` 请求按序落盘并正确回包。
2. **KIP-511 `ApiVersions` 降级协商**
   - 现代客户端（如 `franz-go`、Kafka 4.x CLI）建连后第一帧往往发 `ApiVersions v4`。如果服务端只支持到 `v3` 而直接把连接断了，客户端会直接报错退出。
   - 按照 KIP-511 规范，收到高于支持版本的 `ApiVersions` 请求时，必须用 **v0 格式** 回复错误码 `35 (UNSUPPORTED_VERSION)` 并附带服务端支持的 `api_keys` 列表，客户端拿到后会在同一条连接上无缝降级到 `v3` 继续工作。
3. **`OffsetFetch(topics=null)` 的全量枚举语义**
   - 很多客户端（特别是 `franz-go` 和 Kafka CLI 查看消费组进度）会传 `topics = null` 来一次性查询某个 Consumer Group 提交过的所有 Topic 分区位点。如果只按传入数组遍历就会返回空，导致消费组进度监控全瞎。我们在全部 `MetaStore` 实现里补齐了全量 Group Offset 枚举。
4. **五种压缩编解码器与不可重试错误码映射**
   - 真实生产流量混合着 None、Gzip、Snappy、LZ4、Zstd 五种压缩格式。我们在 `crates/borges-proto` 中完整支持了全部 5 种编解码器的端到端往返与重压缩。
   - 更关键的是**错误码分类**：如果客户端发来超大消息或损坏压缩包，服务端千万不能笼统返回 `-1 (UNKNOWN_SERVER_ERROR)` 或 `7 (REQUEST_TIMED_OUT)`，否则客户端会触发无限重试风暴把集群打死！Borges 精确映射了非重试错误码：`10 (MESSAGE_TOO_LARGE)`、`76 (UNSUPPORTED_COMPRESSION_TYPE)`、`45 (OUT_OF_ORDER_SEQUENCE_NUMBER)`、`47 (INVALID_PRODUCER_EPOCH)`，以及可重试并触发元数据刷新的 `6 (NOT_LEADER_OR_FOLLOWER)` 和 `16 (NOT_COORDINATOR)`。
5. **诚实的 `DescribeConfigs` 与 `IncrementalAlterConfigs`**
   - 早期我们遇到一些运维工具会查或改 Topic 的 `retention.ms`、`cleanup.policy` 等配置。Borges 现在对支持的配置项真实持久化并生效（支持 `SET` 和 `DELETE` 操作），绝不做表面返回 OK 实际丢弃的假实现。
6. **`CreateTopics` 的 `validate_only` 与合法 Topic 名校验**
   - 严格校验 Topic 名称格式（长度 1–249，仅允许 `[a-zA-Z0-9._-]`，禁止 `.` 和 `..` 防止对象存储路径穿越），支持 `validate_only = true` 干跑检查，并且仅允许管理员权限或显式开启策略时通过 `Metadata` 自动建 Topic，防止拼错名字的客户端把集群塞满垃圾 Topic。
7. **`CreatePartitions` 与 `DeleteTopic` 的元数据清理**
   - 删除 Topic 时，控制面状态机会同步清理对应的 `consumer_offsets`（通过 `SmDelta.deleted_offsets` 持久化传播），防止重建同名 Topic 时意外继承到已删除历史 Topic 的旧消费位点！

---

## 二、安全与抗滥用防线：从 TLS/SASL 到 Topic 级 ACL 与解压炸弹拦截

把一个用 Rust 写的网络服务直接暴露到生产内网甚至公网，协议能跑通只是及格线，**抗畸形报文、防资源耗尽、防越权访问**才是生产级底线。Borges 在 `crates/borges-broker/src/security.rs` 和 `crates/borges-proto` 中构筑了五道纵深防线：

1. **TLS 传输加密 + 10 秒握手超时 + 监听器弹性容错**
   - 支持配置 `--tls-cert` / `--tls-key` 强制 TLS 加密，明文连接直接拒绝；
   - TLS 握手加上严格的 **10 秒超时**，防止 Slowloris 类慢连接攻击长期占住协程；
   - `listener.accept()` 遇到临时系统错误（如 `EMFILE` / 连接重置）时记录日志并短暂退避，绝不让整个 Broker 进程退出；
   - 同时通过 `--max-connections` 信号量严格控制最大并发连接数，连接关闭时通过 RAII 守卫确保计数与许可 100% 归还。
2. **SASL/PLAIN 认证 + 密文脱敏 + 明文告警**
   - 支持从独立的权限文件加载凭据（`--sasl-users-file`，逐行解析，安全兼容密码中包含逗号的复杂口令），解析出错时**严格脱敏，绝不在日志或报错里回显任何密码明文**；
   - 严格校验 SASL `authzid`（拒绝伪造代理身份）；
   - 如果开启了 `--sasl-users` 却没有配置 TLS，Broker 启动时会打印醒目的 `WARN` 安全告警，提醒运维避免凭据在网络明文传输。
3. **认证前 512 KiB 帧上限（Pre-Auth Frame Cap）**
   - 在客户端完成 SASL 认证之前，单帧大小被死死限制在 **512 KiB** 以内（而不是认证后的大包上限），彻底堵死未认证攻击者发一个声明 100 MiB 的假包就把 Broker 内存打爆的 DoS 向量。
4. **集群管理 ACL 与 Topic 级 Read/Write ACL（`--sasl-acls`）**
   - 管理类操作（`CreateTopics`、`DeleteTopics`、`CreatePartitions`、`IncrementalAlterConfigs`、`DeleteGroups`）受管理员 ACL 保护，非管理员返回 `31 (CLUSTER_AUTHORIZATION_FAILED)`；
   - 数据面支持细粒度 Topic 级读写权限控制：`--sasl-acls "alice:rw:orders-*,bob:r:orders-*,carol:w:logs-*"`（支持 `r` / `w` / `rw` 权限以及 `*` 前缀通配符）。越权写入 `Produce` 或越权读取 `Fetch` / `ListOffsets` 时，精准返回标准 Kafka 错误码 **`29 (TOPIC_AUTHORIZATION_FAILED)`**。
5. **64 MiB 解压炸弹拦截 + 5,000 次畸形帧 Fuzz 免疫**
   - 攻击者可以构造一个只有不到 300 KiB 的合法 Gzip 压缩包，里面塞满 66 MiB 的零字节（Zip Bomb）。如果服务端盲目 `read_to_end` 解压，几百 KiB 流量就能瞬间吃光几百 MiB 内存。
   - Borges 在 `crates/borges-proto` 的所有解压路径上实施了流式 **64 MiB 硬上限**，超出立刻中止解压并安全拒绝。我们在单元测试中固化了 `fuzz_5000_randomized_malformed_frames_and_decompression_bomb_never_panic`：每次 CI 都会跑 5,000 次随机截断、位翻转、非法头部的畸形帧 Fuzz 外加真实 66 MiB Gzip 解压炸弹验证，确保零 panic、零 OOM。


---


## 第七篇：如何确保测试不是“假绿”？Borges 的七层验证体系与元测试实战

做分布式存储最容易掉进的陷阱不是“不写测试”，而是**“写了一大堆看似全绿的测试，结果一上真实环境就爆出 P0 级数据丢失或协议错乱”**。

我们在开发 Borges 的过程中，借鉴了兄弟项目 Rudis 的教训以及 FoundationDB / TigerBeetle 的工程实践，停下来专门做了一次彻底的“测试框架体检”，最终把测试体系升级成了 **七层防御纵深 + 四套自动化元测试（Meta-Testing，“给测试本身验毒”）**。

这一篇是整个博客系列里含金量最高的一篇之一——讲清楚我们是怎么做到让测试框架**自己抓出自己的漏洞**的。

---

## 一、为什么传统测试会“假绿”？四大结构性盲区

在升级测试体系前，我们总结了分布式系统测试最常见的四个“假绿”根源：

1. **黑盒断言只看有没有报错，不看内部不变式**：接口返回 200 OK 不代表没有孤儿对象泄漏、不代表没有数据静默丢失、也不代表旧世代 Broker 真的被拦住了。
2. **多条并行路径各自测试，缺乏自差分等价校验**：Borges 有热 TailCache、温 WarmSegmentCache、冷 S3 Streamset、冷 Parquet 四条读路径，以及 Mode A 和 Mode B 两条写路径。单独测通路径 A，完全不能保证路径 B 在边界条件下没有漂移。
3. **测试脚本“没干活也返回 0”**：比如压测或混沌脚本要求注入 `SIGKILL`，结果进程启动太慢没撞上注入窗口，或者找不到外部依赖二进制静默 `exit 0`，CI 居然亮绿灯！
4. **所谓的“确定性仿真（DST）”偷偷混进了真实时钟与系统随机数**：一旦核心状态机里混进了一处 `Instant::now()`、`SystemTime::now()` 或非种子 `HashMap` 遍历，同样的 Seed 就无法 100% 复现 Bug，确定性仿真就退化成了“假确定性”。

---

## 二、Borges 的七层验证纵深

为了把 Bug 扼杀在合并代码之前，Borges 的测试不是平铺的，而是按“反馈速度 vs 真实度”严格分层的七道防线：

### 第 1 层：编译期 AST 级确定性护栏（1 秒拦截）
- 在 `crates/borges-storage/clippy.toml` 中配置了 Clippy 禁用清单，并在 `raft_meta`、`bmc`、`sync_dst` 等核心确定性模块开启 `#[deny(clippy::disallowed_types, clippy::disallowed_methods)]`：只要有人不小心在状态机里写了 `SystemTime::now()`、`Instant::now()` 或 `std::collections::HashMap`（非确定性哈希），**编译器直接拒绝通过**。
- 配套的 `scripts/lint_invariants.sh` 在 CI 最开头运行，秒级拦截反模式并执行校验器自检。

### 第 2 层：有界模型检测（BMC，5 类状态机深度穷举）
- 位于 `crates/borges-storage/src/bmc.rs`。对控制面状态机（`RaftMetaState`）的租约切换、段提交、幂等去重、不确定提交 Fencing、GC 裁剪与快照兼容性做有界状态空间探索，并内置 Golden V0 快照反序列化兼容性测试，确保老版本持久化快照升级后不会崩溃。

### 第 3 层：真确定性同步仿真（Sync DST + 20 组固定 Seed 调度）
- 位于 `crates/borges-storage/src/sync_dst.rs` 与 `dst.rs`。在单进程、完全受控的虚拟时钟（`SimClock`）和确定性随机数驱动下，模拟跨组件（Broker 租约 + Raft 元数据 + S3 故障 + 乱序投递 + 节点崩溃）的协同演化。
- 同一个 Seed 跑一万遍产生逐事件完全一致的执行轨迹（`dst_determinism_same_seed_produces_identical_trace`）；任何非法 `BORGES_DST_SEED` 环境变量直接 `panic!`，绝不静默回退。

### 第 4 层：内部四读两写自差分等价校验 + 协议 Fuzz
- `self_differential_four_read_paths_and_two_write_paths_match_byte_for_byte`：同一组数据分别走 Mode A 和 Mode B 写入，并强制从热层、温层、冷 Streamset、冷 Parquet 四条读路径各自读出，逐字节比对必须 100% 一致。
- `crates/borges-proto` 跑 5,000 次随机畸形帧 Fuzz 与 66 MiB 解压炸弹测试；`crates/borges-wal` 跑全量逐字节前缀截断与单字节翻转恢复测试。

### 第 5 层：真实外部客户端一致性矩阵（单节点 + 3 节点 Raft 集群）
- 我们没有自己造一套玩具客户端来测自己，而是直接拉取业界最严苛的 Go Kafka 客户端 **`twmb/franz-go`（锁定 Commit SHA `d440928e`）的官方 `pkg/kgo` 测试套件**，分别跑在单节点与 **3 节点 Persistent Raft + SeaweedFS S3 集群**上：
  - 实测结果：**154 PASS / 0 FAIL / 2 SKIP**，强制门禁 `MIN_KGO_PASS=145`、`MAX_KGO_SKIP=5`，且检测 `no tests to run` 直接失败。
- 同时覆盖 `librdkafka`（含错误密码负向校验）、Java `kafka-clients` 烟雾测试（彻底消除静默 `exit 0`）。

### 第 6 层：真实 Apache Kafka 4.0.0 KRaft 逐字节差分 Fuzzer（Differential Oracle）
- 光自己说自己兼容 Kafka 还不够，**最好的标准答案就是 Apache Kafka 本体**！
- 我们编写了 `borges-bench diff-kafka` 和 `benchmarks/run_kafka_differential_oracle.sh`：在本地同时拉起一个真实运行的 **Apache Kafka 4.0.0 KRaft** 和一个 **Borges**，把完全相同的 6 大核心协议场景 + **100 步随机有状态命令流**（涵盖建删 Topic、扩分区、Produce、Fetch 越界、ListOffsets、Consumer Group 生命周期、OffsetCommit、OffsetFetch 等）同步发给两边，逐字段、逐错误码、逐字节比对两边返回！
- 实机运行结果：**6/6 场景 + 100/100 随机有状态步骤 100% 逐字节吻合**。实际上，这套差分 Fuzzer 在刚上线第一天就帮我们揪出了越界 `Fetch` 的 `high_watermark` 归一化差异与 `CreatePartitions` 空分配列表的协议细节！

### 第 7 层：实机多节点混沌、弹性扩缩容与 Jepsen 风格 `SIGKILL` 浸泡测试（Nightly CI）
- `benchmarks/run_live_chaos_e2e.sh`（4 节点实时混沌注入）
- `benchmarks/run_stateless_autoscale_e2e.sh`（3 -> 4 -> 3 无状态弹性扩缩容 + Broker #4 真实接管证据校验）
- `benchmarks/run_3node_cluster_failover.sh`（3 节点 Raft 控制面切主恢复）
- `benchmarks/run_multibroker_cg_and_gc_e2e.sh`（多 Broker 消费组 + 后台 Lakehouse GC 联动）
- `benchmarks/run_jepsen_soak_e2e.sh`（Jepsen 风格持续 `SIGKILL` 无状态节点 #4 与控制面节点 #3，同步监控 VmRSS 22–30 MiB、文件描述符 FD 28–39 无泄漏、以及 `redb` 快照健康，并验证 1,200/1,200 条已确认消息零丢失、零重复、零乱序）。

---

## 三、元测试（Meta-Testing）：怎么给测试框架本身“验毒”？

最关键的问题来了：**你怎么知道上面这七层测试不是纸老虎？如果以后某人改坏了校验脚本，测试会不会又悄悄变成假绿？**

Borges 落地了三套硬核的自动化元测试机制：

1. **16 类内置“毒药”缺陷库（Injected Defect Catalog）**
   - 在 BMC 中内置 5 类故意注入的毒药缺陷，在 Sync DST 中内置 11 类毒药缺陷（涵盖丢失租约校验、允许段重叠、跳过幂等去重、允许已裁剪段复活、破坏跨 Epoch 切分等共计 **16 类经典分布式存储致命 Bug**）。
   - 每次 `cargo test` 都会运行元测试：把这 16 颗毒药一颗一颗放进仿真器，**强制断言验证器必须全部红灯抓出来！** 只要有任何一颗毒药逃逸，测试套件本身直接失败。
2. **`cargo-mutants` 源码级自动变异测试**
   - 我们对协议层（`borges-proto`）、WAL 层（`borges-wal`）和协调器（`coordinator.rs`）系统性运行了超过 **620 个自动源码变异体**（自动把代码里的 `>=` 改成 `>`、`&&` 改成 `||`、删掉关键分支等），并把高信号的安全关键存活变异体全部补写单测彻底击杀（例如 `coordinator.rs` 72 个变异体中 15 个安全关键存活体 100% 击杀）。
3. **统一历史校验器 `OrderedHistoryOracle` 与反例自检 + 正面证据门禁**
   - 所有实机混沌、扩缩容、浸泡脚本共享同一个精确值集与有序性校验器 `benchmarks/verify_history.py`。
   - 它自带 `--self-test`（5/5 反例自检，已锁进 `lint_invariants.sh`）：故意喂给它缺失记录、重复记录、单分区乱序、空账本和幽灵未确认记录，强制断言校验器必须返回非零退出码！
   - 所有混沌和 DST 测试都实行**正面证据门禁**：要求注入的 `SIGKILL` 故障必须真实命中（`confirmed_faults >= 1`），要求扩容测试中 Broker #4 必须真实服务过数据流，绝不允许“啥也没发生所以测试全绿”。


---


## 第八篇：从踩坑到实测：Borges 性能优化历程、红队自查与真实压测数据

在系统工程领域，最怕两种性能报告：一种是只挑最有利的“温室跑分”报喜不报忧（比如在 `tmpfs` 内存盘上跑分冒充磁盘性能），另一种是做完正确性硬化之后再也不敢重跑 Benchmark，对性能回归一无所知。

这一篇完整复盘 Borges 从最初原型到今天生产硬化版本之间的性能优化演进、我们在红队自查（Red-Team Audit）中亲手推翻的误区，以及基于最新代码（`6da1f47`）在真实物理磁盘上跑出来的全套可复现压测数据。

---

## 一、红队自查：我们亲手推翻的几个“假性能”陷阱

在早期冲刺阶段，我们专门对自己的压测脚本做过一轮严厉的红队审计，立下了四条铁律，并直接写进了压测脚本 `benchmarks/run_fair_steady_state.sh` 里：

1. **严禁在 `tmpfs` / `overlay` 上跑持久化压测**：脚本启动第一件事就是用 `findmnt` 检查 `DATA_DIR` 的真实文件系统类型，如果是内存盘直接报错退出，强制必须在真实块设备（如 `ext4` / `xfs`）上实测。
2. **严格 CPU 绑核隔离（Process & Core Isolation）**：Broker 严格绑定在 4 个逻辑核（`taskset -c 0-3`），SeaweedFS S3 绑定在独立核（`4-7`），压测客户端绑定在另外的核（`8-23`），杜绝客户端和服务端互相抢核造成的数据失真。
3. **同时测闭环饱和（Closed-Loop）与开环恒定速率（Open-Loop）**：只看闭环压测会掩盖排队论下的协调遗漏（Coordinated Omission）问题。我们统一测“3s/15s 预热 -> 闭环极限吞吐 -> 5,000 batches/s 开环恒定速率 P50/P99/P99.9 -> 全量 Fetch 回读 -> 进程真实 `VmRSS` / `VmHWM` 与磁盘写入量”。
4. **每次重大正确性硬化后必须重跑回归压测**：也正是靠这条铁律，我们在完成 P0-1 单连接保序修复后，第一时间发现了单连接全串行导致的吞吐骤降，并立刻用两阶段 Pipelined Produce FIFO 夺回了 2.68x–4.32x 的性能！

---

## 二、改变格局的五大核心优化

回顾整个优化历程，真正带来数量级变化的不是微小的语法技巧，而是五个直击系统瓶颈的架构与数据结构优化：

1. **分片 DirectSync WAL + 预分配环形池（Ring Pool）**
   - 彻底消除了文件系统扩文件元数据锁与内核 Page Cache 周期性脏页回写毛刺，配合硬件 CRC32C 与 `pwritev` 组提交，把 4 核上的真实刷盘延迟稳稳压进个位数毫秒。
2. **两阶段 Pipelined Produce FIFO（`6da1f47` 最新落地）**
   - 把“按连接到达顺序入队到 `PartitionActor` 的 FIFO 邮箱”与“异步并发落盘 + `FuturesOrdered` FIFO 回包”解耦，让单连接高 `in_flight` 场景重新吃满 `MAX_PART_COALESCE = 32` 和 WAL group commit。
   - **实测前后对比（4 核绑核 `ext4` DirectSync WAL）**：
     - `16p-4k` 闭环稳态：吞吐从 9,702 暴涨至 **25,994 batches/s（103.3 MiB/s，+2.68 倍）**，P50 从 9.19ms 降至 **3.03ms（-67%）**，P99 从 120.5ms 降至 **42.3ms（-65%）**，P99.9 从 174.8ms 降至 **96.9ms（-45%）**。
     - `1000p-512b` 闭环稳态：吞吐从 10,406 暴涨至 **44,989 batches/s（25.0 MiB/s，+4.32 倍）**，P50 从 8.68ms 降至 **1.67ms（-81%）**，P99 从 106.0ms 降至 **24.7ms（-77%）**；开环 5,000/s 的 P99 从 188.3ms 暴跌至 **42.0ms（-78%）**！
3. **原地 RecordBatch Offset 修补 + 零拷贝 `PutPayload::from_iter`**
   - 写入路径不反序列化单条消息，只原地修补 61 字节头与重算 CRC32C；上传 S3 时直接用 `Bytes` 切片迭代器构造分散载荷，省去大块 `Vec<u8>` 拼接拷贝。
4. **冷读解耦（Plan-and-Execute）+ 256 MiB 温缓存 + Singleflight**
   - 把 S3 网络 IO 彻底踢出 `PartitionActor` 主循环，保证冷回溯绝不影响热写入；Singleflight 合并并发冷拉请求，避免雷鸣羊群与重复 S3 流量费。
5. **链式 `oneshot` 顺序提交屏障（Chained Commit Barrier）**
   - 让多个 S3 Streamset PUT 在网络层完全并发飞行，只在最终调用 Raft `commit_streamset` 时按提交序串行放行，既保住元数据严格单调，又不损失云上高 RTT 场景的并发上传带宽。

---

## 三、最新硬化版全景实测数据汇总

以下全部数据均在真实 Linux（`ext4` 物理磁盘，Broker 仅限 4 核 `taskset -c 0-3`）上实测，全部 77 项单元测试、3 节点 154 项 `franz-go` 一致性测试与 Apache Kafka 4.0.0 差分测试均已通过：

- **WAL 稳态写入与内存回读（Mode B，4 核，DirectSync + Ring Pool + CRC32C）**：
  - 空载常驻内存（Idle `VmRSS`）：仅 **17.3 MiB**（对比 JVM Kafka 起步 1–2 GiB 堆内存，轻量两个数量级）。
  - `16p-4k` 闭环稳态（16 客户端 × `in_flight=5`）：**25,994 batches/s（103.3 MiB/s）**，`P50 = 3.03ms`，`P99 = 42.3ms`，`P99.9 = 96.9ms`。
  - `16p-4k` 开环 5,000/s：**5,000 batches/s（19.9 MiB/s）**，`P50 = 2.71ms`，`P99 = 65.7ms`，`P99.9 = 92.4ms`。
  - `1000p-512b` 闭环稳态（1,000 分区高扇出）：**44,989 batches/s（25.0 MiB/s）**，`P50 = 1.67ms`，`P99 = 24.7ms`，`P99.9 = 53.3ms`。
  - `1000p-512b` 开环 5,000/s：**5,000 batches/s**，`P50 = 2.62ms`，`P99 = 42.0ms`，`P99.9 = 49.9ms`。
  - `1000p-512b` 内存热层 Fetch：**4,356.4 MiB/s（7,835,291 batches/s）**，`P50 = 1.20ms`，`P99 = 2.38ms`。
- **S3 三层分级与无状态接管实测（SeaweedFS S3 隔离在独立 4 核）**：
  - Broker #1 写满 528 MiB（126,689 batches）后停机，**VmRSS 仅 184 MiB**。
  - 启动全新无状态 Broker #2（本地空 WAL，仅连同一 S3 与元数据）：
    - **冷 S3 Fetch（第 1 遍，0% 缓存）**：**954.8 MiB/s（240,258 batches/s）**，`P50 = 12.3ms`，`P99 = 32.4ms`，`P99.9 = 38.8ms`。
    - **WarmSegmentCache Fetch（第 2 遍，温缓存命中）**：**872.0 MiB/s（219,418 batches/s）**，`P50 = 11.8ms`。
    - Broker #2 峰值内存：**235 MiB VmRSS**。
- **Jepsen 风格持续 `SIGKILL` 混沌浸泡实测**：
  - 3 节点控制面 + 无状态数据节点 #4 连续写入与消费，期间真实注入 2 次 `SIGKILL`（先后击杀无状态节点 #4 与控制面节点 #3）：
  - **1,200/1,200 条已确认消息 100% 完整读回**，零丢失、零重复、零乱序；进程常驻内存稳定在 **22–30 MiB**，打开文件描述符稳定在 **28–39 个**，无任何内存或 FD 泄漏。

---

## 四、诚实评估：当前已具备的能力与未来演进方向

经过多轮架构收敛、三方模型深度代码审查、变异测试、Kafka 4.0.0 差分 Fuzzer 与实机混沌浸泡，Borges 目前已经达到**“非事务类核心 Kafka 场景可落地验证、高可靠、极轻量”**的状态：

- **最适合立即用起来的场景**：云原生日志/指标/事件总线、需要省掉跨 AZ 复制费用的高吞吐流管道、需要秒级弹性扩缩容或跑在 Spot 实例上的无状态消息集群、以及希望省掉 Flink/Kafka Connect 直接沉淀 Parquet 湖仓的流批一体场景。
- **当前明确不覆盖、需按需规划的边界**：
  - 跨分区 2PC 事务（Kafka Transactions）；
  - Log Compaction（按 Key 压缩的最新值快照 Topic）；
  - 嵌入式 DataFusion 流式 ETL（设计文档 `docs/04_embedded_datafusion_etl_design.md` 已就绪，待最终 Review 确认后独立作为可选 crate 演进，绝不污染核心存储引擎）。

从第一行代码到今天，Borges 始终坚持一条朴素的工程哲学：**用最克制的架构（3 节点轻量 Raft + 无状态数据面 + S3 单一事实源），换取最极致的运维简单性与成本优势，然后把省下来的全部精力，投入到严苛的确定性仿真、元测试与真实压测打磨上。**


---
