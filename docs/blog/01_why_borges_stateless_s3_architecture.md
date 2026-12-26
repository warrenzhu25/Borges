# 第一篇：为什么再造一个 Kafka？Borges 的存算分离架构与竞品全景权衡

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
