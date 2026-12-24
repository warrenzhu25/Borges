# 从零设计 Borges：为什么我们放弃 Thread-per-Core，押注单 Tokio + 共享顺序 WAL + 云原生极速扩缩容

> 这是 Borges 架构演进系列的第一篇。本文记录我们从调研 Kafka / Redpanda / Iggy / AutoMQ / WarpStream / Tansu 开始，如何通过第一性原理推演与三方前沿模型交叉验证，定下最终架构，并在真实压测与联调中踩坑、修正、落地的全过程。

---

## 1. 起点：为什么要做一个“全新的” Kafka 替代品？

我们最初的想法很直接：做一个 **Apache 2.0、Rust 原生、兼容 Kafka 协议、具备云原生极速扩缩容与 Zero-ETL 湖仓一体能力**的流存储引擎。

动手之前，我们把市面上最强的几个竞品全部拆了一遍，看清了各自的天花板和硬伤：

| 竞品 | 技术路线 | 它最强的维度 | 核心短板 / 我们的切入点 |
| :--- | :--- | :--- | :--- |
| **Redpanda** | C++ / Seastar（Thread-per-Core + `O_DIRECT` + `io_uring`） | 单机/3 节点 NVMe 极低尾延迟与强刷盘吞吐 | BSL 非开源协议；每分区独立目录 + 独立 Raft，千/万级分区内存暴涨、扩缩容需搬运 TB 级数据 |
| **Apache Iggy** | Rust（Thread-per-Core + `io_uring`） | 单机极限小包 QPS 与微秒级延迟 | 不兼容 Kafka 协议，偏单机定位，缺乏云原生对象存储分层与湖仓生态 |
| **AutoMQ** | Java/Scala（Kafka 内核 + S3Stream 共享日志） | 秒级无状态扩缩容、跨 AZ 零流量费、十万级分区 | 仍是 JVM 生态，内存底噪高、GC 尾延迟难彻底根除 |
| **WarpStream** | Go（100% 写 S3，无本地盘） | 极致运维简单、零本地盘成本 | 写入延迟受限于 S3 RTT（P50 常在 150–400 ms），不适合 `< 10 ms` 实时场景 |
| **Tansu** | Rust（Tokio + 对象存储/SQLite） | 轻量简洁、Zero-ETL 直出 Parquet/Iceberg | 吞吐和尾延迟较弱，面向轻量场景 |

**我们的定位由此清晰**：
> 用 **Rust + Apache 2.0**，同时吃下 **AutoMQ 的云原生秒级扩缩容/高分区扇出优势** + **逼近 Redpanda 的裸机低延迟** + **Zero-ETL 原生 Parquet/Iceberg 湖仓能力**。

---

## 2. 第一个关键岔路口：要不要学 Iggy / Redpanda 搞 Thread-per-Core？

这是一个必须在写第一行代码前就定死的不可逆决策。我们也曾动摇：Rust 做高性能存储，是不是必须上 `monoio` / `compio`（Thread-per-Core + `io_uring`）？

我们专门让三方前沿模型交叉验证，并结合第一性原理做了拆解：

1. **为什么 Iggy / Redpanda 选 Thread-per-Core？**
   - 它们的目标是在本地 NVMe 上把单机微秒级极限压榨干净，且整条栈（网络、存储、共识）全部自研 C++/Rust，不依赖 Tokio 生态。
2. **为什么 Borges 坚决选「单 Tokio 运行时 + 专用 WAL OS 线程 + Rayon 隔离池」（Option A）？**
   - **生态决定上限**：Kafka 协议（`kafka-protocol`）、云对象存储（`object_store`）、Iceberg/Parquet（`arrow`/`parquet`）、分布式共识（`openraft`）在 Rust 生态里 100% 原生基于 Tokio。如果在 Tokio 上硬桥接另一套 Thread-per-Core 运行时，跨运行时 channel 桥接不仅复杂度爆炸，反而引入额外延迟。
   - **瓶颈不在异步运行时**：流存储真正的瓶颈在**磁盘持久化（`fdatasync` / `O_DIRECT`）和对象存储 RTT**，而不是 epoll/Tokio 调度。我们在原型 Day 1 就用 `wal=null` 实测证伪了“Tokio 是瓶颈”的担忧：纯 Tokio + Kafka 协议基线跑到了 **63,945 batches/s、P50 = 0.15 ms**，比物理磁盘刷盘快 20 倍以上。

于是，Borges 定下了 **4 域 CPU 隔离模型**：

```text
1. Tokio Async Runtime      -> TCP 接入 + Kafka 协议 + 共享无锁 Partition Actor（协程，非 OS 线程）
2. WAL Dedicated OS Threads -> 严格「一文件一写入线程」，直调 io_uring（自动降级 pwritev）
3. StreamsetFlusher (Tokio) -> 多分区聚合打包 + Semaphore 8 路并发 ObjectStore::put
4. Rayon CPU Pool (OS 线程) -> 专跑 Zstd / Parquet 湖仓压缩，与前台 Kafka 流量物理隔离
```

---

## 3. 核心架构支柱：极速扩缩容（零数据迁移）是怎么做的？

传统 Kafka / Redpanda 扩缩容动辄数小时，根源在于**计算节点和本地磁盘历史数据强耦合**。Borges 将数据生命周期拆为三层：

1. **热写 WAL + 共享对象存储 Streamset**
   - 本地 WAL 只负责兜住最近几百毫秒的未刷盘窗口；后台 `StreamsetFlusher` 将多个分区的 `RecordBatch` 打包为不可变 Streamset 对象（每个分区在对象内连续存放，支持 S3 精确 `GET Range`），并发上传至 S3 后即可截断本地 WAL。
   - 历史数据 100% 沉淀在共享 S3 上，新 Broker 接管分区时**零字节历史数据迁移**。

2. **分布式 `openraft` 共识 `MetaStore` + 单调 `lease_epoch` Fencing**
   - 每个分区的 `(lease_epoch, next_offset, segments[])` 由 3 节点 `openraft` 共识状态机维护。
   - 故障转移或扩缩容时，新 Broker 只需调用 `acquire_partition_lease(topic, partition)` 将 `lease_epoch` 原子 `+1`；僵尸旧 Broker 携带旧 epoch 的任何 `commit_streamset` 都会被状态机直接拒绝（`StaleLeaseEpoch`）。
   - **真实踩坑记录**：在首次接入真实 SeaweedFS HTTP S3 联调时，我们抓到了一个教科书级别的并发 Bug——`get_or_create_partition` 在拿写锁之前先调了 `acquire_partition_lease`，导致 4 个并发首写请求把同一个分区的 `lease_epoch` 连续顶到 5，把第一个拿到写锁的 Actor 自己 fence 掉了！将租约获取移入写锁内的双重检查后彻底根治。

3. **解决极速扩缩容的最大痛点：新节点「热缓存为空」引发的 S3 GET 风暴**
   - 写路径无状态了，但读路径怎么办？新 Broker 刚接管分区时内存 `TailCache` 是空的，若大量消费者同时拉旧数据，会瞬间打爆 S3 GET。
   - Borges 采用 **4 套组合拳**：
     1. **实时追尾零冷读**：新写入流量直接进入新 Broker 的 `TailCache`，90% 的实时消费者几百毫秒内自然切回内存热读。
     2. **独立有界 `WarmSegmentCache`（Singleflight 合并）**：每个分区 Actor 内部维护独立于 `TailCache` 的 8 MiB 温读缓存。10 个消费组同时拉取同一段冷数据时，只触发 **1 次 S3 `GET Range`**，其余 9 次直接命中内存，且绝不驱逐热写 `TailCache`。
     3. **优雅迁移前异步预热**：计划内扩缩容切流前，新节点先异步预加载最近几十 MB 尾部数据再切 `lease_epoch`。
     4. **3 层统一 `Fetch` 降级**：热 `TailCache` → 温 `WarmSegmentCache` / S3 Streamset → 冷 `borges-lakehouse` Parquet（即使 Streamset 已被 GC，仍可直接从 Parquet 透明回放 Kafka `RecordBatch`）。

---

## 4. 诚实的边界：距离生产级“完全体”还差什么？

经过三方红队审计，我们明确记录当前架构的 3 个生产必补项（将在后续里程碑中逐一落地）：
1. **数据面共享 WAL**：当前本地 ext4 WAL 若遇宿主机永久损坏，会丢失最后 ~250ms 未刷 S3 的窗口；生产 RPO=0 需要对接跨故障域共享 WAL（如云盘 Multi-Attach 或轻量 3 副本 WAL 池），且将 `lease_epoch` fencing 下沉到 WAL 存储层。
2. **控制面与数据面租约续约隔离**：避免 MetaStore 慢盘导致大面积租约同时过期引发惊群，需要独立续约线程 + 租约 TTL 随机抖动 + 孤儿 S3 对象 GC。
3. **更完整的 Kafka 协议语义**：当前已通过 Apache Kafka 4.x 官方 `kafka-topics.sh`、`kafka-producer-perf-test.sh`（含 `InitProducerId` 幂等）、`kafka-consumer-perf-test.sh`（Consumer Group + Rebalance）全链路兼容验证；后续继续补齐事务、压缩编解码与 `LogAppendTime`。
