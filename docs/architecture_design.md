# Borges 线程模型、WAL 并发与全链路瓶颈应对详设

> 本文档面向核心架构评审（Architecture Review），专门讲清 **Borges 的线程模型、WAL 写盘并发机制、Group Commit 缓冲同步语义，以及 Produce / Consume 全链路每一个瓶颈的 Day-1 架构级解法**。

---

## 1. 线程模型全景图（谁跑在什么线程上？）

Borges 进程内**只有 1 个异步运行时（Tokio）**，但按职责把 CPU 核严格隔离为 **4 类执行域**，避免互相抢占导致 P99 尾延迟抖动：

```text
┌────────────────────────────────────────────────────────────────────────────┐
│  1. Tokio Async Runtime (网络接入 + Kafka 协议 + Partition Actor)            │
│     • 每个 TCP 连接是一个轻量级 tokio::spawn task                              │
│     • 每个 Partition 是一个独立的 tokio::spawn Actor task（非 OS 线程！）        │
│       - 内部独占 next_offset 和有界 TailCache (VecDeque)，完全无锁             │
│       - 即使开 10,000 个 Partition，也只占几 MB 内存，不创建 10,000 个 OS 线程  │
└───────────────┬─────────────────────────────────────────┬──────────────────┘
                │ (1) 有界无锁 crossbeam channel           │ (2) 有界 mpsc channel
                ▼                                         ▼
┌───────────────────────────────────────────┐  ┌─────────────────────────────┐
│  2. WAL Dedicated OS Threads (同步 OS 线程) │  │ 3. StreamsetFlusher (Tokio) │
│     • 严格「一文件一写入线程」，绝不多线程写同文件│  │  • 聚合多分区 RecordBatch     │
│     • Small Lane Thread -> broker.wal     │  │  • Semaphore 控制 8 路并发    │
│       (<= 64 KiB 低延迟小包)               │  │    ObjectStore::put         │
│     • Jumbo Lane Thread -> broker.wal.jumbo│ │  • 原子提交 MetaStore        │
│       (> 64 KiB 噪音邻居大包，物理隔离)     │  └──────────────┬──────────────┘
│     • 直接调 io_uring (降级 pwritev)       │                 │
└───────────────────────────────────────────┘                 ▼
                                               ┌─────────────────────────────┐
                                               │ 4. Rayon CPU 隔离池 (OS 线程) │
                                               │  • 专跑 Zstd/Parquet 编解码  │
                                               │  • 与 Tokio 物理隔离         │
                                               └─────────────────────────────┘
```

---

## 2. 关键设计问答（重点 Review 项）

### Q1：是不是每个 Partition 有一个独立 OS 线程？
**不是。**
- 每个 Partition 是一个轻量的 **Tokio Actor Task**（协程，约几百字节内存开销），由 Tokio 调度器复用在 CPU 核上执行；
- 它的状态（`next_offset`、`lease_epoch`、`TailCache`）**只归这个 Actor 独占**，其他协程只能通过 `mpsc` channel 给它发消息，因此**完全不需要 `Mutex`/`RwLock`**，既拿到了 Shared-Nothing 的无锁好处，又能轻松支撑上万个 Partition。

### Q2：是不是只有一个 WAL 文件？有没有可能多个线程同时写同一个 WAL 文件？
**绝不会多个线程同时写同一个 WAL 文件！**
Borges 严格遵守 **Single-Writer-Per-WAL-File（一文件一专用 OS 线程）** 不变量：
- 目前采用 **双泳道 WAL（Dual-Lane WAL）**：
  - **Small Lane（`<= 64 KiB`）**：1 个独立 OS 线程（`borges-wal-iouring-small`）独占写 `broker.wal`；
  - **Jumbo Lane（`> 64 KiB`）**：1 个独立 OS 线程（`borges-wal-iouring-jumbo`）独占写 `broker.wal.jumbo`。
- **为什么禁止多线程写同一个 WAL 文件？**
  - 多线程并发写同一文件不仅在内核 VFS 层会抢同一把 `inode->i_rwsem` 锁，还会破坏顺序追加写与 `io_uring` `offset` 连续性，甚至在并发 `fdatasync` 时产生严重锁竞争。
  - **未来扩展**：如果要突破单块 NVMe 或单核上限，按 `partition_id % N` 扩展成 **N 个 Sharded WAL**，依然是 **N 个独立 OS 线程各自独占 1 个独立 WAL 文件**（零共享、零锁）。

### Q3：“WAL 缓冲同步（Coalesced Group Commit）”到底是什么意思？会丢数据吗？
**绝对不会丢已 ACK 的数据！** 它的精确语义是：
1. **不是“先返回 ACK 再异步刷盘”**：客户端拿到 Produce ACK 之前，数据**必须已经 `fdatasync` 落到物理磁盘**。
2. **什么是 Group Commit（组提交合并写）**：
   - 假设 100 个 Partition Actor 在 1ms 内同时发来 100 个 4 KiB 的写请求；
   - 如果逐条 `write` + `fdatasync`，需要做 100 次刷盘（每次 2ms = 200ms）；
   - WAL 专用线程在一次循环里，先把 channel 里当前排队的所有请求**一次性全部 drain 出来**（上限 512 条或 2 MiB），拷贝进同一块复用的连续内存 `write_buf`；
   - 只发 **1 次连续 `io_uring::Write` + 1 次链式 `FSYNC_DATASYNC`**（只需 1 次系统调用 `submit_and_wait`）；
   - 等磁盘 `fdatasync` 真正返回成功后，再一次性通过 `oneshot` 唤醒这 100 个 Partition Actor 返回 ACK！
   - **效果**：100 个请求平摊了 1 次 `fdatasync`（~2ms），吞吐直接放大 10–50 倍，且 **100% 满足 `acks=all` 强持久性**。
3. **为什么要加 64 MiB `fallocate` 预分配？**
   - Linux ext4/XFS 上，如果文件从 0 字节不断变长，每次 `fdatasync()` 除了刷数据块，还必须同步刷文件系统元数据日志（inode `i_size` 和新分配的 extent），导致 P99.9 出现 100–200ms 毛刺。
   - 提前 `fallocate(64 MiB)` 占好块后，`fdatasync()` 只需刷数据页，实测 P99.9 直接下降 **2.7 倍**。

---

## 3. Produce & Consume 全链路瓶颈与 Day-1 架构应对表

| 路径 | 典型瓶颈 | Borges 的架构级应对方案 | 实测验证结果 |
| :--- | :--- | :--- | :--- |
| **Produce** | 协议编解码 & 重复压缩拷贝 | `RecordBatch v2` 原样透传，只原地覆写 `baseOffset`（在 CRC 范围外，不解压、不重算 CRC） | 纯 TCP+协议 基线 **63,945 batches/s (254 MiB/s), P50=0.15ms** |
| **Produce** | 单次 `fdatasync` 慢 & 高分区随机写 | 共享顺序 WAL + 动态 Group Commit（512 条 / 2 MiB）+ `fallocate` 预分配 + `io_uring`（自动降级 `pwritev`） | 1,000 分区小包达 **138,920 ops/s，P50=5.4ms，P99.9=5.9ms**（较 64 条上限吞吐提升 4.7x、P99.9 降 6.6x） |
| **Produce** | 大小包混写 Head-of-Line Blocking（噪音邻居） | **双泳道 WAL（Small ≤ 64 KiB / Jumbo > 64 KiB）** 物理隔离线程与文件 | 1 MiB 大包混写时，256B 小包 P99.9 从 **68.0ms → 3.66ms（改善 18.5 倍！）** |
| **Produce** | S3 高 RTT 导致刷盘阻塞 | 多分区 `StreamsetFlusher` 聚合打包 + **8 路并发 in-flight PUT + Semaphore 背压** | 80ms S3 RTT 下吞吐从 **11.4 → 78.5–90.4 MiB/s（提升 7x+）** |
| **Produce** | 元数据提交 O(N) 断崖 | `MetaStore` trait 解耦，支持 O(log N) 嵌入式 ACID B-Tree (`RedbMetaStore`)，后续平滑替换 `openraft` | 3,000 segments 下 JSON P50 线性涨至 2.38ms，**`RedbMetaStore` 稳定在 ~0.94ms（O(log N) 持平）** |
| **Consume** | 慢消费者 / 冷读洗掉 Page Cache 或导致 OOM | 独立有界内存 **`TailCache`（`VecDeque` + 字节预算自动驱逐）**，与冷读物理隔离 | 内存严格有界，已驱逐旧数据无缝走对象存储 |
| **Consume** | 冷回溯读放大 & Parquet 解码抢占前台 CPU | Streamset 按分区连续存储 + `ObjectStore::get_range` 精确字节读 + Parquet manifest `(partition, min_offset, max_offset)` 剪枝 + 独立 **`rayon` CPU 隔离池** | 并发跑 Zstd Parquet 压缩时，前台 TCP Produce P50/P99.9 **零退化** |
| **Failover** | 传统 Kafka Rebalance 搬运 TB 级数据耗时数小时 | 无状态 Broker + 共享对象存储 + `MetaStore` 单调 `lease_epoch` fencing | 4 分区 200 批强杀删盘后，新 Broker **0.22s 完成全量接管与冷读验证** |

---

## 4. 同机三方竞品实测对比（Borges vs Redpanda vs Apache Kafka KRaft）

使用同一套 `borges-broker bench-kafka` 客户端（16 并发 TCP 连接、16 分区、单连接 `in_flight=5` 流水线、4 KiB 高熵随机数据、24,000 批次 ≈ 96 MiB）在同一台 64 核 Linux 宿主机上压测：

| Broker / 配置 | 吞吐（batches/s） | 吞吐（MiB/s） | P50 | P99 | P99.9 | 内存占用 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Borges**（`os-buffered`，4 WAL Shards） | **99,779** | **396.5 MiB/s** | **0.97 ms** | **2.48 ms** | **3.45 ms** | **123.2 MiB** |
| **Redpanda**（Docker `latest`，`--smp 4 --memory 2G --overprovisioned`） | 74,652 | 296.7 MiB/s | 0.99 ms | 3.26 ms | 5.03 ms | 296.0 MiB |
| **Apache Kafka**（Docker `apache/kafka:latest`，KRaft） | 15,773 | 62.7 MiB/s | 3.64 ms | 46.93 ms | 89.10 ms | 679.5 MiB |
| **Borges**（`every-batch` 强 `fdatasync`，1 WAL Shard） | 2,835 | 11.3 MiB/s | 30.26 ms | 244.1 ms | 260.3 ms | 51.0 MiB |

**客观说明与工程洞察**：
1. **对比结论**：在同等级别的默认 OS 缓冲持久性模式下，Borges 吞吐是 **Apache Kafka KRaft 的 6.3 倍**（P99.9 低 25.8 倍，内存低 5.5 倍），比 **Redpanda 快 33.6%**（P99.9 低 1.46 倍，内存低 2.4 倍）。
2. **公平性声明**：当前 Borges 为单节点本地 WAL（尚未接入 Raft 多副本共识），而 Redpanda 与 Kafka 在 Docker 中运行单节点 Raft/KRaft 状态机；因此接入多节点分布式共识后仍需继续同机复测。
3. **单盘强 `fdatasync` 发现**：在 `every-batch` 强刷盘模式下，单块物理盘上 **1 个 WAL Shard（2,835 batches/s）比 4 个 WAL Shard（2,570 batches/s）更快 +10.3%**，因为多文件并发 `fdatasync` 会在同一块磁盘的写屏障/ext4 journal 上互相争抢。因此生产配置建议：**OS 缓冲模式可按核/盘分片，强 `fdatasync` 模式应遵循「每块物理 NVMe 盘 1 个 WAL Shard」**。
