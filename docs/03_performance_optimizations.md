# Borges 性能调优实战录：从 68ms 尾延迟毛刺到 18.5x 改善的全链路拆解

> 这是 Borges 工程沉淀系列的第三篇。本文不讲空泛概念，逐一复盘我们在开发 Borges 过程中真实撞上的 **7 个性能瓶颈**，给出每一个瓶颈的**第一性原理归因、代码级解法与实测前后对比数据**。

---

## 1. 协议层：零拷贝 `RecordBatch v2` 透传 + 硬件加速 CRC32C

- **瓶颈**：传统 Broker 收到 Produce 请求后反序列化每条消息、重新压缩、重算 CRC，CPU 占用极高。
- **第一性原理**：在 Kafka `RecordBatch v2` 协议格式中，`baseOffset` 位于偏移 `0..8`，而 CRC32C 校验范围是从 `attributes`（偏移 `21`）到末尾。**原地覆写 `baseOffset` 不会破坏 CRC**。
- **工程解法**：
  - `borges-proto` 直接对原始 `Bytes` 做校验与原地 `baseOffset` 覆写，零解压、零重压缩；
  - 补齐红队审计指出的入站校验：使用 `crc32c` crate 调用 x86_64 SSE4.2 / ARMv8 硬件指令（单核 15–20 GiB/s），以 `< 3%` 的极低 CPU 开销拦截损坏 batch，杜绝脏数据污染 S3。
- **实测基线**：纯 TCP + Kafka 协议 + Actor 基线达 **63,945 batches/s（254 MiB/s），P50 = 0.15 ms**。

---

## 2. 磁盘 WAL 第一关：合并 Group Commit + 64 MiB `fallocate`（P99.9 降 2.7x）

- **瓶颈**：早期实现在 `io_uring` 中为每个请求单独提交 `Write + IO_LINK Fsync`，且文件从 0 字节线性增长，导致 P99.9 高达 **224 ms**。
- **第一性原理**：
  1. 链式 `IO_LINK` 强行把每个请求的刷盘串行化，失去了 Group Commit 的平摊效应；
  2. Linux `ext4` 上文件每次变长（`i_size` 改变），`fdatasync()` 必须同步刷文件系统元数据日志（`jbd2`）。
- **工程解法**：
  - WAL 专用 OS 线程在每次循环中一次性 drain 队列（最多 512 条 / 2 MiB）拷贝到连续复用缓冲，仅发 **1 次合并写 + 1 次 `FSYNC_DATASYNC`**；
  - 新建 WAL 文件时提前 `fallocate(64 MiB)`。
- **实测效果**：P99.9 从 **224 ms → 82.7 ms（改善 2.7 倍）**，吞吐提升 **+23%–38%**。

---

## 3. 磁盘 WAL 第二关：揪出 Linux ext4 `unwritten extent` 陷阱（强刷盘暴涨 3.2x）

- **瓶颈**：裸机对比 Redpanda 强刷盘模式时，我们发现 Borges `every-batch`（buffered `write + fdatasync`）只有 **11.3 MiB/s（P50 30.2 ms）**，而 Redpanda 跑到了 **44.3 MiB/s（P50 6.0 ms）**，整整差了 4 倍！
- **第一性原理拆解**：
  - 即使改用 `O_DIRECT | O_DSYNC` + 4 KiB 对齐缓冲（`AlignedBuf`），实测依然卡在 **11.4 MiB/s**！
  - 根因直指 Linux `ext4` 内核行为：**`fallocate(mode=0)` 分配的是 `EXT4_EXT_UNWRITTEN`（未写块），第一次 `O_DIRECT | O_DSYNC` 覆盖每一个新块时，ext4 仍必须同步提交 `jbd2` 日志把块标记为已写**，彻底抵消了 `O_DIRECT` 的收益！
- **工程解法**：
  - 在 `SyncPolicy::DirectSync` 模式下，新建 WAL 段时一次性**预写零（pre-zero）**将所有 extent 提前转为已写块；
  - 同时把 `io_uring_worker_loop` 从单槽串行（QD=1）升级为 **4 槽流水线（`MAX_IN_FLIGHT_IOS = 4`）**，重叠 NVMe DMA 延迟，并给每条 WAL 记录加上 12 字节帧级 CRC32C 防断电撕裂写。
- **实测效果**：强刷盘吞吐从 **11.4 MiB/s → 36.3 MiB/s（暴涨 3.2 倍）**，P50 从 **29.4 ms → 10.3 ms（降 2.85 倍）**。

---

## 4. 噪音邻居隔离：双泳道 WAL（P99.9 暴降 18.5 倍）

- **瓶颈**：对抗压测（Adversarial Suite）模拟 1 MiB 大包与 256B 低延迟小包混写时，小包 P99.9 被大包拖垮到 **68.0 ms**（典型的 Head-of-Line Blocking）。
- **工程解法**：**双泳道 WAL（Dual-Lane WAL）**——`<= 64 KiB` 走 Small Lane 独立线程与文件，`> 64 KiB` 走 Jumbo Lane 独立线程与文件，物理彻底隔离。
- **实测效果**：混写场景下 256B 小包 P99.9 从 **68.0 ms → 3.66 ms（改善 18.5 倍！）**。

---

## 5. 千分区高扇出：动态 Group Commit 窗口（吞吐涨 4.7x，P99.9 降 6.6x）

- **瓶颈**：1,000 分区高并发小包写入时，早期 64 条/批的 Group Commit 上限导致每批合并不足，队列积压，吞吐仅 **29.4k ops/s，P99.9 = 38.8 ms**。
- **工程解法**：将 Group Commit 上限提升为动态双阈值（**512 条或 2 MiB**），配合共享顺序 WAL 把 1,000 个分区的随机写全部折叠为连续顺序追加写。
- **实测效果**：1,000 分区写入吞吐从 **29.4k → 138.9k ops/s（提升 4.7 倍）**，P99.9 从 **38.8 ms → 5.9 ms（降 6.6 倍）**。

---

## 6. S3 高 RTT 抖动与元数据 O(N) 断崖

- **瓶颈 1（S3 80ms RTT 棕断）**：单线程串行 `ObjectStore::put` 在 80ms S3 RTT 下吞吐跌到 **11.4 MiB/s**。
  - **解法**：`StreamsetFlusher` 引入 `Semaphore` 控制的 **8 路并发 in-flight PUT**（先拿 permit 再 spawn，天然反压）。
  - **效果**：80ms S3 RTT 下吞吐从 **11.4 → 78.5–90.4 MiB/s（提升 7.8 倍）**。
- **瓶颈 2（元数据提交 O(N) 退化）**：JSON 全量覆写 `FileMetaStore` 在 3,000 个 segments 时单次提交延迟线性涨到 **2.38 ms**。
  - **解法**：抽象 `MetaStore` trait，落地嵌入式 ACID B-Tree（`RedbMetaStore`，O(log N)）与分布式 3 节点 `openraft` 共识实现（`RaftMetaStore`）。
  - **效果**：3,000 segments 下 `RedbMetaStore` 提交延迟稳定在 **~0.94 ms（无 O(N) 退化）**。

---

## 7. Lakehouse 后台 Zstd Parquet 压缩零干扰

- **瓶颈**：后台把冷 Streamset 解码并编码为 Zstd Parquet 是重度 CPU 密集型任务，如果直接跑在 Tokio 线程池里会把前台 Kafka Produce 的 P99.9 彻底打穿。
- **工程解法**：`borges-lakehouse` 独立维护专用 **`rayon` OS 线程池**，与 Tokio 运行时物理隔离。
- **实测效果**：后台持续满载跑 Zstd Parquet 压缩时，前台 Kafka TCP Produce 的 P50 / P99.9 **零退化**。
