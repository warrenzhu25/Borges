# 05. 尾部延迟治理与 S3 三层热路径优化：内存直降 4.6×、50k/s 小包吞吐与近 1 GiB/s 无状态冷读

> 本文记录 Borges 在完成基础 `io_uring` WAL 与零解压写入后，针对 **高负载长尾毛刺（P99.9）**、**每请求异步调度开销** 以及 **真实对象存储（SeaweedFS S3）无状态故障接管读路径** 进行的一轮集中优化。所有数据均在 4 核绑核裸机环境（`taskset -c 0-3`，客户端 `8-23`，`ext4`，`RF=1`）下实测验证。

---

## 1. 背景：跑完上一轮稳态压测后暴露的三处真实瓶颈

在上一阶段将 `16p-4k` 闭环吞吐推到 `111.1 MiB/s`、`1,000p-512b` 推到 `45.8k batches/s` 之后，我们在更严苛的连续稳态 + 开环压测以及真实 S3 故障切换压测中，定位到了三个必须解决的真实瓶颈：

1. **WAL-only 模式 `TailCache` 无限增长引发 460 ms P99.9 尖峰**：
   此前 `TailCache` 仅在开启 S3 分层时执行淘汰；在纯本地 WAL 模式下，持续写入 2.68 GiB 后 Broker 峰值内存一路飙到 **2.9 GiB**，触发 `VecDeque` 扩容与内存分配器抖动，导致紧随其后的 `5,000/s` 开环压测出现 **~460 ms** 的 P99.9 尖峰。
2. **每请求 `tokio::spawn` + `oneshot` 调度税与 `FetchResponse` 14 次倍增拷贝**：
   旧版 `handle_connection` 为每个 Kafka 请求都新建一个 `oneshot::channel` 并 `tokio::spawn` 独立任务，还克隆包含 `String` 的 `BrokerConfig`；同时 `encode_response` 固定从 `128 B` 起步，编码 1 MiB `FetchResponse` 时被迫倍增重分配 14 次。
3. **真实 SeaweedFS S3 故障接管冷读受限于全量 JSON 元数据与小 Streamset**：
   开启真实 S3 分层后，`FileMetaStore` 每次提交都全量序列化并重写 `meta.json`；且 `StreamsetFlusher` 在并发许可打满时直接阻塞 `rx.recv()`，反压回 `PartitionActor`。

---

## 2. 四项核心优化拆解

### 2.1 `TailCache` 双水位硬封顶（全局 512 MiB + 分区 32 MiB）

> **概念补充**：`TailCache` 是每个分区在内存中保留的最新已落盘批次队列，用来让实时消费者“热读”直接命中内存而不碰磁盘或对象存储。

在 `crates/borges-storage/src/lib.rs` 中，我们为 `TailCache` 引入了与 `WarmSegmentCache` 一致的进程级原子计数守卫 `GlobalBytesGuard`（基于 `Arc<AtomicUsize>`，在分区 Actor 退出时通过 `Drop` 自动归还配额）：
- **S3 分层模式**：单分区默认上限 `4 MiB`，全局硬上限 `512 MiB`；
- **WAL-only 模式**：单分区上限 `32 MiB`，同样受全局 `512 MiB` 硬上限约束（每分区至少保留最新 1 批）；
- 同步修复基准客户端 `bench-kafka --mode fetch`，启动前先发标准 Kafka `ListOffsets(timestamp = -2)` 查询最早可用 Offset，与真实 Kafka 消费者行为保持一致。

**实测效果**：`16p-4k` 高压后峰值内存从 **~2.9 GiB 降至 638 MiB（直降 4.6×）**，紧随其后的 `5,000/s` 开环 P99.9 从 **~460 ms 降至 62.2–77.7 ms（降幅 6×）**。

---

### 2.2 单连接零 `tokio::spawn` 流水线（`FuturesOrdered`）+ 响应合并写

> **概念补充**：Kafka 协议允许客户端在一条 TCP 连接上连续发送多个请求而不必等上一条回包（Pipelining），但 Broker 必须严格按请求到达的先后顺序（FIFO）写回响应。

在 `crates/borges-broker/src/lib.rs` 中，我们彻底移除了每请求的 `tokio::spawn`、`oneshot::channel` 以及独立的 `writer_task`：
- 每条 TCP 连接内部仅维护一个具体类型（无需 `Box::pin`）的 `futures::stream::FuturesOrdered`，最多并发执行 `MAX_IN_FLIGHT = 16` 个请求；
- 响应就绪时通过 `in_flight.next().now_or_never()` 把已经连续完成的多个 FIFO 响应合并到单个缓冲区，一次 `write_all` 系统调用发回（单条就绪时零拷贝直发）；
- 将 `BrokerConfig` 包装为 `Arc<BrokerConfig>`，消除每秒数万次 `String` 堆分配。

**实测效果**：`1,000p-512b` 4 核持久化吞吐**首次突破 50,000 batches/s**（实测 `50,396 batches/s`，达到同 4 核 Redpanda v26.3.2 成绩的 **2.59×**），P50 压低至 `1.51 ms`，P99 压低至 `20.9 ms`。

---

### 2.3 零拷贝偏移量修补、`FetchResponse` 预分配与多分区并发扇出

1. **零拷贝 `patch_record_batch_offsets`**（`crates/borges-proto/src/lib.rs`）：优先尝试 `raw.try_into_mut()` 原地改写 `baseOffset`（bytes `0..8`），仅在缓冲区被共享引用时才退回拷贝。
2. **预计算容量编码**（`encode_response_with_capacity`）：`ApiKey::Fetch` 统计本批实际拉取的 `total_records_bytes` 后，按 `total_records_bytes + 256` 一次性分配响应缓冲区；同时在 `fetch_records` 中增加单批热读零拷贝直出路径。
3. **多分区并发扇出**（`crates/borges-broker/src/lib.rs`）：保留单分区请求的零开销直通路径；当单个 `ProduceRequest` 或 `FetchRequest` 包含多个分区时（如官方 Java `KafkaProducer` 或 OMB 场景），通过 `futures::future::join_all` 并发打向所有目标分区与 WAL 分片，消除串行等待。

**实测效果**：`1,000p-512b` 热读吞吐飙升至 **`3,626.6 MiB/s`（652 万 batches/s，P50 2.03 ms / P99 4.57 ms）**，`16p-4k` 热读达 **`3,323–3,591 MiB/s`**。

---

### 2.4 真实 SeaweedFS S3 三层优化：自适应大块合并 + `RedbMetaStore`

为了检验真实对象存储网络链路，我们新增了独立压测脚本 [`benchmarks/run_s3_tiering_bench.sh`](../benchmarks/run_s3_tiering_bench.sh)（SeaweedFS 绑核 `4-7`，Borges 绑核 `0-3`，客户端 `8-23`）：
1. **先回客户端 ACK 再异步入队 S3**：数据在 `DirectSync` WAL 落盘并写入 `TailCache` 后立即回包给客户端，再送入扩容至 `32,768` 的 `StreamsetFlusher` 队列；
2. **自适应 Streamset 合并**：当 8 路并发 S3 PUT 许可全部繁忙时，只要积压未超过 `8 × max_bytes` 安全上限，继续将新批次合并进更大的不可变 Streamset 对象（减少 S3 PUT/GET 次数且不阻塞接收循环）；
3. **O(log N) ACID `RedbMetaStore` 接入**：在 `borges-broker serve` 中，当 `--meta-path` 为 `.redb`/`.db` 时自动启用嵌入式 B-Tree `RedbMetaStore`，并将 `meta.commit_streamset` 卸载到 `tokio::task::spawn_blocking`，消除全量 JSON 重写阻塞 Tokio 线程。

**实测效果**：杀掉写入 2.16 GiB 数据的 Broker #1 后，空本地 WAL 的无状态 Broker #2 从 SeaweedFS S3 零丢失接管全部 **518,019 批数据**：
- **Pass 1 冷读 S3**：从 `257.8–308.5 MiB/s` 暴涨至 **`819.2 MiB/s`**（**2.66× 提速**，P50 从 `36.6 ms` 降至 `11.8 ms`）；
- **Pass 2 温读**：达到 **`977.9 MiB/s`**（**3.13× 提速**，4 核逼近 1 GiB/s，P50 `10.5 ms` / P99 `42.4 ms`，峰值内存严格控制在 `359 MiB` 以内）。

---

## 3. 本轮综合成绩单（Before vs After，4 核绑核 `taskset -c 0-3`）

| 场景 / 指标 | 优化前 | 本轮优化后 | 提升幅度 |
|---|---:|---:|---|
| **`16p-4k` WAL 闭环吞吐** | 111.1 MiB/s (27,958/s) | **116.9–117.1 MiB/s (29,462/s)** | +5.4%（Redpanda 58.9 MiB/s 的 **1.99×**） |
| **`16p-4k` WAL 开环 5k/s P99 / P99.9** | ~460 ms 尖峰 | **45.1 ms / 62.2 ms（P50 2.81 ms）** | **尾部毛刺直降 6×** |
| **`16p-4k` WAL 峰值内存（VmHWM）** | ~2.9 GiB | **638 MiB** | **内存直降 4.6×** |
| **`1,000p-512b` WAL 闭环吞吐** | 43.1–45.8k/s | **47.8–50.4k batches/s (28.0 MiB/s)** | **突破 50k/s（Redpanda 19.4k/s 的 2.59×）** |
| **`1,000p-512b` WAL Fetch 吞吐** | 2,609.1 MiB/s | **3,626.6 MiB/s（6.52M batches/s）** | **+39%（P99 4.57 ms）** |
| **S3 无状态故障接管：Pass 1 冷读（2.16 GiB）** | 308.5 MiB/s (P50 36.6 ms) | **819.2 MiB/s (P50 11.8 ms)** | **2.66× 吞吐 / 延迟降 68%** |
| **S3 无状态故障接管：Pass 2 温读（2.16 GiB）** | 312.0 MiB/s (P50 36.4 ms) | **977.9 MiB/s (P50 10.5 ms)** | **3.13× 吞吐** |

---

## 4. 遗留观测与后续验证方向

在真实 SeaweedFS S3 压测中，当 Broker WAL 与 SeaweedFS 数据盘共享同一块本地 `ext4`（`/tmp`）时，15 秒满载写入 1.7 GiB 后的开环阶段仍观察到一次 ~1.6 s 的内核 `ext4` 脏页回写干扰；在独立盘或远程对象存储环境下该同盘干扰将消失。下一阶段将围绕真实多节点网络拓扑与实测数据路径瓶颈，经多模型交叉评审确认高 ROI 项后再继续推进。
