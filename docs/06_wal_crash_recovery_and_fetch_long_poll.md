# 06. 生产可用性闭环：WAL 硬断电崩溃恢复与无竞态 Fetch Long-Poll

> 吞吐跑赢竞品只是第一步；一个流式存储引擎能不能进生产，取决于两件更基础的事：**进程被 `kill -9` 后已 ACK 的数据丢不丢**，以及**低流量真实消费者连上来会不会把 Broker CPU 跑满**。本文记录 Borges 补齐这两块 P0 底座的设计取舍、实现细节，以及用官方 Apache Kafka 4.x Java 客户端完成的真实 `SIGKILL` 恢复验收。

---

## 1. 为什么必须把 WAL 崩溃恢复与 Fetch Long-Poll 放在多节点集群之前？

在进入多 Broker 网络集群之前，我们把下一阶段的 6 个候选方向提交给多模型做独立 ROI 评审，最终得出高度一致的结论：
- **先补单机持久化与消费语义闭环，再上多节点复杂度**：如果 Broker 在单机重启时无法重放本地 `O_DIRECT | O_DSYNC` WAL 里尚未上传 S3 的数据，那么前面为 `DirectSync` 付出的磁盘同步代价就形同虚设；同样，如果 `Fetch` 在追平水位时立刻返回空包，官方 Java `KafkaConsumer` 会在空闲时死循环发起海量空请求打满 CPU。
- **明确放弃过早微优化**：`io_uring` `SQPOLL` / Registered Buffers 与盲目 S3 预取在当前 4 核 `117 MiB/s` 写、`819–978 MiB/s` S3 冷读水位下属于负收益或过早优化，全部延后。

---

## 2. WAL 启动期崩溃恢复：26 字节自描述信封 + 水位去重

### 2.1 遇到的真实问题
`borges-wal` 此前已经实现了按 16 字节帧头（`magic + len + crc32c + generation`）扫描恢复的 `recover_wal_frames`，但在集成到 `borges-broker serve` 时发现一个关键缺口：WAL 层写入的只是裸 Kafka `RecordBatch` 字节流，**不包含 `topic` 和 `partition` 信息**——重启时即使把所有合法帧从 4 个 WAL 分片文件里扫出来，存储层也不知道每一帧属于哪个主题、哪个分区！

### 2.2 设计决策与取舍
我们在 `crates/borges-storage/src/lib.rs` 中为每次合并写入的 WAL 负载封装了一层极简 **26 字节自描述信封**：

```
[magic: 4B = 0xB06E_5E01][topic_len: 2B][partition: 4B][base_offset: 8B][end_offset: 8B][topic_bytes][RecordBatches...]
```

> **决策理由（为什么在 WAL 负载层加 26 字节信封，而不是单独维护一份本地索引文件？）**
> - **放弃方案（独立本地索引文件）**：引入“WAL 数据文件 + 索引文件”双写一致性问题，崩溃瞬间极易出现 WAL 写了但索引没刷盘的错位。
> - **最终选择**：26 字节信封直接随 `RecordBatch` 一次 `io_uring` `DirectSync` 落盘，零额外系统调用、零额外 `fsync`、4 KiB 批次开销 `< 0.7%`，天然原子一致。

### 2.3 启动恢复执行顺序（防覆盖与防重复）
1. **先扫盘，再开新代际 WAL**：在 `borges-broker serve` 中，必须在调用 `WalBackend::open_with_options(...)`（开启新一轮 WAL 写入）**之前**，先调用 `borges_wal::recover_all_shard_frames(&wal_path, wal_shards)` 扫描主文件、所有 `.s1..s{N-1}` 分片及 `.jumbo` 通道，遇零填充、旧代际号或尾部撕裂写即安全停止；
2. **按 `(topic, partition)` 归组排序 + `MetaStore` 水位去重**：在 `StorageManager::replay_recovered_frames` 中读取 `MetaStore` 已提交的 `next_offset`，自动跳过所有 `end_offset <= committed_watermark` 的旧帧（防止“S3 与元数据已提交、WAL 还没轮转就崩溃”造成的重复重放）；
3. **恢复水位并主动补刷 S3**：将未刷盘帧重放进 `TailCache`、同步推进 `next_offset` 与 `hwm` 通道；若开启了 S3 分层，立刻调用 `flush_streamsets().await` 将恢复的数据持久化到对象存储，随后才打开 TCP 监听对外提供服务。

---

## 3. 无竞态 `Fetch` Long-Poll：为什么选 `watch::channel<i64>` 而不是 `Notify`？

> **概念补充**：真实 Kafka 消费者（如 Java `KafkaConsumer`、Flink、Arroyo）在追平最新消息后，会在 `FetchRequest` 中携带 `max_wait_ms`（如 500 ms）和 `min_bytes = 1`。Broker 在无新数据时应“挂起等待”，一旦有新写入立即唤醒返回，超时才返回空包，避免客户端空转打爆 CPU。

在 `crates/borges-storage/src/lib.rs` 与 `crates/borges-broker/src/lib.rs` 中，我们为每个 `PartitionHandle` 内置了一路 **`tokio::sync::watch::channel<i64>`**（实时广播分区的最新 `high_watermark`）：

> **决策理由（为什么用 `watch::Receiver<i64>` 而不是 `tokio::sync::Notify`？）**
> - **放弃方案（`tokio::sync::Notify`）**：`notify_waiters()` 不缓存唤醒许可，如果业务代码先查 `hwm` 再 `await notified()`，期间插入的 `Produce` 会造成**丢失唤醒（Lost Wakeup）**，消费者被迫白等整整 `max_wait_ms`；且单测极难复现。
> - **最终选择（`watch::channel<i64>`）**：
>   1. **构造级零丢失唤醒**：`*hwm_rx.borrow_and_update() <= fetch_offset` 与 `hwm_rx.changed().await` 配合，中间发生任何写入都会立刻触发下一次 `changed()`；
>   2. **空闲期零 `PartitionActor` 邮箱开销**：读 `high_watermark()` 纯内存无锁读取，追平时直接挂起，完全不给 `PartitionActor` 发消息；
>   3. **多分区天然组合**：对多分区 `Fetch`，直接用 `futures::future::select_all` 并发等待所有分区的 `changed()`，任意分区来新数据立刻唤醒；
>   4. **严格边界保护**：`max_wait_ms` 钳位在 `[0, 30_000]` ms；当 `fetch_offset > high_watermark` 时立刻返回 Kafka 标准错误码 **`OFFSET_OUT_OF_RANGE (1)`**，不再静默返回空包掩盖客户端 Bug。

---

## 4. 真实端到端验收：官方 Kafka 4.x Java Client + `kill -9` 硬断电测试

除了 14 项工作区单元测试（包含新增的 `fetch_long_poll_wakes_immediately_on_produce_and_rejects_out_of_range` 与 `wal_crash_recovery_replays_unflushed_records_without_duplicates`），我们直接用 **Apache Kafka 4.x 官方 Java 工具链** 对 `DirectSync` 4 分片 `io_uring` WAL 执行了真实 `SIGKILL` 硬断电测试：

1. **写入阶段**：`kafka-producer-perf-test.sh` 使用生产默认参数（`acks=all`、`enable.idempotence=true`、`compression.type=zstd`，4 分区）写入 **50,000 条** 512 B 记录：
   - 吞吐：`61,881–76,569 records/sec`（`30.2–37.4 MB/s`），P50 `4–6 ms`，P99 `15–26 ms`，0 报错；
2. **硬崩溃**：直接对 Broker #1 执行 `kill -9`（无任何优雅关闭或 S3 刷盘）；
3. **重启恢复**：在同一 WAL 目录重启 Broker #2：
   - 日志确认：`replayed unflushed WAL batches on startup replayed_batches=941`（**~28 ms 完成全分片恢复**）；
4. **消费校验**：`kafka-consumer-perf-test.sh` 消费并校验：
   - **`data.consumed.in.nMsg = 50000`（50,000 / 50,000 零丢失、零损坏）**，Fetch 阶段耗时 **209 ms**（`239,234 msgs/sec`，`116.8 MB/s`）。
