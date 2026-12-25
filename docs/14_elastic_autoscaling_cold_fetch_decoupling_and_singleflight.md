# 14. 急速扩缩容数据面打磨：冷 S3 读剥离、Singleflight 去重与尾部预热

> **一句话总结**：零数据迁移（Zero Data Migration）不等于零性能抖动（Zero Performance Disruption）。在 50ms 云 S3 RTT 下的实测压测暴露出：新接管分区的无状态 Broker 在冷缓存状态下，一次 50ms S3 `get_range` 会直接在单线程 `PartitionActor` 内把同分区的实时 `Produce` 队头阻塞 **310 倍（0.19ms → 58.91ms）**。通过将冷读彻底剥离出 `PartitionActor`、引入 Broker 级 `S3Singleflight` 并发去重与背压信号量、接管后异步尾部预热以及 `stop-accept → flush → drain` 优雅缩容时序，我们在 50ms S3 RTT 下将冷接管期间的 **Produce P99 压低 18×（58.91ms → 3.28ms）、平均延迟降 9.4×、3 消费组并发冷读 S3 GET 放大比严格锁定 1.00×**。

---

## 一、背景问题：无状态扩缩容为什么仍会引发延迟毛刺？

在共享对象存储架构（Shared-S3）中，新增一个无状态 Data Broker 只需要修改 Raft 元数据里的分区归属（`leader_id` + `lease_epoch`），**不需要像传统 Kafka 那样搬迁数百 GB 本地副本**。但切流瞬间的**本地缓存冷启动**带来了三个真实工程挑战：

1. **冷读队头阻塞（HOL Blocking）**：此前 `fetch_records` 直接在单线程 `PartitionActor` 事件循环内 `await` S3 `get_range`。当新 Broker 刚接管分区、本地 `TailCache`（4 MiB）与 `WarmSegmentCache`（8 MiB）全空时，任意一个滞后消费者的 50ms S3 冷读，会把该分区所有并发 `Produce` 全部卡死 50–80ms。
2. **多消费组并发冷启动惊群（S3 GET Storm）**：如果简单把冷读放到 Actor 外部并发执行，但不做请求合并，3 个消费组同时 miss 同一个分段就会发 3 次完全重复的 S3 `get_range`，直接把 S3 GET 费用放大 3 倍甚至触发 `503 SlowDown`。
3. **优雅缩容写竞态**：此前 `SIGTERM` 直接执行 `flush_streamsets() → drain_self()`，在 `flush` 期间仍有新 `Produce` 写入流入，可能错过最后一轮刷盘。

---

## 二、架构改造（80/20 方案，保持 100% 无状态边界）

我们坚持**不引入重型 Broker 间缓存迁移协议**，用四项轻量机制彻底解决冷切换抖动：

```text
Produce ──► PartitionActor (纯内存 <2µs，绝不碰 S3 I/O) ──► WAL / StreamsetFlusher
Fetch   ──► PartitionActor ──┬─ 热命中 TailCache ──► 零拷贝直接返回
                             └─ 冷读返回不可变 FetchPlan（立即释放 Actor！）
                                      │
                                      ▼ (Actor 外部全并发)
                              WarmSegmentCache (O(1) 共享)
                                      │ miss
                                      ▼
                         S3Singleflight (32 并发信号量 + watch 去重)
                           ├── Consumer Group 1 ──┐
                           ├── Consumer Group 2 ──┼──► 仅 1 次 S3 get_range！
                           └── 后台尾部预热任务 ───┘
```

1. **冷读剥离出 `PartitionActor`**（`crates/borges-storage/src/lib.rs`）：
   - `PartitionCmd::Fetch` 改为 `PartitionCmd::PlanFetch`。Actor 内部只在微秒内返回 `FetchPlan::Hot(FetchResult)` 或 `FetchPlan::Cold { high_watermark, tail_start, tail_batches }`，**零 S3 / Parquet 网络等待**。
   - 真正的 S3 `get_range` 与 Parquet 冷读全部在 Actor 外部的 `fetch_cold_and_merge` 中并发执行，写入路径再也不受冷读或历史回溯拖累。
2. **Broker 级 `S3Singleflight` 去重 + 并发背压信号量**（`crates/borges-storage/src/lib.rs`）：
   - 按 `(object_key, byte_offset, byte_len)` 合并并发 miss：首个请求作为 Leader 拿信号量（Broker 级上限 32 并发 GET）访问 S3，其余并发消费者作为 Follower 通过 `tokio::sync::watch` 零拷贝共享同一次回包，并回填共享 `WarmSegmentCache`。
3. **接管后轻量级异步尾部预热（Best-Effort）**：
   - 新 Broker 首次打开已存在历史分段的分区（`!initial_meta.segments.is_empty()`）时，后台异步预读最近 1–2 个尾部段（≤ 4 MiB）进 `WarmSegmentCache`。
   - 因为预热复用同一套 `S3Singleflight`，如果真实消费者在预热未完成前就到了，会直接搭便车共享同一次 S3 GET，**零重复流量、不阻塞切主**。
4. **优雅缩容 `stop-accept → flush → drain`**（`crates/borges-storage/src/stateless_meta.rs`、`crates/borges-broker/src/main.rs`）：
   - 收到 `SIGTERM`/`SIGINT` 后立即调用 `stateless.begin_drain()`（`/readyz` 立刻返回 `503`，新 `Produce` 立刻返回可重试错误码 `6 NOT_LEADER_OR_FOLLOWER`），等待 25ms 让在途写入入队后再执行 `flush_streamsets()` 与 `drain_self()`。

---

## 三、50ms 云 S3 RTT 实测前后对比

使用新增的 `borges-broker bench-autoscale-handover` 子命令（预写 4 分区 × 8 段到 S3 → 启动全新空缓存 Broker #2 接管，背后挂 `50ms + 0..10ms` S3 RTT 模拟 → 同时发起 4 路实时 `Produce` + 3 个消费组共 12 路冷接管 `Fetch`）：

| 指标 | 优化前（Baseline） | 优化后（冷读剥离 + Singleflight + 尾部预热） | 变化 |
|---|---:|---:|---:|
| **实时 Produce 平均延迟** | 2.54 ms | **0.27 ms** | **9.4× 提速（-89.4%）** |
| **实时 Produce P50 延迟** | 0.19 ms | **0.18 ms** | 持平（保持纯内存级） |
| **实时 Produce P99 延迟** | **58.91 ms** | **3.28 ms** | **18.0× 提速（-94.4%）** |
| **实时 Produce P99.9 延迟** | **59.71 ms** | **5.06 ms** | **11.8× 提速（-91.5%）** |
| **冷接管 Fetch 平均延迟（12 消费者）** | 58.90 ms | **43.89 ms** | **-25.5%** |
| **整体冷接管耗时** | 1.22 s | **0.74 s** | **1.65× 提速（-39.3%）** |
| **S3 GET 次数 / 放大比（3 组并发）** | 32 / 1.00×（Actor 串行排队） | **32 / 1.00×（全并发 Singleflight 合并）** | **零惊群风暴** |

---

## 四、复现命令

```bash
cargo build --release --bin borges-broker

# 50ms 云 S3 RTT 下冷接管并发读写压测
./target/release/borges-broker bench-autoscale-handover \
  --s3-rtt-ms 50 --jitter-ms 10 \
  --partitions 4 --consumer-groups 3 \
  --pre-segments-per-part 8 --produce-ops-per-part 200

# 实机 3->4->3 无状态扩缩容 + 优雅 Drain E2E（Kafka 4.x Java 客户端 + SeaweedFS S3）
./benchmarks/run_stateless_autoscale_e2e.sh
```
