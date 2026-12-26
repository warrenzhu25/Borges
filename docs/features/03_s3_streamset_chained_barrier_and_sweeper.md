# Feature 03：并发上传与有序提交——Borges 的 Streamset 设计

把消息队列搬到对象存储（S3）上，最容易掉进两个互相拉扯的陷阱：如果每个分区各自发 S3 PUT，上千个分区每秒就能制造数万次小对象上传，推高 API 账单并触碰对象存储前缀限流；反过来，如果把所有分区打包进共享对象并串行上传，云上约 50 毫秒一次的 S3 RTT 又会把吞吐锁死在很低的水平。

但 Streamset 真正的难点并不在于把多个分区的数据塞进同一个对象，而在于**协调三个彼此独立的时刻：对象何时上传成功，元数据何时对读者可见，以及旧数据何时可以安全删除。** 并发上传解决吞吐问题，有序提交解决可见性问题，垃圾回收则必须证明一个对象不再被任何读者或未来的提交所需要。这三个问题彼此相关，却不能用同一个完成信号代替。

这篇深度剖析直接对照当前主线源码（`crates/borges-storage/src/streamset.rs`），把 Borges 的多分区打包、并发上传与链式提交屏障、字节预算背压以及两阶段回收拆解清楚，同时记录我们在本次三方审计中挖出并已修复的 4 个真实漏洞，以及目前仍保留的架构边界。

---

## 一、实现全景：从打包上传到安全回收

### 1. 本地对象键生成与 256 种十六进制前缀

每次刷盘都需要一个唯一的对象键。早期常见做法是向 Raft 请求全局自增编号，但那会给每次刷盘平白增加一趟共识往返。Borges 在 `next_local_streamset_key()` 中改为完全本地生成：

- 首次调用时通过 `OnceLock` 惰性初始化 `PROCESS_NONCE`（取当前纳秒时间戳截断为 `u64`，异或左移 32 位后的进程 PID）；
- 每次刷盘原子递增 `LOCAL_SEQ` 并附带当前纳秒时间戳；
- 将 `proc_id` 与 `seq` 通过两个 64 位混洗常量混淆后取高 8 位异或低 8 位，生成 `00..ff` 共 256 种两位十六进制前缀（完整格式见文末附录）。

这样既省掉了一趟发号 RTT，又通过分散的前缀降低了热点与集群规模下的前缀限流概率。

### 2. 跨分区连续偏移切段与零拼接 `PutPayload`

当 `flush_batches` 收到一批跨主题、跨分区的 `PendingBatch` 后，会先按 `(topic, partition, lease_epoch)` 三元组归类进有序 `BTreeMap`：

- 每组内按 `base_offset` 排序，并按 `prev.next_offset == b.base_offset` 切分成若干严格连续的偏移段（contiguous runs）。这样即使某分区中间存在偏移断层，或者同一批里混入了不同租约世代的批次，都不会生成跨越空洞的错误 `SegmentEntry`，租约世代也得以原样透传给 `MetaStore` 做围栏校验；
- 对每个连续段提取 Kafka v2 RecordBatch 字节 `35..43` 中的最大时间戳 `maxTimestamp`（若为非正数则回退为当前系统时间），收集该段关联的 `producer_update`，并记录它在共享对象里的 `(byte_offset, byte_len)`；
- 所有分区的 `Bytes` 切片直接通过 `PutPayload::from_iter(chunks)` 组装成一次 S3 PUT 请求，打包层复用已有的 `Bytes` 切片，避免为整块 Streamset 额外分配并拼接连续内存。

### 3. 并发上传与链式提交屏障（Chained Commit Barrier）

为了让多个在飞 S3 PUT 并发执行、同时保证元数据提交按派发顺序进入 `MetaStore`，`flusher_loop` 维护了一把容量 `max_in_flight`（默认 `16`）的并发许可信号量 `sem`，以及一条单向传递的完成链 `prev_commit_done: Option<oneshot::Receiver<()>>`。

用三个依次派发的任务 A、B、C 来理解这条链最直观：

- 主循环派发 A、B、C 时，把 A 的完成信号交给 B，把 B 的完成信号交给 C；
- A、B、C 并发执行 `store.put`，各自携带 `put_attempt_timeout`（默认 15 秒）单次超时，最多尝试 `MAX_PUT_ATTEMPTS = 6` 次（即 5 次重试）；遇到包含 `503` 或 `SlowDown` 的错误时，退避上限乘以 3 倍；
- 无论 PUT 最终成功还是 6 次耗尽失败，任务在释放自己的完成信号之前，**都必须先 `prev.await` 等待前序屏障完成**。这样即使中间任务 B 提前失败，任务 C 也绝不会越过仍在慢速上传的任务 A 提前进入 `commit_streamset`；
- 上传成功并穿过前序屏障后，任务通过 `spawn_blocking` 调用 `meta.commit_streamset(&commits)`，提交成功后才通过 `flushed_watermark.fetch_max(next_offset, Ordering::Release)` 尝试推进热尾缓存的安全淘汰水位，并唤醒 --ack s3 的同步等待者 `ack`。

当外部调用 `flush_now()`（例如优雅停机排空）或通道关闭时，主循环先调用 `sem.acquire_many(max_in_flight)` 等所有在飞任务结束，再内联刷出最后积压的 `pending` 批次，并且会在 `flush_now()` 中检查历史后台任务是否记录过失败错误，避免返回虚假的 `Ok`。

### 4. 自适应攒批与 RAII 字节预算背压

当对象存储变慢或出现短时黑洞时，如果任由上游无节制塞入内存队列，Broker 很快会 OOM。Borges 采用了两层背压配合：

- **RAII 字节预算许可（`ByteBudgetPermit`）**：每个 `StreamsetFlusher` 维护一把总容量 `max_buffered_bytes`（默认 `128 MiB`，钳制在 `u32::MAX` 与 `Semaphore::MAX_PERMITS` 以内）的信号量。单批载荷超过预算上限会被直接拒绝；合规批次必须在同一个 `enqueue_timeout`（默认 10 秒）截止时间内依次拿齐字节许可并写入容量 `32,768` 的命令通道。拿到的许可装进 `ByteBudgetPermit` 一路随批次进入上传任务，无论成功、失败还是取消，Drop 时都会自动归还许可并扣减 `buffered_bytes`，保证零许可泄漏。
- **许可感知的自适应攒批**：在 `flusher_loop` 的 `tokio::select!` 中，当触发条件满足（普通写入达 `max_bytes`、--ack s3 同步写入达 `sync_flush_bytes` 或 `sync_coalesce_window` 默认 `min(flush_interval, 15ms)` 到期、或周期 `ticker` 触发）但所有 `max_in_flight` 许可均被占满时，主循环不会停摆，而是同时监听“等待许可释放”与“继续接收新批次”（直到 `pending_bytes` 达到 `hard_cap = max_bytes * 8`），把背压期间的新写入自然合并进更大的下一趟对象。

### 5. 常规两阶段 GC 与 Fail-Closed 孤儿清扫

共享对象的回收由两条通过元数据状态协同的路径共同完成：

**常规两阶段 GC（`run_streamset_gc_once`）** 回收曾被元数据引用、如今因保留策略或 Lakehouse 压实而引用计数归零的对象。阶段一在 Raft 状态机里将对象移入 `pending_gc_objects` 并写下宽限期 `delete_after_ms`；阶段二列出到期对象后，在真正调用 `store.delete` 前，对所有构建（包括 Debug 与 Release）无条件再次查询 `meta.is_object_referenced(&key)`。一旦发现仍有活分区引用，立即跳过并计入 `skipped_live_ref`；删除时将 `NotFound` 视为幂等成功，最后调用 `meta.complete_gc_objects` 清理墓碑。

**Fail-Closed 孤儿清扫器（`run_orphan_s3_sweeper_once`）** 负责寻找“上传 S3 成功、但在提交 Raft 前崩溃或被围栏拦截”的孤儿 `.bst` 对象。它靠两道护栏降低误删风险：第一是年龄护栏，拒绝 `min_age < 1ms` 的非法配置，并跳过缺失时间戳（`last_modified == 0`）或年龄不足 `min_age` 的对象，保护在飞的 --ack s3 与 --ack wal 上传窗口；第二是元数据 Fail-Closed 护栏，按对象生命周期单向推进顺序依次查询 `is_object_referenced` 与 `is_object_pending_gc`，任何元数据查询错误都会直接中止清扫，绝不在失联时盲删。

---

## 二、为什么这样实现？而不是更简单的替代方案

- **为什么用“并发上传 + 链式提交屏障”，而不是串行上传？** 在 50ms RTT 的对象存储上，理想串行上限仅约 20 PUT/s，16 路并发可将上传并行度拉高至理论约 320 PUT/s；同时在正常路径上保留提交有序性，避免分区偏移乱序。
- **为什么同一次刷盘的重试要复用对象键，而不同刷盘要使用不同对象键？** 同一次刷盘在 PUT 超时重试时，前一次请求可能已经在服务端落盘，复用同一对象键做幂等覆写可以避免凭空制造额外孤儿对象；而不同刷盘使用独立对象键，则避免了并发刷盘或僵尸 Broker 互相覆盖。此外，`commit_streamset` 失败时故意不立刻 `store.delete`，因为提交超时并不代表 Raft 未达成多数派，统一交由后续孤儿清扫器按安全窗口兜底。
- **为什么用字节信号量而不是固定消息条数做背压？** 1,000 条 100 字节消息与 1,000 条 1 MiB 消息的内存占用差了一万倍，按字节计费配合 RAII 才能准确把控在途数据量。

---

## 三、本次三方审计挖出并已修复的 4 个真实 Bug

在逐行对照 `crates/borges-storage/src/streamset.rs` 做三方模型 High 审计时，我们挖出了 4 个真实缺陷，并已在定稿前拆成 2 个独立原子 commit 全部修复：

1. **链式提交屏障在中间任务 PUT 失败时确定性断链（已修复）**：旧实现里，当任务 A 慢速上传、任务 B 的 PUT 6 次失败时，B 在 `flush_batches` 里提前 `return Err`，根本没有执行 `prev.await` 就触发了外层的 `commit_done_tx.send(())`，导致任务 C 直接越过尚未完成的任务 A 进入 `commit_streamset`。现已改为无论 PUT 失败还是超时，返回前都必须先 `prev.await` 等前序屏障完成，并新增确定性单测锁死这一不变量。
2. **`FlushNow` 与关机排空吞掉后台上传失败（已修复）**：旧 `flush_now()` 用 `sem.acquire_many` 等完在飞任务后，如果 `pending` 为空就直接返回 `Ok`，完全吞掉了前序后台任务的失败；关机路径更是直接 `let _ =` 丢弃最后一批的错误。现已新增 `last_async_err` 记录后台错误并在 `FlushNow` 中显式透传，关机失败时输出 `error!` 日志。
3. **超限单批绕过字节预算且 `tx.send` 不受超时约束（已修复）**：旧 `enqueue` 将大于 `max_buffered_bytes` 的批次截断为 `max_buffered_bytes` 放行，既低估内存又造成信号量队头阻塞；且 `tx.send().await` 位于 `timeout` 之外，在通道满载时可能无限挂起。现已改为超限直接拒绝、钳制信号量容量防 `u32::MAX` 截断，并让许可申请与通道发送共享同一个 `deadline`。
4. **孤儿清扫器缺少零时间戳与零年龄保护（已修复）**：若兼容 S3 存储返回缺失/纪元零的 `last_modified`，或误传 `min_age = 0`，旧逻辑会把刚上传的对象当成陈旧孤儿直接删除。现已对 `min_age < 1ms` 直接报错拒绝执行，并对 `last_mod_ms == 0` 默认 fail-closed 跳过。

---

## 四、当前仍保留的架构级边界

修完上述 4 个 Bug 后，这条链路上仍有四项需要清醒认知的架构权衡：

1. **孤儿清扫与迟到提交的严格互斥仍依赖外部前提**：目前 `streamset.rs` 尚未强制 `commit_deadline`，且 `spawn_blocking` 里的 `commit_streamset` 没有超时控制。如果某个任务在 PUT 完成后因前序阻塞或 Raft 停顿超过 `min_age`，仍存在被清扫器误判删除后才提交悬空指针的理论窗口；最彻底的演进方案是在 Raft 状态机中引入 `MarkOrphan(key)` 先标记再物理删除，或强制 `commit_deadline` 围栏配合 Leader 线性一致读。
2. **全局链式屏障的跨分区尾延迟耦合与失败恢复**：当前所有分区共用一条全局屏障链，若任务 A 的 S3 PUT 遇到长尾超时，会拖慢后续无关分区的提交；同时 `commit_streamset` 对瞬时 `NotLeader` 暂无内置重试，--ack wal 后台失败后的数据兜底依赖本地 WAL 重放而非 flusher 内置重入队。未来高并发演进可将全局链拆分为按分片/按分区的独立屏障。
3. **PUT 退避窗口偏短与伪抖动**：当前 5 次重试的总退避窗口仅约 0.31 秒（命中 `503` 约 0.93 秒），且退避种子由对象大小和尝试次数决定性算出（超时分支无抖动），对权限类永久错误也未区分快速失败。面对持续数秒的云端 S3 限流，后续应接入真随机 Full Jitter、结构化错误分类与可配置退避上限。
4. **容器环境对象键唯一性增强**：在 Kubernetes 中多数 Pod 的进程 PID 均为 1，当前 `PROCESS_NONCE` 仅混入时间与 PID，后续可混入 `broker_id` 或 128 位 CSPRNG 随机数彻底消除极低概率的时钟对齐碰撞。

---

## 附录：对象键格式与核心测试清单

对象键格式模板（混洗常量 `0x9e37_79b9_7f4a_7c15` 与 `0xbf58_476d_1ce4_e5b9`）：
`streamsets/{shard:02x}/seg-{proc_id:016x}-{seq:016x}-{ts:032x}.bst`

核心测试清单（位于 `crates/borges-storage/src/streamset.rs`）：
- 256 路高熵十六进制分片前缀分布：`streamset_key_has_high_entropy_shard_prefix`
- S3 5 秒黑洞下字节预算背压与恢复零泄漏：`streamset_byte_budget_bounds_memory_and_recovers_after_s3_blackout`
- 跨租约世代隔离与非连续偏移切分：`streamset_flush_rejects_cross_epoch_bypass_and_splits_gaps`
- 中间任务 PUT 失败时链式屏障传递性验证：`streamset_chained_barrier_survives_middle_put_failure`
- 孤儿清扫器年龄保护、非 `.bst` 忽略与元数据错误 Fail-Closed：`orphan_s3_sweeper_deletes_aged_orphans_and_preserves_inflight_and_live`、`orphan_s3_sweeper_fails_closed_on_metadata_error`、`orphan_s3_sweeper_ignores_non_bst_objects`

确定性仿真测试（位于 `crates/borges-storage/src/dst.rs`）：
- 两阶段 GC 与慢冷读/在飞上传竞态：`dst_scenario_7_two_phase_gc_vs_slow_cold_fetch_and_inflight_upload`
