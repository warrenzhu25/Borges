# Feature 04：三层冷热读取——Actor 内规划、Singleflight 去重与 Parquet 回放

在存算分离的消息队列里，消费流量天然分成三种截然不同的形态：实时追尾消费（读最新几毫秒的内存热尾）、故障切换或消费组回溯时的温数据读取（读对象存储里的原始 Streamset 分段），以及原始分段被 GC 后的历史冷读（直接从 Lakehouse Parquet 列存重建 Kafka 记录）。

三层读取最难的地方，并不是从三个不同的位置取回数据，而是**证明哪些数据已经被连续读取**。假设消费者从偏移 0 开始回放：Parquet 保存了前 100 条记录，S3 温层保存了接下来的 100 条，内存热尾从偏移 200 开始。如果一次 Parquet 读取因预算限制只返回了前 50 条，下一次读取的位置必须是 50，而不是 200——哪怕热尾已经准备就绪，Broker 也绝不能越过尚未读取的历史数据。

换句话说，**读路径的 `cursor` 和写路径的 `watermark`，本质上都是对连续数据覆盖范围的承诺。两者都不能凭下一层的起点或当前看到的最大偏移量来盲目推进。**

这篇深度剖析对照当前主线源码（`crates/borges-storage/src/lib.rs` 与 `crates/borges-lakehouse/src/lib.rs`），完整拆解 Borges 的三层读取架构，以及我们在本次三方审计中挖出并已修复的 6 个真实 Bug 与当前仍保留的边界。

---

## 一、实现全景：Actor 内规划、I/O 外置执行

### 1. 分区 Actor 内做纯内存规划（`PlanFetch`）

每个分区由独占的 `partition_actor_loop` 管理本地热尾状态，内部状态本身无须锁保护。当 `PartitionHandle::fetch` 发送 `PlanFetch` 时，Actor 只做内存级判定，绝不在 Actor 协程内等待 S3 或 Parquet I/O，从而避免慢冷读直接占用分区 Actor 阻塞同分区的并发写入：

- **热路径（`FetchPlan::Hot`）**：只要 `fetch_offset >= tail_start`、`fetch_offset >= next_offset`（例如热尾为空时在 HWM 处长轮询）或未启用共享元数据，直接短路走热路径。命中热尾时按 `next_offset` 调用 `partition_point` 二分定位；单批次命中时零拷贝克隆 `Bytes` 引用返回，多批次命中时按实际字节数 `reserve(add_bytes)` 拷出。
- **冷路径（`FetchPlan::Cold`）**：只有当 `fetch_offset < tail_start` 且小于 `next_offset` 时，Actor 才拍下当前 `high_watermark`、`tail_start` 以及受 `max_bytes` 限制的热尾前缀快照并返回，把后续温 S3 与冷 Parquet I/O 全部交给调用方协程在 Actor 之外执行。

### 2. 物理隔离的 `WarmSegmentCache` 与接管预热

为了防止历史回溯瞬间把实时追尾缓存冲刷干净，热尾缓存 `TailCache` 与温段缓存 `WarmSegmentCache` 做了严格的物理隔离：

- `WarmSegmentCache` 挂在 `PartitionHandle` 上，键为 `(object_key, byte_offset, byte_len)`，内部用 `HashMap` 做 O(1) 查找配合 `VecDeque` 做 FIFO 淘汰，持锁临界区极短且绝不跨 `.await`；
- 每个分区上限 `8 MiB`，同时受全进程共享的原子全局预算 `MAX_GLOBAL_WARM_CACHE_BYTES = 256 MiB` 约束，分区销毁时在 `Drop` 中归还所占全局字节数；
- 无状态 Broker 刚接管带有历史分段的分区时，`PartitionHandle::spawn` 会派生一个尽力而为的后台预热任务：检查最近 2 个已提交分段，在累计 `4 MiB` 预算内预热 0–2 个分段，并走同一套 `S3Singleflight` 降低首次回溯延迟。

### 3. 去重与取消可恢复的 `S3Singleflight`

当多个消费组同时回溯同一个未命中温缓存的 S3 分段时，`fetch_cold_and_merge` 通过 `join_all` 并发发起所有未命中分段的读取，并统一路由进 `S3Singleflight`（并发信号量上限由调用方注入，`StorageManager` 默认配置为 `32` 路）：

- 第一个到达的请求成为 **Leader**，在 `in_flight` 表里登记 `watch::channel(None)` 后申请信号量并发起一次 `store.get_range`；同一时段抵达的重叠请求成为 **Follower**，直接 `rx.wait_for(|v| v.is_some()).await` 共享这一次 S3 GET；
- Leader 安装了一个 RAII 守卫 `InFlightGuard`。在异步 Rust 中，如果 Leader 的 Future 在中途被取消或 panic，Drop 会先清理 `in_flight` 登记、再释放 `watch::Sender`，使等待中的 Follower 立刻收到错误返回上层（由调用方决定重试），并保证后续新请求能立刻重新竞选 Leader。它保护的是去重表的可恢复性，而不是吞掉错误。

### 4. 温层连续性约束与 Parquet 冷读回放

在 `fetch_cold_and_merge` 中，温层读取严格以 `tail_start.min(high_watermark)` 为上界，逐段校验 `seg.base_offset <= expected_next`，一旦发现元数据偏移断层立刻停止拼接，绝不静默跳过空洞。当温层已无覆盖 `cursor` 的分段（例如 Phase 1 GC 已摘除指针），或 S3 返回 `NotFound` 时：

- 如果此前已经拼出一段连续的温层前缀，直接返回已有结果，让客户端下一次 `Fetch` 从真实 `cursor` 继续；
- 否则调用 `LakehouseCompactor::cold_fetch_from_parquet`：读取 `lakehouse/{topic}/metadata/current.snapshot.json`，筛选 `partition` 匹配且 `max_offset >= fetch_offset` 的候选 Parquet 文件，按各文件的 `min_offset` 升序排列后依次读取；
- 候选 Parquet 文件的解码、行过滤与单文件内按偏移排序卸载到独立 `rayon` 线程池（`borges-lakehouse-cpu-{i}`），保留 `_partition`、`_offset`、`_timestamp`、`_key`、`_value` 五列（其中 `_key`/`_value` 保留 `Option` 空值语义），再由异步调用方通过 `build_single_record_batch_full` 重建合法的 Kafka `RecordBatch` v2 直接返回，绝不盲目拼接热尾。

---

## 二、为什么这样实现？而不是更简单的替代方案

- **为什么把 `TailCache` 和 `WarmSegmentCache` 物理拆开？** 历史回溯一次可能扫过几百 MiB 冷数据；若共用同一个 LRU，一个慢消费者做全量回放就会把实时热尾全部挤出内存，让所有实时追尾消费者集体掉进 S3 冷读。
- **为什么 Parquet 编解码放进独立 `rayon` 线程池，而不是直接用 Tokio `spawn_blocking`？** Zstd 压缩与 Arrow/Parquet 列式编解码属于重 CPU 计算，固定线程数的独立 `rayon` 池能有效限定压实与冷读的并行度，减少对网络调度和 Raft 心跳的抢占。

---

## 三、本次三方审计挖出并已修复的 6 个真实 Bug

在逐行对照 `crates/borges-storage/src/lib.rs` 与 `crates/borges-lakehouse/src/lib.rs` 做三方 High 审计时，我们挖出了 6 个高危缺陷，并已在定稿前拆成 2 个独立原子 commit 全部修复：

1. **Parquet 兜底后无条件 `cursor = tail_start` 导致跳洞或重复（已修复）**：旧代码在 `cold_fetch` 返回非空字节后把 `cursor` 直接设成 `tail_start`，且用 `max_bytes.saturating_sub(out.len()).max(1024)` 强行超预算读取。一旦 Parquet 因 `max_bytes` 截断或中间仍有未压实温 S3 分段，后续拼接 `tail_batches` 会制造致命偏移空洞。现已删除 `.max(1024)` 与 `cursor = tail_start`，冷读结果直接返回，并新增回归单测锁死。
2. **温层缺少 HWM 上界与段间连续性校验（已修复）**：旧循环只校验了首段 `selected[0].base_offset > cursor`，未限制 `high_watermark` 上界，也未检查后续段之间是否存在偏移空洞。现已统一按 `tail_start.min(high_watermark)` 截断并逐段校验连续性。
3. **空热尾 HWM 长轮询误入冷路径（已修复）**：当 `TailCache` 为空时 `tail_start = i64::MAX`，连在 `next_offset` 处追尾的请求也会落进 `FetchPlan::Cold` 白白查询 `MetaStore`。现已在 `PlanFetch` 增加 `fetch_offset >= next_offset` 短路。
4. **`compact_and_gc_cycle` 中 `dry_run` 未拦截 `prune_segments` 且宽限期提前缩水（已修复）**：旧实现仅把 `dry_run` 传给了 Phase 2 删除，Phase 1 的 `prune_segments` 仍然真实修改元数据；且 `delete_after_ms` 在压实开始前计算，慢压实会吃掉宽限期。现已改为 `dry_run` 跳过 Phase 1 剪枝，并在所有压实完成后重新取 `now_ms` 计算宽限期。
5. **`rayon` 线程池内 5 处 `downcast_ref().unwrap()` 可直接 abort 整个 Broker（已修复）**：`rayon::ThreadPool::spawn` 默认在 panic 时直接终止进程。现已将 5 处列类型强转全部改为可传播的 `.context()?` 错误返回。
6. **Parquet 文件名缺乏唯一后缀与候选文件未按 `min_offset` 排序（已修复）**：旧文件名仅用 `part-{next_snap_id:016x}.parquet`，并发压实时会直接互相覆盖数据文件；冷读候选列表也未按 `min_offset` 排序。现已为 Parquet 文件名追加进程与时间戳混洗 nonce，并在冷读时按 `min_offset` 升序排列。

---

## 四、当前仍保留的架构级边界

修完上述 6 个 Bug 后，这条三层读取与 Lakehouse 压实链路仍有四项值得清醒记录的演进空间：

1. **Snapshot 提交尚缺 ETag CAS 条件写**：当前 `current.snapshot.json` 仍使用无条件 `store.put`，在极端 Raft 切主双写窗口下仍可能出现后写覆盖先写快照。后续演进应改为记录 `UpdateVersion` 做 `PutMode::Update` CAS 提交（或在 `MetaStore` 内受 Raft term 围栏保护）。
2. **`WarmSegmentCache` 缺少跨分区淘汰**：每个分区独立持有 `Mutex<WarmSegmentCache>`（上限 8 MiB），若前 32 个冷读分区长期占满 256 MiB 全局预算，后续新分区会无法写入温缓存。未来可演进为进程级分片 LRU/FIFO 缓存。
3. **`S3Singleflight` 的 Leader 取消连带报错与超时边界**：当前 Leader 取消后 Follower 会直接收到错误（未自动重选 Leader），且 `store.get_range` 外层暂无显式超时。更彻底的方案是用独立后台 `tokio::spawn` 承载 `get_range` 与缓存回填并绑定超时，让所有调用方都仅作为订阅者。
4. **Parquet 冷读语义与整文件扫描成本**：当前 Lakehouse Schema 只保留 5 个核心列（不含 Kafka headers、原始批次边界与事务控制批），且冷读会整文件下载 Parquet 后再解码。后续演进可接入 `ParquetObjectReader` 按 RowGroup 统计裁剪、共享 Singleflight，并在压实阶段按字节上限分批写入避免超大积压 OOM。

---

## 附录：核心测试与验证清单

存储层单测（位于 `crates/borges-storage/src/lib.rs`）：
- Singleflight Leader 中途取消防毒化与防 Follower 挂起：`s3_singleflight_leader_cancellation_never_poisons_map_or_hangs_followers`
- Singleflight 瞬时 S3 错误防毒化：`s3_singleflight_transient_error_does_not_poison_future_reads`
- Parquet 冷读截断不跳洞验证：`cold_fetch_truncation_never_jumps_cursor_to_tail_batches`

Broker 与 Lakehouse 集成测试：
- 四种读路径（热尾 / 温 S3 / 温缓存 / Parquet 冷层）自差分等价性：`self_differential_four_read_paths_and_two_write_paths_match_byte_for_byte`（`crates/borges-broker/src/tests.rs`）
- Streamset GC 后透明回退 Parquet 冷读：`unified_fetch_falls_back_to_parquet_after_streamset_gc`（`crates/borges-broker/src/tests.rs`）与 `zero_etl_parquet_compaction_and_cold_replay_after_streamset_gc`（`crates/borges-lakehouse/src/lib.rs`）
- 扩容切换冷读基准：`bench-autoscale-handover`（在 50ms S3 RTT 并发冷读场景下实测温层 `GET_amplification = 1.00x`）
