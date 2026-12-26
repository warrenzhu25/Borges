# Feature 02：分片 DirectSync 预分配环形池 WAL 与撕裂写恢复

如果说上层网络流水线决定了消息队列能“接住”多少并发，那么本地预写日志（WAL）的设计就直接决定了在强持久化（每批落盘必刷盘）前提下，吞吐的物理天花板在哪里。

在通用云盘和本地 ext4 文件系统上做强持久化 WAL，有三个经典性能杀手：第一是每次追加写触发文件系统元数据扩容（ext4 extent 分配与文件大小更新），导致 `fdatasync` 背后附带沉重的日志提交；第二是所有分区挤在单把文件锁和单条磁盘队列上，偶发的大消息（例如 256 KiB）直接拖垮 512 B 小消息的尾延迟；第三是依赖 Linux Page Cache 做缓冲写再调 `fdatasync`，在高压写入下容易触发内核回写风暴和长尾抖动。

但性能优化只是故事的一半。**预分配解决的是文件增长成本，分片解决的是写入竞争，对齐缓冲解决的是 Direct I/O 的提交约束——它们并不自动构成崩溃一致性协议。** 一个可以安全循环覆写的 WAL，还必须回答三个硬核问题：重启时如何避免旧数据复活？发生短写或 I/O 错误后持久化前缀究竟停在哪里？切段轮转后如何不漏、不乱地恢复？

这篇深度剖析直接对照当前主线源码（`crates/borges-wal/src/lib.rs`），完整拆解 Borges 这套纯 Tokio 之上的双通道分片 WAL 引擎，并坦诚记录本次逐行三方审计中挖出并已修复的 6 个真实 Bug 与目前仍保留的架构边界。

---

## 一、实现全景：从分片双通道到环形段池

### 1. 纯 Tokio 隔离模型与大小包双通道

Borges 采用“主运行态保持纯 Tokio，重磁盘 I/O 卸载到独立 OS 线程”（源码中称为 Option A）的架构，避免了引入双异步运行时的桥接成本。`WalBackend::open_with_options` 启动两类独立的持久化 OS 线程：

- **N 条小包分片通道（`small_shards`）**：每个分片拥有独立的 `crossbeam_channel::bounded(4096)` 队列、独立的 OS 线程和独立的 WAL 文件（主路径、`.s1`、`.s2` 等），遵循“单文件单写者”。写入时若提供 `shard_hint`（存储层传入 `partition` 编号），按 `shard_hint % small_shards.len()` 取模路由；未提供则按原子计数器轮询。
- **1 条大包隔离通道（`jumbo_tx`）**：凡是单批载荷严格大于 `JUMBO_LANE_THRESHOLD_BYTES = 64 KiB` 的写入，直接分流到独立的 `.jumbo` 文件与 OS 线程（队列上限 `1,024`），防止偶发巨型批次挤爆小包分片的 group commit 延迟。

需要注意，当同一个分区既有小于等于 64 KiB 的批次、又有大于 64 KiB 的批次时，它们会分别落入小包分片与 `.jumbo` 两个文件。因此 WAL 层的 `wal_offset` 只是单通道在本次运行内的逻辑偏移，跨通道与跨分区的严格顺序由上层负载中携带的 `(topic, partition, base_offset)` 在重启回放时统一排序并对照 `MetaStore` 水位去重来保证。

### 2. 三种同步策略与 4 KiB 对齐缓冲（`AlignedBuf`）

`SyncPolicy` 提供三种落盘语义：

- `EveryBatch`：普通写加每批 `fdatasync`；
- `DirectSync`：Linux 下以 `O_DIRECT | O_DSYNC` 打开文件，绕过内核 Page Cache 缓冲回写屏障；仅当文件系统返回 `EINVAL`、`EOPNOTSUPP` 或 `ENOSYS`（如 `tmpfs`）时降级为缓冲写加 `fdatasync`，其他错误（如权限或句柄耗尽）直接报错；
- `OsBuffered`：仅写 Page Cache，用于与 Apache Kafka 默认配置做同口径基准对拍。

为了满足 `O_DIRECT` 的对齐约束，WAL 线程内部维护一块手写的 `AlignedBuf`（初始容量 `256 KiB`，按 `4,096` 字节固定对齐单元向系统分配器申请可复用堆内存）。每次 group commit 在收到首条请求后，非阻塞捞取后续请求，直到达到软上限 `MAX_GROUP_COMMIT_REQS = 512` 条或 `MAX_GROUP_COMMIT_BYTES = 2 MiB`（判断在 `try_recv` 之前执行，因此首条或最后一条可能使单批略超 2 MiB）。所有请求编码完毕后，如果开启了 `direct` 模式，调用 `pad_to_sector()` 用零字节补齐到下一个 4 KiB 边界再提交写入。

这里也存在一个清晰的代价权衡：在低并发单条小包场景下，4 KiB 尾填充会引入显著的写放大（例如单独落盘一条 512 B 负载加 16 B 帧头，补齐到 4,096 B 时物理写入放大接近 8 倍）；只有当上层流水线并发把多条小包攒进同一次 group commit 时，4 KiB 填充成本才会被摊薄到接近零。

### 3. 64 MiB 预清零环形段池（`RollingSegmentPool`）

在 ext4 文件系统上，哪怕先调用了 `fallocate`，首次写入“未写过的 extent（unwritten extent）”时内核仍需做元数据转换并刷日志。Borges 在 `open_wal_file_inner` 中对全新的 `DirectSync` 文件用 1 MiB 零块顺序写满 `WAL_SEGMENT_BYTES = 64 MiB` 并 `sync_data()`，把 extent 提前转为已写状态；源码实测注释记录，仅这一步就将 ext4 上 `O_DIRECT | O_DSYNC` 的持久化吞吐从 `11 MiB/s` 提升至 `36+ MiB/s`（约 3.2 倍）。

为了避免 64 MiB 写满切段时卡顿写入线程，每个分片背后挂着一个 `RollingSegmentPool` 后台线程：小包通道总段数为 `clamp(8 / shards, 2, 4)`（含主文件本身，后台额外预分配其余 1–3 个 `.seg000001..` 文件），`.jumbo` 固定 2 段。旧段写满切换后，不删文件也不重新清零，直接回收句柄进环形队列循环复用。这种设计消除的是**稳态下重复整段预清零带来的额外写放大**，而非消除所有层面的写放大。

### 4. `io_uring` 4 深度流水线与 `pwritev` 显式偏移回退

在 Linux 上，`WalMode::Auto` 优先探测 `io_uring`（小分片提交环深度 `256`，jumbo `64`），遇到容器 seccomp 限制时自动降级到阻塞写入线程（虽然函数名沿用 `pwritev_worker_loop`，但实际在 Unix 上调用的是 `FileExt::write_all_at` 显式偏移写，`io_uring` 路径调用的也是合并到连续 `AlignedBuf` 的 `opcode::Write`，并非 scatter-gather `writev`）。

在 `io_uring_worker_loop` 中：

- **队列深度分级**：`EveryBatch` 与降级后的 `DirectSync` 使用 `IO_LINK` 串接具有执行依赖关系的 `Write` 与 `Fsync(DATASYNC)`（注意 `IO_LINK` 提供的是顺序依赖与失败取消语义，不是事务原子性），应用层并发深度保持 `max_qd = 1`；成功启用 `O_DIRECT | O_DSYNC` 的 `DirectSync` 以及 `OsBuffered` 维护 `MAX_IN_FLIGHT_IOS = 4` 个 `IoSlot`，允许最多 4 趟 group commit 同时在内核队列中并行飞驰；
- **提交序 ACK 与失败毒化（Lane Poisoning）**：每个 `IoSlot` 的 `user_data` 编码为 `(slot_idx << 1) | is_fsync`，既区分 `Write` 与 `Fsync` 的完成事件，又严格核对 `Write` 的返回字节数必须等于 `expected_write_len`（拦截短写）。`reap_ready_cqes` 按 `slot.seq == next_ack_seq` 递增顺序唤醒 `oneshot`；一旦任意槽位遇到负错误码或短写，整条通道立即进入 `poisoned_err` 状态，所有后续在飞与新到达的写入一律 fail-closed 报错，绝不越过损坏空洞给后续批次返回 `Ok`；
- **安全切段排空**：本段剩余空间不足时，先排空全部在飞 `in_flight_count`（遇到 `EINTR` 自动重试；遇到不可恢复错误则毒化通道并严禁回收旧文件描述符），确认内核不再引用旧文件后再从段池切段并递增 `generation`。

### 5. 16 字节帧格式与对齐撕裂写恢复

每条 WAL 记录采用小端序编码，布局如下：

- 偏移 `0..4`：魔数 `WAL_FRAME_MAGIC = 0xB06E_5A01`（磁盘字节 `01 5A 6E B0`）；
- 偏移 `4..8`：`payload` 字节长度（不含帧头）；
- 偏移 `8..12`：CRC32C 校验和，覆盖 `generation` 4 字节与完整 `payload`（不含魔数与长度字段）；
- 偏移 `12..16`：`generation` 32 位世代号；
- 偏移 `16..16+len`：原始 `payload` 字节。

举一个具体例子说明恢复扫描如何工作：假设 `DirectSync` 在偏移 `0..116` 写了第 1 帧（`gen=4`），随后用零字节补齐 `116..4096`，在偏移 `4096` 写入第 2 帧（`gen=4`），而偏移 `4300` 处还残留着上次环形复用遗留的 `gen=3` 旧帧。重启调用 `recover_wal_frames` 时，扫完第 1 帧停在 `pos = 116`，发现当前不在 4 KiB 边界上且 `116..4096` 全为零，于是探测偏移 `4096` 命中合法魔数后继续读出第 2 帧；接着读到 `pos = 4300` 发现 `frame_gen (3) != expected_gen (4)`，立刻停止并返回前 2 帧。

---

## 二、为什么这样实现？而不是更简单的替代方案

- **为什么选“纯 Tokio + 独立 WAL OS 线程”，而不是迁移到 Thread-per-Core 异构运行时？** Kafka 控制面、OpenRaft、对象存储 SDK 和 TLS 生态全部深度绑定 Tokio。把同步落盘隔离在独立 OS 线程上，既保住了标准 Tokio 生态，又能直接驾驭 `io_uring` 与 `O_DIRECT | O_DSYNC`。
- **为什么不每写满 64 MiB 就创建新文件并删除旧文件？** 在云盘和本地 ext4 上，持续新建并清零 64 MiB 文件会带来 2 倍稳态写入放大和周期性文件系统元数据抖动；环形复用把一次性的清零开销摊平到了启动阶段。
- **为什么小包按分片走多文件，大包单独走 `.jumbo`？** 如果把 256 KiB 大包和 512 B 小包混在同一个 group commit 队列里，大包不仅会拖慢小包的刷盘延迟，还会迅速撑爆 `2 MiB` 组批阈值，拉高小包分区的 P99 尾延迟。

---

## 三、本次三方审计挖出并已修复的 6 个真实 Bug

在写这篇深度剖析并组织三方模型 High 对照 `crates/borges-wal/src/lib.rs` 全量逐行审计时，我们一共挖出了 6 个高危实现漏洞，并在定稿前拆成 3 个独立原子 commit 全部修完并补齐回归单测：

1. **`DirectSync` 批尾 1–3 字节零填充导致整段后续数据静默截断（已修复）**：当某批未填充长度满足 `len % 4096 ∈ {4093, 4094, 4095}` 时，旧代码直接读 4 字节魔数会跨进下一扇区前几字节，既不是 `0` 也不是 `WAL_FRAME_MAGIC`，直接 `break` 丢弃后面整个 64 MiB 段的数据。同时，旧代码在 `pos % 4096 == 0` 恰好遇到全零空洞扇区时反而会错跳 4,096 字节越过缺失批次。现已改为“仅当严格处于扇区内部（`rem < 4096`）且剩余尾部全为零时才探测下一 4 KiB 边界”，彻底同时根治两个边界 Bug。
2. **`recover_all_shard_frames` 漏扫 `.seg000001..` 轮转段且未按世代排序（已修复）**：旧恢复函数只扫描主文件、`.s1..s{N-1}` 和 `.jumbo`，如果 Broker 在 Mode B 写满 64 MiB 切到 `.seg000001` 后崩溃，轮转段里的未上云数据会完全丢失。现已改为枚举每条通道的基文件与全部 `.seg*` 文件，提取各自 `generation` 后按世代升序回放，且仅忽略 `NotFound` 错误。
3. **重启时 `generation` 恒从 `1` 开始导致旧帧复活（已修复）**：旧实现每次重启打开已有 WAL 文件都从偏移 0 以 `generation = 1` 开始覆写。如果上次运行写了 A、B 两帧（均为 `gen=1`），重启覆写与 A 等长的新帧 C 后崩溃，B 会因同世代且 CRC 合法而被复活重放。现已新增 `next_generation_for_lane`，启动时仅读取各段前 16 字节帧头取 `max_gen + 1` 作为新世代起点。
4. **后续段 `DirectSync` 静默降级丢弃持久化语义，且关闭时误删已有段（已修复）**：旧 `open_wal_file_with_direct` 丢弃了 `direct_enabled` 返回值，且 `open_wal_file_inner` 对所有打开错误无差别降级，一旦 `.seg*` 意外降级为缓冲文件，worker 仍以为是 `O_DSYNC` 而不调 `fdatasync`，静默丢失持久化。同时段池退出时无条件删除了未发送的已有段文件。现已改为仅对 `EINVAL`/`EOPNOTSUPP`/`ENOSYS` 降级、`open_wal_file_with_direct` 对降级直接 fail-closed 报错，并仅删除本次新建的临时段。
5. **`pwritev` 路径的游标漂移与 I/O 错误后继续 ACK（已修复）**：旧代码使用依赖内核游标的 `write_all` 并在写入前推进 `offset`，失败后仍继续服务后续批次，导致恢复在空洞处截断、后续已 ACK 数据全部丢失。现已改用显式偏移的 `FileExt::write_all_at`，并在首次错误后立刻毒化整条通道。
6. **`io_uring` 短写漏检、部分 SQE 入队风险与 `EINTR` 提前切段（已修复）**：旧代码仅检查 `cqe.result() < 0` 且 `Write`/`Fsync` 共用相同 `user_data`，无法发现短写；`Write` 入队成功而 `Fsync` 入队失败可能留下孤儿 `IO_LINK` SQE；切段排空遇到 `EINTR` 会直接 `break` 回收仍在飞的文件句柄。现已全部通过 tagged `user_data`、入队前检查 `sq.capacity() - sq.len() >= expected_cqes`、`EINTR` 重试循环以及通道毒化机制彻底封堵。

---

## 四、正确性边界：当前仍保留的 4 项架构级演进空间

修完上述 6 个 Bug 后，这条 WAL 路径上仍有四项更底层的架构权衡值得诚实记下，供后续演进时按需补强：

1. **环形段池尚未引入对象存储 checkpoint 水位门控**：当前旧段切出后立即调用 `pool.recycle()` 放回池中。在 Mode A（同步等 S3）下写入本身被 S3 节流所以风险极低；但在 Mode B（本地 WAL 先确认、后台异步刷 S3）下，如果 S3 长时间失联且写入量超过 `段数 × 64 MiB`（jumbo 为 128 MiB），环形覆写可能覆盖尚未刷上 S3 的热数据。生产 Mode B 若需容忍超长 S3 断网，需给 `RollingSegmentPool` 增加 `reclaim_up_to(flushed_gen)` 水位门控，满池时向上层施加背压。
2. **`async fn append_sharded` 内调用阻塞式 `crossbeam::send`**：正常负载下 4,096 槽位极难打满，但一旦磁盘彻底卡死导致通道满载，阻塞 `send` 会占用 Tokio worker 线程。后续可切换为 `tokio::sync::mpsc::channel`（async 端 `send().await`，WAL OS 线程端 `blocking_recv()`）。
3. **预清零与新建文件的目录项持久化细节**：新建 WAL 文件后目前尚未对父目录调用 `fsync`，且预清零仅在 `existing_len == 0` 时触发（若清零到一半断电留下半截文件，重启不会补齐到 64 MiB）。后续可改为 `existing_len < WAL_SEGMENT_BYTES` 时补齐，并对父目录补一次 `fsync`。
4. **恢复内存峰值与 `generation` 头部化**：当前 `recover_wal_frames` 一次性 `std::fs::read` 读取整段 64 MiB，大段数启动时瞬时 RSS 偏高；且 `expected_gen` 由首帧推断，若某回收段第一批写入尚未落盘就崩溃，首帧仍是旧世代。更终极的形态是流式分块读取配合独立的 4 KiB 持久化段头（记录单调 `u64` epoch 与起始 LSN）。

---

## 附录：锁死这条路径的核心测试清单

- 三模式基础写入与偏移验证：`wal_append_works_across_modes`（`crates/borges-wal/src/lib.rs`）
- 尾帧负载损坏截断恢复：`wal_recovery_stops_cleanly_at_torn_write`（`crates/borges-wal/src/lib.rs`）
- 6 帧 WAL 全字节前缀穷举截断 + 第 3 帧逐字节位翻转：`wal_exhaustive_byte_prefix_truncation_and_single_byte_corruption`（`crates/borges-wal/src/lib.rs`）
- 4 KiB 扇区零填充、旧世代拦截与精确 EOF 边界：`wal_recovery_handles_sector_padding_generation_wrap_and_exact_eof`（`crates/borges-wal/src/lib.rs`）
- 1–3 字节紧填充穷举与空扇区空洞禁跳验证：`wal_recovery_handles_1_to_3_byte_padding_and_never_skips_empty_sector`（`crates/borges-wal/src/lib.rs`）
- 轮转 `.seg*` 按世代升序恢复与重启世代递增防复活验证：`wal_recovery_reads_rotated_segments_in_gen_order_and_bumps_gen_on_restart`（`crates/borges-wal/src/lib.rs`）
