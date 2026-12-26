# Feature 02：预清零磁盘环形 WAL——为什么每次必 sync 还能快 3 倍？

先明确一个边界：在 Borges 默认的 **`--ack s3`** 模式下，写入完全绕过本地磁盘，根本不碰 WAL；只有当你显式开启 **`--ack wal`**（追求 2–5 毫秒本地刷盘确认，同时接受单机盘损坏可能丢失未上云尾数据）或纯单机无对象存储运行时，才会用到本地 WAL。

很多人第一次听说“预清零环形文件（Rolling Segment Pool）”都会有两个直觉疑问：第一，这个环形缓冲区是在内存里还是在磁盘上？第二，如果它还是写磁盘，而且每次写入都必须做 `sync` 防掉电丢数据，那它到底凭什么能把吞吐提上去、延迟降下来？

这篇深度剖析对照瘦身后的最新主线源码（`crates/borges-wal/src/lib.rs`，精简掉 600+ 行过度工程代码后核心实现不到 480 行），把这笔磁盘账算清楚。

---

## 一、大白话算清这笔账：同样每次必 sync，为什么环形预清零文件快 3 倍？

先回答第一个问题：**环形池是在磁盘上的。** 具体来说，就是磁盘上预先创建好的 2–4 个固定 `64 MiB` 大小的文件，工作方式和**行车记录仪的 SD 卡**一模一样：写满第 1 个文件就切到第 2 个，写满最后一个再回头从头覆盖第 1 个。

再回答第二个问题：**每次写确实都要做 `sync`（`O_DIRECT | O_DSYNC` 直写落盘），不做 `sync` 掉电就会丢数据。** 之所以同样强持久化却能快 3 倍多，差别不在“做不做 `sync`”，而在于**一次写入到底触发了几趟磁盘落盘**：

- **普通文件追加写（每次往末尾加 4 KiB 让文件变大）= 至少两趟串行落盘**：你以为只调了一次 `fdatasync`，其实 Linux `ext4` 在背后被迫干了两件事——先把你的消息写到新分配的磁盘块，再修改文件系统的账本（文件大小变了、分配了新块），并且把 `ext4` 的元数据日志（JBD2 journal）也刷一遍盘！这等于每次确认都要跑两趟硬盘，还要抢一把全局文件系统账本锁。
- **光用 `fallocate` 预先占好 64 MiB 坑也不够**：`ext4` 很懒，`fallocate` 只是在账本上记了“这 64 MiB 归你了，但里面还没写过（unwritten extent）”。当你第一次用 `O_DIRECT` 往里写数据时，`ext4` 还是得停下来把账本改成“已写过（written）”，又要刷一次账本！我们实测吞吐被压在 `11 MiB/s`。
- **预清零环形文件（启动时用 0 填满 64 MiB，之后循环覆盖）= 真正的 1 趟纯数据落盘**：因为文件大小永远固定 64 MiB、每个磁盘块在启动时就已经被标成“已写过”，稳态运行中每次覆盖写既不改文件大小，也不改磁盘块分配表，`ext4` 元数据日志一行都不用写、一趟都不用刷！在同一块盘、同样强持久化下，实测吞吐直接从 `11 MiB/s` 跳到 `36+ MiB/s`（约 3.2 倍）。而循环复用旧文件，也省掉了每写满 64 MiB 重新清零新文件的卡顿。

一句话总结：**不是省掉了 `sync`，而是省掉了 `ext4` 每次扩容/分配块附带的“第二次元数据 `sync`”。**

---

## 二、极简实现全景：砍掉过度工程后剩下的高 ROI 核心

早期我们曾给 WAL 塞进过 `io_uring` 4 深度异步流水线、`pwritev` 双后端以及超过 64 KiB 单独分流的 `.jumbo` 大包通道，结果代码膨胀到 1,450 行，一次三方审计就从中挖出 6 个崩溃恢复和 `io_uring` 边界 Bug。

冷静算一笔开销账就明白了：一次 `pwrite` 系统调用只需约 1 微秒，而一次 `fdatasync` 在 NVMe/云盘上是 50–1,500 微秒——瓶颈 99% 在磁盘刷盘，不在系统调用。于是我们果断砍掉了 `io_uring` 4 深度双后端和 `.jumbo` 大包通道（直接删掉 628 行代码和全部 `io_uring` 依赖），只保留四件真正高 ROI 的核心机制：

### 1. 纯 Tokio 隔离 + 自适应 Group Commit

主运行态保持单一 Tokio 运行时，WAL 落盘交给独立 OS 线程（`pwrite_worker_loop`）。每个分片拥有独立的 `crossbeam_channel::bounded(4096)` 队列、独立 OS 线程和独立文件（单文件单写者，同一分区的大小消息永远落在同一个文件里，彻底消除跨文件乱序）。

写线程做极简的 depth-1 自适应 Group Commit：醒来收到第 1 条请求后，非阻塞捞空当前队列里积压的请求（软上限 `512` 条或 `2 MiB`），一次性打包写盘；在本次 `write_all_at` + `sync` 进行期间，新来的请求自然在通道里排成下一批，负载越高合批越大，无需任何定时器。

### 2. 4 KiB 对齐缓冲与显式偏移写（`write_all_at`）

为满足 `O_DIRECT` 的对齐要求，写线程维护一块按 `4,096` 字节对齐的可复用堆缓冲 `AlignedBuf`（初始 `256 KiB`）。所有请求打包完毕后，在 `DirectSync` 模式下补零对齐到下一个 4 KiB 边界，再用 Unix 显式偏移接口 `FileExt::write_all_at` 一次性落盘（彻底消除内核文件游标漂移）。

如果磁盘返回任何写入或同步错误，该分片立刻进入 `poisoned_err` 毒化状态，所有后续请求一律 fail-closed 拒绝，绝不越过损坏空洞给后续批次返回 `Ok`。同时若文件系统返回 `EINVAL`/`EOPNOTSUPP`/`ENOSYS`（如 `tmpfs`）拒绝 `O_DIRECT`，主文件自动降级为缓冲写加 `fdatasync`；后台段池打开后续段时若发生意外降级则直接报错拒绝使用，绝不静默丢持久化。

### 3. 64 MiB 预清零环形段池（`RollingSegmentPool`）

每个分片拥有 `clamp(8 / shards, 2, 4)` 个 64 MiB 段文件（含主文件与后台预创建的 `.seg000001..`）。首次创建时用 1 MiB 零块写满 64 MiB 并 `sync_data()`；写满切段时把旧文件回收进环形队列循环覆写，同时递增 `generation` 世代号。

### 4. 16 字节帧格式、重启递增世代与撕裂写恢复

每条记录按小端序写入 16 字节帧头加负载：

- 偏移 `0..4`：魔数 `WAL_FRAME_MAGIC = 0xB06E_5A01`；
- 偏移 `4..8`：`payload` 字节长度；
- 偏移 `8..12`：CRC32C 校验和（覆盖 `generation` 与 `payload`）；
- 偏移 `12..16`：`generation` 32 位世代号；
- 偏移 `16..16+len`：原始 `payload`。

重启时，先由 `recover_all_shard_frames` 扫描每个分片的主文件及全部 `.seg*` 轮转段并按 `generation` 升序回放；随后打开新 WAL 前，`next_generation_for_lane` 只读每个现存段的前 16 字节取 `max_gen + 1` 作为新世代起点，彻底杜绝重启覆写短记录时旧世代残帧复活。

恢复扫描 `recover_wal_frames` 遇到 4 KiB 尾填充时，**仅当严格处于扇区内部（`rem < 4096`）且剩余尾部全为零**才跳到下一 4 KiB 边界探测魔数——既正确处理了 1–3 字节紧填充，又绝不会在 `pos % 4096 == 0` 处错跳全零空洞扇区。遇到旧世代、长度越界或 CRC32C 失败即刻停止，返回完整无损前缀。

---

## 三、当前仍保留的 3 项架构边界

精简掉 600+ 行复杂度之后，`--ack wal` 路径上仍有三项清醒记录的边界：

1. **环形段池尚未接入 S3 flush 水位门控**：旧段切出后立即回收进池。若 `--ack wal` 下 S3 长时间失联且写入量超过 `段数 × 64 MiB`，环形覆写可能覆盖尚未上云的热数据；需要容忍超长 S3 断网时，应增加 `reclaim_up_to(flushed_gen)` 水位门控。
2. **`append_sharded` 内使用阻塞 `crossbeam::send`**：4,096 槽位在正常负载下极难打满，但极端磁盘卡死时可能占用 Tokio worker 线程，后续可切换为 `tokio::sync::mpsc`。
3. **预清零中途断电与父目录 `fsync`**：当前仅在 `existing_len == 0` 时预清零，且新建文件后未对父目录补 `fsync`；恢复时整段 `std::fs::read` 64 MiB 也会带来启动期瞬时内存峰值，后续可改为流式分块读取。

---

## 附录：锁死这条路径的核心测试清单

全部位于 `crates/borges-wal/src/lib.rs`：
- 三模式基础写入与偏移验证：`wal_append_works_across_modes`
- 尾帧负载损坏截断恢复：`wal_recovery_stops_cleanly_at_torn_write`
- 6 帧 WAL 全字节前缀穷举截断 + 第 3 帧逐字节位翻转：`wal_exhaustive_byte_prefix_truncation_and_single_byte_corruption`
- 4 KiB 扇区零填充、旧世代拦截与精确 EOF 边界：`wal_recovery_handles_sector_padding_generation_wrap_and_exact_eof`
- 1–3 字节紧填充穷举与空扇区空洞禁跳验证：`wal_recovery_handles_1_to_3_byte_padding_and_never_skips_empty_sector`
- 轮转 `.seg*` 按世代升序恢复与重启世代递增防复活验证：`wal_recovery_reads_rotated_segments_in_gen_order_and_bumps_gen_on_restart`
