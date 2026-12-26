# Borges 核心特性源码级深潜合集（Kindle 单页阅读版）

> 本合集由 6 篇经源码与三方交叉核验的特写文章汇编而成，覆盖写入流水线、WAL 刷盘、S3 Streamset 与 GC、冷热读与 Parquet 回退、消费组协调器、以及 3 节点持久化 OpenRaft 控制面。

---

# Feature 01：单连接两阶段流水线写入、两种确认模式与幂等去重

在消息队列里，绝大多数线上性能事故和顺序错乱事故，都诞生在客户端 TCP 连接与分区写入交界的那几百行代码里。

现代 Kafka 客户端（如 `franz-go`、`librdkafka` 和 Java 官方客户端）默认在同一条 TCP 连接上同时发出 5 个甚至更多在飞写入请求，同时默认开启幂等生产者。如果服务端把这条连接上的请求一个一个串行等落盘（每批等 3 毫秒，5 批就要刷 5 次盘、花 15 毫秒），吞吐会直接腰斩；反过来，如果直接开 5 个后台协程乱序去写，同一条连接上的 `seq=0` 和 `seq=1` 就会在调度器里互相超车，把幂等生产者直接打崩。

怎么既让这 5 批并发合并进同一趟刷盘，又保证分区落盘顺序、幂等校验和跨 API 因果顺序（先建主题再写入、先写入再读取）永远不乱？

原理其实特别简单，就跟**餐厅点菜取号**一模一样：**先按顺序领号，后厨一起下锅，最后按号出餐。**

这篇深度剖析直接对照当前主线源码（`crates/borges-broker/src/lib.rs` 与 `crates/borges-storage/src/lib.rs`），讲清楚这套极简的“读循环 + 有界 FIFO 通道 + 写循环”连接层、`--ack s3` 与 `--ack wal` 两种确认边界、以及 31 位幂等去重是如何落地的。

---

## 一、实现全景：把连接拆成两条直白的线性循环

早期我们把“读 TCP 请求”和“写 TCP 回包”硬塞在同一个 `tokio::select!` 循环里，靠 `FuturesOrdered` 和四个互相关联的状态变量手工维护顺序，结果先后踩出死锁和认证后卡帧的隐蔽 Bug。后来我们把整个连接层彻底推倒简化，改成极其直白的两条线性循环，通过一根容量为 16 的有界 FIFO 通道（`mpsc::channel(16)`）相连：

### 1. 读循环（领号）：只管拆帧与按序入队

读循环（`read_loop`）按 TCP 帧到达的物理顺序逐条处理：

- **收到 `Produce` 写入请求**：在读循环内立刻完成解码、Topic 级写权限 ACL 校验（无权限直接回错误码 `29`）和分区 Leader 检查（非 Leader 回 `6`），然后同步调用 `PartitionHandle::enqueue_produce`。这一步做的唯一事情，就是把消息塞进对应分区的排队通道，拿回一张取餐凭证（`oneshot::Receiver`），再把这张凭证推进连接的有界 FIFO 通道，标上 `has_pending_produce = true`——**一微秒都不等落盘**，马上继续拆同一连接上的第 2、3、4、5 批写入。
- **收到任何非 `Produce` 请求**（例如 `Fetch`、`CreateTopics`、`OffsetCommit`、`DeleteTopics`）：如果前面有在飞的 `Produce`（`has_pending_produce == true`），读循环往 FIFO 通道里塞一张屏障卡（`PendingResponse::Barrier`）并等待写循环把前面的 `Produce` 全部落盘回包后再放行；随后在读循环里直接执行这个请求并把结果推进 FIFO 通道。

这样一来，`CreateTopics -> Produce`、`Produce -> Fetch` 这些跨 API 因果序全部由结构自然保证，单向依赖 `读循环 -> 写循环 -> 分区落盘` 从根上杜绝了死锁。

### 2. 写循环（按号出餐 + 顺手合包）

写循环（`write_loop`）与读循环通过 `tokio::join!` 并行运行在同一个连接任务里：

- 每次从 FIFO 通道队头取出最早那一张凭证：如果是普通响应就直接放进写出缓冲；如果是 `Produce` 凭证就 `.await` 等它落盘编码完成（如果客户端设置了 `acks == 0`，则产出空字节严格跳过不回包，防止撕裂后续帧边界）；如果是 `Barrier` 就先把缓冲刷进 TCP 再通知读循环放行；
- 队头就绪后，写循环顺手用非阻塞 `try_recv()` 把紧随其后已经就绪的相邻响应拼进同一块写出缓冲（上限 `256 KiB`），一次 `writer.write_all` 批量发回客户端；一旦遇到还没落盘的下一个 `Produce`，立刻存进 `peeked` 槽位留给下一轮，绝不为了凑批去傻等。

### 3. 分区 Actor 内的攒批、31 位幂等去重与两种确认模式（`--ack s3` / `--ack wal`）

另一边，每个分区独占一个 `PartitionActor`。醒来收到第 1 批写入后，立刻用非阻塞 `try_recv()` 捞出邮箱里排队的后续写入（最多合并 32 批）；遇到非写入命令则暂存进 `deferred_cmds` 保持顺序。

拿到一整批待写请求后，Actor 在“本批临时幂等表 + 已持久化幂等表”上核验 `producer_id >= 0 && base_sequence >= 0`：

- 世代号小于历史记录：拒绝并返回错误码 `47`（`INVALID_PRODUCER_EPOCH`）；
- 世代号相等时，按 31 位模运算算出 `expected = ((last_sequence + 1) & i32::MAX)`。相等则放行；不等则算 31 位环形后向距离，落在 `1..=2^30` 之间判定为幂等重复重试，跳过写盘并返回当初记录的 `last_base_offset`；否则判定为乱序，返回错误码 `45`（`OUT_OF_ORDER_SEQUENCE_NUMBER`）。
- 如果重复重试命中了同一批里尚未落盘的前一条写入，Actor 会把它的回复暂存到 `deferred_dup_replies`，必须等本批真正落盘成功才回 `Ok`，失败则一起回 `Err`。

通过校验的批次再经过 `patch_record_batch_offsets`：校验硬件加速 CRC32C（位于 0-indexed `17..21` 字节，覆盖 `21..`）和 5 种标准压缩格式，原地覆写 `0..8` 字节的 `baseOffset`。因为 `baseOffset` 不在 CRC 覆盖范围内，全程零反序列化、零重压缩。

最后，所有写入统一走同一条主链路，仅根据 **`AckMode`** 决定“数据落到哪才 ACK 客户端”：

- **`--ack s3`（`AckMode::S3`，启用对象存储时的默认模式，RPO=0）**：**彻底跳过本地 WAL（零本地盘写入与恢复）**，将合并批次直接投递进 `StreamsetFlusher`，等 S3 PUT 与 Raft/MetaStore 原子提交全部完成后，才更新热尾缓存并 ACK 客户端。节点完全无状态，删掉本地目录重启后所有已 ACK 数据依然 100% 可读。
- **`--ack wal`（`AckMode::Wal`，低延迟可选模式）**：先写入本地预清零 Group-Commit WAL 刷盘后立刻 ACK 客户端（2–5 毫秒），再异步投递给 `StreamsetFlusher` 后台上传 S3（并保护热尾缓存不提前淘汰未上云批次）。启动时会打印明确警告：若单机本地盘在数据上云前永久损坏，存在丢失数百毫秒未上云尾数据的风险。

---

## 二、为什么这样实现？而不是更简单的替代方案

- **为什么不做全串行连接？** 我们在 4 核 `ext4` 上实测过：全串行会把 16 分区 4 KiB 吞吐从 25,994 批/秒腰斩到 9,702 批/秒，1,000 分区小包从 44,989 批/秒腰斩到 10,406 批/秒，因为每条连接同时只能放 1 辆车进刷盘合批。
- **为什么最终砍掉了 `FuturesOrdered`？** 原先在单循环 `select!` 里用 `FuturesOrdered` 手工维护 4 个状态变量，本质是在业务层重写了一个容易死锁的微型调度器。拆成 `read_loop + 有界 FIFO + write_loop` 后，FIFO 通道天然表达顺序，结构上消除了整类死锁与半帧取消隐患。
- **为什么 `--ack s3` 要彻底绕过本地 WAL？** 在 S3 + Raft 提交完成前，客户端尚未收到 ACK，掉电后客户端重试加幂等去重即可，写一遍本地 WAL 既不增加任何持久性，还平白增加延迟、磁盘写放大和有状态运维成本。

---

## 三、我们在这条路径上踩过的真实坑与已修复 Bug

1. **全串行屏障导致吞吐腰斩 2.68x–4.32x**：拆成两阶段领号入队后彻底恢复。
2. **`FuturesOrdered` 下 `[CreateTopics, Produce]` 永久死锁与 `SaslAuthenticate` 卡帧**：最终通过重构为极简双循环彻底根除。
3. **31 位序列号回绕（`i32::MAX -> 0`）误判重复与同批未落盘重试提前 ACK**：三方源码审计中发现并已改为 31 位环形模运算 + `deferred_dup_replies` 延迟确认。
4. **`acks=0` 多回包撕裂 TCP 连接**：现严格产出空切片跳过写回。

---

## 四、当前仍保留的已知边界

1. **单槽位幂等状态 vs Kafka 5 槽位滑动窗口**：当前每个 `(producer_id, partition)` 只持久化最新一条 `ProducerSeqState`，对上一批精确重传与历史旧批去重完全正确，但在 `in_flight = 5` 重传倒数第 3 批时返回的是最新 `last_base_offset` 而非历史旧批精确偏移。
2. **单分区邮箱 1,024 满载时的背压传导**：当热点分区邮箱满载时，读循环会暂停拆帧并通过 TCP 窗口自然把背压传回客户端。

---

## 附录：锁死这条路径的核心测试清单

- 单连接 `acks=0` 静默与流水线 FIFO 单测：`p0_1_acks_zero_no_wire_response_and_pipelined_fifo_order`（`crates/borges-broker/src/tests.rs`）
- 幂等去重、乱序/旧世代/非法压缩码 TCP 单测：`idempotent_producer_dedup_and_codec_rejection_over_tcp`、`max_connections_permit_release_metrics_probes_and_pipelined_idempotent_produce`（`crates/borges-broker/src/tests.rs`）
- 31 位序列号回绕单测：`idempotent_sequence_31bit_wraparound_accepts_zero_and_dedups_max`（`crates/borges-storage/src/lib.rs`）
- 原地 `baseOffset` 修补、CRC32C 校验与 5,000 次畸形帧模糊单测：`patch_offsets_preserves_crc_and_counts_records`、`corrupt_crc_batch_is_rejected`、`fuzz_5000_randomized_malformed_frames_and_decompression_bomb_never_panic`（`crates/borges-proto/src/lib.rs`）
- 真实客户端与差分对拍：3 节点 `franz-go` 154 项一致性测试与 Apache Kafka 4.0.0 线协议差分对拍（`benchmarks/run_3broker_franz_conformance.sh`、`benchmarks/run_kafka_differential_oracle.sh`）

---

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

---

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

---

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

---

# Feature 05：谁来协调消费组？从 Rendezvous 哈希到世代围栏

在传统 Kafka 架构里，消费组协调器绑定在内部主题 `__consumer_offsets` 上：先对固定数量的内部偏移分区（默认 50 个）取模，再由该分区的 Leader 负责这个消费组的成员管理与偏移提交。Broker 扩缩容本身不会改变消费组到内部主题分区的映射，但分区 Leader 迁移伴随着内部主题日志的搬迁与重加载。

既然 Borges 已经把消费组的已提交偏移量统一交给 Raft 管理的 `MetaStore` 持久化，消费组协调器就不再需要绑定任何本地磁盘分区。我们在 `crates/borges-broker/src/coordinator.rs` 与 `crates/borges-broker/src/lib.rs` 中实现了一套**无须共识的 Rendezvous 路由 + 内存软状态协调器**，把“谁来协调”和“偏移量存在哪”彻底解耦。

---

## 一、实现全景：从确定性路由到世代围栏

### 1. 无需共识的 Rendezvous（HRW）路由

如果在存活 Broker 集合上直接用朴素的 `hash % N` 选协调器，3 台扩容到 4 台时会把约 75% 的消费组重新映射，引发大面积重平衡。Borges 在 `select_group_coordinator(group_id, alive)` 中采用了只有约 30 行代码的 Rendezvous（Highest Random Weight，最高随机权重）算法：

- 对存活列表中的每个 Broker，用固定种子的 64 位 FNV-1a 哈希将小端编码的 `broker_id`、`0xff` 分隔符与 `group_id` 折叠为 64 位整数，再经三步 SplitMix64 雪崩混洗（右移 30、27、31 位）改善权重分布均匀性；
- 取 `(weight, broker_id)` 字典序最大的 Broker 作为该消费组的协调器，用不可变的 `broker_id` 做确定性平局决胜。

在已有存活成员视图一致且 `broker_id` 唯一的前提下，每台 Broker 都能独立算出完全相同的协调器，路由计算本身零额外 Raft 请求。3 节点扩容到 4 节点时，理论上只有约四分之一（`1/(N+1)`）的消费组会改变归属迁往 Broker #4，其余约四分之三原地不动，绝不会在原有的 1、2、3 号节点之间互相乱跳。

### 2. 一次 3 扩 4 时的纯文字走查

用消费组 `orders` 在集群从 3 台扩到 4 台时的完整路径来看这套机制如何运转：

1. 扩容前，存活列表为 `[1, 2, 3]`，HRW 算出 `orders` 归 Broker #1 协调；
2. Broker #4 加入集群并同步存活列表 `[1, 2, 3, 4]` 后，假设 `orders` 的最高权重落到 Broker #4；
3. 客户端按旧缓存向 Broker #1 发出 `Heartbeat` 或 `OffsetCommit`，Broker #1 在入口调用 `is_group_coordinator` 发现本机已不再是协调器，立刻惰性调用 `evict_group("orders")` 清理本机内存状态，并返回 Kafka 错误码 `16`（`NOT_COORDINATOR`）；
4. 客户端收到 `16` 后发起 `FindCoordinator` 定位到 Broker #4，在 Broker #4 上重新执行 `JoinGroup` 与 `SyncGroup` 重建内存成员状态，并通过共享 `MetaStore` 读取此前已持久化的偏移量继续消费。

在入口校验中，`is_group_coordinator` 会同时检查本机租约有效（`is_local_lease_valid()`）以及 HRW 指向本机 `broker_id`。这项检查降低了租约失效的孤立节点继续冒充协调器的风险；同时需要注意，`evict_group` 是请求触发的惰性驱逐，而非成员变更时立即主动扫描全表。

### 3. 内存软状态与世代围栏

`GroupCoordinator` 在本机内存中通过读写锁维护所负责消费组的软状态（成员表、协议名、`leader_id`、单调递增的 `generation_id` 与分配发布状态 `assigned_gen`）：

- **`JoinGroup`（多成员同步屏障）**：对空 `member_id` 使用进程启动随机数（`BOOT_NONCE`）加原子序号生成 `borges-m-{nonce}-{seq}`，避免跨重启或跨协调器切换时发生成员 ID 碰撞；当已有活跃成员的消费组收到新的 `JoinGroup`（且 `rebalance_timeout_ms > 0`）时，组进入 `PreparingRebalance` 状态，在途成员的 `Heartbeat` 会立即收到 `27 REBALANCE_IN_PROGRESS` 触发重新入组。所有已知成员全部到达——或达到 `rebalance_timeout` 驱逐未重连的僵尸成员——后，协调器**统一递增一次 `generation_id`**、清空旧分配并唤醒全部等待者，使所有成员汇聚在同一个世代，彻底消除并发入组时的世代乒乓。仅 Leader 收到排序后的完整成员列表，Follower 收到空列表。
- **`SyncGroup`**：严格校验成员存在（否则返回 `25 UNKNOWN_MEMBER_ID`）、世代号匹配（否则返回 `22 ILLEGAL_GENERATION`）且未处于 `PreparingRebalance`（否则返回 `27`）。**仅允许 elected Leader 写入本代分配表**并广播 `assign_tx`；若 Follower 先于 Leader 抵达，会在释放锁后通过 `watch` 通道阻塞等待 Leader 发布本代分配（超时返回 `27 REBALANCE_IN_PROGRESS`），防止 Follower 拿到空分配导致分区被永久孤立。
- **`Heartbeat`、`session_timeout_ms` 驱逐与 `LeaveGroup`**：每个成员记录 `session_timeout` 与 `last_heartbeat`，每次 `JoinGroup`/`SyncGroup`/`Heartbeat` 都会刷新心跳时间戳；入口惰性检查与 `BorgesBroker::serve` 启动的每秒后台 `spawn_reaper` 任务共同清理超时失联成员（若剩余成员非空则自动升代通知存活成员重平衡，若处于 `PreparingRebalance` 且剩余成员均已入组则立即放行屏障）。`LeaveGroup` 按协议版本（`v0..v2` 单成员、`v3+` 多成员列表）逐个移除成员并返回逐成员错误码（未知成员返回 `25`），若旧 Leader 离组则按字典序最小成员 ID 确定性选出新 Leader。
- **`OffsetCommit` 与 `OffsetFetch`**：`validate_offset_commit` 区分无组独立提交（`generation_id == -1 && member_id.is_empty()`，仅当组无活跃受管成员时放行，否则返回 `22`）与受管提交（必须同时命中活跃成员与当前 `generation_id`）。通过内存围栏后写入共享存储，存储瞬时失败返回可重试错误码 `15`（`COORDINATOR_NOT_AVAILABLE`）。`OffsetFetch` 统一支持 v0–v7 单组与 v8 批量多组，以及 `topics == null` 查询全部分区偏移。

---

## 二、为什么这样实现？而不是更简单的替代方案

- **为什么用 HRW 而不是直接对 Broker 数取模？** 对 Broker 数取模在 3 扩 4 时会重映射约 75% 的消费组，而 HRW 只需约 30 行代码就能把归属变更压到约 25%，且原有节点间零互跳。
- **为什么把成员状态放内存、只把已提交偏移量放 Raft？** 成员会话是软状态，协调器切换后客户端按 Kafka 协议重新加入即可重建；已提交偏移量是硬状态，存入共享 `MetaStore` 后新协调器无须搬迁任何本地偏移分区即可查询。当然这也有明确的代价：传统 Kafka 把组世代与偏移量同存于 `__consumer_offsets` 分区，天然拥有跨切主单调递增的持久化世代号，而内存软状态协调器必须在持久化层额外补齐跨协调器围栏才能达到同等强度。

---

## 三、本次三方审计挖出并已修复的 5 个真实 Bug

逐行对照 `crates/borges-broker/src/coordinator.rs` 与 `crates/borges-broker/src/lib.rs` 做三方 High 审计后，我们在定稿前用一个独立原子 commit 修掉了 5 个高优先级缺陷并补齐回归单测：

1. **跨重启/跨协调器 `member_id` 撞号绕过围栏（已修复）**：旧实现使用从 0 自增的 `borges-member-{seq}`，切换协调器或重启后新老成员的 `(member_id, generation_id)` 可能精确碰撞，导致僵尸提交覆写偏移。现已混入进程启动期 64 位 `BOOT_NONCE`。
2. **Follower 先于 Leader 调用 `SyncGroup` 导致分区永久孤立，且非 Leader 可篡改分配（已修复）**：旧实现既不检查调用方是否为 Leader，也不让早到的 Follower 等待 Leader 提交分配，导致 Follower 静默拿到空分配且后续心跳一直返回 `0`。现已引入 Leader 写权限校验与无锁 `watch` 分配发布屏障，并在新世代清空全员旧分配。
3. **`LeaveGroup` 未触发重平衡、未知成员误返 `0`、版本判断与选主非确定性（已修复）**：现已改为按 `api_version < 3` 分支、逐成员返回 `0` 或 `25`、按 `keys().min()` 确定性改选 Leader，并在仍有剩余成员时递增 `generation_id`。
4. **`validate_offset_commit` 条件与注释不一致（已修复）**：将 `generation_id < 0` 收紧为精确的 Kafka 哨兵值 `generation_id == -1`。
5. **`OffsetCommit` 存储错误误返不可重试 `-1` 与 `FindCoordinator` 重复拉取存活表（已修复）**：将存储层瞬时错误改为可重试的 `15`，并在 `FindCoordinator` 批量查询时只拍一次存活列表快照。

---

## 四、当前仍保留的架构级边界与演进路线

在引入多成员 `JoinGroup` 同步屏障（`PreparingRebalance`）与 `session_timeout_ms` 惰性+后台驱逐后，标准多客户端重平衡与僵尸成员清理已经闭环；剩余两项中长期演进边界如下：

1. **存活视图不一致窗口与 Raft 侧端到端围栏**：HRW 保证相同输入产生相同输出，但不保证扩缩容瞬间所有节点看到同一份存活视图；此外 `validate_offset_commit` 释放锁后才异步写 `MetaStore`，在途提交缺乏存储层 `coordinator_epoch` 校验。根治方案是在 Raft 状态机 apply 时校验协调器归属或单调持久化 `group_epoch`，并对 `OffsetFetch` 使用线性一致读。
2. **协议协商与管理 API 细节**：当前 `JoinGroup` 直接采用 `protocols.first()` 而非多成员交集协商；`OffsetCommit` 暂未持久化 `metadata` 与 `leader_epoch`；`OffsetFetch` v0–v1 协议本身不含顶层错误码，需在低版本客户端场景下逐分区回填 `16`。

归根结底，消费组协调必须分别回答三个彼此相关、却不能互相替代的问题：**Rendezvous 哈希回答的是“大家看到同一份成员名单时，谁来负责这个消费组”；世代围栏与同步屏障回答的是“成员变化之后，如何把存活成员汇聚到同一世代并拒绝过期请求”；而持久化层的所有权校验回答的是“协调器本身变化之后，谁还有权修改已提交的偏移量”。**

---

## 附录：核心测试清单

协调器单元测试（位于 `crates/borges-broker/src/coordinator.rs`）：
- Rendezvous 确定性、输入顺序无关性与 3 扩 4 最小扰动：`rendezvous_coordinator_is_deterministic_and_minimal_disruption`
- 世代围栏、独立提交保护、SyncGroup 屏障、离组升代与驱逐：`coordinator_fencing_heartbeat_leave_evict_mutant_killers`
- 多成员 `JoinGroup` 同步屏障、`27 REBALANCE_IN_PROGRESS` 唤醒与超时未重连驱逐：`join_group_barrier_synchronizes_members_and_evicts_non_rejoiners`
- `session_timeout_ms` 静默成员驱逐与存活成员升代通知：`session_timeout_evicts_silent_member_and_notifies_survivor`

Broker TCP 集成与实机 E2E：
- 消费组完整生命周期与重启偏移持久化：`consumer_group_lifecycle_and_offset_persistence_across_restart`（`crates/borges-broker/src/tests.rs`）
- 世代围栏与 `OffsetFetch` 空主题查询：`p0_2_cg_generation_fencing_and_offset_fetch_null_topics`（`crates/borges-broker/src/tests.rs`）
- 多 Broker `FindCoordinator` 与 `NOT_COORDINATOR` 驱逐：`multi_broker_find_coordinator_and_not_coordinator_fencing`（`crates/borges-broker/src/tests.rs`）
- 多 Broker 消费组与 GC 实机脚本：`benchmarks/run_multibroker_cg_and_gc_e2e.sh`

---

# Feature 06：3 节点持久化 OpenRaft 与单调租约围栏

存算分离的消息队列最怕两件事：一是把所有数据节点都塞进同一个 Raft 组，集群扩到几十台后共识延迟失控；二是把控制面和数据面拆开之后，失联的数据节点没有在第一时间停写，继续往对象存储里灌入脏数据。

Borges 的架构选择是将控制面收敛为目标 3 节点部署的持久化 `openraft v0.9` 元数据控制器（在稳定 3 投票成员配置下多数派为 2），而数据节点不参与 Raft、也不维护本地持久化元数据库，只持有可重建的内存元数据缓存与本地租约状态。二者通过令牌鉴权（可选 mTLS 双向认证）的 TCP RPC 通信，由双文件 `redb` 持久化存储、单事务快照与单调 `t_send` 租约围栏共同守住一致性底线。

---

## 一、实现全景：从双 `redb` 持久化到单调租约

### 1. 日志与状态机双 `redb` 隔离

在 `crates/borges-storage/src/raft_persistent.rs` 中，每个 Raft 控制器节点维护两个独立的 `redb` 数据库文件，运行期热路径上的所有写事务均卸载到 `tokio::task::spawn_blocking` 并显式开启 `Durability::Immediate`（提交前强制 `fsync`）：

- **日志库 `raft-log.redb`（`RedbRaftLogStore`）**：存放 `raft_log_meta`（保存 `vote` 与 `last_purged`）以及按 `u64` 索引组织的 `raft_log_entries`。`append` 严格在 `redb` 事务 `commit()` 落盘之后才触发 OpenRaft 的 `callback.log_io_completed(Ok(()))`；前部日志清理 `purge` 则在同一个原子事务里同时更新 `KEY_LAST_PURGED` 并删除已清理日志，避免崩溃后日志起点与已删区间不一致。
- **状态机库 `raft-sm.redb`（`RedbRaftStateMachine`）**：独立于日志库存在，避免大快照安装与普通 `vote` 或 `append_entries` 写锁互相阻塞。经过瘦身重构后，状态机库收敛为**单表 `raft_sm` 的 snapshot-only 持久化**（仅存 `KEY_SNAP_META`、`KEY_SNAP_DATA` 及灾备恢复的 `KEY_SM_STATE`），打开时校验 `schema_version <= META_SCHEMA_VERSION` 防止二进制降级静默丢字段。

### 2. 为什么砍掉 `SmDelta` 4 表与双 fsync，回归纯内存 `apply` + Snapshot-Only？

早期版本在 `raft-sm.redb` 里维护了 4 张规范化实体表 + `SmHeader` + 150 行 `cmd_tag` 影子解释器，每次 `apply()` 都要做一次额外的 `Durability::Immediate` `fsync`。但这在 Raft 架构里本质上是**重复造轮子且让写入延迟翻倍**：

- `raft-log.redb` 已经在 `append` 阶段对每一条已提交日志完成了 `Durability::Immediate` 落盘，且整棵 `MetaStateData` 全部常驻内存；
- 重启时 `RedbRaftStateMachine::open` 只需从 `raft-sm.redb` 读出最新快照，随后 `openraft` 会自动从 `raft-log.redb` 重放快照之后的尾部已提交日志。

砍掉 `SmDelta` 4 表与影子解释器后，`raft_persistent.rs` **净删约 600 行代码**，`apply()` 变成 20 行纯内存 O(1) 状态转移（零磁盘 I/O、零 `spawn_blocking`、Raft 每次提交 fsync 次数直接减半），同时消除了早期“先改内存再异步 `persist_delta`”的半落盘窗口。快照构建 `build_snapshot` 与安装 `install_snapshot` 共用 `persist_snapshot_atomic`，在单次 `Durability::Immediate` 事务里原子写入 `KEY_SNAP_META` 与 `KEY_SNAP_DATA`（带 `new_last_log_id >= cur.last_log_id` 单调保护）。

### 3. 无持久化元数据的 Data Broker、O(1) 本地写回与单调 `t_send` 租约

在 `crates/borges-storage/src/stateless_meta.rs` 中，纯数据节点通过 `StatelessClusterMetaStore` 与控制器集群交互：

- **统一主备切换与 O(1) 本地写回**：`write_async`、`refresh_state_async`、`send_heartbeat_once` 共享同一个 `call_controllers` 故障切换循环，优先发给缓存的 `leader_idx`，失败时轮询所有控制器地址；高频的 `commit_streamset` 与 `commit_consumer_offset` 在控制器确认提交成功后，直接把已提交的 `MetaCommand` 在本地内存缓存中做 O(1) `apply`，不再像早期那样每次刷盘都拉一次全集群 `GetState` JSON RPC；
- **锚定发送时刻的单调租约**：后台每 500 毫秒向控制器 Leader 发送心跳。关键细节是在每次 RPC 发出前用单调时钟 `tokio::time::Instant::now()` 记下 `t_send`，心跳成功后再把本地租约更新为 `until.max(t_send + local_lease_ttl)`，而不是按收包时刻 `t_recv` 续租。这样正常网络 RTT 或单次调度尾延迟都会从租约余量中自动扣除；同时 `register_self` 也锚定在注册发出前的 `t_send`，且本地缓存刷新 `refresh_state_async` 要求 `state.last_applied >= cur.last_applied`，防止落后 Follower 或乱序响应把元数据缓存拉回过去；
- **不可逆的优雅缩容（Drain）**：Drain 是不可逆的生命周期转换，而不是一次临时租约过期。`StatelessClusterMetaStore` 把 `draining: bool` 与 `until: Instant` 放进同一把锁保护的 `LeaseState` 中。一旦调用 `begin_drain()`，立刻原子置位 `draining = true` 并截断租约，`/readyz` 马上返回 `503` 且拒绝新写入；此后任何在途或定时心跳都绝不会重新激活租约，后台心跳循环也随即退出。调用方在 `begin_drain()` 之后刷完在途 Streamset，再调用 `drain_self()` 提交 `DrainBroker` 移交分区。

---

## 二、设计权衡：为什么不选更简单的方案

- **为什么将控制面共识成员与数据节点解耦？** 固定 3 节点 Raft 保证了稳定的 2 节点法定人数与可控的共识延迟，而数据节点无本地持久化元数据库，扩容时注册即服务、缩容时排空即下线。
- **为什么拆成 `raft-log.redb` 和 `raft-sm.redb` 两个文件？** `redb` 是单写事务 MVCC 引擎，合在同一文件里时，耗时较长的快照替换会直接卡住 Raft 投票与心跳日志的 `fsync`，容易诱发无谓的选主抖动。
- **为什么本地租约不能替代控制面 Fencing Token？** 本地单调租约只负责在失联时快速拒绝过期请求，它无法消除跨机器时钟速率偏差、VM 暂停或校验后到上传 S3 前的 TOCTOU 停顿。最终拒绝僵尸写入的硬底线，依然是控制面 `CommitStreamset` 校验的 `lease_epoch` 与 `incarnation_id` 围栏——二者互补，不可互相替代。
- **为什么初期采用每 500ms 全量拉取 `GetState` 而不是增量 Watch 流？** 全量拉取实现极简、天然幂等且绝不丢事件，对中小规模集群（数十台以内）开销完全可控；但随着数据节点规模继续扩大，单 Leader 广播全量 JSON 的带宽与序列化成本会成为瓶颈，届时需平滑演进为基于日志索引的增量 Watch 流。

---

## 三、本次三方审计挖出并已修复的 6 个真实 Bug

在逐行对照 `raft_persistent.rs` 与 `stateless_meta.rs` 做三方 High 审计时，我们挖出了 6 个高危一致性漏洞，并已在定稿前拆成 2 个独立原子 commit 全部修完：

1. **`begin_drain` 可被在途或定时心跳重新激活租约（已修复）**：旧实现仅把 `local_lease_until` 设为 `Instant::now()`，既没有不可逆的 `draining` 标志也没有退出后台心跳循环，导致正在缩容的 Broker 会瞬间复活 `/readyz` 并重新接写入。现已将 `draining` 与 `until` 合并进同一把锁保护的 `LeaseState`，在心跳发包前后双重拦截并退出后台循环。
2. **`register_self` 绕过 `t_send` 原则凭空授租（已修复）**：旧代码在注册、重平衡和状态刷新全部结束后才用 `Instant::now() + ttl` 授租，若重平衡耗时很长，节点可能在控制器已判死的情况下获得一整段全新租约。现已改为锚定在 `RegisterBroker` 发出前的 `t_send`。
3. **`refresh_state_async` 缺少 `last_applied` 单调校验导致缓存倒流（已修复）**：主备切换或乱序响应可能用落后 Follower 的旧状态覆写本地缓存。现已增加 `state.last_applied >= cur.last_applied` 保护，并把心跳定时器策略从 `Burst` 改为 `Delay`、把 `t_send` 移入每次 RPC 尝试前且取 `max` 续租。
4. **`RedbRaftStateMachine::open` 缺少 `schema_version` 防降级校验（已修复）**：旧实现仅在 S3 灾备恢复时校验了 `schema_version`，节点二进制降级启动时可能静默打开高版本 `raft-sm.redb` 并丢弃未知字段。现已在 `open()` 入口直接拒绝不支持的未来版本。
5. **`apply` 增量刷盘中 tag 6/8 未检查实际存在性导致僵尸键复活（已修复）**：同一批内先 `DeleteTopic` 再跟一条被拒的 `AcquirePartitionLease` 或 `CommitConsumerOffset` 时，旧代码无条件撤销了 `deleted_*` 标记，导致旧键残留在 `redb` 中重启复活。现已严格按 `g.partitions` / `g.consumer_offsets` 的最终存在性判定。
6. **`list_consumer_offsets` 冒号前缀误匹配（已修复）**：旧实现用 `strip_prefix("{group_id}:")`，当消费组名含冒号时会误匹配其他组。现已统一改用 `MetaStateData::parse_offset_key`。
7. **实机多节点 E2E 揪出的 Raft Follower 自 fencing 级联（已修复）**：在 `StorageManager::get_or_create_partition` 中，旧代码用 `handle.lease_epoch == meta_epoch` 校验本地分区 Actor 是否过期。当 Raft Follower 节点首次为分区向 Leader 转发 `AcquirePartitionLease`（拿到 `epoch=2`）后，若 0.1ms 内下一条 `Produce` 到达而本地 Follower 状态机尚未收到该条 `AppendEntries`（`meta_epoch` 仍为 `1`），Follower 会误判自己刚建的 handle 已过期，反复重拿 lease（`2 -> 3`）把自己在途批次 fence 掉。现已改为 `meta_epoch <= handle.lease_epoch`（仅当远端 epoch 严格大于本地 handle 时才视为被抢占并重拿 lease），并补充确定性回归单测 `follower_lagging_meta_epoch_does_not_self_fence_partition_handle`。

---

## 四、当前仍保留的架构级边界

修完上述 Bug 并切换到 snapshot-only 状态机持久化后，这条控制面与租约链路仍有三项架构边界值得在后续演进中继续打磨：

1. **S3 灾备恢复目前仅恢复状态机库**：`restore_from_object_store` 会原子替换 `raft-sm.redb` 并清空快照键，但尚未同步重建 `raft-log.redb` 的 `last_purged` 水位与新集群 `last_membership`。因此 S3 备份应作为全集群离线重建引导的输入，而非直接混入旧投票节点的单机原地替换。
2. **`StatelessClusterMetaStore` 的 `block_in_place` 同步桥接**：为适配同步 `MetaStore` trait，客户端多处使用 `block_in_place` + `block_on`。在多线程 Tokio 运行时下正常工作，但若误用于 `current_thread` 运行时或非 Tokio 线程会直接 panic；中长期应将 `MetaStore` 整体演进为原生 `async` trait。
3. **心跳循环与状态刷新的串行耦合**：当前 `send_heartbeat_once` 在续租后同步等待 `refresh_state_async`，若全量刷新缓慢会拉长下一次心跳间隔；后续可将状态刷新拆分到独立后台任务。

---

## 附录：核心测试清单

持久化 OpenRaft 与 `redb` 测试（位于 `crates/borges-storage/src/raft_persistent.rs`）：
- OpenRaft 官方 `StoreBuilder` 一致性测试套件：`openraft_official_storage_suite`
- 3 节点 TCP 持久化 Raft 重启恢复：`three_node_tcp_persistent_raft_survives_node_restart_from_redb`
- 3 节点在线替换控制器与快照追赶：`three_node_raft_online_controller_replacement_with_snapshot_catchup`
- 无状态数据节点扩缩容、重平衡与排空：`stateless_data_broker_joins_rebalances_and_drains_against_3node_raft_controller`
- Schema 版本防护与宽限期边界：`raft_persistent_deep_review_grace_and_schema_guards`

灾备与确定性仿真测试：
- 控制器 S3 全量备份与全盘清空恢复：`controller_s3_backup_and_full_wipe_restore_preserves_state_digest`（`crates/borges-storage/src/bmc.rs`）
- 非对称分区与租约自围栏仿真：`dst_scenario_2_asymmetric_partition_and_lease_self_fencing`（`crates/borges-storage/src/dst.rs`）
- 强杀 Raft Leader、双 `redb` 快照与幂等提交仿真：`dst_scenario_3_kill_raft_leader_dual_redb_snapshot_and_idempotency`（`crates/borges-storage/src/dst.rs`）

---
