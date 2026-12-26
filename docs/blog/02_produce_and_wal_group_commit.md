# 第二篇：写入路径深度解剖：从 TCP 帧到 DirectSync WAL、Pipelined FIFO 与 Mode A/B 权衡

对于消息队列来说，写入路径（`Produce`）是决定吞吐上限、尾延迟（P99 / P99.9）以及数据不丢不乱序的命脉。但在实际工程里，写入路径存在一个极其经典的矛盾：**正确性要求严格顺序，性能要求极致批量并发。**

这一篇我们完整拆解一条 Kafka `Produce` 请求进入 Borges 之后的每一微秒，重点讲清楚我们在这条路径上做过的四个关键设计权衡——包括一次由真实压测揪出的 2.68 倍吞吐回归与两阶段 Pipelined FIFO 修复。

---

## 一、单连接并发的陷阱与两阶段 Pipelined Produce FIFO

在 Kafka 协议里，高性能客户端（如 `franz-go`、`librdkafka`、`kafka-clients`）都会开启 `max.in.flight.requests.per.connection = 5` 甚至更高，也就是说客户端会在同一条 TCP 连接上连续把 5 个 `Produce` 请求打进管道（Pipelining），不等第一个回包就发第二个。

这里隐藏着一个极其容易踩的坑：

- **如果服务端把每条连接读到的请求直接无脑 `tokio::spawn` 并发执行**：后发的 `seq=1` 可能比先发的 `seq=0` 先到达分区锁或 WAL，导致幂等生产者直接报错 `OUT_OF_ORDER_SEQUENCE_NUMBER (45)`，或者非幂等消息在分区里发生乱序！
- **如果服务端为了保序，简单地把每条连接改成“严格一问一答、等上一个请求完全落盘再处理下一个”**：正确性确实 100% 没问题了，但吞吐会惨遭腰斩！我们自己在做 P0-1 硬化时亲眼测到了这个代价：把单连接改成全串行后，16 连接 × `in_flight=5` 的 `16p-4k` DirectSync 写入吞吐从高并发直接跌到了 **9,702 batches/s**，`1000p-512b` 跌到了 **10,406 batches/s**。因为每条连接同一时刻只能有 1 个请求进入 DirectSync WAL 的 group commit，80 个在飞批次被硬生生压成了 16 个。

**Borges 怎么同时保住“100% 严格顺序”和“满血 Group Commit 吞吐”？**

答案是把 `Produce` 的执行拆成**两个阶段（Two-Stage Pipelined Enqueue）**：

1. **阶段一：在连接读循环里严格按 TCP 帧到达顺序同步入队（`PartitionHandle::enqueue_produce`）**。
   - 连接读循环从 TCP 缓冲区切出完整帧，做完认证、Topic 写权限 ACL 校验和 Leader 租约校验后，**按到达顺序**把每个分区的批次 `send` 进对应 `PartitionActor` 的有界 FIFO 邮箱（`mpsc::channel(1024)`），立刻拿到一个 `oneshot::Receiver`，**不等 WAL `fdatasync` 或 S3 PUT 完成**，直接继续读下一帧！
   - 因为入队动作本身是在单连接的读循环里按顺序完成的，所以同一个分区收到的 `seq=0, 1, 2, 3, 4` 在 `mpsc` 通道里的物理顺序 **100% 绝对有序**，绝无超车可能。
2. **阶段二：落盘异步并发合并，响应按 `FuturesOrdered` 严格 FIFO 回写**。
   - 所有已经入队的 `oneshot::Receiver` 被推进该连接的 `FuturesOrdered`（最多 `MAX_IN_FLIGHT = 16`）等待落盘完成。
   - 底层各个 `PartitionActor` 独立并行地从自己的邮箱里 `try_recv()` 批量捞出连续的多个 `Produce` 请求（`MAX_PART_COALESCE = 32`），一口气送进 WAL group commit 或 S3 Streamset！
   - 落盘完成后，`FuturesOrdered` 严格按照请求到达的 FIFO 顺序把响应取出，并通过 `now_or_never()` 把已经就绪的相邻响应合并进同一个 `coalesced` 缓冲区，**一次 `write_all` 系统调用批量发回客户端**。对于 `Produce(acks=0)`，则遵循 Kafka 线协议静默返回空字节，绝不在 TCP 流上输出任何响应帧。

**跨 API 的因果一致性怎么保？**
如果客户端在一条连接上混发了不同种类的请求，比如 `CreateTopics -> Produce` 或者 `Produce -> Fetch / OffsetCommit / DeleteTopics`：
- 当连接收到 `Produce`，而前面还有未完成的非 `Produce` 有状态请求（如 `CreateTopics`）时，先等那个有状态请求结束再入队 `Produce`。
- 当连接上还有在飞的 `Produce`（通过精确的 `in_flight_produces` 计数器追踪），而下一帧来了任意非 `Produce` 请求时，先 drain 完所有在飞 `Produce` 响应再执行该请求。
- 对于正常的纯 Producer 连接和纯 Consumer 连接，这个屏障触发次数为 **0（零开销）**；对于混发连接，则 100% 保证 Create-Then-Produce、Read-Your-Own-Writes 和 Produce-Then-Delete 绝不竞态！

**实测效果**：这一项改造落地后，在保持全部 77 项单测与 3 节点 154 项 `franz-go` 一致性测试全绿的前提下：
- `16p-4k` 闭环吞吐从 9,702 飙升至 **25,994 batches/s（103.3 MiB/s，提升 2.68 倍）**，P50 延迟从 9.19ms 降至 **3.03ms（降低 67%）**；
- `1000p-512b` 闭环吞吐从 10,406 飙升至 **44,989 batches/s（提升 4.32 倍）**，P50 从 8.68ms 降至 **1.67ms（降低 81%）**！

---

## 二、`PartitionActor`：无锁单分区状态机与幂等去重

传统多线程 Broker 往往给每个分区加一把 `RwLock` 或 `Mutex`，高并发下锁争用和缓存行抖动严重。Borges 采用的是 **Per-Partition Actor 模型**：每个活跃分区对应一个独立的轻量级 Tokio 任务 `PartitionActor`，独占该分区的 `next_offset`、`producer_states`（幂等状态表）和热尾缓存 `TailCache`。

当 `PartitionActor` 醒来收到一个 `Produce` 请求时，会立刻执行以下流水线：

1. **微批量合并（Coalescing）**：先用 `try_recv()` 非阻塞拉取邮箱里排队的所有后续 `Produce`（上限 32 个），遇到非 `Produce` 命令（如 `PlanFetch`）则暂存到 `deferred_cmds` 队列保证相对顺序不乱。在 Mode A 同步 S3 模式下，如果只收到 1 个请求，还会做一个极短的 1ms 微窗口等待，让同分区的并发写入搭上同一班 S3 PUT，避免两笔请求错峰导致双倍 S3 RTT 与双倍 API 费用。
2. **协议校验与幂等序列号检查**：逐个检查记录批的压缩编解码器（拒绝未知编解码器返回错误码 76）、CRC32C 完整性以及解压后体积（超过 64 MiB 返回 `MESSAGE_TOO_LARGE (10)` 防止客户端无限重试风暴）。如果 `producer_id >= 0`，就在本批的临时状态 `pending_pstates` 与持久化状态 `producer_states` 上校验 `producer_epoch` 和 `base_sequence`：
   - 重复的已提交序列号直接幂等返回原 `base_offset`（零重复落盘）；
   - 跳号或乱序返回 `OUT_OF_ORDER_SEQUENCE_NUMBER (45)`；
   - 旧 Epoch 返回 `INVALID_PRODUCER_EPOCH (47)`。
3. **原地 Offset 修补（Zero-Deserialization Patching）**：Borges 不会把 Kafka RecordBatch 拆成一条条 Rust `Vec<Record>` 再重新序列化——那会把 CPU 全耗在内存拷贝上。我们只解析 61 字节的 RecordBatch 头，验证完整性后直接原地覆写 `base_offset` 并重算硬件加速的 CRC32C 校验和，整块 `Bytes` 零拷贝透传到存储层！

---

## 三、本地 WAL 引擎：为什么用分片 DirectSync + 预分配环形池？

在 Mode B（低延迟本地持久化 + 异步 S3 分级）下，很多人一开始会直接写普通的 `append-only` 文件，每批调用一次 `fsync`。但这在 Linux 上会遇到三个致命性能墙：

- **文件大小增长带来的文件系统元数据锁**：在 `ext4` / `xfs` 上，每次向文件末尾追加新块都需要更新 inode 的 `i_size` 与 extent 树，`fdatasync` 退化成完整的元数据 `fsync`，延迟飙升且多核扩展性极差。
- **单全局 WAL 锁争用**：如果所有分区抢同一个 WAL 文件句柄，4 个 CPU 核有 3 个在等锁。
- **Page Cache 抖动**：走普通缓冲 IO 写入大量流数据，一旦触发内核 `dirty_background_ratio` 集中回写，P99.9 延迟会出现数百毫秒甚至秒级的毛刺。

Borges 的 `crates/borges-wal` 用三招根治了这些问题：

1. **预分配固定大小环形池（Ring Pool）**：启动时一次性预分配固定大小的 WAL 文件（例如默认 640 MiB）并填零占位。正常运行期间文件尺寸永不增长，写入只是在固定偏移量上做 4 KiB 对齐的覆盖写，彻底消除了文件系统元数据更新开销！
2. **多 Shard 分片与 Group Commit**：通过 `--wal-shards 4`（与 Broker CPU 核数对齐），按 `(topic, partition)` 哈希路由到独立 WAL Shard，每个 Shard 内部有专门的组提交线程，把同一毫秒内到达的多个分区的帧拼成一次向量写（`pwritev`）+ 一次 `O_DIRECT` / `fdatasync`，把单次磁盘刷盘成本摊薄到几十个批次上。
3. **崩溃恢复与撕裂写（Torn Write）免疫**：每一帧 WAL 都带魔数、单调递增的 Generation（世代号）、4 KiB 扇区对齐填充与 CRC32C。进程异常 `SIGKILL` 重启恢复时，扫描器逐帧校验 CRC 与 Generation；一旦遇到半截写入的撕裂帧或旧世代残留数据，立刻干净截断，绝不把脏数据放进内存。我们还专门在单测里做了全量逐字节前缀截断和单字节位翻转测试，并用 `cargo-mutants` 杀光了 4 KiB 填充与世代回绕边界上的变异体。

---

## 四、S3 Streamset 上传的三大隐蔽坑与优雅解法

无论是 Mode A（同步等 S3）还是 Mode B（后台异步刷 S3），把多个分区的数据打包成一个大对象（Streamset，`.bst` 文件）写进 S3 时，有三个非常隐蔽的工程坑：

1. **坑一：并发 S3 PUT 导致的元数据乱序提交**。
   为了打满云上对象存储带宽，`StreamsetFlusher` 允许多个 S3 PUT 请求并发在飞。但如果批次 #2 比批次 #1 先传完 S3 并先调了 Raft `commit_streamset`，元数据里就会出现一段空洞或旧偏移被新偏移覆盖！
   **解法**：我们在 `StreamsetFlusher` 中引入了**链式 `oneshot` 顺序提交屏障（Chained Commit Barrier）**——多个 S3 PUT 的网络传输完全并发执行（零吞吐损失），但每个上传任务在调用 `commit_streamset` 前必须等待前一个提交任务的 `oneshot` 放行。既吃满了 S3 并发带宽，又 100% 保证了元数据索引严格按提交顺序推进。
2. **坑二：跨 Epoch 或偏移空洞误合并**。
   如果某分区刚发生 Leader 切换（Lease Epoch 变化）或中间存在偏移空洞，绝不能把不同 Epoch 的批次塞进同一个段索引。`StreamsetFlusher` 会在打包前检测 Epoch 变化与连续性，遇到变化自动切分新段。
3. **坑三：上传时的冗余大内存拷贝**。
   过去打包 Streamset 会把几十个 `Bytes` 拼接成一个新的几兆字节 `Vec<u8>` 再交给 HTTP 客户端。现在我们直接利用 `object_store::PutPayload::from_iter`，把已经存在的 `Bytes` 切片列表零拷贝组装成多段分散载荷发往 S3，大幅降低了高峰期的内存分配与 GC 压力。

在 Mode A 下，如果客户端的延迟预算能接受 S3 单次 PUT 的 RTT（本地 SeaweedFS 约数毫秒，公有云 S3 约 30–60ms），你可以直接关闭本地盘持久依赖，换取 **RPO = 0 且完全无状态** 的极致弹性；而如果业务需要个位数毫秒 P50 延迟，默认 Mode B 就能直接给出 **1.6–3.0ms P50、数万 batches/s** 的表现，同时后台静默完成 S3 分级与湖仓归档。
