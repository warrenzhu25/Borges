# Borges 核心特性源码级深度剖析全书（Kindle 单页合订版）

本书是《Borges 架构设计与工程实践全书》（`docs/blog/borges_complete_engineering_book.md`）的源码级姊妹篇，收录 Borges 最核心的 6 个子系统实现深度剖析。

与架构篇偏重原理和竞品权衡不同，本书直接深入主线 Rust 源码，逐一拆解每个特性怎么实现、为什么这样实现、亲手踩过哪些坑、用什么测试锁死回归，以及诚实记录当前仍保留的架构边界。每一章在成文前均单独挂载对应源码完成了三方前沿模型 High 深度交叉审计，并把审计中发现的 30 个真实边界 Bug 以独立原子 commit 全部修完后才最终定稿。

全书专为 Kindle 墨水屏优化：纯中文流畅叙述加简洁列表，无宽表、无 ASCII 图、无 Mermaid 图。

## 目录

1. Feature 01：单连接两阶段 Pipelined Produce FIFO 与幂等去重
2. Feature 02：分片 DirectSync 预分配环形池 WAL 与撕裂写恢复
3. Feature 03：并发上传与有序提交——Borges 的 Streamset 设计
4. Feature 04：三层冷热读取——Actor 内规划、Singleflight 去重与 Parquet 回放
5. Feature 05：谁来协调消费组？从 Rendezvous 哈希到世代围栏
6. Feature 06：3 节点持久化 OpenRaft 与单调租约围栏

---

## Feature 01：单连接两阶段 Pipelined Produce FIFO 与幂等去重

在消息队列里，绝大多数线上性能事故和顺序错乱事故，都诞生在客户端 TCP 连接与分区写入状态机交界的那几百行代码里。

现代 Kafka 客户端（如 `franz-go`、`librdkafka` 和 Java 官方客户端）默认在同一条 TCP 连接上开启 `max.in.flight.requests.per.connection = 5` 甚至更高的流水线并发，同时默认开启幂等生产者（`enable.idempotence = true`）。这给服务端出了一道极尖锐的考题：如何在同一条 TCP 连接上让连续飞来的多个写入请求并发合进同一趟磁盘刷盘或 S3 上传，同时保证同一分区内的落盘顺序、幂等序列号校验，以及跨 API 因果顺序（例如先建主题再写入、先写入再读取）永远不出错？

整套设计背后的核心直觉其实只有一句话：**顺序约束应该施加在真正需要顺序的地方。按序提交工作，不意味着必须按序等待工作完成。**

这篇深度剖析直接对照当前主线源码（`crates/borges-broker/src/lib.rs` 与 `crates/borges-storage/src/lib.rs`），把 Borges 这套两阶段流水线写入与单分区幂等去重从头拆到尾：具体怎么实现、为什么这样选、我们踩过哪些真实的坑、加了哪些测试来锁死它，以及我们在写这篇文章顺手逐行审计源码时又挖出并立刻修掉了哪些真实边界 Bug。

---

### 一、实现全景：把三种“顺序”拆开各自守门

如果把单连接里的所有顺序混成一把全局串行锁，吞吐必然崩盘。Borges 的做法是把写入链路上的顺序明确拆成三层，每一层只守自己必须守的那道门：

- **第一层顺序（入队顺序）**：在连接读循环里，按 TCP 帧到达的物理顺序把 `Produce` 请求同步塞进对应分区 Actor 的 FIFO 邮箱；
- **第二层顺序（状态提交顺序）**：在每个分区独占的 `PartitionActor` 里，按邮箱出队顺序执行幂等序列号校验、偏移量分配、WAL/S3 落盘和热尾缓存提交；
- **第三层顺序（响应回包顺序）**：在连接写循环里，通过 `FuturesOrdered` 严格按照请求进入的先后顺序把响应帧写回 TCP 连接。

这三层解耦之后，执行路径自然分成两个阶段。

#### 阶段一：连接读循环内同步按序入队（`enqueue_produce_request`）

在 `crates/borges-broker/src/lib.rs` 的 `handle_connection` 连接主循环里，每条 TCP 连接维护着三个状态：一个上限 `MAX_IN_FLIGHT = 16` 的有序异步队列 `in_flight: FuturesOrdered`、一个记录当前在飞写入数量的计数器 `in_flight_produces`，以及一个追踪前序非写入有状态请求是否仍在运行的屏障 `prev_stateful_done`。

当一条 `ApiKey::Produce` 帧被 `try_split_frame_bounded` 从读缓冲切出时，如果此前还有未完成的非写入有状态请求（例如刚发过 `CreateTopics` 或 `InitProducerId`），连接循环会先调用 `drain_in_flight` 把队列排空并写出响应，确保主题创建完毕后再受理写入。随后，读循环在当前协程内立刻完成四件事：解码 `ProduceRequest`、逐主题校验 Topic 级写权限 ACL（无权限直接生成错误码 `29` 的即时响应，不入队）、检查本地分区租约与 Leader 归属（非 Leader 返回错误码 `6`），以及调用 `PartitionHandle::enqueue_produce(raw)`。

`enqueue_produce` 做的唯一一件事，就是把 `(raw_records, oneshot::Sender)` 塞进目标分区 Actor 的有界 FIFO 通道（`mpsc::channel(1024)`），然后立刻带着 `oneshot::Receiver` 返回，一微秒都不等待磁盘 `fdatasync` 或 S3 PUT。读循环马上继续拆同一条 TCP 连接上的第 2、3、4、5 个写入帧，把它们按绝对物理到达顺序全部推进各分区邮箱。

#### 阶段二：后台并发落盘，连接写循环按 `FuturesOrdered` 严格回包

每个 `Produce` 请求拿回的所有分区 `oneshot::Receiver` 被打包进 `PendingProduce`，对应的等待异步块 `finish_produce_request` 被 `push_back` 进该连接的 `FuturesOrdered`。在连接主循环的 `tokio::select!` 中：

- 一旦队头最早那个请求的落盘全部完成，`in_flight.next()` 立刻产出编码好的 Kafka 响应帧；
- 写循环还会顺手用 `now_or_never()` 把队头紧随其后已经完成的多个相邻响应拼进同一块 `coalesced` 缓冲，通过一次 `writer.write_all` 批量发回客户端，减少系统调用；
- 如果请求携带 `acks == 0`，`finish_produce_request` 返回空切片 `Bytes::new()`，写循环严格跳过 `write_all`，确保不在 TCP 流上多写一字节破坏后续帧边界；
- 一旦 `in_flight` 彻底排空，连接循环顺手把 `prev_stateful_done` 清零，避免早已完成的历史状态请求在后续误触发不必要的排空。

#### 分区 Actor 内的批量合并、31 位幂等校验与双模式持久化

在存储层 `crates/borges-storage/src/lib.rs` 中，每个分区独占一个 `PartitionActor`。当它从邮箱收到第一个 `PartitionCmd::Produce` 时，会立刻用 `rx.try_recv()` 非阻塞捞出邮箱里紧随其后的写入请求，最多合并 `MAX_PART_COALESCE = 32` 批；如果中途遇到非写入命令（例如 `PlanFetch`），则暂存进 `deferred_cmds` 队列并停止继续捞取，绝不越过读写因果序。

在 Mode A（同步共享 S3、RPO=0）模式下，如果此时尚未遇到非写入命令且合并数量仍小于 `MAX_PART_COALESCE`，Actor 还会做一个最长 1 毫秒的微窗口等待（`timeout_at`），让同毫秒到达的并发客户端尽量搭上同一班 S3 PUT 顺风车，避免两个并发请求错开半毫秒导致两倍 S3 RTT 和两倍 PUT 费用。

拿到整批待写请求后，Actor 在“本批临时幂等表 `pending_pstates` + 已持久化幂等表 `producer_states`”上逐条核验 `producer_id >= 0 && base_sequence >= 0` 的请求：

- 世代号 `producer_epoch` 小于已记录值：拒绝并返回 `INVALID_PRODUCER_EPOCH`（映射到 Kafka 错误码 `47`）；
- 世代号相等时，先按 31 位模运算算出 `expected = ((last_sequence + 1) & i32::MAX)`。若 `base_sequence == expected` 直接放行；否则计算 31 位环形后向距离 `backward = ((expected - base_sequence) & i32::MAX)`。若 `backward` 落在 `1..=2^30` 之间，判定为幂等重复重试，跳过写盘并返回当初记录的 `last_base_offset`；否则判定为乱序，返回 `OUT_OF_ORDER_SEQUENCE_NUMBER`（错误码 `45`）。

这里有一个非常关键的持久化细节：如果重复重试命中的是 `producer_states`（已经落盘提交的历史状态），Actor 可以立即回复 `Ok`；但如果命中的是 `pending_pstates`（同一批合并里刚刚入队、还没真正刷盘的前一条写入），Actor 会把它放进 `deferred_dup_replies`，必须等到本批 WAL/S3 真正落盘成功后再统一回 `Ok`，如果落盘失败则一起回 `Err`。

通过校验的批次随后进入 `patch_record_batch_offsets`：校验硬件加速 CRC32C（校验字段位于 0-indexed `17..21` 字节，覆盖范围从第 `21` 字节到批次末尾）和压缩编解码器（只放行 `0..=4` 五种标准编解码器），随后原地覆写位于 `0..8` 字节的 `baseOffset`。因为 `baseOffset` 在 CRC 覆盖范围之外，全程零反序列化、零重压缩、零重算校验和。

最后，Actor 将整批记录打包成单个 WAL 信封，先调用 `wal.append_sharded().await` 落本地分片 DirectSync WAL：

- **Mode B（本地 WAL 极速确认）**：WAL 落盘成功即更新 `next_offset`、`producer_states` 和 `TailCache`，异步投递给 `StreamsetFlusher` 后台上传 S3，随后立刻 ACK 客户端并推进 `hwm_tx`；
- **Mode A（共享 S3 同步确认，RPO=0）**：WAL 落盘后继续将本批全部投递进 `StreamsetFlusher`，并在最后一个批次上挂载 `ack_rx`，同步等待 S3 PUT 与 Raft/MetaStore 原子提交全部成功后，才提交内存状态并 ACK 客户端。如果 Mode A 提交返回不确定错误（例如 Raft Leader 在多数派提交后宕机），Actor 会主动从 `MetaStore` 同步最新 `next_offset` 和 `producer_states`，确保客户端随后的重试被干净去重。

---

### 二、为什么这样实现？而不是更简单的替代方案

这条路径上我们前后权衡过三种工程方案：

- **为什么不对每个请求直接 `tokio::spawn` 并发执行？** 那样看似最简单，但同一条 TCP 连接上 `seq=0` 和 `seq=1` 会在 Tokio 调度器里竞态超车，直接把默认开启幂等的 `franz-go` 和 Java 客户端打成 `OUT_OF_ORDER_SEQUENCE_NUMBER`。
- **为什么不直接在单连接里做全串行执行？** 我们真这么干过——代价是 16 连接 × `in_flight = 5` 的 4 KiB 稳态写入吞吐从每秒 25,994 批暴跌到 9,702 批，1,000 分区小包从每秒 44,989 批暴跌到 10,406 批。根因在于每条连接同时只能放 1 辆车进 WAL group commit，彻底浪费了流水线并发。
- **为什么用“非写入请求到来时排空在飞 Produce”而不是全连接统一锁？** 生产环境里客户端通常把生产连接和消费连接分开，纯生产连接上这套排空屏障的触发次数为零；而混发连接（如先建主题再写、或写完立刻在同一连接读取）又能 100% 保证因果序和 Read-Your-Own-Writes。

---

### 三、我们在这条路径上亲手踩过的四个真实坑

1. **坑一：全串行屏障导致的 2.68x–4.32x 吞吐腰斩**
   早期修复单连接乱序时，我们把 `ApiKey::Produce` 放进了单连接 `prev_stateful_done` 串行链，结果回归压测立刻暴露吞吐腰斩。改成两阶段入队后，在 4 核 `ext4` DirectSync WAL 实测中，16 分区 4 KiB 吞吐从 9,702 批/秒跃升至 25,994 批/秒（103.3 MiB/s，P50 延迟从 9.19ms 降至 3.03ms），1,000 分区 512B 吞吐从 10,406 批/秒跃升至 44,989 批/秒（P50 延迟从 8.68ms 降至 1.67ms）。
2. **坑二：用无条件 `saturating_sub(1)` 维护在飞写入计数导致的漏排空**
   当队列里混有 `[Fetch, Produce]` 时，如果 `Fetch` 先出队却把 `in_flight_produces` 减了 1，后面紧跟的 `DeleteTopics` 就会误以为已经没有在飞写入。后来改由 `FuturesOrdered` 精确返回 `(Bytes, bool)` 标记，只对真正的 `Produce` 条目递减计数。
3. **坑三：同连接流水线 `[CreateTopics, Produce]` 永久死锁**
   最初写两阶段入队时，如果前面有 `CreateTopics` 挂在 `in_flight` 里，紧随其后的 `Produce` 直接在读循环里写了 `prev_stateful_done.await`。但 `FuturesOrdered` 不会自己后台推进——它只有在 `select!` 里被 poll 时才会执行。结果读循环干等 `CreateTopics` 发信号，`CreateTopics` 又等着读循环回到 `select!` 轮询它，直接死锁。改成调用 `drain_in_flight` 主动驱动 `in_flight.next().await` 后彻底根治。
4. **坑四：`acks=0` 多回包撕裂 TCP 连接**
   早期 `Produce` 无论 `acks` 取值都编码回包，导致真实 Kafka 客户端在 `acks=0` 后下一帧 `correlation_id` 全部错位断连。现在在 `finish_produce_request` 中对 `acks == 0` 严格产出空切片跳过写回。

---

### 四、写这篇时顺手审计源码挖出并已修复的 3 个真实 Bug

这次逐行对照源码写文章的过程中，三方模型交叉审计又额外挖出了 3 个真实代码缺陷，我们已经在定稿前拆成两个独立原子 commit 全部修掉并补齐回归单测：

1. **31 位序列号回绕误判与负数溢出（已修复）**：旧实现用 `bm.base_sequence.wrapping_add((count - 1) as i32)` 计算 `last_seq`，跨过 `i32::MAX` 时会溢出成负数；且在 `st.last_sequence == i32::MAX` 时，合法回绕的 `base_sequence == 0` 会先命中 `<= st.last_sequence`，被误判为重复重试直接丢弃写入。现已统一改为 31 位模运算与环形后向距离判定，并新增单测验证 `i32::MAX -> 0` 回绕、回绕前重复重试和乱序拒绝。
2. **同批合并内提前确认未落盘重复重试（已修复）**：旧实现在同一个 `batch_cmds` 合并批里遇到 `pending_pstates` 重复重试时，不等 WAL/S3 落盘就立刻回复 `Ok`。一旦随后的刷盘失败，第一条收到 `Err` 而第二条却提前收到了 `Ok`。现已引入 `deferred_dup_replies`，强制与本批持久化结果共进退。
3. **`SaslAuthenticate` 成功后流水线帧停滞与陈旧状态屏障（已修复）**：旧实现在 `SaslAuthenticate` 成功后执行 `break` 跳出内层解帧循环以升级 `frame_limit`，但如果客户端在同一个 TCP 包里把 `[SaslAuthenticate, Produce]` 流水线发出，`Produce` 已经躺在 `read_buf` 里，跳出循环进入 `select!` 会反过来阻塞在 `reader.read_buf` 上苦等更多字节。现已改为在认证成功后就地升级 `frame_limit = max_request_bytes` 并 `continue`，同时在 `in_flight.is_empty()` 时清理 `prev_stateful_done`。

---

### 五、当前仍保留的已知边界与权衡

修完上述 Bug 后，这条链路上仍有两处刻意保留的工程边界需要读者心里有数：

1. **单槽位幂等状态 vs Kafka 5 槽位滑动窗口**：当前每个 `(producer_id, partition)` 只持久化最新一条 `ProducerSeqState`，对于“上一批精确重传”和“历史旧批跳过不重复写入”完全正确；但如果客户端在 `in_flight = 5` 下重传了倒数第 3 批，返回给客户端的 `base_offset` 会是最近那批的 `last_base_offset` 而非倒数第 3 批当初精确的偏移量。对于绝大多数不依赖历史重传精确返回旧偏移量的业务完全够用，若后续要对标 Kafka 完整 5-slot 语义，可将单条状态扩成长度 5 的环形缓冲。
2. **单分区邮箱 1,024 满载时的连接级背压**：当某个极端热点分区的 1,024 有界通道彻底打满时，`enqueue_produce(...).await` 会暂停该连接的读循环直到邮箱腾出槽位。由于读循环与 `select!` 位于同一连接任务内，这可能短暂延迟同连接上已就绪响应的写出。当前依靠单连接 `MAX_IN_FLIGHT = 16` 已经把单连接占用的槽位上限压得很低，但在数百连接同时打爆同一分区的极端场景下，后续可考虑给 `enqueue_produce` 配合非阻塞 `try_send` 或独立的读写双任务拆分。

---

### 附录：锁死这条路径的核心测试清单

- 单连接 `acks=0` 静默与流水线 FIFO 单测：`p0_1_acks_zero_no_wire_response_and_pipelined_fifo_order`（`crates/borges-broker/src/tests.rs`）
- 幂等去重、乱序/旧世代/非法压缩码 TCP 单测：`idempotent_producer_dedup_and_codec_rejection_over_tcp`、`max_connections_permit_release_metrics_probes_and_pipelined_idempotent_produce`（`crates/borges-broker/src/tests.rs`）
- 31 位序列号回绕单测：`idempotent_sequence_31bit_wraparound_accepts_zero_and_dedups_max`（`crates/borges-storage/src/lib.rs`）
- 原地 `baseOffset` 修补、CRC32C 校验与 5,000 次畸形帧/66 MiB 解压炸弹模糊单测：`patch_offsets_preserves_crc_and_counts_records`、`corrupt_crc_batch_is_rejected`、`fuzz_5000_randomized_malformed_frames_and_decompression_bomb_never_panic`（`crates/borges-proto/src/lib.rs`）
- 真实客户端与差分对拍：3 节点 `franz-go` 154 项一致性测试（含 50 并发 20,000 条写入）与 Apache Kafka 4.0.0 线协议差分对拍（`benchmarks/run_3broker_franz_conformance.sh`、`benchmarks/run_kafka_differential_oracle.sh`）


---

## Feature 02：分片 DirectSync 预分配环形池 WAL 与撕裂写恢复

如果说上层网络流水线决定了消息队列能“接住”多少并发，那么本地预写日志（WAL）的设计就直接决定了在强持久化（每批落盘必刷盘）前提下，吞吐的物理天花板在哪里。

在通用云盘和本地 ext4 文件系统上做强持久化 WAL，有三个经典性能杀手：第一是每次追加写触发文件系统元数据扩容（ext4 extent 分配与文件大小更新），导致 `fdatasync` 背后附带沉重的日志提交；第二是所有分区挤在单把文件锁和单条磁盘队列上，偶发的大消息（例如 256 KiB）直接拖垮 512 B 小消息的尾延迟；第三是依赖 Linux Page Cache 做缓冲写再调 `fdatasync`，在高压写入下容易触发内核回写风暴和长尾抖动。

但性能优化只是故事的一半。**预分配解决的是文件增长成本，分片解决的是写入竞争，对齐缓冲解决的是 Direct I/O 的提交约束——它们并不自动构成崩溃一致性协议。** 一个可以安全循环覆写的 WAL，还必须回答三个硬核问题：重启时如何避免旧数据复活？发生短写或 I/O 错误后持久化前缀究竟停在哪里？切段轮转后如何不漏、不乱地恢复？

这篇深度剖析直接对照当前主线源码（`crates/borges-wal/src/lib.rs`），完整拆解 Borges 这套纯 Tokio 之上的双通道分片 WAL 引擎，并坦诚记录本次逐行三方审计中挖出并已修复的 6 个真实 Bug 与目前仍保留的架构边界。

---

### 一、实现全景：从分片双通道到环形段池

#### 1. 纯 Tokio 隔离模型与大小包双通道

Borges 采用“主运行态保持纯 Tokio，重磁盘 I/O 卸载到独立 OS 线程”（源码中称为 Option A）的架构，避免了引入双异步运行时的桥接成本。`WalBackend::open_with_options` 启动两类独立的持久化 OS 线程：

- **N 条小包分片通道（`small_shards`）**：每个分片拥有独立的 `crossbeam_channel::bounded(4096)` 队列、独立的 OS 线程和独立的 WAL 文件（主路径、`.s1`、`.s2` 等），遵循“单文件单写者”。写入时若提供 `shard_hint`（存储层传入 `partition` 编号），按 `shard_hint % small_shards.len()` 取模路由；未提供则按原子计数器轮询。
- **1 条大包隔离通道（`jumbo_tx`）**：凡是单批载荷严格大于 `JUMBO_LANE_THRESHOLD_BYTES = 64 KiB` 的写入，直接分流到独立的 `.jumbo` 文件与 OS 线程（队列上限 `1,024`），防止偶发巨型批次挤爆小包分片的 group commit 延迟。

需要注意，当同一个分区既有小于等于 64 KiB 的批次、又有大于 64 KiB 的批次时，它们会分别落入小包分片与 `.jumbo` 两个文件。因此 WAL 层的 `wal_offset` 只是单通道在本次运行内的逻辑偏移，跨通道与跨分区的严格顺序由上层负载中携带的 `(topic, partition, base_offset)` 在重启回放时统一排序并对照 `MetaStore` 水位去重来保证。

#### 2. 三种同步策略与 4 KiB 对齐缓冲（`AlignedBuf`）

`SyncPolicy` 提供三种落盘语义：

- `EveryBatch`：普通写加每批 `fdatasync`；
- `DirectSync`：Linux 下以 `O_DIRECT | O_DSYNC` 打开文件，绕过内核 Page Cache 缓冲回写屏障；仅当文件系统返回 `EINVAL`、`EOPNOTSUPP` 或 `ENOSYS`（如 `tmpfs`）时降级为缓冲写加 `fdatasync`，其他错误（如权限或句柄耗尽）直接报错；
- `OsBuffered`：仅写 Page Cache，用于与 Apache Kafka 默认配置做同口径基准对拍。

为了满足 `O_DIRECT` 的对齐约束，WAL 线程内部维护一块手写的 `AlignedBuf`（初始容量 `256 KiB`，按 `4,096` 字节固定对齐单元向系统分配器申请可复用堆内存）。每次 group commit 在收到首条请求后，非阻塞捞取后续请求，直到达到软上限 `MAX_GROUP_COMMIT_REQS = 512` 条或 `MAX_GROUP_COMMIT_BYTES = 2 MiB`（判断在 `try_recv` 之前执行，因此首条或最后一条可能使单批略超 2 MiB）。所有请求编码完毕后，如果开启了 `direct` 模式，调用 `pad_to_sector()` 用零字节补齐到下一个 4 KiB 边界再提交写入。

这里也存在一个清晰的代价权衡：在低并发单条小包场景下，4 KiB 尾填充会引入显著的写放大（例如单独落盘一条 512 B 负载加 16 B 帧头，补齐到 4,096 B 时物理写入放大接近 8 倍）；只有当上层流水线并发把多条小包攒进同一次 group commit 时，4 KiB 填充成本才会被摊薄到接近零。

#### 3. 64 MiB 预清零环形段池（`RollingSegmentPool`）

在 ext4 文件系统上，哪怕先调用了 `fallocate`，首次写入“未写过的 extent（unwritten extent）”时内核仍需做元数据转换并刷日志。Borges 在 `open_wal_file_inner` 中对全新的 `DirectSync` 文件用 1 MiB 零块顺序写满 `WAL_SEGMENT_BYTES = 64 MiB` 并 `sync_data()`，把 extent 提前转为已写状态；源码实测注释记录，仅这一步就将 ext4 上 `O_DIRECT | O_DSYNC` 的持久化吞吐从 `11 MiB/s` 提升至 `36+ MiB/s`（约 3.2 倍）。

为了避免 64 MiB 写满切段时卡顿写入线程，每个分片背后挂着一个 `RollingSegmentPool` 后台线程：小包通道总段数为 `clamp(8 / shards, 2, 4)`（含主文件本身，后台额外预分配其余 1–3 个 `.seg000001..` 文件），`.jumbo` 固定 2 段。旧段写满切换后，不删文件也不重新清零，直接回收句柄进环形队列循环复用。这种设计消除的是**稳态下重复整段预清零带来的额外写放大**，而非消除所有层面的写放大。

#### 4. `io_uring` 4 深度流水线与 `pwritev` 显式偏移回退

在 Linux 上，`WalMode::Auto` 优先探测 `io_uring`（小分片提交环深度 `256`，jumbo `64`），遇到容器 seccomp 限制时自动降级到阻塞写入线程（虽然函数名沿用 `pwritev_worker_loop`，但实际在 Unix 上调用的是 `FileExt::write_all_at` 显式偏移写，`io_uring` 路径调用的也是合并到连续 `AlignedBuf` 的 `opcode::Write`，并非 scatter-gather `writev`）。

在 `io_uring_worker_loop` 中：

- **队列深度分级**：`EveryBatch` 与降级后的 `DirectSync` 使用 `IO_LINK` 串接具有执行依赖关系的 `Write` 与 `Fsync(DATASYNC)`（注意 `IO_LINK` 提供的是顺序依赖与失败取消语义，不是事务原子性），应用层并发深度保持 `max_qd = 1`；成功启用 `O_DIRECT | O_DSYNC` 的 `DirectSync` 以及 `OsBuffered` 维护 `MAX_IN_FLIGHT_IOS = 4` 个 `IoSlot`，允许最多 4 趟 group commit 同时在内核队列中并行飞驰；
- **提交序 ACK 与失败毒化（Lane Poisoning）**：每个 `IoSlot` 的 `user_data` 编码为 `(slot_idx << 1) | is_fsync`，既区分 `Write` 与 `Fsync` 的完成事件，又严格核对 `Write` 的返回字节数必须等于 `expected_write_len`（拦截短写）。`reap_ready_cqes` 按 `slot.seq == next_ack_seq` 递增顺序唤醒 `oneshot`；一旦任意槽位遇到负错误码或短写，整条通道立即进入 `poisoned_err` 状态，所有后续在飞与新到达的写入一律 fail-closed 报错，绝不越过损坏空洞给后续批次返回 `Ok`；
- **安全切段排空**：本段剩余空间不足时，先排空全部在飞 `in_flight_count`（遇到 `EINTR` 自动重试；遇到不可恢复错误则毒化通道并严禁回收旧文件描述符），确认内核不再引用旧文件后再从段池切段并递增 `generation`。

#### 5. 16 字节帧格式与对齐撕裂写恢复

每条 WAL 记录采用小端序编码，布局如下：

- 偏移 `0..4`：魔数 `WAL_FRAME_MAGIC = 0xB06E_5A01`（磁盘字节 `01 5A 6E B0`）；
- 偏移 `4..8`：`payload` 字节长度（不含帧头）；
- 偏移 `8..12`：CRC32C 校验和，覆盖 `generation` 4 字节与完整 `payload`（不含魔数与长度字段）；
- 偏移 `12..16`：`generation` 32 位世代号；
- 偏移 `16..16+len`：原始 `payload` 字节。

举一个具体例子说明恢复扫描如何工作：假设 `DirectSync` 在偏移 `0..116` 写了第 1 帧（`gen=4`），随后用零字节补齐 `116..4096`，在偏移 `4096` 写入第 2 帧（`gen=4`），而偏移 `4300` 处还残留着上次环形复用遗留的 `gen=3` 旧帧。重启调用 `recover_wal_frames` 时，扫完第 1 帧停在 `pos = 116`，发现当前不在 4 KiB 边界上且 `116..4096` 全为零，于是探测偏移 `4096` 命中合法魔数后继续读出第 2 帧；接着读到 `pos = 4300` 发现 `frame_gen (3) != expected_gen (4)`，立刻停止并返回前 2 帧。

---

### 二、为什么这样实现？而不是更简单的替代方案

- **为什么选“纯 Tokio + 独立 WAL OS 线程”，而不是迁移到 Thread-per-Core 异构运行时？** Kafka 控制面、OpenRaft、对象存储 SDK 和 TLS 生态全部深度绑定 Tokio。把同步落盘隔离在独立 OS 线程上，既保住了标准 Tokio 生态，又能直接驾驭 `io_uring` 与 `O_DIRECT | O_DSYNC`。
- **为什么不每写满 64 MiB 就创建新文件并删除旧文件？** 在云盘和本地 ext4 上，持续新建并清零 64 MiB 文件会带来 2 倍稳态写入放大和周期性文件系统元数据抖动；环形复用把一次性的清零开销摊平到了启动阶段。
- **为什么小包按分片走多文件，大包单独走 `.jumbo`？** 如果把 256 KiB 大包和 512 B 小包混在同一个 group commit 队列里，大包不仅会拖慢小包的刷盘延迟，还会迅速撑爆 `2 MiB` 组批阈值，拉高小包分区的 P99 尾延迟。

---

### 三、本次三方审计挖出并已修复的 6 个真实 Bug

在写这篇深度剖析并组织三方模型 High 对照 `crates/borges-wal/src/lib.rs` 全量逐行审计时，我们一共挖出了 6 个高危实现漏洞，并在定稿前拆成 3 个独立原子 commit 全部修完并补齐回归单测：

1. **`DirectSync` 批尾 1–3 字节零填充导致整段后续数据静默截断（已修复）**：当某批未填充长度满足 `len % 4096 ∈ {4093, 4094, 4095}` 时，旧代码直接读 4 字节魔数会跨进下一扇区前几字节，既不是 `0` 也不是 `WAL_FRAME_MAGIC`，直接 `break` 丢弃后面整个 64 MiB 段的数据。同时，旧代码在 `pos % 4096 == 0` 恰好遇到全零空洞扇区时反而会错跳 4,096 字节越过缺失批次。现已改为“仅当严格处于扇区内部（`rem < 4096`）且剩余尾部全为零时才探测下一 4 KiB 边界”，彻底同时根治两个边界 Bug。
2. **`recover_all_shard_frames` 漏扫 `.seg000001..` 轮转段且未按世代排序（已修复）**：旧恢复函数只扫描主文件、`.s1..s{N-1}` 和 `.jumbo`，如果 Broker 在 Mode B 写满 64 MiB 切到 `.seg000001` 后崩溃，轮转段里的未上云数据会完全丢失。现已改为枚举每条通道的基文件与全部 `.seg*` 文件，提取各自 `generation` 后按世代升序回放，且仅忽略 `NotFound` 错误。
3. **重启时 `generation` 恒从 `1` 开始导致旧帧复活（已修复）**：旧实现每次重启打开已有 WAL 文件都从偏移 0 以 `generation = 1` 开始覆写。如果上次运行写了 A、B 两帧（均为 `gen=1`），重启覆写与 A 等长的新帧 C 后崩溃，B 会因同世代且 CRC 合法而被复活重放。现已新增 `next_generation_for_lane`，启动时仅读取各段前 16 字节帧头取 `max_gen + 1` 作为新世代起点。
4. **后续段 `DirectSync` 静默降级丢弃持久化语义，且关闭时误删已有段（已修复）**：旧 `open_wal_file_with_direct` 丢弃了 `direct_enabled` 返回值，且 `open_wal_file_inner` 对所有打开错误无差别降级，一旦 `.seg*` 意外降级为缓冲文件，worker 仍以为是 `O_DSYNC` 而不调 `fdatasync`，静默丢失持久化。同时段池退出时无条件删除了未发送的已有段文件。现已改为仅对 `EINVAL`/`EOPNOTSUPP`/`ENOSYS` 降级、`open_wal_file_with_direct` 对降级直接 fail-closed 报错，并仅删除本次新建的临时段。
5. **`pwritev` 路径的游标漂移与 I/O 错误后继续 ACK（已修复）**：旧代码使用依赖内核游标的 `write_all` 并在写入前推进 `offset`，失败后仍继续服务后续批次，导致恢复在空洞处截断、后续已 ACK 数据全部丢失。现已改用显式偏移的 `FileExt::write_all_at`，并在首次错误后立刻毒化整条通道。
6. **`io_uring` 短写漏检、部分 SQE 入队风险与 `EINTR` 提前切段（已修复）**：旧代码仅检查 `cqe.result() < 0` 且 `Write`/`Fsync` 共用相同 `user_data`，无法发现短写；`Write` 入队成功而 `Fsync` 入队失败可能留下孤儿 `IO_LINK` SQE；切段排空遇到 `EINTR` 会直接 `break` 回收仍在飞的文件句柄。现已全部通过 tagged `user_data`、入队前检查 `sq.capacity() - sq.len() >= expected_cqes`、`EINTR` 重试循环以及通道毒化机制彻底封堵。

---

### 四、正确性边界：当前仍保留的 4 项架构级演进空间

修完上述 6 个 Bug 后，这条 WAL 路径上仍有四项更底层的架构权衡值得诚实记下，供后续演进时按需补强：

1. **环形段池尚未引入对象存储 checkpoint 水位门控**：当前旧段切出后立即调用 `pool.recycle()` 放回池中。在 Mode A（同步等 S3）下写入本身被 S3 节流所以风险极低；但在 Mode B（本地 WAL 先确认、后台异步刷 S3）下，如果 S3 长时间失联且写入量超过 `段数 × 64 MiB`（jumbo 为 128 MiB），环形覆写可能覆盖尚未刷上 S3 的热数据。生产 Mode B 若需容忍超长 S3 断网，需给 `RollingSegmentPool` 增加 `reclaim_up_to(flushed_gen)` 水位门控，满池时向上层施加背压。
2. **`async fn append_sharded` 内调用阻塞式 `crossbeam::send`**：正常负载下 4,096 槽位极难打满，但一旦磁盘彻底卡死导致通道满载，阻塞 `send` 会占用 Tokio worker 线程。后续可切换为 `tokio::sync::mpsc::channel`（async 端 `send().await`，WAL OS 线程端 `blocking_recv()`）。
3. **预清零与新建文件的目录项持久化细节**：新建 WAL 文件后目前尚未对父目录调用 `fsync`，且预清零仅在 `existing_len == 0` 时触发（若清零到一半断电留下半截文件，重启不会补齐到 64 MiB）。后续可改为 `existing_len < WAL_SEGMENT_BYTES` 时补齐，并对父目录补一次 `fsync`。
4. **恢复内存峰值与 `generation` 头部化**：当前 `recover_wal_frames` 一次性 `std::fs::read` 读取整段 64 MiB，大段数启动时瞬时 RSS 偏高；且 `expected_gen` 由首帧推断，若某回收段第一批写入尚未落盘就崩溃，首帧仍是旧世代。更终极的形态是流式分块读取配合独立的 4 KiB 持久化段头（记录单调 `u64` epoch 与起始 LSN）。

---

### 附录：锁死这条路径的核心测试清单

- 三模式基础写入与偏移验证：`wal_append_works_across_modes`（`crates/borges-wal/src/lib.rs`）
- 尾帧负载损坏截断恢复：`wal_recovery_stops_cleanly_at_torn_write`（`crates/borges-wal/src/lib.rs`）
- 6 帧 WAL 全字节前缀穷举截断 + 第 3 帧逐字节位翻转：`wal_exhaustive_byte_prefix_truncation_and_single_byte_corruption`（`crates/borges-wal/src/lib.rs`）
- 4 KiB 扇区零填充、旧世代拦截与精确 EOF 边界：`wal_recovery_handles_sector_padding_generation_wrap_and_exact_eof`（`crates/borges-wal/src/lib.rs`）
- 1–3 字节紧填充穷举与空扇区空洞禁跳验证：`wal_recovery_handles_1_to_3_byte_padding_and_never_skips_empty_sector`（`crates/borges-wal/src/lib.rs`）
- 轮转 `.seg*` 按世代升序恢复与重启世代递增防复活验证：`wal_recovery_reads_rotated_segments_in_gen_order_and_bumps_gen_on_restart`（`crates/borges-wal/src/lib.rs`）


---

## Feature 03：并发上传与有序提交——Borges 的 Streamset 设计

把消息队列搬到对象存储（S3）上，最容易掉进两个互相拉扯的陷阱：如果每个分区各自发 S3 PUT，上千个分区每秒就能制造数万次小对象上传，推高 API 账单并触碰对象存储前缀限流；反过来，如果把所有分区打包进共享对象并串行上传，云上约 50 毫秒一次的 S3 RTT 又会把吞吐锁死在很低的水平。

但 Streamset 真正的难点并不在于把多个分区的数据塞进同一个对象，而在于**协调三个彼此独立的时刻：对象何时上传成功，元数据何时对读者可见，以及旧数据何时可以安全删除。** 并发上传解决吞吐问题，有序提交解决可见性问题，垃圾回收则必须证明一个对象不再被任何读者或未来的提交所需要。这三个问题彼此相关，却不能用同一个完成信号代替。

这篇深度剖析直接对照当前主线源码（`crates/borges-storage/src/streamset.rs`），把 Borges 的多分区打包、并发上传与链式提交屏障、字节预算背压以及两阶段回收拆解清楚，同时记录我们在本次三方审计中挖出并已修复的 4 个真实漏洞，以及目前仍保留的架构边界。

---

### 一、实现全景：从打包上传到安全回收

#### 1. 本地对象键生成与 256 种十六进制前缀

每次刷盘都需要一个唯一的对象键。早期常见做法是向 Raft 请求全局自增编号，但那会给每次刷盘平白增加一趟共识往返。Borges 在 `next_local_streamset_key()` 中改为完全本地生成：

- 首次调用时通过 `OnceLock` 惰性初始化 `PROCESS_NONCE`（取当前纳秒时间戳截断为 `u64`，异或左移 32 位后的进程 PID）；
- 每次刷盘原子递增 `LOCAL_SEQ` 并附带当前纳秒时间戳；
- 将 `proc_id` 与 `seq` 通过两个 64 位混洗常量混淆后取高 8 位异或低 8 位，生成 `00..ff` 共 256 种两位十六进制前缀（完整格式见文末附录）。

这样既省掉了一趟发号 RTT，又通过分散的前缀降低了热点与集群规模下的前缀限流概率。

#### 2. 跨分区连续偏移切段与零拼接 `PutPayload`

当 `flush_batches` 收到一批跨主题、跨分区的 `PendingBatch` 后，会先按 `(topic, partition, lease_epoch)` 三元组归类进有序 `BTreeMap`：

- 每组内按 `base_offset` 排序，并按 `prev.next_offset == b.base_offset` 切分成若干严格连续的偏移段（contiguous runs）。这样即使某分区中间存在偏移断层，或者同一批里混入了不同租约世代的批次，都不会生成跨越空洞的错误 `SegmentEntry`，租约世代也得以原样透传给 `MetaStore` 做围栏校验；
- 对每个连续段提取 Kafka v2 RecordBatch 字节 `35..43` 中的最大时间戳 `maxTimestamp`（若为非正数则回退为当前系统时间），收集该段关联的 `producer_update`，并记录它在共享对象里的 `(byte_offset, byte_len)`；
- 所有分区的 `Bytes` 切片直接通过 `PutPayload::from_iter(chunks)` 组装成一次 S3 PUT 请求，打包层复用已有的 `Bytes` 切片，避免为整块 Streamset 额外分配并拼接连续内存。

#### 3. 并发上传与链式提交屏障（Chained Commit Barrier）

为了让多个在飞 S3 PUT 并发执行、同时保证元数据提交按派发顺序进入 `MetaStore`，`flusher_loop` 维护了一把容量 `max_in_flight`（默认 `16`）的并发许可信号量 `sem`，以及一条单向传递的完成链 `prev_commit_done: Option<oneshot::Receiver<()>>`。

用三个依次派发的任务 A、B、C 来理解这条链最直观：

- 主循环派发 A、B、C 时，把 A 的完成信号交给 B，把 B 的完成信号交给 C；
- A、B、C 并发执行 `store.put`，各自携带 `put_attempt_timeout`（默认 15 秒）单次超时，最多尝试 `MAX_PUT_ATTEMPTS = 6` 次（即 5 次重试）；遇到包含 `503` 或 `SlowDown` 的错误时，退避上限乘以 3 倍；
- 无论 PUT 最终成功还是 6 次耗尽失败，任务在释放自己的完成信号之前，**都必须先 `prev.await` 等待前序屏障完成**。这样即使中间任务 B 提前失败，任务 C 也绝不会越过仍在慢速上传的任务 A 提前进入 `commit_streamset`；
- 上传成功并穿过前序屏障后，任务通过 `spawn_blocking` 调用 `meta.commit_streamset(&commits)`，提交成功后才通过 `flushed_watermark.fetch_max(next_offset, Ordering::Release)` 尝试推进热尾缓存的安全淘汰水位，并唤醒 Mode A 的同步等待者 `ack`。

当外部调用 `flush_now()`（例如优雅停机排空）或通道关闭时，主循环先调用 `sem.acquire_many(max_in_flight)` 等所有在飞任务结束，再内联刷出最后积压的 `pending` 批次，并且会在 `flush_now()` 中检查历史后台任务是否记录过失败错误，避免返回虚假的 `Ok`。

#### 4. 自适应攒批与 RAII 字节预算背压

当对象存储变慢或出现短时黑洞时，如果任由上游无节制塞入内存队列，Broker 很快会 OOM。Borges 采用了两层背压配合：

- **RAII 字节预算许可（`ByteBudgetPermit`）**：每个 `StreamsetFlusher` 维护一把总容量 `max_buffered_bytes`（默认 `128 MiB`，钳制在 `u32::MAX` 与 `Semaphore::MAX_PERMITS` 以内）的信号量。单批载荷超过预算上限会被直接拒绝；合规批次必须在同一个 `enqueue_timeout`（默认 10 秒）截止时间内依次拿齐字节许可并写入容量 `32,768` 的命令通道。拿到的许可装进 `ByteBudgetPermit` 一路随批次进入上传任务，无论成功、失败还是取消，Drop 时都会自动归还许可并扣减 `buffered_bytes`，保证零许可泄漏。
- **许可感知的自适应攒批**：在 `flusher_loop` 的 `tokio::select!` 中，当触发条件满足（普通写入达 `max_bytes`、Mode A 同步写入达 `sync_flush_bytes` 或 `sync_coalesce_window` 默认 `min(flush_interval, 15ms)` 到期、或周期 `ticker` 触发）但所有 `max_in_flight` 许可均被占满时，主循环不会停摆，而是同时监听“等待许可释放”与“继续接收新批次”（直到 `pending_bytes` 达到 `hard_cap = max_bytes * 8`），把背压期间的新写入自然合并进更大的下一趟对象。

#### 5. 常规两阶段 GC 与 Fail-Closed 孤儿清扫

共享对象的回收由两条通过元数据状态协同的路径共同完成：

**常规两阶段 GC（`run_streamset_gc_once`）** 回收曾被元数据引用、如今因保留策略或 Lakehouse 压实而引用计数归零的对象。阶段一在 Raft 状态机里将对象移入 `pending_gc_objects` 并写下宽限期 `delete_after_ms`；阶段二列出到期对象后，在真正调用 `store.delete` 前，对所有构建（包括 Debug 与 Release）无条件再次查询 `meta.is_object_referenced(&key)`。一旦发现仍有活分区引用，立即跳过并计入 `skipped_live_ref`；删除时将 `NotFound` 视为幂等成功，最后调用 `meta.complete_gc_objects` 清理墓碑。

**Fail-Closed 孤儿清扫器（`run_orphan_s3_sweeper_once`）** 负责寻找“上传 S3 成功、但在提交 Raft 前崩溃或被围栏拦截”的孤儿 `.bst` 对象。它靠两道护栏降低误删风险：第一是年龄护栏，拒绝 `min_age < 1ms` 的非法配置，并跳过缺失时间戳（`last_modified == 0`）或年龄不足 `min_age` 的对象，保护在飞的 Mode A 与 Mode B 上传窗口；第二是元数据 Fail-Closed 护栏，按对象生命周期单向推进顺序依次查询 `is_object_referenced` 与 `is_object_pending_gc`，任何元数据查询错误都会直接中止清扫，绝不在失联时盲删。

---

### 二、为什么这样实现？而不是更简单的替代方案

- **为什么用“并发上传 + 链式提交屏障”，而不是串行上传？** 在 50ms RTT 的对象存储上，理想串行上限仅约 20 PUT/s，16 路并发可将上传并行度拉高至理论约 320 PUT/s；同时在正常路径上保留提交有序性，避免分区偏移乱序。
- **为什么同一次刷盘的重试要复用对象键，而不同刷盘要使用不同对象键？** 同一次刷盘在 PUT 超时重试时，前一次请求可能已经在服务端落盘，复用同一对象键做幂等覆写可以避免凭空制造额外孤儿对象；而不同刷盘使用独立对象键，则避免了并发刷盘或僵尸 Broker 互相覆盖。此外，`commit_streamset` 失败时故意不立刻 `store.delete`，因为提交超时并不代表 Raft 未达成多数派，统一交由后续孤儿清扫器按安全窗口兜底。
- **为什么用字节信号量而不是固定消息条数做背压？** 1,000 条 100 字节消息与 1,000 条 1 MiB 消息的内存占用差了一万倍，按字节计费配合 RAII 才能准确把控在途数据量。

---

### 三、本次三方审计挖出并已修复的 4 个真实 Bug

在逐行对照 `crates/borges-storage/src/streamset.rs` 做三方模型 High 审计时，我们挖出了 4 个真实缺陷，并已在定稿前拆成 2 个独立原子 commit 全部修复：

1. **链式提交屏障在中间任务 PUT 失败时确定性断链（已修复）**：旧实现里，当任务 A 慢速上传、任务 B 的 PUT 6 次失败时，B 在 `flush_batches` 里提前 `return Err`，根本没有执行 `prev.await` 就触发了外层的 `commit_done_tx.send(())`，导致任务 C 直接越过尚未完成的任务 A 进入 `commit_streamset`。现已改为无论 PUT 失败还是超时，返回前都必须先 `prev.await` 等前序屏障完成，并新增确定性单测锁死这一不变量。
2. **`FlushNow` 与关机排空吞掉后台上传失败（已修复）**：旧 `flush_now()` 用 `sem.acquire_many` 等完在飞任务后，如果 `pending` 为空就直接返回 `Ok`，完全吞掉了前序后台任务的失败；关机路径更是直接 `let _ =` 丢弃最后一批的错误。现已新增 `last_async_err` 记录后台错误并在 `FlushNow` 中显式透传，关机失败时输出 `error!` 日志。
3. **超限单批绕过字节预算且 `tx.send` 不受超时约束（已修复）**：旧 `enqueue` 将大于 `max_buffered_bytes` 的批次截断为 `max_buffered_bytes` 放行，既低估内存又造成信号量队头阻塞；且 `tx.send().await` 位于 `timeout` 之外，在通道满载时可能无限挂起。现已改为超限直接拒绝、钳制信号量容量防 `u32::MAX` 截断，并让许可申请与通道发送共享同一个 `deadline`。
4. **孤儿清扫器缺少零时间戳与零年龄保护（已修复）**：若兼容 S3 存储返回缺失/纪元零的 `last_modified`，或误传 `min_age = 0`，旧逻辑会把刚上传的对象当成陈旧孤儿直接删除。现已对 `min_age < 1ms` 直接报错拒绝执行，并对 `last_mod_ms == 0` 默认 fail-closed 跳过。

---

### 四、当前仍保留的架构级边界

修完上述 4 个 Bug 后，这条链路上仍有四项需要清醒认知的架构权衡：

1. **孤儿清扫与迟到提交的严格互斥仍依赖外部前提**：目前 `streamset.rs` 尚未强制 `commit_deadline`，且 `spawn_blocking` 里的 `commit_streamset` 没有超时控制。如果某个任务在 PUT 完成后因前序阻塞或 Raft 停顿超过 `min_age`，仍存在被清扫器误判删除后才提交悬空指针的理论窗口；最彻底的演进方案是在 Raft 状态机中引入 `MarkOrphan(key)` 先标记再物理删除，或强制 `commit_deadline` 围栏配合 Leader 线性一致读。
2. **全局链式屏障的跨分区尾延迟耦合与失败恢复**：当前所有分区共用一条全局屏障链，若任务 A 的 S3 PUT 遇到长尾超时，会拖慢后续无关分区的提交；同时 `commit_streamset` 对瞬时 `NotLeader` 暂无内置重试，Mode B 后台失败后的数据兜底依赖本地 WAL 重放而非 flusher 内置重入队。未来高并发演进可将全局链拆分为按分片/按分区的独立屏障。
3. **PUT 退避窗口偏短与伪抖动**：当前 5 次重试的总退避窗口仅约 0.31 秒（命中 `503` 约 0.93 秒），且退避种子由对象大小和尝试次数决定性算出（超时分支无抖动），对权限类永久错误也未区分快速失败。面对持续数秒的云端 S3 限流，后续应接入真随机 Full Jitter、结构化错误分类与可配置退避上限。
4. **容器环境对象键唯一性增强**：在 Kubernetes 中多数 Pod 的进程 PID 均为 1，当前 `PROCESS_NONCE` 仅混入时间与 PID，后续可混入 `broker_id` 或 128 位 CSPRNG 随机数彻底消除极低概率的时钟对齐碰撞。

---

### 附录：对象键格式与核心测试清单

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

## Feature 04：三层冷热读取——Actor 内规划、Singleflight 去重与 Parquet 回放

在存算分离的消息队列里，消费流量天然分成三种截然不同的形态：实时追尾消费（读最新几毫秒的内存热尾）、故障切换或消费组回溯时的温数据读取（读对象存储里的原始 Streamset 分段），以及原始分段被 GC 后的历史冷读（直接从 Lakehouse Parquet 列存重建 Kafka 记录）。

三层读取最难的地方，并不是从三个不同的位置取回数据，而是**证明哪些数据已经被连续读取**。假设消费者从偏移 0 开始回放：Parquet 保存了前 100 条记录，S3 温层保存了接下来的 100 条，内存热尾从偏移 200 开始。如果一次 Parquet 读取因预算限制只返回了前 50 条，下一次读取的位置必须是 50，而不是 200——哪怕热尾已经准备就绪，Broker 也绝不能越过尚未读取的历史数据。

换句话说，**读路径的 `cursor` 和写路径的 `watermark`，本质上都是对连续数据覆盖范围的承诺。两者都不能凭下一层的起点或当前看到的最大偏移量来盲目推进。**

这篇深度剖析对照当前主线源码（`crates/borges-storage/src/lib.rs` 与 `crates/borges-lakehouse/src/lib.rs`），完整拆解 Borges 的三层读取架构，以及我们在本次三方审计中挖出并已修复的 6 个真实 Bug 与当前仍保留的边界。

---

### 一、实现全景：Actor 内规划、I/O 外置执行

#### 1. 分区 Actor 内做纯内存规划（`PlanFetch`）

每个分区由独占的 `partition_actor_loop` 管理本地热尾状态，内部状态本身无须锁保护。当 `PartitionHandle::fetch` 发送 `PlanFetch` 时，Actor 只做内存级判定，绝不在 Actor 协程内等待 S3 或 Parquet I/O，从而避免慢冷读直接占用分区 Actor 阻塞同分区的并发写入：

- **热路径（`FetchPlan::Hot`）**：只要 `fetch_offset >= tail_start`、`fetch_offset >= next_offset`（例如热尾为空时在 HWM 处长轮询）或未启用共享元数据，直接短路走热路径。命中热尾时按 `next_offset` 调用 `partition_point` 二分定位；单批次命中时零拷贝克隆 `Bytes` 引用返回，多批次命中时按实际字节数 `reserve(add_bytes)` 拷出。
- **冷路径（`FetchPlan::Cold`）**：只有当 `fetch_offset < tail_start` 且小于 `next_offset` 时，Actor 才拍下当前 `high_watermark`、`tail_start` 以及受 `max_bytes` 限制的热尾前缀快照并返回，把后续温 S3 与冷 Parquet I/O 全部交给调用方协程在 Actor 之外执行。

#### 2. 物理隔离的 `WarmSegmentCache` 与接管预热

为了防止历史回溯瞬间把实时追尾缓存冲刷干净，热尾缓存 `TailCache` 与温段缓存 `WarmSegmentCache` 做了严格的物理隔离：

- `WarmSegmentCache` 挂在 `PartitionHandle` 上，键为 `(object_key, byte_offset, byte_len)`，内部用 `HashMap` 做 O(1) 查找配合 `VecDeque` 做 FIFO 淘汰，持锁临界区极短且绝不跨 `.await`；
- 每个分区上限 `8 MiB`，同时受全进程共享的原子全局预算 `MAX_GLOBAL_WARM_CACHE_BYTES = 256 MiB` 约束，分区销毁时在 `Drop` 中归还所占全局字节数；
- 无状态 Broker 刚接管带有历史分段的分区时，`PartitionHandle::spawn` 会派生一个尽力而为的后台预热任务：检查最近 2 个已提交分段，在累计 `4 MiB` 预算内预热 0–2 个分段，并走同一套 `S3Singleflight` 降低首次回溯延迟。

#### 3. 去重与取消可恢复的 `S3Singleflight`

当多个消费组同时回溯同一个未命中温缓存的 S3 分段时，`fetch_cold_and_merge` 通过 `join_all` 并发发起所有未命中分段的读取，并统一路由进 `S3Singleflight`（并发信号量上限由调用方注入，`StorageManager` 默认配置为 `32` 路）：

- 第一个到达的请求成为 **Leader**，在 `in_flight` 表里登记 `watch::channel(None)` 后申请信号量并发起一次 `store.get_range`；同一时段抵达的重叠请求成为 **Follower**，直接 `rx.wait_for(|v| v.is_some()).await` 共享这一次 S3 GET；
- Leader 安装了一个 RAII 守卫 `InFlightGuard`。在异步 Rust 中，如果 Leader 的 Future 在中途被取消或 panic，Drop 会先清理 `in_flight` 登记、再释放 `watch::Sender`，使等待中的 Follower 立刻收到错误返回上层（由调用方决定重试），并保证后续新请求能立刻重新竞选 Leader。它保护的是去重表的可恢复性，而不是吞掉错误。

#### 4. 温层连续性约束与 Parquet 冷读回放

在 `fetch_cold_and_merge` 中，温层读取严格以 `tail_start.min(high_watermark)` 为上界，逐段校验 `seg.base_offset <= expected_next`，一旦发现元数据偏移断层立刻停止拼接，绝不静默跳过空洞。当温层已无覆盖 `cursor` 的分段（例如 Phase 1 GC 已摘除指针），或 S3 返回 `NotFound` 时：

- 如果此前已经拼出一段连续的温层前缀，直接返回已有结果，让客户端下一次 `Fetch` 从真实 `cursor` 继续；
- 否则调用 `LakehouseCompactor::cold_fetch_from_parquet`：读取 `lakehouse/{topic}/metadata/current.snapshot.json`，筛选 `partition` 匹配且 `max_offset >= fetch_offset` 的候选 Parquet 文件，按各文件的 `min_offset` 升序排列后依次读取；
- 候选 Parquet 文件的解码、行过滤与单文件内按偏移排序卸载到独立 `rayon` 线程池（`borges-lakehouse-cpu-{i}`），保留 `_partition`、`_offset`、`_timestamp`、`_key`、`_value` 五列（其中 `_key`/`_value` 保留 `Option` 空值语义），再由异步调用方通过 `build_single_record_batch_full` 重建合法的 Kafka `RecordBatch` v2 直接返回，绝不盲目拼接热尾。

---

### 二、为什么这样实现？而不是更简单的替代方案

- **为什么把 `TailCache` 和 `WarmSegmentCache` 物理拆开？** 历史回溯一次可能扫过几百 MiB 冷数据；若共用同一个 LRU，一个慢消费者做全量回放就会把实时热尾全部挤出内存，让所有实时追尾消费者集体掉进 S3 冷读。
- **为什么 Parquet 编解码放进独立 `rayon` 线程池，而不是直接用 Tokio `spawn_blocking`？** Zstd 压缩与 Arrow/Parquet 列式编解码属于重 CPU 计算，固定线程数的独立 `rayon` 池能有效限定压实与冷读的并行度，减少对网络调度和 Raft 心跳的抢占。

---

### 三、本次三方审计挖出并已修复的 6 个真实 Bug

在逐行对照 `crates/borges-storage/src/lib.rs` 与 `crates/borges-lakehouse/src/lib.rs` 做三方 High 审计时，我们挖出了 6 个高危缺陷，并已在定稿前拆成 2 个独立原子 commit 全部修复：

1. **Parquet 兜底后无条件 `cursor = tail_start` 导致跳洞或重复（已修复）**：旧代码在 `cold_fetch` 返回非空字节后把 `cursor` 直接设成 `tail_start`，且用 `max_bytes.saturating_sub(out.len()).max(1024)` 强行超预算读取。一旦 Parquet 因 `max_bytes` 截断或中间仍有未压实温 S3 分段，后续拼接 `tail_batches` 会制造致命偏移空洞。现已删除 `.max(1024)` 与 `cursor = tail_start`，冷读结果直接返回，并新增回归单测锁死。
2. **温层缺少 HWM 上界与段间连续性校验（已修复）**：旧循环只校验了首段 `selected[0].base_offset > cursor`，未限制 `high_watermark` 上界，也未检查后续段之间是否存在偏移空洞。现已统一按 `tail_start.min(high_watermark)` 截断并逐段校验连续性。
3. **空热尾 HWM 长轮询误入冷路径（已修复）**：当 `TailCache` 为空时 `tail_start = i64::MAX`，连在 `next_offset` 处追尾的请求也会落进 `FetchPlan::Cold` 白白查询 `MetaStore`。现已在 `PlanFetch` 增加 `fetch_offset >= next_offset` 短路。
4. **`compact_and_gc_cycle` 中 `dry_run` 未拦截 `prune_segments` 且宽限期提前缩水（已修复）**：旧实现仅把 `dry_run` 传给了 Phase 2 删除，Phase 1 的 `prune_segments` 仍然真实修改元数据；且 `delete_after_ms` 在压实开始前计算，慢压实会吃掉宽限期。现已改为 `dry_run` 跳过 Phase 1 剪枝，并在所有压实完成后重新取 `now_ms` 计算宽限期。
5. **`rayon` 线程池内 5 处 `downcast_ref().unwrap()` 可直接 abort 整个 Broker（已修复）**：`rayon::ThreadPool::spawn` 默认在 panic 时直接终止进程。现已将 5 处列类型强转全部改为可传播的 `.context()?` 错误返回。
6. **Parquet 文件名缺乏唯一后缀与候选文件未按 `min_offset` 排序（已修复）**：旧文件名仅用 `part-{next_snap_id:016x}.parquet`，并发压实时会直接互相覆盖数据文件；冷读候选列表也未按 `min_offset` 排序。现已为 Parquet 文件名追加进程与时间戳混洗 nonce，并在冷读时按 `min_offset` 升序排列。

---

### 四、当前仍保留的架构级边界

修完上述 6 个 Bug 后，这条三层读取与 Lakehouse 压实链路仍有四项值得清醒记录的演进空间：

1. **Snapshot 提交尚缺 ETag CAS 条件写**：当前 `current.snapshot.json` 仍使用无条件 `store.put`，在极端 Raft 切主双写窗口下仍可能出现后写覆盖先写快照。后续演进应改为记录 `UpdateVersion` 做 `PutMode::Update` CAS 提交（或在 `MetaStore` 内受 Raft term 围栏保护）。
2. **`WarmSegmentCache` 缺少跨分区淘汰**：每个分区独立持有 `Mutex<WarmSegmentCache>`（上限 8 MiB），若前 32 个冷读分区长期占满 256 MiB 全局预算，后续新分区会无法写入温缓存。未来可演进为进程级分片 LRU/FIFO 缓存。
3. **`S3Singleflight` 的 Leader 取消连带报错与超时边界**：当前 Leader 取消后 Follower 会直接收到错误（未自动重选 Leader），且 `store.get_range` 外层暂无显式超时。更彻底的方案是用独立后台 `tokio::spawn` 承载 `get_range` 与缓存回填并绑定超时，让所有调用方都仅作为订阅者。
4. **Parquet 冷读语义与整文件扫描成本**：当前 Lakehouse Schema 只保留 5 个核心列（不含 Kafka headers、原始批次边界与事务控制批），且冷读会整文件下载 Parquet 后再解码。后续演进可接入 `ParquetObjectReader` 按 RowGroup 统计裁剪、共享 Singleflight，并在压实阶段按字节上限分批写入避免超大积压 OOM。

---

### 附录：核心测试与验证清单

存储层单测（位于 `crates/borges-storage/src/lib.rs`）：
- Singleflight Leader 中途取消防毒化与防 Follower 挂起：`s3_singleflight_leader_cancellation_never_poisons_map_or_hangs_followers`
- Singleflight 瞬时 S3 错误防毒化：`s3_singleflight_transient_error_does_not_poison_future_reads`
- Parquet 冷读截断不跳洞验证：`cold_fetch_truncation_never_jumps_cursor_to_tail_batches`

Broker 与 Lakehouse 集成测试：
- 四种读路径（热尾 / 温 S3 / 温缓存 / Parquet 冷层）自差分等价性：`self_differential_four_read_paths_and_two_write_paths_match_byte_for_byte`（`crates/borges-broker/src/tests.rs`）
- Streamset GC 后透明回退 Parquet 冷读：`unified_fetch_falls_back_to_parquet_after_streamset_gc`（`crates/borges-broker/src/tests.rs`）与 `zero_etl_parquet_compaction_and_cold_replay_after_streamset_gc`（`crates/borges-lakehouse/src/lib.rs`）
- 扩容切换冷读基准：`bench-autoscale-handover`（在 50ms S3 RTT 并发冷读场景下实测温层 `GET_amplification = 1.00x`）


---

## Feature 05：谁来协调消费组？从 Rendezvous 哈希到世代围栏

在传统 Kafka 架构里，消费组协调器绑定在内部主题 `__consumer_offsets` 上：先对固定数量的内部偏移分区（默认 50 个）取模，再由该分区的 Leader 负责这个消费组的成员管理与偏移提交。Broker 扩缩容本身不会改变消费组到内部主题分区的映射，但分区 Leader 迁移伴随着内部主题日志的搬迁与重加载。

既然 Borges 已经把消费组的已提交偏移量统一交给 Raft 管理的 `MetaStore` 持久化，消费组协调器就不再需要绑定任何本地磁盘分区。我们在 `crates/borges-broker/src/coordinator.rs` 与 `crates/borges-broker/src/lib.rs` 中实现了一套**无须共识的 Rendezvous 路由 + 内存软状态协调器**，把“谁来协调”和“偏移量存在哪”彻底解耦。

---

### 一、实现全景：从确定性路由到世代围栏

#### 1. 无需共识的 Rendezvous（HRW）路由

如果在存活 Broker 集合上直接用朴素的 `hash % N` 选协调器，3 台扩容到 4 台时会把约 75% 的消费组重新映射，引发大面积重平衡。Borges 在 `select_group_coordinator(group_id, alive)` 中采用了只有约 30 行代码的 Rendezvous（Highest Random Weight，最高随机权重）算法：

- 对存活列表中的每个 Broker，用固定种子的 64 位 FNV-1a 哈希将小端编码的 `broker_id`、`0xff` 分隔符与 `group_id` 折叠为 64 位整数，再经三步 SplitMix64 雪崩混洗（右移 30、27、31 位）改善权重分布均匀性；
- 取 `(weight, broker_id)` 字典序最大的 Broker 作为该消费组的协调器，用不可变的 `broker_id` 做确定性平局决胜。

在已有存活成员视图一致且 `broker_id` 唯一的前提下，每台 Broker 都能独立算出完全相同的协调器，路由计算本身零额外 Raft 请求。3 节点扩容到 4 节点时，理论上只有约四分之一（`1/(N+1)`）的消费组会改变归属迁往 Broker #4，其余约四分之三原地不动，绝不会在原有的 1、2、3 号节点之间互相乱跳。

#### 2. 一次 3 扩 4 时的纯文字走查

用消费组 `orders` 在集群从 3 台扩到 4 台时的完整路径来看这套机制如何运转：

1. 扩容前，存活列表为 `[1, 2, 3]`，HRW 算出 `orders` 归 Broker #1 协调；
2. Broker #4 加入集群并同步存活列表 `[1, 2, 3, 4]` 后，假设 `orders` 的最高权重落到 Broker #4；
3. 客户端按旧缓存向 Broker #1 发出 `Heartbeat` 或 `OffsetCommit`，Broker #1 在入口调用 `is_group_coordinator` 发现本机已不再是协调器，立刻惰性调用 `evict_group("orders")` 清理本机内存状态，并返回 Kafka 错误码 `16`（`NOT_COORDINATOR`）；
4. 客户端收到 `16` 后发起 `FindCoordinator` 定位到 Broker #4，在 Broker #4 上重新执行 `JoinGroup` 与 `SyncGroup` 重建内存成员状态，并通过共享 `MetaStore` 读取此前已持久化的偏移量继续消费。

在入口校验中，`is_group_coordinator` 会同时检查本机租约有效（`is_local_lease_valid()`）以及 HRW 指向本机 `broker_id`。这项检查降低了租约失效的孤立节点继续冒充协调器的风险；同时需要注意，`evict_group` 是请求触发的惰性驱逐，而非成员变更时立即主动扫描全表。

#### 3. 内存软状态与世代围栏

`GroupCoordinator` 在本机内存中通过读写锁维护所负责消费组的软状态（成员表、协议名、`leader_id`、单调递增的 `generation_id` 与分配发布状态 `assigned_gen`）：

- **`JoinGroup`**：对空 `member_id` 使用进程启动随机数（`BOOT_NONCE`）加原子序号生成 `borges-m-{nonce}-{seq}`，避免跨重启或跨协调器切换时发生成员 ID 碰撞；每次加入递增 `generation_id` 并清空全员旧分配；若当前无 Leader 或旧 Leader 已不在成员表，选举新加入者为 Leader。仅 Leader 收到完整成员列表，Follower 收到空列表。
- **`SyncGroup`**：严格校验成员存在（否则返回 `25 UNKNOWN_MEMBER_ID`）与世代号匹配（否则返回 `22 ILLEGAL_GENERATION`）。**仅允许 elected Leader 写入本代分配表**并广播 `assign_tx`；若 Follower 先于 Leader 抵达，会在释放锁后通过 `watch` 通道阻塞等待 Leader 发布本代分配（超时返回 `27 REBALANCE_IN_PROGRESS`），防止 Follower 拿到空分配导致分区被永久孤立。
- **`Heartbeat` 与 `LeaveGroup`**：`Heartbeat` 在读锁下校验成员存在与世代匹配；`LeaveGroup` 按协议版本（`v0..v2` 单成员、`v3+` 多成员列表）逐个移除成员并返回逐成员错误码（未知成员返回 `25`），若旧 Leader 离组则按字典序最小成员 ID 确定性选出新 Leader；只要实际移除了成员且组内仍有剩余成员，立刻递增 `generation_id` 通知其余成员重平衡。
- **`OffsetCommit` 与 `OffsetFetch`**：`validate_offset_commit` 区分无组独立提交（`generation_id == -1 && member_id.is_empty()`，仅当组无活跃受管成员时放行，否则返回 `22`）与受管提交（必须同时命中活跃成员与当前 `generation_id`）。通过内存围栏后写入共享存储，存储瞬时失败返回可重试错误码 `15`（`COORDINATOR_NOT_AVAILABLE`）。`OffsetFetch` 统一支持 v0–v7 单组与 v8 批量多组，以及 `topics == null` 查询全部分区偏移。

---

### 二、为什么这样实现？而不是更简单的替代方案

- **为什么用 HRW 而不是直接对 Broker 数取模？** 对 Broker 数取模在 3 扩 4 时会重映射约 75% 的消费组，而 HRW 只需约 30 行代码就能把归属变更压到约 25%，且原有节点间零互跳。
- **为什么把成员状态放内存、只把已提交偏移量放 Raft？** 成员会话是软状态，协调器切换后客户端按 Kafka 协议重新加入即可重建；已提交偏移量是硬状态，存入共享 `MetaStore` 后新协调器无须搬迁任何本地偏移分区即可查询。当然这也有明确的代价：传统 Kafka 把组世代与偏移量同存于 `__consumer_offsets` 分区，天然拥有跨切主单调递增的持久化世代号，而内存软状态协调器必须在持久化层额外补齐跨协调器围栏才能达到同等强度。

---

### 三、本次三方审计挖出并已修复的 5 个真实 Bug

逐行对照 `crates/borges-broker/src/coordinator.rs` 与 `crates/borges-broker/src/lib.rs` 做三方 High 审计后，我们在定稿前用一个独立原子 commit 修掉了 5 个高优先级缺陷并补齐回归单测：

1. **跨重启/跨协调器 `member_id` 撞号绕过围栏（已修复）**：旧实现使用从 0 自增的 `borges-member-{seq}`，切换协调器或重启后新老成员的 `(member_id, generation_id)` 可能精确碰撞，导致僵尸提交覆写偏移。现已混入进程启动期 64 位 `BOOT_NONCE`。
2. **Follower 先于 Leader 调用 `SyncGroup` 导致分区永久孤立，且非 Leader 可篡改分配（已修复）**：旧实现既不检查调用方是否为 Leader，也不让早到的 Follower 等待 Leader 提交分配，导致 Follower 静默拿到空分配且后续心跳一直返回 `0`。现已引入 Leader 写权限校验与无锁 `watch` 分配发布屏障，并在新世代清空全员旧分配。
3. **`LeaveGroup` 未触发重平衡、未知成员误返 `0`、版本判断与选主非确定性（已修复）**：现已改为按 `api_version < 3` 分支、逐成员返回 `0` 或 `25`、按 `keys().min()` 确定性改选 Leader，并在仍有剩余成员时递增 `generation_id`。
4. **`validate_offset_commit` 条件与注释不一致（已修复）**：将 `generation_id < 0` 收紧为精确的 Kafka 哨兵值 `generation_id == -1`。
5. **`OffsetCommit` 存储错误误返不可重试 `-1` 与 `FindCoordinator` 重复拉取存活表（已修复）**：将存储层瞬时错误改为可重试的 `15`，并在 `FindCoordinator` 批量查询时只拍一次存活列表快照。

---

### 四、当前仍保留的架构级边界与修复路线

在把协调器推向完整生产级 Classic Consumer Group 语义之前，还有四项必须正视的边界：

1. **多成员并发 `JoinGroup` 缺少四态汇聚状态机**：当前每次 `JoinGroup` 都会立即自增 `generation_id` 并返回，缺少 `Empty / PreparingRebalance / CompletingRebalance / Stable` 汇聚窗口与心跳 `27 REBALANCE_IN_PROGRESS` 响应。对于单成员消费组完全正常，但 2 个及以上标准客户端并发重平衡时可能互相作废世代导致难以收敛，需要引入带 `rebalance_timeout` 的 Join 汇聚屏障。
2. **存活视图不一致窗口与 Raft 侧端到端围栏**：HRW 保证相同输入产生相同输出，但不保证扩缩容瞬间所有节点看到同一份存活视图；此外 `validate_offset_commit` 释放读锁后才异步写 `MetaStore`，在途提交缺乏存储层 `coordinator_epoch` 校验。根治方案是在 Raft 状态机 apply 时校验协调器归属或单调持久化 `group_epoch`，并对 `OffsetFetch` 使用线性一致读。
3. **缺少成员心跳超时清理与主动后台驱逐**：若消费进程被 `SIGKILL` 强杀且未发 `LeaveGroup`，其成员记录会滞留在内存中（若死掉的是 Leader 还会阻塞改选）；同时纯惰性 `evict_group` 在组迁走后若无回访请求，可能导致内存残留与回切时旧状态复活。需引入基于 `AtomicU64` 心跳时间戳的后台周期巡检，同时踢出超时成员并清理已失去归属的组。
4. **协议协商与管理 API 联动**：当前 `JoinGroup` 直接采用 `protocols.first()` 而非多成员交集协商；`OffsetCommit` 暂未持久化 `metadata` 与 `leader_epoch`；`OffsetFetch` v0–v1 协议本身不含顶层错误码，需在低版本客户端场景下逐分区回填 `16`。

归根结底，消费组协调必须分别回答三个彼此相关、却不能互相替代的问题：**Rendezvous 哈希回答的是“大家看到同一份成员名单时，谁来负责这个消费组”；世代围栏回答的是“成员变化之后，哪些请求仍然有效”；而持久化层的所有权校验回答的是“协调器本身变化之后，谁还有权修改已提交的偏移量”。**

---

### 附录：核心测试清单

协调器单元测试（位于 `crates/borges-broker/src/coordinator.rs`）：
- Rendezvous 确定性、输入顺序无关性与 3 扩 4 最小扰动：`rendezvous_coordinator_is_deterministic_and_minimal_disruption`
- 世代围栏、独立提交保护、SyncGroup 屏障、离组升代与驱逐：`coordinator_fencing_heartbeat_leave_evict_mutant_killers`

Broker TCP 集成与实机 E2E：
- 消费组完整生命周期与重启偏移持久化：`consumer_group_lifecycle_and_offset_persistence_across_restart`（`crates/borges-broker/src/tests.rs`）
- 世代围栏与 `OffsetFetch` 空主题查询：`p0_2_cg_generation_fencing_and_offset_fetch_null_topics`（`crates/borges-broker/src/tests.rs`）
- 多 Broker `FindCoordinator` 与 `NOT_COORDINATOR` 驱逐：`multi_broker_find_coordinator_and_not_coordinator_fencing`（`crates/borges-broker/src/tests.rs`）
- 多 Broker 消费组与 GC 实机脚本：`benchmarks/run_multibroker_cg_and_gc_e2e.sh`


---

## Feature 06：3 节点持久化 OpenRaft 与单调租约围栏

存算分离的消息队列最怕两件事：一是把所有数据节点都塞进同一个 Raft 组，集群扩到几十台后共识延迟失控；二是把控制面和数据面拆开之后，失联的数据节点没有在第一时间停写，继续往对象存储里灌入脏数据。

Borges 的架构选择是将控制面收敛为目标 3 节点部署的持久化 `openraft v0.9` 元数据控制器（在稳定 3 投票成员配置下多数派为 2），而数据节点不参与 Raft、也不维护本地持久化元数据库，只持有可重建的内存元数据缓存与本地租约状态。二者通过令牌鉴权（可选 mTLS 双向认证）的 TCP RPC 通信，由双文件 `redb` 持久化存储、单事务快照与单调 `t_send` 租约围栏共同守住一致性底线。

---

### 一、实现全景：从双 `redb` 持久化到单调租约

#### 1. 日志与状态机双 `redb` 隔离

在 `crates/borges-storage/src/raft_persistent.rs` 中，每个 Raft 控制器节点维护两个独立的 `redb` 数据库文件，运行期热路径上的所有写事务均卸载到 `tokio::task::spawn_blocking` 并显式开启 `Durability::Immediate`（提交前强制 `fsync`）：

- **日志库 `raft-log.redb`（`RedbRaftLogStore`）**：存放 `raft_log_meta`（保存 `vote` 与 `last_purged`）以及按 `u64` 索引组织的 `raft_log_entries`。`append` 严格在 `redb` 事务 `commit()` 落盘之后才触发 OpenRaft 的 `callback.log_io_completed(Ok(()))`；前部日志清理 `purge` 则在同一个原子事务里同时更新 `KEY_LAST_PURGED` 并删除已清理日志，避免崩溃后日志起点与已删区间不一致。
- **状态机库 `raft-sm.redb`（`RedbRaftStateMachine`）**：独立于日志库存在，避免大快照安装与普通 `vote` 或 `append_entries` 写锁互相阻塞。状态机按实体拆分为一张头表 `raft_sm`（存 `SmHeader`、`KEY_SNAP_META`、`KEY_SNAP_DATA`）和四张规范化 B-Tree 实体表（主题、分区、消费偏移、Broker 信息），并内置启动时从旧版整块 `KEY_SM_STATE` 原子迁移的逻辑，同时在打开时校验 `schema_version <= META_SCHEMA_VERSION` 防止二进制降级静默丢字段。

#### 2. 增量状态机刷盘与单事务快照

早期每次 `apply` 都把整份 `MetaStateData` 序列化重写一遍，分区数一多写放大迅速失控。现在的 `RedbRaftStateMachine::apply` 改为增量刷盘（`SmDelta`）：对常规单分区或单偏移变更，只把头信息 `SmHeader` 和实际受影响的实体键打包进单次 `Durability::Immediate` 写事务落盘（仅在节点注册、重平衡或全局保留策略清理等少量全量操作时重写全部分区表）。对于 `AcquirePartitionLease`、`CommitStreamset` 与 `CommitConsumerOffset` 等操作，都会对照 `g.apply` 执行后的真实内存存在性决定写入或保留删除标记，防止同一批内先删主题再跟一条被拒命令导致旧键在重启后复活。

快照构建 `build_snapshot` 将 `KEY_SNAP_META` 与 `KEY_SNAP_DATA` 放进同一个原子 `redb` 事务，并做单调日志索引检查（仅在 `new_last_log_id >= cur.last_log_id` 时覆写），消除早期外部文件 `rename` 与 `redb` 之间的撕裂窗口；全量恢复与快照安装则通过 `persist_full_snapshot_state` 在单次原子事务里整体替换头表与四张实体表。

#### 3. 无持久化元数据的 Data Broker 与单调 `t_send` 租约

在 `crates/borges-storage/src/stateless_meta.rs` 中，纯数据节点通过 `StatelessClusterMetaStore` 与控制器集群交互：

- **自动主备切换**：每次元数据写入 `write_async` 优先发给缓存的 `leader_idx`，失败时轮询所有控制器地址，最多重试 3 轮；
- **锚定发送时刻的单调租约**：后台每 500 毫秒向控制器 Leader 发送心跳。关键细节是在每次 RPC 发出前用单调时钟 `tokio::time::Instant::now()` 记下 `t_send`，心跳成功后再把本地租约更新为 `until.max(t_send + local_lease_ttl)`，而不是按收包时刻 `t_recv` 续租。这样正常网络 RTT 或单次调度尾延迟都会从租约余量中自动扣除；同时 `register_self` 也锚定在注册发出前的 `t_send`，且本地缓存刷新 `refresh_state_async` 要求 `state.last_applied >= cur.last_applied`，防止落后 Follower 或乱序响应把元数据缓存拉回过去；
- **不可逆的优雅缩容（Drain）**：Drain 是不可逆的生命周期转换，而不是一次临时租约过期。`StatelessClusterMetaStore` 把 `draining: bool` 与 `until: Instant` 放进同一把锁保护的 `LeaseState` 中。一旦调用 `begin_drain()`，立刻原子置位 `draining = true` 并截断租约，`/readyz` 马上返回 `503` 且拒绝新写入；此后任何在途或定时心跳都绝不会重新激活租约，后台心跳循环也随即退出。调用方在 `begin_drain()` 之后刷完在途 Streamset，再调用 `drain_self()` 提交 `DrainBroker` 移交分区。

---

### 二、设计权衡：为什么不选更简单的方案

- **为什么将控制面共识成员与数据节点解耦？** 固定 3 节点 Raft 保证了稳定的 2 节点法定人数与可控的共识延迟，而数据节点无本地持久化元数据库，扩容时注册即服务、缩容时排空即下线。
- **为什么拆成 `raft-log.redb` 和 `raft-sm.redb` 两个文件？** `redb` 是单写事务 MVCC 引擎，合在同一文件里时，耗时较长的快照替换会直接卡住 Raft 投票与心跳日志的 `fsync`，容易诱发无谓的选主抖动。
- **为什么本地租约不能替代控制面 Fencing Token？** 本地单调租约只负责在失联时快速拒绝过期请求，它无法消除跨机器时钟速率偏差、VM 暂停或校验后到上传 S3 前的 TOCTOU 停顿。最终拒绝僵尸写入的硬底线，依然是控制面 `CommitStreamset` 校验的 `lease_epoch` 与 `incarnation_id` 围栏——二者互补，不可互相替代。
- **为什么初期采用每 500ms 全量拉取 `GetState` 而不是增量 Watch 流？** 全量拉取实现极简、天然幂等且绝不丢事件，对中小规模集群（数十台以内）开销完全可控；但随着数据节点规模继续扩大，单 Leader 广播全量 JSON 的带宽与序列化成本会成为瓶颈，届时需平滑演进为基于日志索引的增量 Watch 流。

---

### 三、本次三方审计挖出并已修复的 6 个真实 Bug

在逐行对照 `raft_persistent.rs` 与 `stateless_meta.rs` 做三方 High 审计时，我们挖出了 6 个高危一致性漏洞，并已在定稿前拆成 2 个独立原子 commit 全部修完：

1. **`begin_drain` 可被在途或定时心跳重新激活租约（已修复）**：旧实现仅把 `local_lease_until` 设为 `Instant::now()`，既没有不可逆的 `draining` 标志也没有退出后台心跳循环，导致正在缩容的 Broker 会瞬间复活 `/readyz` 并重新接写入。现已将 `draining` 与 `until` 合并进同一把锁保护的 `LeaseState`，在心跳发包前后双重拦截并退出后台循环。
2. **`register_self` 绕过 `t_send` 原则凭空授租（已修复）**：旧代码在注册、重平衡和状态刷新全部结束后才用 `Instant::now() + ttl` 授租，若重平衡耗时很长，节点可能在控制器已判死的情况下获得一整段全新租约。现已改为锚定在 `RegisterBroker` 发出前的 `t_send`。
3. **`refresh_state_async` 缺少 `last_applied` 单调校验导致缓存倒流（已修复）**：主备切换或乱序响应可能用落后 Follower 的旧状态覆写本地缓存。现已增加 `state.last_applied >= cur.last_applied` 保护，并把心跳定时器策略从 `Burst` 改为 `Delay`、把 `t_send` 移入每次 RPC 尝试前且取 `max` 续租。
4. **`RedbRaftStateMachine::open` 缺少 `schema_version` 防降级校验（已修复）**：旧实现仅在 S3 灾备恢复时校验了 `schema_version`，节点二进制降级启动时可能静默打开高版本 `raft-sm.redb` 并丢弃未知字段。现已在 `open()` 入口直接拒绝不支持的未来版本。
5. **`apply` 增量刷盘中 tag 6/8 未检查实际存在性导致僵尸键复活（已修复）**：同一批内先 `DeleteTopic` 再跟一条被拒的 `AcquirePartitionLease` 或 `CommitConsumerOffset` 时，旧代码无条件撤销了 `deleted_*` 标记，导致旧键残留在 `redb` 中重启复活。现已严格按 `g.partitions` / `g.consumer_offsets` 的最终存在性判定。
6. **`list_consumer_offsets` 冒号前缀误匹配（已修复）**：旧实现用 `strip_prefix("{group_id}:")`，当消费组名含冒号时会误匹配其他组。现已统一改用 `MetaStateData::parse_offset_key`。

---

### 四、当前仍保留的架构级边界

修完上述 6 个 Bug 后，这条控制面与租约链路仍有四项架构边界值得在后续演进中继续打磨：

1. **状态机 `apply` 先改可见内存再异步刷 `redb`**：当前 `apply` 先在写锁下更新内存 `self.state`，释放锁后再调用 `persist_delta`。在 `fsync` 窗口期内，并发的 `build_snapshot` 或本地只读查询可能看到尚未落盘的状态；更彻底的形态是引入“准备、持久化、发布”三阶段，并串行化 `apply` 与 `build_snapshot`。
2. **S3 灾备恢复目前仅恢复状态机库**：`restore_from_object_store` 会原子替换 `raft-sm.redb` 并清空快照键，但尚未同步重建 `raft-log.redb` 的 `last_purged` 水位与新集群 `last_membership`。因此 S3 备份应作为全集群离线重建引导的输入，而非直接混入旧投票节点的单机原地替换。
3. **`StatelessClusterMetaStore` 的 `block_in_place` 同步桥接**：为适配同步 `MetaStore` trait，客户端多处使用 `block_in_place` + `block_on`。在多线程 Tokio 运行时下正常工作，但若误用于 `current_thread` 运行时或非 Tokio 线程会直接 panic；中长期应将 `MetaStore` 整体演进为原生 `async` trait。
4. **心跳循环与状态刷新的串行耦合**：当前 `send_heartbeat_once` 在续租后同步等待 `refresh_state_async`，若全量刷新缓慢会拉长下一次心跳间隔；后续可将状态刷新拆分到独立后台任务。

---

### 附录：核心测试清单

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

