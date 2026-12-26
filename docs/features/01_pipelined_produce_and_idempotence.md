# Feature 01：单连接两阶段 Pipelined Produce FIFO 与幂等去重

在消息队列里，绝大多数线上性能事故和顺序错乱事故，都诞生在客户端 TCP 连接与分区写入状态机交界的那几百行代码里。

现代 Kafka 客户端（如 `franz-go`、`librdkafka` 和 Java 官方客户端）默认在同一条 TCP 连接上开启 `max.in.flight.requests.per.connection = 5` 甚至更高的流水线并发，同时默认开启幂等生产者（`enable.idempotence = true`）。这给服务端出了一道极尖锐的考题：如何在同一条 TCP 连接上让连续飞来的多个写入请求并发合进同一趟磁盘刷盘或 S3 上传，同时保证同一分区内的落盘顺序、幂等序列号校验，以及跨 API 因果顺序（例如先建主题再写入、先写入再读取）永远不出错？

整套设计背后的核心直觉其实只有一句话：**顺序约束应该施加在真正需要顺序的地方。按序提交工作，不意味着必须按序等待工作完成。**

这篇深度剖析直接对照当前主线源码（`crates/borges-broker/src/lib.rs` 与 `crates/borges-storage/src/lib.rs`），把 Borges 这套两阶段流水线写入与单分区幂等去重从头拆到尾：具体怎么实现、为什么这样选、我们踩过哪些真实的坑、加了哪些测试来锁死它，以及我们在写这篇文章顺手逐行审计源码时又挖出并立刻修掉了哪些真实边界 Bug。

---

## 一、实现全景：把三种“顺序”拆开各自守门

如果把单连接里的所有顺序混成一把全局串行锁，吞吐必然崩盘。Borges 的做法是把写入链路上的顺序明确拆成三层，每一层只守自己必须守的那道门：

- **第一层顺序（入队顺序）**：在连接读循环里，按 TCP 帧到达的物理顺序把 `Produce` 请求同步塞进对应分区 Actor 的 FIFO 邮箱；
- **第二层顺序（状态提交顺序）**：在每个分区独占的 `PartitionActor` 里，按邮箱出队顺序执行幂等序列号校验、偏移量分配、WAL/S3 落盘和热尾缓存提交；
- **第三层顺序（响应回包顺序）**：在连接写循环里，通过 `FuturesOrdered` 严格按照请求进入的先后顺序把响应帧写回 TCP 连接。

这三层解耦之后，执行路径自然分成两个阶段。

### 阶段一：连接读循环内同步按序入队（`enqueue_produce_request`）

在 `crates/borges-broker/src/lib.rs` 的 `handle_connection` 连接主循环里，每条 TCP 连接维护着三个状态：一个上限 `MAX_IN_FLIGHT = 16` 的有序异步队列 `in_flight: FuturesOrdered`、一个记录当前在飞写入数量的计数器 `in_flight_produces`，以及一个追踪前序非写入有状态请求是否仍在运行的屏障 `prev_stateful_done`。

当一条 `ApiKey::Produce` 帧被 `try_split_frame_bounded` 从读缓冲切出时，如果此前还有未完成的非写入有状态请求（例如刚发过 `CreateTopics` 或 `InitProducerId`），连接循环会先调用 `drain_in_flight` 把队列排空并写出响应，确保主题创建完毕后再受理写入。随后，读循环在当前协程内立刻完成四件事：解码 `ProduceRequest`、逐主题校验 Topic 级写权限 ACL（无权限直接生成错误码 `29` 的即时响应，不入队）、检查本地分区租约与 Leader 归属（非 Leader 返回错误码 `6`），以及调用 `PartitionHandle::enqueue_produce(raw)`。

`enqueue_produce` 做的唯一一件事，就是把 `(raw_records, oneshot::Sender)` 塞进目标分区 Actor 的有界 FIFO 通道（`mpsc::channel(1024)`），然后立刻带着 `oneshot::Receiver` 返回，一微秒都不等待磁盘 `fdatasync` 或 S3 PUT。读循环马上继续拆同一条 TCP 连接上的第 2、3、4、5 个写入帧，把它们按绝对物理到达顺序全部推进各分区邮箱。

### 阶段二：后台并发落盘，连接写循环按 `FuturesOrdered` 严格回包

每个 `Produce` 请求拿回的所有分区 `oneshot::Receiver` 被打包进 `PendingProduce`，对应的等待异步块 `finish_produce_request` 被 `push_back` 进该连接的 `FuturesOrdered`。在连接主循环的 `tokio::select!` 中：

- 一旦队头最早那个请求的落盘全部完成，`in_flight.next()` 立刻产出编码好的 Kafka 响应帧；
- 写循环还会顺手用 `now_or_never()` 把队头紧随其后已经完成的多个相邻响应拼进同一块 `coalesced` 缓冲，通过一次 `writer.write_all` 批量发回客户端，减少系统调用；
- 如果请求携带 `acks == 0`，`finish_produce_request` 返回空切片 `Bytes::new()`，写循环严格跳过 `write_all`，确保不在 TCP 流上多写一字节破坏后续帧边界；
- 一旦 `in_flight` 彻底排空，连接循环顺手把 `prev_stateful_done` 清零，避免早已完成的历史状态请求在后续误触发不必要的排空。

### 分区 Actor 内的批量合并、31 位幂等校验与双模式持久化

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

## 二、为什么这样实现？而不是更简单的替代方案

这条路径上我们前后权衡过三种工程方案：

- **为什么不对每个请求直接 `tokio::spawn` 并发执行？** 那样看似最简单，但同一条 TCP 连接上 `seq=0` 和 `seq=1` 会在 Tokio 调度器里竞态超车，直接把默认开启幂等的 `franz-go` 和 Java 客户端打成 `OUT_OF_ORDER_SEQUENCE_NUMBER`。
- **为什么不直接在单连接里做全串行执行？** 我们真这么干过——代价是 16 连接 × `in_flight = 5` 的 4 KiB 稳态写入吞吐从每秒 25,994 批暴跌到 9,702 批，1,000 分区小包从每秒 44,989 批暴跌到 10,406 批。根因在于每条连接同时只能放 1 辆车进 WAL group commit，彻底浪费了流水线并发。
- **为什么用“非写入请求到来时排空在飞 Produce”而不是全连接统一锁？** 生产环境里客户端通常把生产连接和消费连接分开，纯生产连接上这套排空屏障的触发次数为零；而混发连接（如先建主题再写、或写完立刻在同一连接读取）又能 100% 保证因果序和 Read-Your-Own-Writes。

---

## 三、我们在这条路径上亲手踩过的四个真实坑

1. **坑一：全串行屏障导致的 2.68x–4.32x 吞吐腰斩**
   早期修复单连接乱序时，我们把 `ApiKey::Produce` 放进了单连接 `prev_stateful_done` 串行链，结果回归压测立刻暴露吞吐腰斩。改成两阶段入队后，在 4 核 `ext4` DirectSync WAL 实测中，16 分区 4 KiB 吞吐从 9,702 批/秒跃升至 25,994 批/秒（103.3 MiB/s，P50 延迟从 9.19ms 降至 3.03ms），1,000 分区 512B 吞吐从 10,406 批/秒跃升至 44,989 批/秒（P50 延迟从 8.68ms 降至 1.67ms）。
2. **坑二：用无条件 `saturating_sub(1)` 维护在飞写入计数导致的漏排空**
   当队列里混有 `[Fetch, Produce]` 时，如果 `Fetch` 先出队却把 `in_flight_produces` 减了 1，后面紧跟的 `DeleteTopics` 就会误以为已经没有在飞写入。后来改由 `FuturesOrdered` 精确返回 `(Bytes, bool)` 标记，只对真正的 `Produce` 条目递减计数。
3. **坑三：同连接流水线 `[CreateTopics, Produce]` 永久死锁**
   最初写两阶段入队时，如果前面有 `CreateTopics` 挂在 `in_flight` 里，紧随其后的 `Produce` 直接在读循环里写了 `prev_stateful_done.await`。但 `FuturesOrdered` 不会自己后台推进——它只有在 `select!` 里被 poll 时才会执行。结果读循环干等 `CreateTopics` 发信号，`CreateTopics` 又等着读循环回到 `select!` 轮询它，直接死锁。改成调用 `drain_in_flight` 主动驱动 `in_flight.next().await` 后彻底根治。
4. **坑四：`acks=0` 多回包撕裂 TCP 连接**
   早期 `Produce` 无论 `acks` 取值都编码回包，导致真实 Kafka 客户端在 `acks=0` 后下一帧 `correlation_id` 全部错位断连。现在在 `finish_produce_request` 中对 `acks == 0` 严格产出空切片跳过写回。

---

## 四、写这篇时顺手审计源码挖出并已修复的 3 个真实 Bug

这次逐行对照源码写文章的过程中，三方模型交叉审计又额外挖出了 3 个真实代码缺陷，我们已经在定稿前拆成两个独立原子 commit 全部修掉并补齐回归单测：

1. **31 位序列号回绕误判与负数溢出（已修复）**：旧实现用 `bm.base_sequence.wrapping_add((count - 1) as i32)` 计算 `last_seq`，跨过 `i32::MAX` 时会溢出成负数；且在 `st.last_sequence == i32::MAX` 时，合法回绕的 `base_sequence == 0` 会先命中 `<= st.last_sequence`，被误判为重复重试直接丢弃写入。现已统一改为 31 位模运算与环形后向距离判定，并新增单测验证 `i32::MAX -> 0` 回绕、回绕前重复重试和乱序拒绝。
2. **同批合并内提前确认未落盘重复重试（已修复）**：旧实现在同一个 `batch_cmds` 合并批里遇到 `pending_pstates` 重复重试时，不等 WAL/S3 落盘就立刻回复 `Ok`。一旦随后的刷盘失败，第一条收到 `Err` 而第二条却提前收到了 `Ok`。现已引入 `deferred_dup_replies`，强制与本批持久化结果共进退。
3. **`SaslAuthenticate` 成功后流水线帧停滞与陈旧状态屏障（已修复）**：旧实现在 `SaslAuthenticate` 成功后执行 `break` 跳出内层解帧循环以升级 `frame_limit`，但如果客户端在同一个 TCP 包里把 `[SaslAuthenticate, Produce]` 流水线发出，`Produce` 已经躺在 `read_buf` 里，跳出循环进入 `select!` 会反过来阻塞在 `reader.read_buf` 上苦等更多字节。现已改为在认证成功后就地升级 `frame_limit = max_request_bytes` 并 `continue`，同时在 `in_flight.is_empty()` 时清理 `prev_stateful_done`。

---

## 五、当前仍保留的已知边界与权衡

修完上述 Bug 后，这条链路上仍有两处刻意保留的工程边界需要读者心里有数：

1. **单槽位幂等状态 vs Kafka 5 槽位滑动窗口**：当前每个 `(producer_id, partition)` 只持久化最新一条 `ProducerSeqState`，对于“上一批精确重传”和“历史旧批跳过不重复写入”完全正确；但如果客户端在 `in_flight = 5` 下重传了倒数第 3 批，返回给客户端的 `base_offset` 会是最近那批的 `last_base_offset` 而非倒数第 3 批当初精确的偏移量。对于绝大多数不依赖历史重传精确返回旧偏移量的业务完全够用，若后续要对标 Kafka 完整 5-slot 语义，可将单条状态扩成长度 5 的环形缓冲。
2. **单分区邮箱 1,024 满载时的连接级背压**：当某个极端热点分区的 1,024 有界通道彻底打满时，`enqueue_produce(...).await` 会暂停该连接的读循环直到邮箱腾出槽位。由于读循环与 `select!` 位于同一连接任务内，这可能短暂延迟同连接上已就绪响应的写出。当前依靠单连接 `MAX_IN_FLIGHT = 16` 已经把单连接占用的槽位上限压得很低，但在数百连接同时打爆同一分区的极端场景下，后续可考虑给 `enqueue_produce` 配合非阻塞 `try_send` 或独立的读写双任务拆分。

---

## 附录：锁死这条路径的核心测试清单

- 单连接 `acks=0` 静默与流水线 FIFO 单测：`p0_1_acks_zero_no_wire_response_and_pipelined_fifo_order`（`crates/borges-broker/src/tests.rs`）
- 幂等去重、乱序/旧世代/非法压缩码 TCP 单测：`idempotent_producer_dedup_and_codec_rejection_over_tcp`、`max_connections_permit_release_metrics_probes_and_pipelined_idempotent_produce`（`crates/borges-broker/src/tests.rs`）
- 31 位序列号回绕单测：`idempotent_sequence_31bit_wraparound_accepts_zero_and_dedups_max`（`crates/borges-storage/src/lib.rs`）
- 原地 `baseOffset` 修补、CRC32C 校验与 5,000 次畸形帧/66 MiB 解压炸弹模糊单测：`patch_offsets_preserves_crc_and_counts_records`、`corrupt_crc_batch_is_rejected`、`fuzz_5000_randomized_malformed_frames_and_decompression_bomb_never_panic`（`crates/borges-proto/src/lib.rs`）
- 真实客户端与差分对拍：3 节点 `franz-go` 154 项一致性测试（含 50 并发 20,000 条写入）与 Apache Kafka 4.0.0 线协议差分对拍（`benchmarks/run_3broker_franz_conformance.sh`、`benchmarks/run_kafka_differential_oracle.sh`）
