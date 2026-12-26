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
