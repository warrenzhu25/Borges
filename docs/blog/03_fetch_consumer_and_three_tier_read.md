# 第三篇：消费路径与三层读加速：长轮询、冷热无缝切换、Singleflight 与 Rendezvous 协调器

如果说写入路径的核心挑战是“如何又快又稳地把数据落下去”，那么消费路径（`Fetch` + Consumer Group）的核心挑战就是：**如何让成百上千个消费者，既能以亚毫秒级延迟追尾读取刚刚写入的热数据，又能在回溯数小时甚至数天前的历史冷数据时，不把 Broker 内存撑爆、不把 S3 打挂、且完全感知不到底层数据已经从内存流转到了 S3 Streamset 甚至 Parquet 湖仓文件？**

这一篇我们完整剖析 Borges 的消费路径、三层读架构与无状态 Consumer Group 协调机制。

---

## 一、三层读架构：一次 `Fetch` 如何无缝穿透热、温、冷三层？

在 Borges 里，一条消息从写入到最终过期淘汰，会顺次经过四个物理存储位置，但对 Kafka 消费者而言，看到的永远是一条连续、不可变的偏移量流：

1. **热层（L1：Per-Partition `TailCache` 内存尾缓存）**
   - 刚刚写入的批次在落盘后立刻放进对应分区的内存环形队列 `TailCache`（受单分区与全局内存上限保护）。
   - 绝大多数实时消费（Chase-the-Tail）都在 L1 直接命中：`PartitionActor` 收到 `PlanFetch` 命令后，发现请求的 `fetch_offset` 在 `TailCache` 范围内，直接零拷贝返回 `Bytes` 切片。
   - 在实机压测中（1,000 分区、512B 批次），热层 Fetch 吞吐可达 **4,356.4 MiB/s（783 万 batches/s）**，P50 延迟仅 **1.20ms**，P99 仅 **2.38ms**。

2. **温层（L2：全局受限 `WarmSegmentCache` 读穿缓存）**
   - 当消费者回溯历史数据，请求的 `fetch_offset` 已经滑出内存 `TailCache`，就会触发冷读路径。
   - 此时 Broker 不会每次都去重新请求 S3：我们先查进程级的 `WarmSegmentCache`（全局严格封顶 **256 MiB**，LRU 淘汰）。即使一台 Broker 上同时挂了 10,000 个分区并发冷读，全局 256 MiB 的硬天花板也确保 Broker 永远不会 OOM。
   - 在实机 S3 三层压测中，温层命中吞吐稳定在 **872 MiB/s** 左右。

3. **冷层（L3a：S3 Streamset 字节范围拉取）**
   - 如果温层未命中，Broker 根据 Raft 元数据里的段索引（记录了每个 `(topic, partition)` 在某个 `.bst` 对象中的精确 `[byte_offset, byte_len]`），直接向 S3 发起 HTTP **Byte-Range GET**，只拉取所需分区的数据段，而不是把整个包含几十个分区的 Streamset 全部下载下来。
   - 在实机压测中，一台刚启动、本地 WAL 完全为空的无状态 Broker #2 从 SeaweedFS S3 冷拉 528 MiB（126,689 个 batch），吞吐达到了 **954.8 MiB/s（240,258 batches/s）**，P50 仅 **12.3ms**。

4. **归档湖仓层（L3b：Iceberg/Parquet 自动兜底回溯）**
   - 当后台 `LakehouseCompactor` 把较老的 S3 Streamset 压缩成列式 Parquet 文件，且两阶段 GC 已经安全删掉了原始 `.bst` 对象后，如果此时有一个消费者把 Offset 重置到很早之前，会发生什么？
   - 在传统系统里，数据已经从消息队列过期，消费者只能报错或改写 Spark 任务去读数仓。而在 Borges 里，冷读器（`ColdReader`）发现 Streamset 索引已回收但 Parquet 索引覆盖了该偏移范围时，会自动读取 Parquet 行组、按原始时间戳和偏移量实时重编码成标准 Kafka RecordBatch 返回！我们在测试套件中专门有 `unified_fetch_falls_back_to_parquet_after_streamset_gc` 和四读路径自差分测试，确保从热层、温层、冷 Streamset、冷 Parquet 读出来的数据逐字节完全一致。

---

## 二、冷读解耦与两个关键防雪崩设计

在实现冷热无缝切换的过程中，我们专门踩并填平了两个在生产环境中极易引发雪崩的深坑：

### 1. 绝不在 `PartitionActor` 内部阻塞等 S3 网络 IO
早期版本如果直接在 `PartitionActor` 的消息循环里 `await` S3 的 GET 请求，一旦某个冷消费者触发了 50ms 的公有云 S3 读取，**整个分区的实时写入（`Produce`）和热读都会被一起卡死 50ms！**

我们的解法是 **Plan-and-Execute 彻底解耦**：
- `PartitionActor` 收到 `PlanFetch` 后，**只做微秒级内存判断**，立刻返回一个 `FetchPlan` 枚举：`Hot(result)` 或 `Cold { high_watermark, tail_start, tail_batches }`，然后马上继续服务下一条实时 `Produce`！
- 真正的 S3 Range GET、Parquet 解码与缓存填充，全部在 `PartitionActor` 之外的调用方异步任务里执行（`fetch_cold_and_merge`），并把冷段数据和热尾缓存平滑拼接。**无论冷读多慢，热写入延迟纹丝不动。**

### 2. Singleflight 请求合并 + 16 MiB 单次冷拉封顶
想象一个经典故障场景：某台 Broker 宕机重启或者新建了一个 Consumer Group，10 个消费者线程同时从同一个冷 S3 段开始拉取数据。如果没有保护，10 个请求会同时把同一个 32 MiB 的 S3 段拉 10 遍，不仅把带宽和内存瞬间打满，还会付 10 倍的 S3 GET 费用。

Borges 引入了两重保护：
- **Per-Segment Singleflight 去重器**：以 `(s3_key, byte_range)` 为键，同一时刻对同一冷段的并发拉取只会发出 **1 次真实 S3 GET**，其余 9 个协程挂在 `broadcast` / `Notify` 上共享这 1 次拉取的结果，零重复流量、零雷鸣羊群（Thundering Herd）。
- **单次冷拉内存上限与 `max_bytes` 严格约束**：Broker 端强制将单次 `Fetch` 响应封顶在 `64 MiB`，单次冷段拉取也受严格上限保护；同时精确区分单分区和多分区 `Fetch` 的 `log_start_offset` 与 `last_stable_offset`，当客户端请求的偏移量小于 `log_start_offset` 或大于 `high_watermark` 时，严格返回 Kafka 标准错误码 `1 (OFFSET_OUT_OF_RANGE)`，让 `franz-go` / `librdkafka` 按配置的 `auto.offset.reset` 策略优雅恢复。

---

## 三、零轮询长轮询（Race-Free Long Polling）

当消费者已经追平最新进度（`fetch_offset == high_watermark`）时，Kafka 客户端会带着 `max_wait_ms`（比如 500ms）和 `min_bytes > 0` 发来长轮询请求。

如果用简单的 `sleep(10ms)` 轮询检查 `high_watermark`，空转浪费 CPU 不说，还会白白引入平均 5ms 的消费端到端延迟；如果用 `tokio::sync::Notify` 没写好顺序，又会出现经典的“检查完为空 -> 刚好新消息写入触发 `notify_waiters()` -> 协程才开始 `notified().await`”的**唤醒丢失（Lost Wakeup）竞态**，导致消费者硬生生干等完 500ms 才醒来。

Borges 使用了 **`tokio::sync::watch::Receiver<i64>`**（订阅分区的 `high_watermark`）实现绝对无竞态长轮询：
- 先调用 `handle.subscribe_hwm()` 拿到当前水位观察者，再在 `while *hwm_rx.borrow_and_update() <= part.fetch_offset` 循环里等待 `tokio::time::timeout_at(deadline, hwm_rx.changed())`。
- 只要在 `subscribe` 和 `changed().await` 之间有任何新批次提交把 `high_watermark` 推进了，`watch` 通道就会标记为已变更，下一次 `changed().await` 会**立刻返回**，绝不可能丢失唤醒！实时消费端到端唤醒延迟控制在微秒级。

---

## 四、无状态 Consumer Group 协调器：Rendezvous 哈希与世代 Fencing

在 Kafka 里，Consumer Group（`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`LeaveGroup`、`OffsetCommit`、`OffsetFetch`）需要选出一台 Broker 当某个 `group_id` 的 Coordinator。

传统 Kafka 把 `__consumer_offsets` 拆成 50 个内部 Topic 分区，靠这 50 个分区的 Leader 来当协调器。但在 Borges 的存算分离架构下，我们根本不需要额外维护 50 个内部数据分区：

1. **Rendezvous（最高随机权重，HRW）哈希确定性路由**：
   - 给定 `group_id` 和当前控制面 Raft 里的存活 Broker 列表 `alive_brokers`，任何一台 Broker 都能在本地用纯数学函数 `select_group_coordinator(group_id, &alive)` 算出同一个 Coordinator Broker ID。
   - **为什么不用普通 `hash(group_id) % N`？** 因为节点扩缩容（例如 3 台扩到 4 台）时，取模哈希会导致 75% 的 Consumer Group 全部换 Coordinator 引发大面积 Rebalance；而 Rendezvous 哈希满足最小扰动特性，扩缩容时**只有约 `1/N`（25%）的 Group 需要迁移**，其余 75% 纹丝不动！
2. **严格的 `NOT_COORDINATOR (16)` 与世代 Fencing**：
   - 如果客户端发往了非当前 Coordinator 的节点，或者本节点失去了控制面租约，Broker 立刻返回 `16 (NOT_COORDINATOR)` 引导客户端重新 `FindCoordinator`。
   - 所有的已提交 Offset 都持久化在 3 节点 Raft 元数据中（支持 `OffsetFetch(topics=null)` 拉取整个 Group 的全量已提交 Offset），即使 Coordinator 宕机重启，新 Coordinator 接管后 Offset 零丢失。
   - 在 `SyncGroup` 和 `OffsetCommit` 路径上，我们对 `generation_id` 与 `member_id` 做严格校验：旧世代（僵尸消费者）或未加入组的成员尝试提交 Offset 或同步分区分配时，立刻返回 `22 (ILLEGAL_GENERATION)` 或 `25 (UNKNOWN_MEMBER_ID)`，彻底杜绝僵尸消费者覆盖最新消费位点。

我们在 `crates/borges-broker/src/coordinator.rs` 上专门跑了 72 个 `cargo-mutants` 变异测试，并把全部 15 个安全关键存活变异体一一补齐了回归单测，确保协调器在成员超时驱逐、离开、重入和世代 Fencing 上严丝合缝。
