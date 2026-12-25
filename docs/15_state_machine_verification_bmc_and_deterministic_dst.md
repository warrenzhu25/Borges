# Borges 分布式状态机验证架构：从“盲测碰运气”到有界模型检测（BMC）与真确定性仿真（DST）

> **本文目标**：写给任何对分布式消息系统测试感兴趣的工程师——不需要提前熟悉形式化验证或 Borges 内部代码，本文会先把每个专业术语讲透，再解释为什么“全状态机排列组合枚举”会直接爆炸、三方交叉评审后我们如何用三层漏斗架构破解它，以及**逻辑时钟和状态校验在跨组件之间到底是如何协同工作的**。

---

## 一、先讲清楚几个核心概念（拒绝黑话）

在讨论测试架构之前，先用大白话把文章里反复出现的 4 个核心概念拆解清楚：

### 1. 什么是 `MetaStore` 和 `MetaStateData`？

在 Borges 这种“S3 优先（S3-first）”的架构里，消息的**数据本体**存在廉价的对象存储（S3）里，就像图书馆书架上一本本不可修改的书；但光有书不行，你还需要一本**全馆总目录账本**，记录：
- 现在集群里有哪些活着的 Broker 节点（以及每次重启后的“转世编号” `incarnation_id`）；
- 每个 Topic 有几个分区，每个分区当前归哪个 Broker 管（`leader_id`）以及它的**租约版本号（`lease_epoch`）**是多少；
- 每个分区写到了第几条消息（`next_offset`），哪一段 offset 对应 S3 里的哪一个文件（`segments`）；
- 幂等生产者写到了第几个序号（`producer_states`），防止网络重试把同一条消息写两遍；
- 哪些 S3 文件已经没人引用了、过了宽限期后可以安全物理删除（`pending_gc_objects`）。

这本总目录账本的**接口抽象**叫 `MetaStore`，而它在内存里真正保存状态、并由 3 台 Raft 控制器节点共同复制保持一致的**核心数据结构**，就叫 **`MetaStateData`**（位于 `crates/borges-storage/src/raft_meta.rs`）。每次集群状态变更（比如切主、提交一批 S3 文件、剪枝 GC），都是往 Raft 日志里写一条 `MetaCommand`，然后由每台控制器节点各自调用 `MetaStateData::apply(cmd)` 更新账本。

> **一个极其关键的分布式铁律**：因为 3 台 Raft 节点要各自独立执行同一串 `MetaCommand`，`MetaStateData::apply()` 必须是**100% 确定性的**——只要输入命令序列相同，3 台机器算出来的账本内容必须**逐字节一模一样**，否则就会发生“Raft 副本状态漂移（Replica Divergence）”，也就是俗称的静默脑裂。

### 2. 什么是 `Ordered-History Oracle`（有序历史判官）？

写测试最容易犯的错，是只测“代码有没有崩溃”，或者只测“发了 1000 条，收到了 1000 条”。

在分布式测试里，**Oracle（判官）**指的是独立于被测系统之外的“标准答案裁判”。我们之前在 Chaos 测试里把判官升级成了“**精确集合相等 + offset 连续**”（检查 1000 条消息一个不少、一个不重、offset 是 0..999 连续的）。但三方红队评审一针见血地指出，这依然有一个漏网之鱼：

```text
正确结果：offset 0 -> 消息 A，offset 1 -> 消息 B
错误结果：offset 0 -> 消息 B，offset 1 -> 消息 A
```

如果两条消息的顺序被写反了，**集合相等 + offset 连续**依然会亮绿灯！而且，在网络超时/断连时，客户端发出去的写请求其实有 **3 种状态**，而不是简单的“成功/失败”：
1. **`Acked`（已明确确认成功）**：系统已经告诉客户端“落盘成功了”。用户最核心的契约是 **`Acked ⇒ Committed ⇒ Readable`**——绝不允许丢，且相对顺序必须严格正确；
2. **`Rejected`（已明确拒绝）**：比如租约过期、鉴权失败，客户端知道没写进去；
3. **`Uncertain`（结果未知）**：请求发出后网络断了或超时了——此时服务端可能已经提交了（只是回包丢了），也可能根本没收到。对于 `Uncertain` 的写入，合法结果是它在最终日志里**出现 0 次或 1 次**，但**绝对不能出现 2 次（重复写入）**，也不能打乱前后顺序。

**`Ordered-History Oracle`（有序历史判官）**，就是在测试框架里独立维护每个分区的真实操作历史表：记录每笔写请求是 `Acked`、`Rejected` 还是 `Uncertain`，并在每次读取和最终收尾时，严格核对：
- 所有 `Acked` 的消息必须 100% 存在、内容无损、顺序与写入一致；
- 所有 `Uncertain` 的消息只能出现 0 次或 1 次；
- 无论从热缓存（`TailCache`）、温缓存（`WarmSegmentCache`）、S3 Streamset 还是 Parquet 冷数据读出来，看到的逻辑记录流必须完全一致。

### 3. 什么是“真确定性同步 DST” vs 以前的“假确定性（Tokio 暂停时钟）”？

**DST（Deterministic Simulation Testing，确定性仿真测试）**最早由 FoundationDB 和 TigerBeetle 发扬光大，核心思想只有一句话：

> **把整个分布式集群（网络、磁盘、时钟、随机数）装进一个单线程、完全可控的仿真器里。只要给它同一个随机数种子（Seed），跑一万次，每一步发生的故障、每个包的到达顺序、最终内存状态都必须 100% 一模一样。**

这样做有两个巨大的好处：
1. 线上极难复现的“百万分之一并发故障”，只要记下一个 64 位整数 Seed，在任何开发者电脑上都能 1 秒精准复现；
2. 一旦抓到一条 200 步才触发的复杂 Bug，程序可以用二分法（Delta Debugging）自动删掉无关步骤，缩减成 5 步最小复现用例。

那为什么说我们之前用的 `tokio::test(flavor = "current_thread", start_paused = true)` 其实是**“假确定性”**？

很多人以为“单线程 Tokio + 暂停虚拟时间”就是确定性仿真了，但三方红队评审指出，它底下藏着 **5 个不受你控制的随机源**：
1. **`tokio::select!` 默认随机选分支**：当两个异步分支同时就绪时，Tokio 会用操作系统随机熵（`FastRand`）抛硬币决定先执行哪一个；
2. **`HashMap` 遍历顺序每次运行都不同**：Rust 标准库的 `HashMap` 为了防哈希碰撞攻击，每次启动都会生成随机种子（`RandomState`），导致同一段代码遍历分区或缓存的顺序每次都变；
3. **`openraft` 内部自带选举超时随机数**：不在你的测试种子控制范围内；
4. **`spawn_blocking` 和本地文件 I/O 走真实操作系统线程**：比如 Mode B 写本地 WAL 文件，`start_paused = true` 只冻结了 Tokio 定时器，冻不住操作系统磁盘线程的完成快慢；
5. **代码里漏掉的 `Instant::now()` / `SystemTime::now()`**：直接读了宿主机真实墙钟。

所以，在真实 Tokio + `openraft` 上强行要求“同一个 Seed 跑两次，最终内存哈希 `state_digest()` 一模一样”，**一定会随机失败（Flake）**。

而**真确定性同步 DST（Layer 3A）**的做法截然不同：
- **彻底不用异步运行时（Tokio）来调度仿真步骤**，而是自己写一个极其简单的单线程主循环，维护一个按 `(虚拟时间 virtual_time_ns, 单调序号 seq_no)` 排序的优先队列（`BinaryHeap`）；
- 所有随机数只来自一个显式传入种子的 `ChaCha8Rng`；
- 被测的核心状态机全部采用 `BTreeMap`（有序、零随机性），且时钟完全通过参数 `now_ms` 注入。

这就做到了**数学意义上的真确定性**：同一个 Seed 跑一万次，每一步的状态哈希（`state_digest`）都逐位相等。

---

## 二、核心答疑：逻辑时钟和 DST 是跨组件统一的，还是每个组件分开测的？

这是一个非常关键的架构问题。很多团队做测试做到最后，发现“单测全绿、一联调就炸”，根源就是**每个组件各测各的，没人把它们放到同一条时间线上一起折磨**。

在 Borges 的最终三层架构里，答案是**“分层协作：微观切面分开穷举，宏观仿真全局统一”**：

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ Layer 1: 有界模型检测 BMC（按协议切面拆开，秒级穷举所有状态组合）            │
│   切面 A：MetaStateData + Flusher 提案/丢回包 + S3 + 租约切主 + 快照往返    │
│   切面 B：MetaStateData + 2 分区共享 Streamset + GC Sweeper TOCTOU + 孤儿写 │
│   （每个切面共享自己的逻辑时钟和抽象 S3，因为状态少，1 秒就能穷举数万种路径）│
├────────────────────────────────────────────────────────────────────────────┤
│ Layer 3A: 真确定性同步 DST（跨组件统一：全局唯一一根逻辑时钟 + 全局事件队列）│
│                                                                            │
│              ┌──── 全局统一逻辑时钟 virtual_time_ns ────┐                  │
│              │       全局唯一优先队列 BinaryHeap         │                  │
│              └──────┬──────────┬──────────┬──────────┬──┘                  │
│                     ▼          ▼          ▼          ▼                     │
│               MetaStateData  Flusher   GC Sweeper  PartitionActor / S3     │
│                                                                            │
│   所有核心组件挂在【同一条时间线】上联调！                                  │
│   例如：t=10ms Flusher 发 PUT -> t=20ms 切主 -> t=30ms GC 扫描 -> t=40ms   │
│   旧 PUT 迟到完成。全局状态与 Ordered-History Oracle 跨组件同步验收！       │
├────────────────────────────────────────────────────────────────────────────┤
│ Layer 3B: 真实异步 Chaos E2E（真实 Tokio + 真实 openraft + 真实 SeaweedFS） │
│   不做“同 Seed 哈希一致”校验，只用 Ordered-History Oracle 守住最终端到端底线│
└────────────────────────────────────────────────────────────────────────────┘
```

用一句话总结：
- **为什么要拆（Layer 1）？** 因为广度优先搜索（BFS）是指数爆炸的，把 6 个组件全塞进一个 BFS 里深度到 5 步内存就爆了；拆成 2~3 个最核心的协议切面，1 秒就能穷举到深度 12 步，把协议死角证明干净。
- **为什么必须合（Layer 3A）？** 真实的生产事故往往是跨组件联动的（比如 `StreamsetFlusher` 的慢 PUT 撞上了 `GC Sweeper` 的宽限期到期，同时 `PartitionActor` 正在切主）。因此在 Layer 3A 里，**所有核心组件必须共享同一根全局逻辑时钟和同一个事件队列**，在一个统一的模拟世界里共同演进，并由同一个全局 Oracle 校验跨组件一致性。

---

## 三、为什么不能直接“全状态机排列组合枚举”？

Borges 当前有 6 个核心状态机：`MetaStateData`（Raft 账本）、`PartitionActor`（分区读写与热缓存）、`StreamsetFlusher`（攒批与刷 S3）、`S3Singleflight + WarmSegmentCache`（冷读合并与预热）、`GroupCoordinator`（消费组协调）、`BorgesBroker`（TLS/SASL/流水线/排空）。

即使把集群缩到最小有意义规模（3 Broker、1 Topic、2 Partition、2 Producer）：
- 单时刻抽象状态组合：$3^3 \times (3 \times 4)^2 \times 5^3 \times (2^6 \times 4) \times 4 \approx \mathbf{5 \times 10^8}$；
- 连续执行 10 步事件交错（每步 ~14 种动作）：$14^{10} \approx \mathbf{2.9 \times 10^{11}}$；
- 再乘上外部配置矩阵（2 写模式 × 5 压缩算法 × 4 读路径 × 2 TLS × 3 鉴权 × 4 故障 = 960 组），全笛卡尔积直接突破 **$10^{14}$**，物理上完全不可枚举。

因此，经过三方独立评审，我们砍掉了过度设计的自定义 IPOG 求解器和 64KB AFL Bitmap，收敛出**最务实、ROI 最高的三层架构**：

| 层级 | 核心工具 | 专抓哪类 Bug | PR CI 耗时 |
|---|---|---|---|
| **Layer 1：真实 FSM 有界模型检测（BMC）** | 直接驱动真实 `MetaStateData::apply()` + 极简抽象环境 + 独立 Spec Oracle | 协议/并发死角：租约脑裂、Uncertain Commit 驱逐窗后重复、多分区共享 GC 误删、TOCTOU、转世号 ABA、快照丢字段 | **~1 秒** |
| **Layer 2：拆分后的全量小矩阵 + WAL/并发专项** | ① 存储矩阵（写模式 × 编解码 × 跨层边界读位置，用逻辑记录等价校验）<br>② 协议/安全/Drain 矩阵<br>③ Mode B WAL 逐字节截断损坏测试 & `S3Singleflight` 取消竞态测试 | 配置交互漂移、Parquet 转码丢字段、WAL 半写崩溃、冷读合并取消导致 Follower 永久挂起 | **~15 秒** |
| **Layer 3A / 3B：真确定性同步 DST + 真实异步 Chaos** | 3A：单线程统一逻辑时钟 + `sometimes!()` 语义覆盖里程碑 + 逐步 `state_digest()` 重放 + 动作序列回归库<br>3B：真实 Tokio + `openraft` + SeaweedFS + Ordered-History Oracle | 深层长序列多故障交错（30–300 步）+ 真实网络/进程 `kill -9` 端到端防线 | PR 跑回归集 <5s；Nightly 跑深水探索 |

---

## 四、Wave 1 实战战果：刚一落地就抓出 3 个真实生产级 Bug

按照三方评审的优先级，我们在 **Wave 1** 先完成了两件事：① 审计并加固 `MetaStateData` 确定性底座；② 落地 **Layer 1 真实 FSM 有界模型检测器**（`crates/borges-storage/src/bmc.rs`）和 **5 缺陷变异自测**。

**仅仅是在做确定性审计和接入 Layer 1 的过程中，就直接暴露并修复了 3 个隐藏很深的真实 Bug**：

1. **真实 Raft 副本脑裂 Bug（`raft_meta.rs` `RegisterBroker`）**
   - **隐患**：之前 `MetaStateData.partitions` 是 `HashMap`。当集群从全宕机恢复、注册新 Broker 时，`RegisterBroker` 遍历 `self.partitions.values_mut()` 给无主分区轮询分配 Leader。由于每台 Raft 节点的 `HashMap` 哈希种子不同，**节点 1 和节点 2 会以完全不同的顺序遍历分区，导致两台 Raft 节点对同一批日志算出不同的分区 Leader**！
   - **修复**：将 `MetaStateData` 中的 `topics`、`topic_ids`、`partitions`、`consumer_offsets` 以及 `PartitionMeta.producer_states` 全部切换为有序且 100% 确定性的 `BTreeMap`，并用双副本确定性测试永久锁死。

2. **真实持久化重启丢状态 Bug（`raft_persistent.rs` `SmHeader`）**
   - **隐患**：`RedbRaftStateMachine` 在落盘表头 `SmHeader` 时，漏掉了 `next_topic_id` 和 `topic_ids`。一旦控制器重启，这两个字段归零，后续 `ExpandTopicPartitions` 会写入错误的 `topic_id = 0`，新建 Topic 还会与老 Topic 的 ID 冲突。
   - **修复**：向后兼容地将 `next_topic_id` 与 `topic_ids` 加入 `SmHeader` 持久化与恢复路径，并用 `meta_state_replica_determinism_and_redb_restart_equivalence` 测试校验重启前后 `state_digest()` 逐位一致。

3. **真实 `recent_commit_ids` 驱逐窗口后的段重叠 Bug（`raft_meta.rs` `CommitStreamset`）**
   - **隐患**：当一笔 Uncertain Commit（已落盘但回包丢失）在跨越 `recent_commit_ids` 驱逐窗口后重试，且不带幂等生产者序号时，老代码会直接 `meta.segments.push(c.entry)`，造成同一段 offset 出现重复重叠段（Debug 模式直接触发 `debug_assert_invariants()` Panic，Release 模式静默污染段列表）。
   - **修复**：在 `CommitStreamset` 的预校验阶段增加原子单调性检查与精确段去重（完全相同的 `(base_offset, next_offset, object_key)` 幂等跳过，真正冲突的重叠段原子拒绝），并在重新引用对象时自动清理 `pending_gc_objects` 防止墓碑复活。

### Layer 1 BMC & 5 缺陷变异自测实测结果

我们在 `crates/borges-storage/src/bmc.rs` 跑通了全部 4 项验证（总耗时 **1.00 秒**）：
- `bmc_layer1_uncertain_commit_fencing_and_eviction`：在真实 `MetaStateData` 上把 `max_recent_commit_ids` 压到 `2`，深度 12 步 BFS 穷举，所有 `sometimes!()` 里程碑（`UncertainCommit`、`RetryAfterDedupEviction`、`StaleLeaseCommitRejected`、`OldIncarnationRejected`、每步 JSON 快照往返）全部命中 > 0 次且 **0 违例**。
- `bmc_layer1_shared_streamset_gc_toctou_and_orphan`：2 分区共享 Streamset + 拆分的 GC Sweeper 快照/物理删 TOCTOU + 墓碑复活 + 孤儿 Mode A PUT，**0 违例**，且验证了共享对象最终确实被回收、TOCTOU 确实触发了 fail-closed 延迟保护。
- `bmc_mutation_test_catches_all_five_injected_defects`（**变异测试验收**）：故意往系统里注入 5 个真实级别的协议 Bug（跳过 Epoch Fencing、跳过驱逐窗后去重、跳过转世号 ABA 校验、共享对象提前 1 次引用计数删掉、快照丢掉 `pending_gc_objects`），**5/5 全部被 BMC 当场抓获并返回最小反例路径**。
- `meta_state_replica_determinism_and_redb_restart_equivalence`：双副本同日志与 `redb` 重启前后 `state_digest()` 100% 逐位一致。

---

## 五、Wave 2 实战战果：Layer 3A 跨组件统一时钟真确定性同步 DST 落地

紧接着 Wave 1，我们在 `crates/borges-storage/src/sync_dst.rs` 落地了 **Ordered-History Oracle** 与 **Layer 3A 跨组件统一逻辑时钟同步 DST**（总耗时仅 **0.68 秒**，零 Tokio 运行时、零 `HashMap`、零墙钟）：

1. **50-Seed × 120 步 Swarm 跨组件联调（`layer3a_sync_dst_50_seed_swarm_sweep_with_sometimes_milestones`）**：
   - 将真实 `MetaStateData::apply()`、`StreamsetFlusher`（单分区/跨分区共享刷盘 + 丢回包 Uncertain Commit）、`Compactor`、`GcSweeper`（快照/物理删分离 TOCTOU）、`S3` 真实 Payload 存储和 Broker 排空/重启/旧转世号 ABA 全部挂在**同一根全局逻辑时钟 `virtual_time_ms` 与全局优先队列 `BinaryHeap`** 上；
   - **9 个命名 `sometimes!()` 语义覆盖里程碑**（`commit_applied_response_lost`、`retry_after_dedup_eviction`、`stale_lease_commit_rejected`、`old_incarnation_rejected`、`shared_streamset_partial_prune`、`gc_object_reclaimed`、`gc_toctou_deferred`、`snapshot_round_trip_verified`、`orphan_put_survived_gc`）**9/9 全部命中 > 0 次且 0 违例**。
2. **逐步 `(step, virtual_time_ms, state_digest)` 真确定性重放（`layer3a_sync_dst_bit_exact_step_by_step_deterministic_replay`）**：
   - 150 步跨组件仿真连跑两次，每一步的 `(step_idx, virtual_time_ms, state_digest)` 100% 逐位一致；并验证动作序列 JSON 序列化/反序列化后重放完全一致（回归用例永久免疫生成器改动）。
3. **Ordered-History Oracle 抓乱序 + `ddmin` 自动缩减验证（`layer3a_ordered_history_oracle_catches_swap_and_ddmin_shrinks_trace`）**：
   - 故意注入相邻 offset 互换缺陷（`[A, B] -> [B, A]`，老版集合判官完全漏检），Ordered-History Oracle 当场报出 `ORDERING VIOLATION`，`ddmin` 自动将 80 步失败轨迹缩减至 **≤ 5 步最小复现序列**。

---

## 六、后续演进路线

- **Wave 3（P2）**：落地 **Layer 2 拆分全量矩阵**（存储跨层边界读 + 逻辑记录流等价校验 + 协议/安全/Drain 矩阵），以及 **Mode B WAL 逐字节截断损坏恢复测试** 与 **`S3Singleflight` Leader 取消竞态测试**。
