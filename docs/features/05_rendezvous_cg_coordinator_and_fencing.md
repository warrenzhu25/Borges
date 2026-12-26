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
