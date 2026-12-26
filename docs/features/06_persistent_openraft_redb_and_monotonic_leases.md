# Feature 06：3 节点持久化 OpenRaft 与单调租约围栏

存算分离的消息队列最怕两件事：一是把所有数据节点都塞进同一个 Raft 组，集群扩到几十台后共识延迟失控；二是把控制面和数据面拆开之后，失联的数据节点没有在第一时间停写，继续往对象存储里灌入脏数据。

Borges 的架构选择是将控制面收敛为目标 3 节点部署的持久化 `openraft v0.9` 元数据控制器（在稳定 3 投票成员配置下多数派为 2），而数据节点不参与 Raft、也不维护本地持久化元数据库，只持有可重建的内存元数据缓存与本地租约状态。二者通过令牌鉴权（可选 mTLS 双向认证）的 TCP RPC 通信，由双文件 `redb` 持久化存储、单事务快照与单调 `t_send` 租约围栏共同守住一致性底线。

---

## 一、实现全景：从双 `redb` 持久化到单调租约

### 1. 日志与状态机双 `redb` 隔离

在 `crates/borges-storage/src/raft_persistent.rs` 中，每个 Raft 控制器节点维护两个独立的 `redb` 数据库文件，运行期热路径上的所有写事务均卸载到 `tokio::task::spawn_blocking` 并显式开启 `Durability::Immediate`（提交前强制 `fsync`）：

- **日志库 `raft-log.redb`（`RedbRaftLogStore`）**：存放 `raft_log_meta`（保存 `vote` 与 `last_purged`）以及按 `u64` 索引组织的 `raft_log_entries`。`append` 严格在 `redb` 事务 `commit()` 落盘之后才触发 OpenRaft 的 `callback.log_io_completed(Ok(()))`；前部日志清理 `purge` 则在同一个原子事务里同时更新 `KEY_LAST_PURGED` 并删除已清理日志，避免崩溃后日志起点与已删区间不一致。
- **状态机库 `raft-sm.redb`（`RedbRaftStateMachine`）**：独立于日志库存在，避免大快照安装与普通 `vote` 或 `append_entries` 写锁互相阻塞。状态机按实体拆分为一张头表 `raft_sm`（存 `SmHeader`、`KEY_SNAP_META`、`KEY_SNAP_DATA`）和四张规范化 B-Tree 实体表（主题、分区、消费偏移、Broker 信息），并内置启动时从旧版整块 `KEY_SM_STATE` 原子迁移的逻辑，同时在打开时校验 `schema_version <= META_SCHEMA_VERSION` 防止二进制降级静默丢字段。

### 2. 增量状态机刷盘与单事务快照

早期每次 `apply` 都把整份 `MetaStateData` 序列化重写一遍，分区数一多写放大迅速失控。现在的 `RedbRaftStateMachine::apply` 改为增量刷盘（`SmDelta`）：对常规单分区或单偏移变更，只把头信息 `SmHeader` 和实际受影响的实体键打包进单次 `Durability::Immediate` 写事务落盘（仅在节点注册、重平衡或全局保留策略清理等少量全量操作时重写全部分区表）。对于 `AcquirePartitionLease`、`CommitStreamset` 与 `CommitConsumerOffset` 等操作，都会对照 `g.apply` 执行后的真实内存存在性决定写入或保留删除标记，防止同一批内先删主题再跟一条被拒命令导致旧键在重启后复活。

快照构建 `build_snapshot` 将 `KEY_SNAP_META` 与 `KEY_SNAP_DATA` 放进同一个原子 `redb` 事务，并做单调日志索引检查（仅在 `new_last_log_id >= cur.last_log_id` 时覆写），消除早期外部文件 `rename` 与 `redb` 之间的撕裂窗口；全量恢复与快照安装则通过 `persist_full_snapshot_state` 在单次原子事务里整体替换头表与四张实体表。

### 3. 无持久化元数据的 Data Broker 与单调 `t_send` 租约

在 `crates/borges-storage/src/stateless_meta.rs` 中，纯数据节点通过 `StatelessClusterMetaStore` 与控制器集群交互：

- **自动主备切换**：每次元数据写入 `write_async` 优先发给缓存的 `leader_idx`，失败时轮询所有控制器地址，最多重试 3 轮；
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

---

## 四、当前仍保留的架构级边界

修完上述 6 个 Bug 后，这条控制面与租约链路仍有四项架构边界值得在后续演进中继续打磨：

1. **状态机 `apply` 先改可见内存再异步刷 `redb`**：当前 `apply` 先在写锁下更新内存 `self.state`，释放锁后再调用 `persist_delta`。在 `fsync` 窗口期内，并发的 `build_snapshot` 或本地只读查询可能看到尚未落盘的状态；更彻底的形态是引入“准备、持久化、发布”三阶段，并串行化 `apply` 与 `build_snapshot`。
2. **S3 灾备恢复目前仅恢复状态机库**：`restore_from_object_store` 会原子替换 `raft-sm.redb` 并清空快照键，但尚未同步重建 `raft-log.redb` 的 `last_purged` 水位与新集群 `last_membership`。因此 S3 备份应作为全集群离线重建引导的输入，而非直接混入旧投票节点的单机原地替换。
3. **`StatelessClusterMetaStore` 的 `block_in_place` 同步桥接**：为适配同步 `MetaStore` trait，客户端多处使用 `block_in_place` + `block_on`。在多线程 Tokio 运行时下正常工作，但若误用于 `current_thread` 运行时或非 Tokio 线程会直接 panic；中长期应将 `MetaStore` 整体演进为原生 `async` trait。
4. **心跳循环与状态刷新的串行耦合**：当前 `send_heartbeat_once` 在续租后同步等待 `refresh_state_async`，若全量刷新缓慢会拉长下一次心跳间隔；后续可将状态刷新拆分到独立后台任务。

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
