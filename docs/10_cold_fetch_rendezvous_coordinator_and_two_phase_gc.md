# 10. 冷读并发 S3 `GET Range`、多 Broker Rendezvous 协调者与两阶段安全 Streamset GC

> **背景**：本轮工作分为两部分：① 针对 S3 冷读（0% `WarmSegmentCache`）落地并发范围读与 $O(1)$ 缓存优化并做同口径复测；② 针对剩余候选优化与生产级缺口，经三方高强度模型交叉评审达成一致结论（**优先做多 Broker 确定性 `FindCoordinator` 与两阶段安全 S3 Streamset GC，暂缓 `bincode` 编码替换与盲目预取**）后，按共识顺序完成落地与验证。

---

## 1. Wave A：S3 冷读并发 `GET Range` + $O(\log N)$ 二分 + $O(1)$ 缓存

### 1.1 优化内容（[lib.rs](../crates/borges-storage/src/lib.rs)）
- **$O(\log N)$ 段定位**：`fetch_records` 对有序的 `pmeta.segments` 改用 `partition_point(|s| s.next_offset <= cursor)` 二分定位，消除从段 0 开始的 $O(N)$ 线性扫描。
- **并发 S3 `GET Range`**：单次 `Fetch` 跨多个缓存未命中 S3 段时，用 `futures::future::join_all` 并发发起范围读，消除串行 RTT 叠加。
- **$O(1)$ `WarmSegmentCache`**：将 `VecDeque::iter().find()` 替换为 `HashMap<WarmCacheKey, Bytes>` + FIFO 淘汰队列，同时严格保持单分区与进程级 `256 MiB` 内存上限。
- **单段零拷贝直出**：当单个热/温段即可满足整次 `Fetch` 且无需拼接热尾缓存时，直接返回 `Bytes` 零拷贝，跳过 `BytesMut` 拷贝。

### 1.2 同口径实测对比（`./benchmarks/run_s3_tiering_bench.sh`，SeaweedFS S3，16p-4k）

| 指标（无状态 Broker #2 接管，0% 缓存冷读） | 优化前（`c1111d7`） | 优化后（`bbd6e17`） | 变化 |
| :--- | ---: | ---: | ---: |
| **冷读吞吐（Cold S3 Fetch）** | 729.6 MiB/s | **813.3 MiB/s** | **+11.5%** |
| **冷读 P50 延迟** | 13.4 ms | **12.2 ms** | **-9.0%** |
| **冷读 P99 延迟** | 90.8 ms | **56.6 ms** | **1.60× 降低** |
| **冷读 P99.9 延迟** | 198.9 ms | **78.7 ms** | **2.53× 降低** |

---

## 2. 三方模型交叉评审共识（为什么做 B 和 A、为什么不做 C）

在推进下一波之前，我们对 4 个候选方向进行了三方独立评审，三方达成 **3/3 一致共识**：

| 优先级 | 候选方向 | 结论 | 决策理由（Why / Rejected alternatives） |
|---:|---|---|---|
| **1** | **多 Broker 确定性 `FindCoordinator`** | **GO（最高优）** | 修复多 Broker 集群下消费组脑裂（两个消费者连不同 Broker 各自当 Group Leader 导致重复消费）的真实正确性缺陷。三方一致否决了 `hash % N`（3→4 扩缩容会重映射 ~75% 消费组引发 rebalance 风暴）以及 Rust `DefaultHasher`（进程间种子随机），要求采用**固定种子 Rendezvous（HRW）哈希** + 全套 Group API 返回 `NOT_COORDINATOR (16)`。 |
| **2** | **两阶段安全 S3 Streamset GC** | **GO（次优）** | 修复长期运行下 `pmeta.segments` 与 S3 `.bst` 文件无限增长的生产隐患。三方一致要求严守两条红线：① 共享多分区 `.bst` 只有当**所有引用分区**全部压缩过其末尾后（跨分区引用计数归零）才允许进入墓碑队列；② 必须采用**两阶段墓碑 + 宽限期（`delete_after_ms`）**，防止与在途 Mode A 上传或慢冷读竞态触发 404。 |
| **3** | **冷读 S3 Read-Ahead 预取** | **DEFER** | 并发 `GET Range` 已将冷读推到 813 MiB/s（接近热缓存 853 MiB/s），盲目预取反而可能放大 S3 GET 费用并污染缓存，需在真实高 RTT 广域网对象存储场景下再按顺序读检测器评估。 |
| **4** | **Raft RPC/`redb` 切换 `bincode`** | **SKIP** | `serde_json` 当前并非瓶颈（Mode A 瓶颈在 S3 RTT），而 `bincode` 缺乏 schema 演进能力会破坏持久化 `redb` 兼容性与滚动升级。 |

---

## 3. Wave B：多 Broker Rendezvous `FindCoordinator` 与 `NOT_COORDINATOR (16)` 围栏

- **实现文件**：[coordinator.rs](../crates/borges-broker/src/coordinator.rs)、[lib.rs](../crates/borges-broker/src/lib.rs)
- **核心机制**：
  1. **固定种子 FNV-1a + SplitMix64 Rendezvous（HRW）哈希**：`select_group_coordinator(group_id, &alive)` 对每个存活 Broker 的不可变 `broker_id` 计算权重并取最大值（`broker_id` 决胜），完全跨进程确定；集群从 3 扩容到 4 时仅迁移 ~25% 消费组（全部迁向新 Broker #4，老节点间 0 迁移）。
  2. **完整协议围栏**：`FindCoordinator` 拒绝不支持的 `key_type != 0`（返回 `COORDINATOR_NOT_AVAILABLE (15)`），租约失效或无存活节点时返回 `15`；`JoinGroup`、`SyncGroup`、`Heartbeat`、`LeaveGroup`、`OffsetCommit`、`OffsetFetch` 全部校验 `is_group_coordinator`，非协调者立即驱逐本地残余组状态并返回 `NOT_COORDINATOR (16)`。
- **测试验证**：`coordinator::tests::rendezvous_coordinator_is_deterministic_and_minimal_disruption` 验证跨顺序确定性与 3→4 最小迁移不变量。

---

## 4. Wave C：两阶段安全 S3 Streamset GC 与 Segment 裁剪

- **实现文件**：[meta.rs](../crates/borges-storage/src/meta.rs)、[raft_meta.rs](../crates/borges-storage/src/raft_meta.rs)、[raft_persistent.rs](../crates/borges-storage/src/raft_persistent.rs)、[streamset.rs](../crates/borges-storage/src/streamset.rs)
- **核心机制**：
  1. **Phase 1（Raft 原子裁剪 + 跨分区引用计数墓碑）**：`MetaCommand::PruneSegments { entries, delete_after_ms }` 批量裁剪 `next_offset <= up_to_offset` 的段索引，仅当被移除的 `.bst` 在全集群所有分区中剩余引用为 **0** 时，才写入 `pending_gc_objects[object_key] = delete_after_ms`（持久保存在 `RedbRaftStateMachine` 的 `SmHeader` 中）。
  2. **Phase 2（宽限期后幂等物理删除 + Dry-Run 开关）**：`run_streamset_gc_once(store, meta, now_ms, dry_run)` 只删除 `delete_after_ms <= now_ms` 的墓碑对象（绝不扫桶误删在途 Mode A 上传），将 `NotFound` 视为幂等成功，完成后提交 `MetaCommand::CompleteGcObjects` 清理墓碑。
- **测试验证**：`raft_persistent::tests::two_phase_streamset_gc_respects_cross_partition_refcount_and_grace_window` 端到端验证：共享 `P0+P1` 的 `.bst` 在仅裁剪 `P0` 时绝不进 GC；双分区都裁剪后进墓碑；宽限期前不删、dry-run 仅统计不删、宽限期到后物理删除并清理墓碑。
