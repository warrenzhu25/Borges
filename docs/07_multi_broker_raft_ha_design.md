# 07. 多 Broker 真实网络集群、持久化 Raft 与 `acks=all` 耐久契约设计（v2 · 三方红队共识版）

> **目标读者**：Borges 核心开发者与架构评审者。
> **文档状态**：v2（已吸纳三方 High 强度红队评审全部 P0 修正：固定 3 节点轻量 Controller + 100% 无状态弹性 Data Broker 拓扑、P1 以 Mode A Group-Commit 作为唯一 `RPO=0` HA 契约、单调时钟软状态心跳与自隔离租约、`raft-log.redb` / `raft-sm.redb` 双库持久化、UUID 不可变 Streamset 与部分接收幂等提交）。
> **核心目标**：在不牺牲“单二进制零外部依赖”与“秒级急速扩缩容”的前提下，将 Borges 从单机演进为可容忍节点 `kill -9` 与网络分区的共享对象存储高可用集群。

---

## 1. 集群拓扑：固定 3 节点轻量 Controller + 100% 无状态弹性 Data Broker

为了同时兼顾 **轻量级运维** 与 **秒级急速扩缩容**，Borges 采用类似 AutoMQ + WarpStream 融合的拓扑分层：

```
                     Kafka Clients (Produce / Fetch / Metadata)
                                         │
         ┌───────────────────────────────┼───────────────────────────────┐
         ▼                               ▼                               ▼
  ┌──────────────┐                ┌──────────────┐                ┌──────────────┐
  │ Data Broker 1│                │ Data Broker 2│   ... (N 台)   │ Data Broker N│
  │ (100% 无状态) │                │ (100% 无状态) │                │ (100% 无状态) │
  │ 不参与 Raft  │                │ 不参与 Raft  │                │ 不参与 Raft  │
  └──────┬───────┘                └──────┬───────┘                └──────┬───────┘
         │ 1. 读写 S3 Streamset          │                               │
         │ 2. 心跳/租约/元数据提交        │                               │
         ▼                               ▼                               ▼
  ┌────────────────────────────────────────────────────────────────────────────┐
  │  固定 3 节点轻量 Raft Metadata Controller (openraft v0.9 + redb)            │
  │  - 仅存几 MB 元数据（Topic/分区归属/Streamset 指针/Group Offset），容忍 1 故障 │
  │  - 3 台种子节点可同时兼任 Data Broker（小集群 3 节点起步，无需额外机器）      │
  └────────────────────────────────────────────────────────────────────────────┘
                                         │
                                         ▼
                        Shared Object Storage (S3 / R2 / SeaweedFS)
```

> **决策理由（为什么选“固定 3 节点内置 Raft + 无状态 Broker”，而不是全员 Raft、外接 Postgres 或纯 S3 条件写？）**
> - **放弃方案 A（Redpanda 式每分区 3 副本 Raft）**：Broker 重度有状态，扩容必须全量搬迁历史数据，跨 AZ 流量贵，无法实现秒级扩缩容。
> - **放弃方案 B（每个扩容 Broker 都加入 Raft 投票组）**：扩容到 30–50 台时 Raft 投票仲裁延迟崩溃，直接破坏弹性。
> - **放弃方案 C（WarpStream 式强依赖外部 Postgres/FDB 或 Tansu 式纯 S3 条件写）**：前者失去单二进制开箱即用体验；后者受限于 S3 单对象 30–80 ms CAS 延迟，难以支撑高频 Consumer Group 协调与元数据提交。
> - **最终选择**：固定 3 节点内置 `openraft`（单二进制零外挂数据库）管元数据 + 任意台 100% 无状态 Data Broker 横向弹性伸缩（底层仍保留 `MetaStore` Trait，未来大厂客户可零侵入替换外接 FDB/Spanner）。

---

## 2. 诚实的 `acks=all` 耐久契约（Mode A vs Mode B）

**控制面 Raft 只复制元数据，不复制本地盘 WAL 数据。** 因此 P1 明确区分两种模式并严格兑现协议承诺：

| 模式 | `acks` 行为与落盘路径 | 延迟特征 | 任意非优雅故障（`kill -9`/断电/丢盘）RPO | P1 定位 |
|---|---|---|---|---|
| **Mode A：Shared-S3 Sync（Group Commit）** | 多条并发 `Produce` 合并为单个不可变 UUID Streamset（`If-None-Match: *`）写 S3 **并**提交 `RaftMetaStore` 后统一回 ACK；`Fetch` HWM 严格锁定在 `committed_end_offset` | ~30–120 ms（单次 S3 PUT + Raft 提交平摊几十条请求） | **RPO = 0（严格零丢失、零未提交脏读、零 Offset 复用）** | **P1 唯一高可用 HA 契约** |
| **Mode B：Local-WAL Fast** | 落盘本地 `DirectSync` WAL 后立刻回 ACK，后台异步刷 S3 | **2–4 ms P50**（`110+ MiB/s`） | 节点非优雅切主会丢失未刷 S3 窗口（标称 250 ms，S3 故障时更长）；**不宣称 RPO=0** | 单机极限低延迟 / 允许丢尾场景；默认拒绝 `acks=-1`（或自动路由至 Mode A），需显式 `--allow-local-wal-for-acks-all` 才放行 |

> **决策理由（为什么 P1 收敛为以 Mode A 作为唯一 HA 契约，并移除云盘 `RPO=0` 宣称？）**
> - **原因**：标准 AWS EBS / Multi-Attach 均为单 AZ，且云盘跨机自动接管需要完整的存储 Fencing + 卸载/挂载（10–30s）+ 死节点 WAL 重放协议，远非简单配置开关；在未实现完整云盘接管协议前，Mode B 自动切主会导致未刷盘的已 ACK Offset 被新 Leader 复用（消费分叉）。因此 P1 诚实收敛，把云盘接管留给 P2。

---

## 3. 持久化 `openraft v0.9`（双 `redb` 分离）与轻量 TCP/JSON 网络

1. **双 `redb` 文件拆分 + `Durability::Immediate`**：
   - 拆分为 **`raft-log.redb`**（`RaftLogStorage`）与 **`raft-sm.redb`**（`RaftStateMachine`），所有写事务跑在 `tokio::task::spawn_blocking`（绝不阻塞 Tokio 线程，且大型 `install_snapshot` 写盘绝不卡住高频 `vote` / `append_entries` 写锁）；
   - `save_vote` 与 `append` 强制 `Durability::Immediate`（真 `fsync`），`LogFlushed::log_io_completed` 严格在 `commit()` 返回后触发；
   - 严格保证单事务原子性：`purge(log_id)` 与 `last_purged_log_id` 同事务提交；`apply()` / `install_snapshot()` 中状态机数据与 `last_applied_log_id` + `StoredMembership` 同事务提交；快照本体落盘为 `fsync + rename` 独立文件并在 `raft-sm.redb` 存元数据指针。
2. **一次性引导（Bootstrap）与有界安全 RPC**：
   - CLI 参数 `--broker-id <i32>`、`--raft-listen <addr>`、`--peers <id>=<addr>,...`、`--bootstrap`；仅在 `vote.is_none() && last_log_id.is_none()` 时在 `--bootstrap` 节点执行一次全量 3 节点 `raft.initialize()`，重启幂等跳过；
   - 传输格式统一采用 **JSON**（放弃 `bincode`，避免与 `openraft` serde 属性不兼容及无法滚动升级），有界长度前缀 TCP（单帧硬上限 `16 MiB`），RPC 超时 `< election_timeout_min`，写转发跳数上限 `max_forwards = 1`；
   - 信任边界：P1 要求 `--raft-listen` 绑定私网/回环地址并强制校验共享密钥 Token 握手头（生产再升级 mTLS）。

---

## 4. 软状态单调时钟心跳、自隔离租约与部分接收幂等提交

### 4.1 软状态心跳 + 双侧单调时钟自隔离（消灭脑裂）
- **心跳绝不写 Raft 日志**：Raft Leader 仅在内存中用单调时钟 `Instant` 追踪各存活 Broker 的到期时间（每次心跳回复前执行批量 `raft.ensure_linearizable()` 确保自己仍是合法 Leader）；**只有状态转换**（`RegisterBroker`、`MarkBrokerDead + ReassignPartition{epoch+1}`、`BrokerAlive`）才写入 Raft 日志，避免日志膨胀和时钟非确定性。
- **Broker 侧自隔离租约**：每个 Broker 拥有启动期随机生成的 `incarnation_id`，并在心跳**发送时刻**计算本地单调租约 `local_lease_until = t_send + local_ttl`（`local_ttl = 3s`，严格小于 Controller `lease_ttl = 5s` 留足时钟漂移与 RTT 余量）。
  - 每次 `Produce` / `Fetch` / `ListOffsets` 前校验 `Instant::now() < local_lease_until`；一旦过期立刻自我退位，关闭本地 `PartitionActor`，向数据请求返回 `NOT_LEADER_OR_FOLLOWER (6)`（附带当前 Leader 提示 KIP-951），向 `Metadata` 返回 `LEADER_NOT_AVAILABLE (5)` 促使客户端重连健康节点；
  - 新选出的 Raft Leader 必须先等待一个完整 `lease_ttl`（重置所有 `ALIVE` 节点宽限期），防止刚切主就误杀健康 Broker。

### 4.2 幂等、部分接收的 `commit_streamset` 与 UUID 防覆盖
- 每个 Streamset 对象使用全局唯一不可变路径 **`streamsets/<broker_id>/<uuidv7>.bst`** 并带 `If-None-Match: *`，僵尸 Broker 绝无可能覆盖已提交对象；
- `commit_streamset` 携带 `commit_id = object_key` 与每个分区的 `(expected_epoch, base_offset, end_offset)`，在 Raft 状态机单次原子操作内执行 **逐分区 CAS 部分接收**：
  - 若 `commit_id` 已提交过，直接幂等返回 `Ok`（彻底防止超时重试误杀健康 Leader）；
  - 明确区分 `StaleLease`（`expected_epoch != current.leader_epoch`，触发该分区卸任）与 `OffsetMismatch`（`base_offset != committed_end_offset`，不误判丢租约）；
  - 同一多分区 Streamset 中，仍归本机拥有的分区正常提交，已被迁走的分区返回 `StaleLease`，互不连坐；
- **孤儿对象安全 GC**：限制 `max_flush_upload_timeout < gc_grace_period / 2`，GC 采用 **先 LIST 对象存储、再线性一致读 `RaftMetaStore` 全部分区引用并集** 的顺序，只删超过宽限期且完全无引用的孤儿对象。
- **Epoch 切换防脏缓存与 WAL 防死锁**：
  - `TailCache` 与 `StreamsetFlusher` 均不可变绑定 `leader_epoch`；一旦失主（`apply()` 或 `install_snapshot()` 触发重算）立即**清空该分区全部 `TailCache` 缓冲、拒绝所有在途 `Produce`、唤醒所有 Long-Poll `Fetch` 返回错误码 `6`**，并标记该分区本地未刷盘 WAL 区间为 `abandoned`，确保 `RollingSegmentPool` 按“所有活跃分区最小未提交 LSN”安全回收且永不死锁；
  - `Consumer Group` Offset 同步纳入 `RaftMetaStore` 并由 `FindCoordinator` 路由，确保 `kill -9` 后 Java `KafkaConsumer` 正常 Rebalance。

---

## 5. 分阶段落地与严苛验收红线

- **Step 1（持久化 Raft 底座）**：实现双 `redb` `RedbRaftLogStore` / `RedbRaftStateMachine`（含 `truncate`、`purge`、`install_snapshot`、`Durability::Immediate`）、有界 JSON TCP `RaftNetwork` + 共享密钥校验、一次性 `--bootstrap` 3 节点启动 CLI，并补齐重启/快照单测。
- **Step 2（租约、路由与 Mode A HA）**：实现软状态心跳 + 单调时钟自隔离、`Metadata` 多节点 `leader_epoch`/`replica`/`isr` 路由、`NOT_LEADER_OR_FOLLOWER (6)`、Mode A Group-Commit（UUID S3 + 幂等部分接收 `commit_streamset`）、`TailCache` 严格未提交隔离与 `RollingSegmentPool` 最小活跃 LSN 回收。
- **Step 3（真实 3 节点混沌验收）**：
  1. 本地 3 个 `borges-broker` + SeaweedFS S3，用官方 Kafka 4.x Java Client（Mode A `acks=all`）持续读写 12 分区 Topic，校验**每条记录唯一 ID、载荷完整性与单分区 Offset 连续性**（不只比总条数）；
  2. 分别 `kill -9` 杀掉 **Raft Follower** 和 **Raft Leader** -> 验证 `<= 10s` 内自动切主、客户端自动重定向无丢数据；
  3. 验证 `B1(e=1) -> B2(e=2) -> B1(e=3)` 复归不读脏缓存、僵尸延迟提交 100% 拦截、以及 S3 断网时 `RollingSegmentPool` 正确背压不覆写未刷盘段。
