# 09. Raft 元数据热路径与 Mode A（`RPO=0`）低延迟优化

> **背景**：在完成固定 3 节点持久化 `openraft` 控制器 + 100% 无状态 Data Broker（`--controller-addrs`）动态扩缩容后，我们在真实多进程 + SeaweedFS S3 + Mode A 同步落 S3（`--sync-s3-acks`，`RPO=0`）环境下跑出了一组实测基线，直接暴露出 Raft 元数据写路径与 Mode A Group-Commit 合并窗口的 4 个核心瓶颈。本文记录本轮 4 项定向优化的原理、实现与同口径实测前后对比。

---

## 1. 优化前暴露的 4 个真实瓶颈

1. **每次 Streamset Flush 走两次串行 Raft 共识**：
   - `StreamsetFlusher` 每次上传 S3 前都会先调用 `meta.next_streamset_id()`（第 1 次 Raft 写），上传完 S3 后再调用 `meta.commit_streamset()`（第 2 次 Raft 写），凭空把 Raft 写入 QPS 放大 2 倍。
2. **`RedbRaftStateMachine::apply` 的 $O(N)$ 全量 JSON 落盘**：
   - 每次只更新 1~2 个分区的段索引，却把整个 `MetaStateData`（全集群所有 topic、partition、segment、broker、offset）做一次 `serde_json::to_vec` 再 `fsync` 写入单一 key `sm_state`。当分区和段数量增长时，单次 `apply` 退化为 $O(N)$。
3. **内部 Raft RPC 每次新建 TCP 连接（无长连接复用）**：
   - `TcpRaftNetwork`、`NetworkRaftMetaStore`（1-hop 转发与心跳）以及 `StatelessClusterMetaStore` 每次 RPC 都重新 `TcpStream::connect`，服务端 `serve_raft_rpc_inner` 处理完 1 帧就关闭连接，稳态下产生大量 TCP 3 次握手与 TIME_WAIT 端口开销。
4. **Mode A（`--sync-s3-acks`）等待固定 25ms 定时器的空等延迟**：
   - 当客户端同步等待 S3 落盘 ACK 时，若待刷数据量未达到 8 MiB 上限，`StreamsetFlusher` 会一直空等到 25ms ticker 触发，导致稳态 P50 延迟高达 `140ms`、P99 高达 `210ms`。

---

## 2. 本轮 4 项核心优化

### 2.1 本地全局唯一 Streamset 对象名（消除 `NextStreamsetId` Raft 往返）
- 文件：[streamset.rs](../crates/borges-storage/src/streamset.rs)
- 用进程启动 nonce（纳秒时间戳 XOR PID）+ 进程内 `AtomicU64` 递增序列 + 当前纳秒时间戳生成全局唯一对象键 `streamsets/seg-{proc_id:016x}-{seq:016x}-{ts:032x}.bst`。
- **收益**：彻底消除 `NextStreamsetId` Raft 共识往返，每次 Streamset Flush 的 Raft 写次数直接减半（`2 -> 1`），且依然保证僵尸 Broker 绝不会覆盖已提交对象。

### 2.2 `RedbRaftStateMachine` 拆分为 $O(1)$ 增量 `redb` 表
- 文件：[raft_persistent.rs](../crates/borges-storage/src/raft_persistent.rs)
- 将单一 `sm_state` 大 JSON 拆分为 5 张规范化表：
  - `raft_sm`（`sm_header` 仅含 `last_applied` / `last_membership` / `recent_commit_ids` 等固定小字段 + `snap_meta`）
  - `raft_sm_topics`（`topic -> num_partitions`）
  - `raft_sm_partitions`（`topic:partition -> PartitionMeta`）
  - `raft_sm_offsets`（`group:topic:partition -> offset`）
  - `raft_sm_brokers`（`broker_id -> BrokerInfo`）
- `apply()` 仅追踪本批次修改过的脏 key，并在单次 `Durability::Immediate` 事务里做 $O(k)$ 增量落盘（兼容旧版 `sm_state` 自动回退读取）。

### 2.3 内部 Raft RPC 持久化 Keep-Alive 连接池（`RpcConnPool`）
- 文件：[raft_persistent.rs](../crates/borges-storage/src/raft_persistent.rs)
- 服务端 `serve_raft_rpc_inner` 升级为 60s 空闲超时的持久化 keep-alive 帧循环；当节点 `raft.shutdown()` 返回 `RaftError::Fatal(_)` 时主动关闭连接，避免重启后残留旧连接。
- 客户端新增 `RpcConnPool`（每个对端地址最多缓存 4 条长连接，遇到断开或旧节点 Raft 错误时透明丢弃并重连），统一服务于 `TcpRaftNetwork`、`NetworkRaftMetaStore` 和 `StatelessClusterMetaStore`。

### 2.4 Mode A 微批合并窗口（2ms deadline + 256 KiB / 16 批即时触发）
- 文件：[streamset.rs](../crates/borges-storage/src/streamset.rs)
- 当队列中存在 Mode A 同步等待者（`batch.ack.is_some()`）时，启动 2ms 微批合并窗口，且一旦攒够 `256 KiB` 或 `16` 个批次立刻触发并发上传，不再空等 25ms 定时器。

---

## 3. 实机前后对比（Mode A `--sync-s3-acks`, `RPO=0`）

测试环境与脚本：`./benchmarks/run_stateless_autoscale_e2e.sh`（3 节点持久化 Raft 控制器 + 100% 无状态 Broker #4 + SeaweedFS S3 + 官方 Apache Kafka 4.x Java Producer/Consumer，`acks=all`, `enable.idempotence=true`, `compression.type=zstd`，8 分区动态 `3 -> 4 -> 3` 扩缩容）。

| 指标（4 节点含无状态 Broker #4，Mode A `RPO=0`） | 优化前（`bdf9b26`） | 优化后（本轮） | 提升倍数 |
| :--- | ---: | ---: | ---: |
| **Produce 平均延迟（Avg）** | 137.96 ms | **45.59 ms** | **3.03× 降低** |
| **Produce P50 延迟** | 140 ms | **44 ms** | **3.18× 降低** |
| **Produce P95 延迟** | 186 ms | **69 ms** | **2.70× 降低** |
| **Produce P99 延迟** | 210 ms | **77 ms** | **2.73× 降低** |
| **Produce P99.9 延迟** | 242 ms | **80 ms** | **3.03× 降低** |
| **Produce 吞吐（单 JVM 客户端）** | 12,107 rec/s | **13,405 rec/s** | **+10.7%** |
| **缩容排空后全量消费校验** | 20,000 / 20,000（174 ms） | **20,000 / 20,000（156 ms，128,205 msg/s）** | **0 丢数** |

> 同步验证：`cargo fmt --all`、`cargo clippy --all-targets -- -D warnings`、全仓 **23/23** 单元与 DST 确定性仿真测试（含重启追赶测试 `three_node_tcp_persistent_raft_survives_node_restart_from_redb` 与无状态扩缩容测试）全部通过。
