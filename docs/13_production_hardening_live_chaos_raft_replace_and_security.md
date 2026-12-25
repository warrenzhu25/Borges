# 13. Phase 3 生产级加固：实机混沌验证、在线控制器替换、高频协议与安全准入

> **一句话总结**：在 Phase 3 中，我们没有把精力花在堆砌冷门特性上，而是围绕“**证明现有架构在真实故障、真实客户端与真实运维场景下站得住脚**”完成了四项生产级加固：零依赖可观测性、实机 4 节点混沌框架（首跑即抓出并根治 3 个真实生产级 Bug）、Raft 控制器在线替换（`change_membership`）、以及高频缺失协议与 TLS/SASL/背压安全准入。

---

## 一、为什么 Phase 3 把“实机混沌测试”放在第一位？

前序阶段我们已经通过了 `openraft` 官方 35+ 项存储合规套件（`openraft::testing::Suite::test_all`）与 8 个确定性仿真（DST）场景，但**仿真通过 ≠ 真实生产不丢不重**：
- 真实 Kafka Java 客户端在 `kill -9`、网络断流、S3 超时下会触发复杂的连接重连、Metadata 刷新与幂等重试逻辑；
- 只有用**业界现成的真实客户端 + 故障注入代理**打实战，才能把隐藏在真实 TCP 栈和边界错误码里的 bug 照出来。

---

## 二、零依赖可观测性与 K8s 探针

我们在 `crates/borges-broker/src/metrics.rs` 实现了零额外依赖的 HTTP 探针与指标端点（通过 `--metrics-listen <addr>` 开启）：
- **`GET /healthz`**：进程存活探针（`200 OK`）。
- **`GET /readyz`**：严格绑定控制器租约（`cluster.is_local_lease_valid()`），一旦失联或正在优雅下线立刻返回 `503 Service Unavailable`，可直接对接 Kubernetes Readiness Probe。
- **`GET /metrics`**：标准 Prometheus 文本格式，暴露 `borges_active_connections`、`borges_produce_requests_total` / `errors` / `bytes`、`borges_fetch_requests_total` / `errors` / `bytes`、`borges_raft_is_leader`、`borges_broker_lease_valid`、`borges_alive_brokers`。

---

## 三、实机 4 节点混沌框架（`benchmarks/run_live_chaos_e2e.sh`）与抓出的 3 个真 Bug

我们直接复用本机 **Apache Kafka 4.x 官方 `kafka-verifiable-producer.sh` / `kafka-verifiable-consumer.sh`**、**SeaweedFS S3（前置 Python TCP 故障代理）** 与 **`twmb/franz-go` 3 节点回归套件**，在 **3 Raft Controller + 1 无状态 Data Broker** 集群持续写入（Mode A `RPO=0`、`acks=all`、`enable.idempotence=true`）期间依次注入 3 类真实故障：
1. `kill -9` 无状态 Partition Owner（#4）
2. 通过 `/metrics` 动态定位并 `kill -9` 在任 Raft Controller Leader
3. 通过 TCP 故障代理注入 2.5 秒 S3 断流黑洞并恢复 + 从持久 `redb` 重启被杀控制器

**首跑立刻抓出并根治了 3 个极具价值的真实生产级 Bug**：

| # | 抓出的真实 Bug | 根因 | 修复方案 |
|---|---|---|---|
| **1** | **故障期间 131 条消息直接报错放弃** | `produce_error_code` 将 `StaleLeaseEpoch` 和 S3/Raft 短暂错误映射成 `-1`（`UNKNOWN_SERVER_ERROR`），Kafka 客户端视其为不可重试致命错误 | 精准映射为可重试错误码 `6`（`NOT_LEADER_OR_FOLLOWER`）与 `7`（`REQUEST_TIMED_OUT`） |
| **2** | **Raft Leader 骤死触发 68 条幂等重复** | Raft 多数派已提交 `CommitStreamset`，但在回包前 Leader 被 `kill -9`，Broker 收到 `RPC timeout` 后未更新本地 `producer_states`，客户端重试被重复落盘 | 双重防线：① Raft 状态机层线性一致去重（`raft_meta.rs`）；② Mode A 失败后 `PartitionActor` 立即重同步 `MetaStore` 状态 |
| **3** | **Mode B 优雅下线竞态漏刷最后 1 条** | `PartitionActor` 先 `reply.send(Ok)` 再 `flusher.enqueue(...)`，导致紧随其后的 `flush_streamsets()` 可能抢先进入队列 | 调换顺序建立严格 happens-before，保证所有已 ACK 批次必然先入队 |

修复后重跑实机 4 节点混沌验证：
- **对账结果**：`acked=1200, producer_errors=0, consumed_count=1200, out_of_order=0`（0 丢失、0 重复、0 乱序）。
- **3 节点 Raft 集群 `franz-go` 回归**：**7/7** 全绿（3.16s，0 警告）。

---

## 四、Day-2 生存能力：Raft 控制器在线替换（`change_membership`）

为了消除“3 节点控制器永久坏盘 1 台无法在线替换”的 Day-2 风险，我们基于 `openraft` v0.9 原生协议实现了：
- 认证 RPC：`AddLearner`（阻塞等待新节点日志/快照追齐）、`ChangeMembership`、`GetMembership`（`crates/borges-storage/src/raft_rpc.rs`）。
- 动态成员路由：`NetworkRaftMetaStore::resolve_peer_addr` 优先从 `openraft` 实时成员表查询地址，新节点当选 Leader 后旧节点无需重启即可无缝转发写请求与心跳。
- 一键运维命令：`borges-broker raft-replace --controllers ... --add-id 4 --add-addr ... --remove-id 3`。
- 端到端测试 `three_node_raft_online_controller_replacement_with_snapshot_catchup` 验证：3 节点写数据并打快照 → 永久删盘销毁 Node 3 → 在线替换为空盘 Node 4 → Node 4 从快照追齐全部元数据 → 再杀 Node 1 → 剩余 `{2, 4}` 成功选主并持续提交新元数据。

---

## 五、高频协议补齐与安全准入（TLS + SASL/PLAIN + 背压保护）

1. **新增 6 个高频 Kafka 协议 API**（总计 **25 个核心协议**）：
   - `OffsetForLeaderEpoch`（v2–v4，KIP-320 切主截断探测）
   - `DescribeCluster`（v0–v1，现代 `AdminClient` 与监控必备）
   - `CreatePartitions`（v0–v3，全链路打通 Raft 在线分区扩容）
   - `IncrementalAlterConfigs`（v0–v1，现代配置变更接口）
   - `SaslHandshake`（v0–v1）与 `SaslAuthenticate`（v0–v2）
2. **安全准入与资源防护**（`crates/borges-broker/src/security.rs`、`crates/borges-broker/src/lib.rs`）：
   - **TLS**：基于纯 Rust `tokio-rustls` + `rustls-pemfile`（`--tls-cert` / `--tls-key`），泛型复用同一套零拷贝流水线连接处理器。
   - **SASL/PLAIN**：RFC 4616 校验 + 常量时间口令比对（`--sasl-users user:pass,...`），未认证连接除 `ApiVersions`/`Sasl*` 外一律拒绝断开。
   - **背压防 OOM**：`--max-connections`（默认 4096 信号量限流）+ `--max-request-bytes`（默认 64 MiB，拒绝恶意超大长度前缀）。
