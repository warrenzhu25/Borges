# Borges 生产运维手册（Day-2 Runbook）

> 本文档面向值班工程师（SRE），采用纯文字分段排版，适合在手机或 Kindle 上随时查阅。

---

## 一、生产持久性契约（部署前必读）

1. **Mode A（`--sync-s3-acks`，唯一推荐的生产默认模式，RPO = 0）**：
   - 每条向客户端返回成功的 `Produce` 请求，都已经通过组提交写入 S3 对象存储并提交至 3 节点 Raft 控制器。
   - 任意无状态 Data Broker 宕机、重启或缩容，均零数据丢失且零数据迁移。
2. **Mode B（默认本地 WAL 异步刷 S3，RPO > 0）**：
   - 客户端在本地 WAL `fsync` 后即收到确认，若该节点本地磁盘在尚未刷入 S3 前永久损坏，未刷盘区间可能丢失（语义等价于 Kafka `acks = 1`）。
   - 仅建议用于可重放、极致低延迟且容忍单节点磁盘损坏窗口的业务。

---

## 二、安全部署基线（上线前核对清单）

1. **内部控制面强制双向 TLS（mTLS）**：
   - 控制器节点与所有无状态 Data Broker 必须同时配置 `--raft-tls-cert`、`--raft-tls-key`、`--raft-tls-ca`，并通过环境变量 `BORGES_RAFT_TOKEN` 注入共享令牌（严禁将密钥明文写在命令行参数中）。
2. **客户端接入安全**：
   - 面向业务侧启用 `--tls-cert` / `--tls-key` 与 `--sasl-users-file`（从 Kubernetes Secret 挂载文件读取，避免暴露在 `ps` 中），并通过 `--sasl-admins` 严格限制管理类 API 权限。
3. **S3 桶配置要求**：
   - 优先使用云厂商标准 IAM Role / IRSA / IMDSv2 环境变量凭证链。
   - 必须在 S3 桶上配置 `AbortIncompleteMultipartUpload` 生命周期规则；若开启了桶版本控制，必须配置 `NoncurrentVersionExpiration` 规则，否则 GC 删除只产生删除标记、存储账单不会下降。

---

## 三、Kubernetes 滚动升级操作（N → N+1）

1. **先升级无状态 Data Broker**：
   - 滚动替换 `borges-broker` Deployment。收到 `SIGTERM` 后，Broker 会第一时间将 `/readyz` 翻为 `503`，在 `--drain-timeout-secs`（建议 25 秒，严格小于 `terminationGracePeriodSeconds: 35`）内完成停接、刷盘和 Raft `DrainBroker`，业务客户端自动重连无感知。
2. **再逐台升级 3 节点 Raft 控制器**：
   - `PodDisruptionBudget` 强制 `minAvailable: 2`，一次只允许滚动 1 台 `borges-controller` Pod。
   - 每台控制器就绪（`/readyz` 返回 `200` 且 `sum(borges_raft_is_leader) == 1`）后再升级下一台。

---

## 四、高频故障处置手册

### 场景 1：告警 `BorgesFlusherBackpressureRejects`（S3 抖动或 503 SlowDown）

- **现象**：`/metrics` 中 `borges_flusher_buffered_bytes` 贴近 `--s3-max-buffered-bytes` 上限，`borges_flusher_backpressure_rejects_total` 上升，客户端出现可重试超时，但 Broker 内存平直不发生 OOM。
- **处置**：
  1. 不要重启 Broker，也不要手动把 Pod 踢出 Service（`/readyz` 故意保持健康，避免把局部降级放大成全网雪崩）。
  2. 检查云上 S3 监控是否出现 `503 SlowDown` 或 NAT/VPC Endpoint 带宽打满。
  3. S3 恢复后，积压字节会自动排空至 0，无需人工干预。

### 场景 2：单台 Raft 控制器永久损毁（1/3 故障）

- **现象**：3 节点控制器仅剩 2 台存活（集群仍可正常读写，但失去容错余量）。
- **处置**：
  1. 启动一台全新的空盘控制器节点（例如 `node_id = 4`，地址 `host4:19100`）。
  2. 执行在线成员替换命令：`borges-broker raft-replace --controllers host1:19100,host2:19100 --add-id 4 --add-addr host4:19100 --remove-id 3`。
  3. 工具会自动将新节点加为 Learner、等待日志与快照追齐，再原子切换投票成员，全程业务零中断。

### 场景 3：2/3 控制器磁盘全毁（极端灾难恢复）

- **现象**：告警 `BorgesNoRaftLeader` 持续触发，2 台及以上控制器 PVC 损坏无法启动。
- **处置**：
  1. 停止所有 Data Broker 写入，防止旧租约重试干扰。
  2. 从 S3 备份桶中拉取最新的 `MetaStateData` 快照，调用 `RedbRaftStateMachine::restore_from_object_store`（恢复到 3 台全新控制器的 `--raft-dir`），重新引导 Raft 集群。
  3. 核对 `/metrics` 中 `sum(borges_raft_is_leader) == 1` 且历史 Topic、分区位点与消费组位点完整后，恢复 Data Broker 流量。

### 场景 4：告警 `BorgesBrokerLeaseExpired`

- **现象**：某台非排空状态的 Broker 报告 `borges_broker_lease_valid == 0`，自动拒绝 Produce/Fetch 并返回 `NOT_LEADER_OR_FOLLOWER`。
- **处置**：检查该 Broker 到 3 台控制器 `19100` 端口的网络连通性与 mTLS 证书是否过期；恢复连通后 Broker 自动续约，或直接重建该无状态 Pod。
