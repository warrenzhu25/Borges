# Borges 生产就绪度差距分析与下一步演进路线图（不含 Streaming/ETL）

> **本文说明**：本文汇总了对 Borges（截至 commit `3a44c03`）的三方独立红队评审共识，严格聚焦**核心 S3-first Kafka Broker 的生产就绪度**（暂不包含 Embedded DataFusion Streaming/ETL）。全文采用纯文字分段与列表排版，不含复杂表格与 ASCII 图表，方便在 Kindle 或手机上流畅阅读。

---

## 一、总体判断：当前处于什么阶段？

三方独立评审给出了高度一致的评级：**Beta 早期（可用于开发、联调、Staging 与影子流量验证，尚未达到 Production-Ready）**。

为什么这么评？因为 Borges 目前呈现出一种在早期分布式存储项目里很典型、但非常健康的状态——**“内核很硬，外壳还薄”**：

- **已经很强的部分（分布式正确性内核）**：3 节点 `openraft` + 双 `redb` 控制器、无状态 Data Broker 极速扩缩容、单调 `lease_epoch` 与 `incarnation_id` 隔离防脑裂、100% 确定性的 `MetaStateData`、引用计数两阶段 GC、`S3Singleflight` 取消安全冷读，以及覆盖 Layer 1 有界模型检测、Layer 2 全量矩阵、Layer 3A 跨组件统一时钟同步 DST、140+ `franz-go` 测试和实机 4 节点 Chaos 的完整测试防线。
- **尚未补齐的部分（生产运行外壳）**：线上事故里，90% 的宕机并不是因为 Raft 共识算法写错了，而是因为外围的“无聊工程层”——比如对象存储抖动 5 分钟导致 Broker 集体 OOM、没有数据过期策略导致 S3 账单和控制器内存无限增长、内部控制面 RPC 还是明文无鉴权、以及第一次滚动升级时新旧版本元数据反序列化失败。

三方一致的核心建议只有一句话：**现阶段不要再盲目增加新的 Kafka API 数量了，优先把“抗故障、存有界、控安全、能升级、可观测”这五道生产底线彻底封死。**

---

## 二、六个 P0 级生产阻断项（上真实流量前必须解决）

在生产环境里有一条铁律：**“一个什么都没做却返回成功的假接口（Stub），比直接不支持报错要危险十倍。”** 客户端收到明确报错第一天就能发现；收到假成功，会在第 40 天悄悄破坏数据或让自动化运维死循环。下面 6 项是所有真实流量上线前的硬门槛：

### P0-1：全局按“字节”限流的背压预算，以及 S3 灰故障加固

- **现状隐患**：目前 `StreamsetFlusher` 的入口队列 `mpsc::channel(32_768)` 是按**消息批次数**限流而不是按**字节数**限流。如果每批是 1 MiB，光一个队列就能攒出 32 GiB 内存，再加上无界的 `pending` 缓冲区，只要线上 S3 出现 5 分钟抖动或 `503 SlowDown` 限流，所有 Broker 会在几十秒内集体 OOM 被杀，重启后立刻再次 OOM 陷入死循环。
- **什么是“灰故障（Grey Failure）”**：真实云上的 S3 很少干脆利落地立刻返回连接拒绝，更多时候是 TCP 卡住几十秒不回包，或者持续返回 `503 SlowDown`。如果 S3 客户端没有严格的分段超时，一个卡死的 PUT 就会长期占住并发槽位，拖垮同一批刷盘里的其他健康分区。
- **必须做的改造**：
  - 引入 Broker 级**全局字节信号量预算（Byte-Weighted Admission Budget）**，覆盖 Produce 入口、Flusher 积压缓冲和冷 Fetch 内存；预算耗尽时不再继续吞数据，而是优雅延迟响应（返回 `throttle_time_ms`）或返回可重试错误（`REQUEST_TIMED_OUT`）。
  - 为 S3 客户端补齐独立的连接超时、单次尝试超时、总超时，加入带全抖动（Full Jitter）的指数退避、重试预算以及专门针对 `503 SlowDown` 的退避，并采用高熵哈希前缀避免单前缀触发 S3 每秒 3,500 PUT 限流。
  - 对于 Mode B 本地 WAL，强制加上磁盘容量上限，在真正写满磁盘（`ENOSPC`）前干净拒绝写入。

### P0-2：持久化 Topic 配置、真正的数据过期（Retention）与孤儿 S3 对象清理

- **现状隐患**：目前 Borges 有引用计数 GC（负责在没人引用时删文件），但还没有**数据保留策略（Retention）**（负责决定哪些历史消息按时间或大小已经过期）。如果没有 `retention.ms` 和 `retention.bytes`，以每秒 100 MiB 写入计算，一个月就会攒出近 250 TiB 的无限账单；同时控制器内存里的 `MetaStateData` 段表和 `producer_states` 也会无限膨胀，最终撑爆 Raft 快照。此外，如果 Mode A 把文件传上了 S3、但在提交到 Raft 前 Broker 崩溃了，这个没人知道的“孤儿对象”也会永久留在 S3 里白交钱。
- **必须做的改造**：
  - 将 `TopicConfig` 通过 Raft 真正持久化到 `MetaStateData` 中；`DescribeConfigs` 返回真实生效值，`IncrementalAlterConfigs` 对不支持的配置（如 `cleanup.policy=compact`）明确返回错误，绝不假成功。
  - 在控制器侧增加周期性 Retention 推进逻辑（`AdvanceLogStartOffset`），同时覆盖未压缩的 Streamset 和已压缩的 Parquet 文件，即使关闭 Compactor 也能按 `retention.ms` / `retention.bytes` 正常过期回收；消费低于 `log_start_offset` 的请求必须返回 `OFFSET_OUT_OF_RANGE`（绝不能返回空批次导致消费者静默卡死）。
  - 增加安全的**孤儿 S3 对象清理器**：给刷盘加上硬性提交截止时间（`commit_deadline`），清理器只删除“既未被 Raft 引用、且对象年龄超过 2 倍提交截止时间加时钟偏差”的孤儿文件，彻底杜绝误删在途上传。
  - 为空闲的 `producer_id` 状态增加 TTL 过期清理，防止短期批处理任务不断泄漏控制器内存。

### P0-3：内部控制面安全与凭证卫生

- **现状隐患**：虽然面对客户端的 Kafka 端口已经支持 TLS 和 SASL/PLAIN，但集群内部控制器之间、以及 Data Broker 与控制器之间的 Raft/元数据 RPC 目前仍是**明文、无鉴权的 TCP**。在共享 VPC 或 Kubernetes 集群里，任何一个被攻破的同网段容器都可以伪造 `MetaCommand`，直接接管分区、篡改元数据甚至通过 GC 删光整个桶的数据。同时，通过命令行参数 `--s3-secret-key` 传递密钥会暴露在 `ps`、`/proc/cmdline` 和崩溃日志里。
- **必须做的改造**：
  - 复用已有的 `tokio-rustls` 栈，为所有内部 Raft 和控制器 RPC 加上**双向 TLS（mTLS）**，并校验对端证书身份。
  - S3 接入标准 AWS 凭证链（环境变量、IRSA / EKS Pod Identity、IMDSv2 临时凭证自动轮转），支持 SSE-S3 与 SSE-KMS 服务端加密，去掉生产环境对命令行明文密钥的依赖。
  - `--sasl-users` 支持从受保护的密钥文件读取，并存储加盐哈希而非明文密码。

### P0-4：Kubernetes 优雅停机（`SIGTERM`）、滚动升级兼容与控制器容灾备份

- **现状隐患**：虽然代码里已经实现了 `begin_drain()` 停接排空与 `DrainBroker`，但如果进程入口没有捕获操作系统的 `SIGTERM`/`SIGINT` 信号并走完排空闭环，Kubernetes 滚动发布时就会冷杀正在刷盘的 Broker。更危险的是，如果未来升级新版本时 `MetaCommand` 或 `MetaStateData` 加了新字段或枚举变体，老版本的 Raft 节点反序列化失败直接 Panic，集群第一次线上滚动升级就会直接变砖。最后，不要误以为“数据在 S3 就不用备份”——如果 3 台控制器的本地 `redb` 盘坏了 2 台，S3 里所有对象会因为丢失 offset 映射目录而瞬间变成无法读取的废字节。
- **必须做的改造**：
  - 在 `borges-broker serve` 中接通 `SIGTERM`/`SIGINT` 信号处理：先将 `/readyz` 翻为不就绪等待路由摘流，再执行 `begin_drain() -> flush -> DrainBroker`，并在严格小于 Kubernetes `terminationGracePeriodSeconds` 的硬超时内干净退出。注意：**外部 S3 抖动时不要把 `/readyz` 翻红**，否则 Kubernetes 会把所有 Pod 同时踢出服务，把局部降级放大成全网中断。
  - 为 `MetaCommand` 和 `MetaStateData` 建立 N 与 N-1 滚动升级兼容契约（版本号、全面 `#[serde(default)]`、禁止持久化类型使用 `deny_unknown_fields`），并在 CI 中固化历史版本 Golden 快照与混合版本滚动升级测试。
  - 增加控制器元数据定期加密备份到 S3 的能力与一键恢复工具，并在 Nightly CI 中演练“清空全部控制器磁盘 → 从 S3 恢复 → 校验 `state_digest()` 与消费全部消息”。

### P0-5：诚实的协议语义与真实主流客户端（Java / Python）CI

- **现状隐患**：Go 的 `franz-go` 是生态里最宽容的客户端，但生产环境大量使用的是 **Java `kafka-clients` 3.x/4.x**（3.0 起默认开启幂等写入且 `max.in.flight=5`）和 **C/Python `librdkafka` (`confluent-kafka`)**，它们对 `ApiVersions` 协商、错误码、流水线乱序恢复极为严格。此外，如果 `ListOffsets(timestamp > 0)` 只是占位返回最早或最新位点，运维在故障回溯按时间重置位点时就会发生静默错位；如果 `GroupCoordinator` 在 HRW 切主时未对旧 `generation_id` 做严格隔离，僵尸消费者可能覆写新消费组的提交位点。
- **必须做的改造**：
  - 在段元数据里记录 `max_timestamp`，真正实现 `ListOffsets(timestamp > 0)` 的二分查找与精确扫描定位。
  - 核查并加固 `GroupCoordinator` 的 `generation_id` / `member_id` 隔离校验与 session 超时清理机制。
  - 在 CI 中加入真实 Java `kafka-clients` 3.x/4.x 与 `librdkafka` 的端到端生产、消费、切主和重启回归矩阵。

### P0-6：基础延迟直方图与核心饱和度指标

- **现状隐患**：目前 `/metrics` 主要是计数器和瞬时值，缺少分位数直方图。线上出现生产变慢时，值班工程师无法判断究竟是排队背压、S3 PUT 慢、还是 Raft Commit 慢。
- **必须做的改造**：
  - 为 Produce 端到端、Fetch 端到端（区分热缓存 / 冷 Streamset / 冷 Parquet）、S3 PUT/GET（按状态码标注）、Raft Commit 补齐 Prometheus **P50 / P99 / P999 延迟直方图**；
  - 增加全局内存预算占用字节数、背压拒绝/限流计数、Flusher 积压字节数、Compactor 滞后段数与 `MetaStateData` 体积指标，并补充结构化 JSON 日志与慢请求日志。

---

## 三、明确暂不做 / 主动砍掉的范围（死守 80/20）

为了保持架构简洁和研发聚焦，三方一致建议**在首个生产版本中明确拒绝或延后以下特性**（并在 `ApiVersions` 中不对外宣称，让客户端尽早明确失败而不是半吊子兼容）：

- **不做 Kafka 事务 / EOS**（`AddPartitionsToTxn`、`EndTxn`、`WriteTxnMarkers`、控制批次等）：复杂度极高，首个生产版本明确承诺“幂等生产者 + 至少一次投递 + 消费者幂等”。
- **不做 KIP-848 新消费组协议**（`ConsumerGroupHeartbeat`）：Classic 协议在 Kafka 4.x 中依然是默认选项。
- **不做用户 Topic 的按 Key 日志压缩（`cleanup.policy=compact`）**：注意区分物理层的 Streamset 转 Parquet 压缩与 Kafka 语义层的 Key 压缩，前者是存储优化，后者是独立的存储引擎；默认明确拒绝 `cleanup.policy=compact`。
- **不做完整企业级 RBAC 管理 API、OAUTHBEARER/OIDC、Kerberos/GSSAPI**：先聚焦单租户专用集群的 TLS + SASL + 静态配置文件 ACL。
- **不做旧式副本重分配与磁盘目录 API**（`DescribeLogDirs`、`ElectLeaders`、`AlterPartitionReassignments` 等）：与无状态 S3-first 架构不匹配。
- **暂不认证 Mode B 为首个生产默认模式**：首个生产版本明确以 **Mode A（同步刷 S3，RPO = 0）** 作为唯一推荐的生产契约；Mode B 明确标注其本地 WAL 的 RPO 风险窗口，仅作显式可选模式。

---

## 四、下一步三阶段执行路线图

整体按“**先止血防宕机 → 再封顶防账单爆炸 → 最后打磨 Day-2 运维**”分为三个高 ROI 阶段推进：

### Wave A：抗故障与安全底线（先让系统在恶劣环境下不会 OOM、不会裸奔）

- **核心交付**：
  1. 全局按字节限流的背压预算（覆盖 Produce、Flusher、Fetch）+ S3 分段超时 / 全抖动退避 / `503 SlowDown` 限流 + Mode B 本地 WAL 磁盘上限；
  2. `borges-broker serve` 接入 `SIGTERM`/`SIGINT` 优雅排空闭环（`/readyz` 摘流 → `begin_drain` → 刷盘 → `DrainBroker` → 硬超时退出）；
  3. 内部 Raft/Controller 通信 mTLS 加密与身份校验 + AWS 标准凭证链 / 密钥文件读取改造（消除命令行明文密钥）；
  4. Prometheus 延迟直方图（Produce / Fetch / S3 / Raft）与背压/积压/滞后指标。
- **验收标准**：持续写入下黑洞 S3 15 分钟内存保持平直零 OOM、恢复后零已确认消息丢失；内部未认证 RPC 100% 拒绝；滚动重启期间零丢消息。

### Wave B：存储有界、协议诚实与主流客户端生态

- **核心交付**：
  1. Raft 持久化 `TopicConfig`，`DescribeConfigs` / `IncrementalAlterConfigs` 真实生效并对不支持项明确报错；
  2. 控制器驱动的 `retention.ms` / `retention.bytes` 与 `log_start_offset` 推进（覆盖 Streamset 与 Parquet，过期返回 `OFFSET_OUT_OF_RANGE`）；
  3. 安全孤儿 S3 对象清理器（带 `commit_deadline` 与 fail-closed 保护）+ 空闲 `producer_id` TTL 清理；
  4. `ListOffsets(timestamp > 0)` 精确查找 + `GroupCoordinator` 代际 Fencing 与 session 超时清理；
  5. 真实 Java `kafka-clients` 3.x/4.x 与 `librdkafka` 接入 CI 回归矩阵。
- **验收标准**：开/关 Compactor 两种模式下长期写入存储体积收敛可控；孤儿对象在故障注入后自动归零；Java 与 Python 客户端在切主和重启下全绿。

### Wave C：Day-2 运维、滚动升级与灾难恢复

- **核心交付**：
  1. `MetaCommand` / `MetaStateData` Schema 版本化与 N-1 混合版本滚动升级 Golden 快照 CI 测试；
  2. Controller 元数据定期加密备份到 S3 及 2/3 节点全毁恢复工具（纳入 Nightly 演练）；
  3. Distroless 非 root Dockerfile、生产级 Helm Chart（3 节点控制器 StatefulSet + PDB + 反亲和 + 无状态 Broker Deployment + 独立 Compactor Deployment）、Grafana 仪表盘、Prometheus 告警规则与值班 Runbook；
  4. 多日连续 Soak 压测（验证内存、`redb` 体积与 S3 桶对象数长期稳定无泄漏）。
- **验收标准**：自动通过 N → N+1 混合版本滚动升级测试、2/3 控制器全毁恢复演练与连续多日 Soak 压测，具备上线首个单租户生产业务的完整条件。
