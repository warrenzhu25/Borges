# Borges V4 极简架构设计文档（S3-Native 核心 + 可插拔低延迟写层）

> 本文档综合了四轮分模块第一性原理评审（写路径、读路径、共识与元数据、Lakehouse 与 GC）以及低延迟 WAL 专题的三方交叉评审（Gemini Neon Next High / Claude Opus 5.5 High / GPT-6.3 Astra High）3-0 共识，给出 Borges 从当前 27.6k LOC 演进到 V4 极简架构的完整蓝图与分阶段落地计划。
> 为方便在 Kindle 等移动设备阅读，全文采用纯文字、列表与紧凑表格，不包含易折行的 ASCII 框图或 Mermaid 渲染图。

---

## 1. 背景与核心诊断：为什么需要 V4 极简架构

经过多轮生产特性补齐与基准红队验证，Borges 当前工作区总计约 27,670 行 Rust 代码，已经通过了 3 节点 Chaos 容错、自动扩缩容、以及 `franz-go` 154 项协议一致性测试。但在架构复杂度上，系统出现了明显的“叠加式膨胀”：

* 存储与读路径交织：`crates/borges-storage/src/lib.rs`（2,278 行）同时背负了分区 Actor、WAL 恢复、两套缓存（`TailCache` + `WarmSegmentCache`）、Singleflight、以及 Kafka Fetch 遇到冷数据时的 Parquet 回退读取。
* 元数据抽象过多：`meta.rs`、`raft_meta.rs`、`raft_persistent.rs`、`stateless_meta.rs` 四套存储与转发层并存，Stateless Broker 依赖每 500ms 全量拉取 JSON 状态。
* 协调面与数据面耦合：Consumer Group 状态通过 HRW 哈希绑定在 Broker 本地，导致 Broker 扩缩容必然触发 CG Rebalance；Compaction 与 GC 运行在 Raft Leader 上，挤占关键控制面资源。

### 剥洋葱结论：30% 物理本质 vs 70% 历史包袱

针对“加一块本地缓冲盘是否必然把整个系统搞复杂”的核心追问，三方评审得出了清晰的边界划分：

1. **30% 不可避免的物理本质复杂度**：只要在数据落入 S3 之前就凭本地盘给 Producer 返回 `ACK`，这台 Broker 就成为已提交数据的唯一持有者（Sole Copy Holder）。物理规律必然引入 4 个问题：单机磁盘故障丢热尾、缩容/切换必须 Drain、必须绑定 Partition Leader + Lease/Epoch Fencing 以在进 S3 前分配单调 Offset、崩溃重启后必须回放并与 S3 对齐去重。
2. **70% 可以直接砍掉的偶然复杂度**：旧设计里手写的 4-shard `O_DIRECT` 环形池、每分区独立 Tokio `PartitionActor`、全局 `Chained Commit Barrier`、Kafka Fetch 里的 Parquet 读回退、双层缓存分裂、HRW 本地 CG、4 套 `MetaStore`、Raft Leader 亲自跑 Compaction——这些绝大部分与“要不要本地盘”毫无关系，却占据了系统绝大部分的心智负担与潜在 Bug 温床。

**V4 的核心策略**：不赌单一延迟路线，先**无条件砍掉这 70% 与 WAL 无关的架构复杂度（Phase A）**；再把写路径持久层关进一个极薄的 `CommitBackend` 接口笼子里（Phase B），让核心保持纯 S3-Native 极简，同时保留按需接入低延迟后端的扩展能力。

---

## 2. V4 五条第一性原理

1. **单一数据格式原则（Kafka 只读 `.bst`）**：Kafka 协议的 Fetch / ListOffsets 路径永远只面对一种对象格式（原生 `.bst` StreamSet）。Parquet / Iceberg 只是面向数仓与分析引擎的**单向只读导出物**，绝不允许反向耦合进 Kafka 热/温/冷读路径。
2. **单一缓存原则（Chunk Cache 统一）**：取消“内存热尾缓存 + 温段文件缓存”两套割裂机制，全系统只保留一个按 `(object_key, range)` 索引的防扫描污染块缓存（Scan-Resistant Chunk Cache），内建 Write-Through 热尾写入与 Detached Singleflight 回源去重。
3. **控制面权威集中原则（CG 与元数据进 3 节点 Raft）**：保留自包含的 3 节点 OpenRaft 作为唯一权威元数据集群（零外部 etcd/ZooKeeper 依赖）。Consumer Group 状态与 Offset 权威状态统一落入 Raft，使无状态 Broker 扩缩容对消费组实现 **0 Rebalance**。
4. **角色单一职责原则（Controller / Broker / Worker 解耦）**：
   * `controller`：只跑 3 节点 Raft 元数据与轻量协调，绝不扛 S3 大文件 IO 或 Compaction。
   * `broker`：只处理 Kafka 协议、热尾缓存与对象读写，尽量无状态化。
   * `worker`：独立无状态后台进程，负责 L0→L1 `.bst` Compaction、单向 Iceberg 导出与统一 Epoch GC，可随时启停扩缩容。
   * `dev`：单机开发测试模式，单进程内嵌上述组件，零配置启动。
5. **写层隔离原则（`CommitBackend` 笼子）**：写路径的持久性实现（标准 S3、S3 Express One Zone、共享云盘 WAL 或极简本地 WAL）全部收口在单一窄接口之后，只暴露 `visible_offset` 与 `uploaded_offset` 语义。读路径、CG、Lakehouse、GC 与元数据层**完全不知道磁盘或 WAL 的存在**。

---

## 3. 四大模块重构蓝图（3-0 共识汇总）

### 3.1 模块一：写路径与低延迟路线（Phase B 目标）

#### 先澄清延迟构成
* **热尾 Consume 延迟（`< 1~2 ms`，0 次 S3 GET）**：写入完成时顺手 Write-Through 进 Broker Chunk Cache，配合 Soft-Affinity 路由与 `watch` 长轮询唤醒，热尾消费本身不走 S3。
* **Produce 与 Produce→Consume 端到端延迟（E2E）**：受限于“提交持久化”耗时。标准 S3 模式下 `E2E ≈ 攒批等待 + S3 PUT + Raft 提交 ≈ 40~80 ms`（激进调优到 `5ms` 攒批 + Hedged PUT 可压至 `25~35 ms`）。

#### 业界 `< 20 ms` / `< 5 ms` 四条路线对比

| 路线 | E2E 延迟 (P50) | 持久性 (RPO) | 架构复杂度 | 极速扩缩容 | 定位与三方结论 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **路线 1：纯 S3 + S3 Express One Zone / GCS Rapid**（可选 2/3 多 AZ Quorum） | 10~20 ms | RPO = 0 | 极低（几乎 0 额外代码） | 满分（100% 无状态、0 Drain） | **V4 默认低延迟推荐**：绕开全部 4 个 WAL 物理难题，覆盖 ~95% 流式场景。 |
| **路线 2：共享云盘 WAL（EBS Multi-Attach / Regional PD）** | 2~5 ms | 单机故障 RPO = 0 | 中（挂载/Fencing/重放，绑定云厂商） | 好（秒级切换云盘归属） | 真正需要 `<5ms` 且不丢数据时的业界最优解，未来可作为 `CommitBackend` 插件接入。 |
| **路线 3：双机热尾复制（Kafka-lite）** | 2~5 ms | 跨 AZ RPO = 0 | 极高（重造 ISR + 跨 AZ 流量费） | 差 | **3-0 明确否决**：丧失云原生 S3 架构的全部成本与运维优势。 |
| **路线 4：极简本地 Append-Only WAL**（去掉 O_DIRECT 环形池） | 1~5 ms | RPO > 0（盘坏丢热尾） | 低~中（需 Leader/Lease/Drain） | 一般（缩容需 Drain） | 仅可显式标注为 `durability=local`（类比 `acks=1`），绝不可伪装成 `acks=all`。 |

#### V4 写路径定案
* 定义极薄的 `CommitBackend` trait：默认实现为纯 S3-Native（支持标准 S3 与 S3 Express / GCS Rapid，Commit-Time Offset 分配，无 Partition Leader 与 Drain）。
* Phase A 期间**保持现有 WAL 路径完整可用、零回归**；待 Phase A 瘦身完成并验证稳定后，再在 Phase B 决定是保留精简版 Append-Only WAL 作为可选 `CommitBackend`，还是全面切换至纯 S3 / S3 Express。

---

### 3.2 模块二：读路径与缓存统一（Phase A 优先落地）

1. **彻底移除 Kafka Fetch 的 Parquet 回退路径**：
   * 现状问题：`borges-storage` 强依赖 `borges-lakehouse` 读取 Parquet 文件并反向重建 Kafka RecordBatch，不仅拉重编译与依赖树，还在 `ListOffsets`、事务/幂等元信息、时间戳保真上引入大量边缘 Bug。
   * V4 改造：Kafka 读路径（Fetch、ListOffsets）只认 `.bst` StreamSet 对象。L0 `.bst` 对象会由 Worker 合并为 L1 大 `.bst` 对象，只要在数据保留期（Retention）内，`.bst` 永远可读，绝不因导出 Parquet 而删除尚在 Kafka 保留期内的 `.bst`。
   * 收益：解除 `borges-storage -> borges-lakehouse` 的反向强耦合，砍掉整套 Parquet-to-RecordBatch 逆向解码代码。
2. **合并 `TailCache` 与 `WarmSegmentCache` 为单一 `ChunkCache`**：
   * 现状问题：热尾放 `TailCache`（按 partition+offset 索引，无大小上限精细协同），温/冷段放 `WarmSegmentCache`（按对象路径索引），加上外挂 `cold_fetch_inflight` 映射，三套数据结构各自维护淘汰与并发。
   * V4 改造：统一为单一 `ChunkCache`，按 `(object_key, chunk_index)`（如固定 1~4 MiB 块或逻辑段范围）缓存只读不可变字节块，采用防扫描污染策略（如 S3-FIFO 或分段 LRU，防止大历史回溯冲刷热尾），并在内部集成 **Detached Singleflight**（调用方取消不拖垮共享回源任务）。热尾数据直接 Write-Through 写入缓存。
   * 收益：消除双份内存拷贝与双套淘汰逻辑，历史回溯与实时追尾互不干扰，满载 Fetch 吞吐与命中率更可预测。

---

### 3.3 模块三：共识、元数据与 Consumer Group（Phase A 优先落地）

1. **Consumer Group 权威状态迁入 3 节点 Raft**：
   * 现状问题：当前 `GroupCoordinator` 在 Broker 内存中维护成员表与 Rebalance 状态，靠 HRW 哈希路由。Broker 扩缩容或宕机时，CG 归属漂移，必然触发全组 Stop-the-World Rebalance。
   * V4 改造：Consumer Group 元数据（成员列表、Generation、Protocol、Assignment、静态成员 `group.instance.id`）与 Offset 提交统一作为轻量状态机条目落入 3 节点 Raft。Broker 仅作为无状态协议网关转发给 Controller 或通过订阅缓存响应。
   * 收益：Broker 扩缩容、滚动升级、单机故障对消费组实现 **0 Rebalance**；天然满足高可用，删掉 Broker 间 CG 迁移与 HRW 漂移修复逻辑。
2. **4 套 `MetaStore` 统一为单一 `async MetaClient`**：
   * 现状问题：同时存在 `InMemoryMetaStore`、`LocalMetaStore`、`RaftMetaStore`、`StatelessClusterMetaStore` 四套实现及大量同步/异步胶水代码。
   * V4 改造：对外只暴露一个 `async MetaClient` 抽象（本地嵌入式模式直连进程内 Raft 状态机，分布式模式走 RPC 连接 Controller），统一错误码与 Leader 重定向重试。
3. **增量同步替换 500ms 全量 JSON 拉取**：
   * 现状问题：`StatelessClusterMetaStore` 每 500ms 调用 `GetState` 拉取整棵元数据树的 JSON 快照，随 Topic/Partition/Segment 数量线性膨胀。
   * V4 改造：改为基于单调 `meta_revision` 的增量 `WatchDelta` 长轮询（仅在 revision 落后超过阈值时回退一次快照同步），低频查询（如冷段列表）按需分页请求。
4. **清晰的角色拆分（`controller` / `broker` / `dev`）**：
   * 消除“节点既是 Raft Leader 又扛数据面又跑 Compaction”的混合部署陷阱；单机测试统一用 `dev` 模式，生产环境显式区分 `controller`、`broker`、`worker`。

---

### 3.4 模块四：Lakehouse、Compaction 与统一 GC（Phase A 优先落地）

1. **独立无状态 `worker` 进程**：
   * 彻底把 Compaction、Iceberg 导出、对象 GC 从 Raft Leader 进程中移出。`worker` 通过轻量租约/任务认领从 Controller 获取待合并窗口，挂了随时重启，不影响任何读写与共识延迟。
2. **L0 → L1 原生 `.bst` Compaction**：
   * 高频小批次写入产生大量 L0 小 `.bst` 对象；`worker` 按分区与时间/大小窗口异步合并为 64~256 MiB 的 L1 `.bst` 对象，在 Raft 中原子替换索引区间（保留原有 Offset 连续性）。历史消费直接读大对象，S3 GET 次数下降 1~2 个数量级。
3. **单向标准 Apache Iceberg v2 输出**：
   * 废弃自研 `TableSnapshot` JSON 格式，改为单向写入标准 Apache Iceberg v2 Metadata（Manifest List / Manifest / Parquet Data Files），让 Spark、Trino、DuckDB、DataFusion 直接零适配查询。
4. **单一逻辑 `upload_epoch` GC 闭环**：
   * 现状存在多处分散的孤儿清理与两阶段保留逻辑。V4 统一采用单调递增的逻辑 `upload_epoch`：每个 S3 对象在命名或注册时携带 `upload_epoch`，凡未被 Raft 权威元数据引用、且 `upload_epoch < safe_gc_epoch`（扣除活跃写入租约窗口）的对象，由 `worker` 统一定期安全删除。一套机制同时覆盖 Compaction 替换旧对象、Retention 过期对象与崩溃遗留的未提交孤儿对象。

---

## 4. 保留与裁剪清单及收益预估

### 明确裁剪的组件与机制
* **Kafka Fetch 路径的 Parquet 回退与解码**：不再从 `borges-storage` 反向依赖 `borges-lakehouse`，消除冷读数据转换 Bug 与冗余依赖。
* **分离的 `TailCache` + `WarmSegmentCache` + 外挂 `cold_fetch_inflight`**：合并为单一 `ChunkCache`。
* **Broker 本地 HRW Consumer Group 状态管理**：迁入 3 节点 Raft，消除扩缩容 Rebalance。
* **多套冗余 `MetaStore` 胶水与 500ms 全量 JSON `GetState`**：收口为单一 `async MetaClient` + `WatchDelta`。
* **Raft Leader 内联 Compaction 与自研 `TableSnapshot` JSON**：迁出至独立 `worker` + 标准 Iceberg v2。
* **多套分散 GC 逻辑**：收口为单一 `upload_epoch` GC 闭环。
* **（Phase B 可选）手写 `O_DIRECT` 4-shard 环形池与全局 `Chained Commit Barrier`**：若最终选型纯 S3 / S3 Express 或极简 Append-Only WAL，可整体移除。

### 明确保留的核心资产
* **自包含 3 节点 OpenRaft + Snapshot-Only Redb 状态机**：零外部依赖，极简运维。
* **原生 `.bst` StreamSet 紧凑二进制格式与 Zero-Copy / 批量编码**：保留高吞吐与低内存开销优势。
* **完整 Kafka 协议兼容层（`borges-proto`）**：幂等 Producer（KIP-730 Raft PID 分配）、压缩编解码、静态成员（KIP-345）、SASL/ACL 安全校验。
* **确定性仿真测试（DST / BMC）、红队 Benchmark 与 `franz-go` 154 项一致性门禁**：所有重构必须全程由测试护航。

### 预期架构收益
* **代码与状态机复杂度**：仅 Phase A 即可削减核心存储与元数据路径约 40%~55% 的维护面，配合 Phase B 写层收口总计削减 ~70% 非必要复杂度。
* **弹性扩缩容能力**：Broker 扩容/缩容期间 Consumer Group 0 Rebalance，冷读与后台 Compaction 不再挤占 Raft Leader CPU/IO。
* **生产可运维性**：角色职责清晰（Controller / Broker / Worker），无“一挂全抖”的混合进程瓶颈。

---

## 5. 分阶段原子实施路线图

所有改动遵循**小粒度原子 Commit**原则，每个 Commit 只完成一件独立且可验证的事情，且全程保证 `cargo test --workspace`、`cargo clippy --all-targets -- -D warnings` 与关键 E2E 全绿。

### Phase A：不影响现有 WAL 功能的无条件瘦身（当前立即启动）
1. **A1（读路径解耦）**：移除 Kafka Fetch / ListOffsets 中的 Parquet 读回退路径，解除 `borges-storage` 对 Parquet 逆向读取的耦合，确保保留期内始终通过 `.bst` 服务读取。
2. **A2（缓存统一）**：用单一防扫描污染 `ChunkCache`（内建 Write-Through 热尾与 Detached Singleflight）替换分散的 `TailCache` + `WarmSegmentCache` + 外挂 Singleflight 映射。
3. **A3（Consumer Group 权威化）**：将 Consumer Group 成员、Generation、Assignment 与静态成员状态逐步迁入 3 节点 Raft 状态机，Broker 转为无状态协调转发层。
4. **A4（元数据客户端收口与增量同步）**：统一 `async MetaClient`，引入基于 `meta_revision` 的 `WatchDelta` 替代 500ms 全量 JSON 拉取，清理多余角色混杂路径。
5. **A5（独立 Worker 与统一 Epoch GC）**：将 Compaction、单向 Iceberg v2 导出、以及统一 `upload_epoch` GC 抽离到独立无状态 `worker` 角色，彻底解放 Raft Leader。

### Phase B：写路径 `CommitBackend` 隔离与延迟路线定案（Phase A 完成后评审拍板）
1. **B1**：抽出极薄 `CommitBackend` trait，将写路径与其余模块彻底解耦。
2. **B2**：完善纯 S3-Native 路径（Commit-Time Offset 分配 + 5~10ms 自适应攒批 + Hedged PUT + S3 Express One Zone / GCS Rapid 适配）。
3. **B3**：基于实测端到端延迟数据，决定保留精简 Append-Only WAL（显式 `acks=1`）、接入共享云盘 WAL（路线 2），或彻底收敛至纯 S3 / S3 Express（路线 1）。

---

## 6. 验证与回归门禁

每个 Phase / 子步骤合入 `main` 前必须满足：
1. 单元测试与确定性测试：`cargo test --workspace` 全绿（含 `bmc`、`dst`、`sync_dst`）。
2. 代码规范：`rustfmt --edition 2024 --check`、`cargo clippy --all-targets -- -D warnings` 与 `./scripts/lint_invariants.sh` 全绿。
3. 阶段性实网验证：在完成 A1~A2、A3~A4、A5 三个里程碑后，分别复跑 3 节点 Chaos E2E、Autoscale E2E 与 `franz-go` 154 项一致性套件，确认无任何功能或容错回归。
