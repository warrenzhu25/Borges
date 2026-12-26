# Borges 架构与工程深度博客合集

本目录收录 **Borges**（基于 Rust、兼容 Kafka 协议、以对象存储为底座的存算分离流存储与湖仓引擎）的全套 8 篇专题工程博客。每篇均经三方跨家族大模型（Gemini Neon Next High、Claude Opus 5.5 High、GPT-6.3 Astra High）逐篇核验技术细节、竞品对比公平性与故障边界。

全套文档采用 **Kindle 友好纯散文 + 精炼列表排版**（无 ASCII 架构图、无宽表格、无 LaTeX），可以直接在网页、终端或 Kindle 上流畅阅读。

---

## 单页完整合集（Kindle 一键阅读版）

- **[Borges 架构、实现与验证体系完整工程手册（Kindle 单页合集版）](borges_complete_engineering_book.md)**：汇编下方全部 8 篇精修定稿长文，直接一页发送到 Kindle 即可从头到尾系统 Review 整个项目的架构权衡、实现细节与验证体系。

---

## 分主题深度博客目录

1. **[第一篇：为什么再造一个 Kafka？Borges 如何用对象存储换掉副本复制](01_why_borges_stateless_s3_architecture.md)**
   - 拆解 Kafka KRaft、Redpanda、WarpStream、AutoMQ 四大路线，坦诚对比 Mode A 与 Mode B 的故障模型，通过“Broker #2 确认 offset 10086 后永久损毁”的推演与单 Raft 组反例分析，讲清存算分离的核心权衡。
2. **[第二篇：写入路径深度解剖：一条消息何时获得顺序、持久性与可见性？](02_produce_and_wal_group_commit.md)**
   - 围绕顺序、持久性与可见性主线，复盘单连接全串行吞吐腰斩与两阶段 Pipelined Produce FIFO 破局、RecordBatch v2 CRC32C 字节边界、31 位序列号回绕、环形池新旧世代恢复，以及链式提交屏障前驱失败边界。
3. **[第三篇：消费路径与三层读加速：当冷回溯撞上实时热写入，如何互不拖累？](03_fetch_consumer_and_three_tier_read.md)**
   - 拆解热尾缓存、256 MiB 温段缓存、S3 字节范围拉取与 Parquet 逻辑语义等价兜底，讲解计划与执行分离、带取消守卫的请求合并器、公有云 50ms RTT 利特尔法则算术、无竞态长轮询，以及 Rendezvous 协调器切主时“路由 vs 一致性”的边界。
4. **[第四篇：极速扩缩容的秘密：3 节点 OpenRaft 控制面、单调租约与无状态秒级接管](04_raft_control_plane_and_elastic_autoscaling.md)**
   - 解析 OpenRaft + 单事务 `redb` 快照、3 节点换盘“先加 Learner 再联合共识且严禁复用旧编号”的铁律、`t_send` 单调租约与时钟漂移/VM 暂停边界，以及 Mode A 与 Mode B 在 3->4->3 扩容瞬间的热尾交接协议。
5. **[第五篇：一份消息的两种生命——后台 Parquet 压缩、两阶段 GC 与防误删设计](05_lakehouse_parquet_and_two_phase_gc.md)**
   - 围绕“跨系统无原子事务时凭什么安全删除对象”这一核心问题，剖开多分区共享 `.bst` 对象的逻辑摘除与物理归零、时间戳保真 vs 保留策略可信边界，以及“先列 S3 再读 Raft + 安全年龄大于租约超时上限”的深层 Fail-Closed 证明。
6. **[第六篇：兼容真实 Kafka 生态的暗坑与安全防线：当协议栈直面 `franz-go` 和恶意报文](06_kafka_protocol_compatibility_and_security.md)**
   - 深挖 `acks=0` 早退帧错位、KIP-511 排空未知字节退回 v0 与删主题同名重建 ABA 并发三个真实协议故事，沿单条请求生命周期串联五道安全防线，并诚实标出 ACL 子集范围与 64 MiB 单批解压预算的聚合风险。
7. **[第七篇：如何确保测试不是“假绿”？Borges 的七层验证体系与元测试实战](07_testing_and_meta_testing_framework.md)**
   - 呈现从 CI 静态确定性护栏、BMC、共享 Sans-I/O 同步 DST、四读两写自差分、3 节点 154 项 `franz-go` 一致性、Kafka 4.0.0 语义差分到 Jepsen 风格 `SIGKILL` 浸泡的七层纵深，以及 16 个手工缺陷注入点、620+ 变异体特写与 `A ⊆ R ⊆ A ∪ U` 不确定写入校验语义。
8. **[第八篇：性能的代价——Borges 的优化历程与诚实基准报告](08_performance_journey_and_honest_benchmarks.md)**
   - 复盘四条红队压测铁律与五个架构改造，完整披露 4 核 `ext4` 实测数据、开环 P99 高于闭环 P99 的协调遗漏印证，以及“为何第二遍重复扫描反而略慢于第一遍”的 LRU 扫描抖动诚实剖析。

---

*注：仓库 `docs/` 根目录下的全部历史设计文档、专题文档与运维手册均原样保留。*
