# Borges 架构与工程深度博客合集

本目录收录 **Borges**（基于 Rust、兼容 Kafka 协议、以 S3 为单一事实源的存算分离流存储与湖仓引擎）的全套专题技术博客。每一篇都围绕真实代码库展开，重点讲清楚**“为什么这么设计、和 Apache Kafka / Redpanda / WarpStream / AutoMQ 的核心权衡是什么、具体怎么实现、代价与边界在哪里”**。

所有文档均采用 **Kindle 友好纯文本散文 + 列表排版**（无 ASCII 图、无宽表格、无 LaTeX），可以直接在终端、网页或 Kindle 上流畅阅读。

---

## 单页完整合集（Kindle 一键阅读版）

- **[Borges 架构、实现与验证体系完整工程手册（单页合集）](borges_complete_engineering_book.md)**：包含下方全部 8 篇专题博客的完整正文，一次导出或发送到 Kindle 即可从头到尾系统 Review 整个项目。

---

## 分主题深度博客目录

1. **[第一篇：为什么再造一个 Kafka？Borges 的存算分离架构与竞品全景权衡](01_why_borges_stateless_s3_architecture.md)**
   - 对比 Apache Kafka KRaft、Redpanda、WarpStream、AutoMQ 四大路线，解释为什么选择“3 节点轻量 Raft 控制面 + 无状态数据 Broker + Mode A/B 双模式”，以及我们主动放弃的边界与 5 大 Crate 模块划分。
2. **[第二篇：写入路径深度解剖：从 TCP 帧到 DirectSync WAL、Pipelined FIFO 与 Mode A/B 权衡](02_produce_and_wal_group_commit.md)**
   - 拆解单连接并发的顺序陷阱与两阶段 Pipelined Produce FIFO（实测带来 2.68x–4.32x 吞吐提升）、Per-Partition Actor 与幂等去重、分片 DirectSync 预分配环形池 WAL，以及 S3 Streamset 的链式顺序提交屏障与零拷贝上传。
3. **[第三篇：消费路径与三层读加速：长轮询、冷热无缝切换、Singleflight 与 Rendezvous 协调器](03_fetch_consumer_and_three_tier_read.md)**
   - 解析热 TailCache / 温 256 MiB WarmSegmentCache / 冷 S3 Streamset / 冷 Parquet 四级无缝读穿、Plan-and-Execute 冷读解耦、Singleflight 防雷鸣羊群、无竞态 `watch` 长轮询，以及基于 Rendezvous 哈希的无状态 Consumer Group 协调器。
4. **[第四篇：极速扩缩容的秘密：3 节点持久化 OpenRaft 元数据集群与无状态秒级接管](04_raft_control_plane_and_elastic_autoscaling.md)**
   - 解释为何采用 OpenRaft + 单事务原子 `redb` 而非手写 Raft、3 节点控制面为何不成为瓶颈、三道 Lease + Epoch Fencing 如何彻底封死僵尸 Broker 脏写，以及 3->4->3 零数据迁移极速扩缩容实测。
5. **[第五篇：流批一体底座：后台 Parquet 压缩、两阶段 GC 与 Fail-Closed 防丢设计](05_lakehouse_parquet_and_two_phase_gc.md)**
   - 说明为何先聚合 Streamset 再异步转 Parquet、两阶段 GC 如何保护在飞冷读消费者、真实 `max_timestamp_ms` 驱动的 `retention.ms` 淘汰与时间戳保真，以及 Fail-Closed 孤儿对象清扫器防误删铁律。
6. **[第六篇：兼容真实 Kafka 生态的坑与防线：协议边界、SASL/TLS、Topic 级 ACL 与解压炸弹防护](06_kafka_protocol_compatibility_and_security.md)**
   - 复盘 `acks=0` 静默帧、KIP-511 协商、`OffsetFetch(topics=null)`、不可重试错误码映射等 7 大真实生态坑，以及 TLS 10s 超时、认证前 512 KiB 帧限、Topic 级 `--sasl-acls`、64 MiB 解压炸弹上限与 5,000 次畸形帧 Fuzz。
7. **[第七篇：如何确保测试不是“假绿”？Borges 的七层验证体系与元测试实战](07_testing_and_meta_testing_framework.md)**
   - 详解从编译期 AST 确定性护栏、BMC、真确定性同步 DST、四读两写自差分、3 节点 154 项 `franz-go` 一致性、真实 Apache Kafka 4.0.0 KRaft 差分 Fuzzer，到 Jepsen 风格 `SIGKILL` 浸泡与 16 类内置“毒药”+ `cargo-mutants` 元测试。
8. **[第八篇：从踩坑到实测：Borges 性能优化历程、红队自查与真实压测数据](08_performance_journey_and_honest_benchmarks.md)**
   - 总结红队压测四条铁律、五大核心性能优化因果对比、最新硬化版在 4 核真实磁盘上的全景压测数据（44,989 batches/s 写入、4,356 MiB/s 热读、954.8 MiB/s 冷 S3 读、17.3 MiB 空载内存）以及当前能力边界。

---

*注：仓库 `docs/` 根目录下的全部历史架构文档、专题设计文档与运维手册均原样保留，便于按时间线回溯细节。*
