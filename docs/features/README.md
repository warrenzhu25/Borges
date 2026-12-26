# Borges 核心特性源码级深度剖析系列（Feature Deep-Dives）

本系列是对 `docs/blog/` 架构博客系列的源码级姊妹篇。博客系列侧重从原理与架构权衡出发讲解 Borges 的整体设计；本系列则聚焦 6 个最关键、最容易藏匿边界 Bug 的核心子系统，直接对照当前主线源码拆解实现细节、设计取舍、踩坑记录、回归测试与仍保留的架构边界。

每一篇在定稿前均单独执行了一轮**三方前沿模型 High 深度代码与文章交叉审计**（`Gemini Neon Next High` + `Claude Opus 5.5 High` + `GPT-6.3 Astra High`），在写作过程中顺手核验并修复了 **30 个真实源码边界 Bug**（全部拆分为独立原子 commit 落地并通过全量测试与静态门禁）。

- **单页合订本（Kindle 友好，无宽表、无 ASCII/Mermaid 图）**：[`borges_feature_deep_dives_book.md`](./borges_feature_deep_dives_book.md)

## 分篇目录

1. [Feature 01：单连接两阶段 Pipelined Produce FIFO 与幂等去重](./01_pipelined_produce_and_idempotence.md)
2. [Feature 02：分片 DirectSync 预分配环形池 WAL 与撕裂写恢复](./02_sharded_ring_pool_directsync_wal.md)
3. [Feature 03：并发上传与有序提交——Borges 的 Streamset 设计](./03_s3_streamset_chained_barrier_and_sweeper.md)
4. [Feature 04：三层冷热读取——Actor 内规划、Singleflight 去重与 Parquet 回放](./04_cold_fetch_singleflight_and_parquet_fallback.md)
5. [Feature 05：谁来协调消费组？从 Rendezvous 哈希到世代围栏](./05_rendezvous_cg_coordinator_and_fencing.md)
6. [Feature 06：3 节点持久化 OpenRaft 与单调租约围栏](./06_persistent_openraft_redb_and_monotonic_leases.md)
