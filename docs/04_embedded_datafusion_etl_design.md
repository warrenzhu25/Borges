# 04. Borges 内嵌 DataFusion Zero-ETL 架构设计（v3 — 80/20 极简版）

> **版本演进说明**：v3 基于三方高思考深度模型（`Gemini Neon Next XHigh`、`Claude Opus 5.5 High`、`GPT-6.3 Astra High`）的 **80/20 极简审计共识**重构而成。相比 v2 砍掉了约 50% 的过度工程化复杂度（Kafka 事务输出、1 小时大窗口与双写 `state_uri` 外部状态快照、Spill-to-disk、递归二分坏行、3 层 Runtime、动态 SSRF 密钥管理等），并修复了 v2 中的 Iceberg 409/超时恢复与 `earliest` 回填协议漏洞，聚焦于真正能打穿 80% 生产入湖场景的极简闭环。

---

## 1. 产品定位与竞争护城河（为什么这样裁剪）

### 1.1 我们要解决什么问题？
现代数据栈里，超过 75% 的 Kafka 入湖链路长这样：
`业务写入 Kafka → Kafka Connect / Flink 集群做简单清洗（JSON 展开、过滤、类型转换、脱敏）→ 写入 Iceberg/Parquet → 下游 Trino/DuckDB/Spark 查询`。

为了这点简单清洗，团队要额外运维 Connect/Flink 集群、为同一份数据多付 2 遍跨 AZ 网络流量费、并忍受重型 JVM 内存开销。

### 1.2 竞品对标与 Borges 的差异化竞争力

| 维度 | Kafka Connect + Flink | Confluent / WarpStream / Redpanda Iceberg | **Borges 80/20 内嵌 ETL（v3）** |
| :--- | :--- | :--- | :--- |
| **复杂流计算（1h 窗口 / 双流 Join / CEP）** | 强（全功能） | **不支持** | **不支持**（明确非目标，交给 Flink / Arroyo / RisingWave） |
| **入湖路上直接 SQL 清洗（过滤 / JSON 展开 / `TRY_CAST` / 脱敏 / DLQ）** | 支持，但需维护独立 Flink 作业 | **极弱或不支持**（多为 1:1 原样 Schema 映射） | **原生支持（核心差异化）** |
| **运维复杂度** | 高（Kafka + Connect/Flink + Compaction 三套系统） | 低（托管闭源 / 商业版） | **极低（全开源 Rust 单二进制闭环）** |
| **成本与性能** | 数据跨网多拷 2 遍 + JVM 吃内存 + 跨 AZ 流量费翻倍 | 商业许可费高 | **零额外跨网拷贝 + Rust 低内存（单管道几十 MB）+ S3 原生秒级扩缩容** |

### 1.3 明确的边界与 80/20 取舍（为什么砍掉这些功能）

| 决策 | 功能项 | 决策理由（Why / Trade-offs） |
| :--- | :--- | :--- |
| **KEEP（P0 核心）** | 无状态 SQL 清洗（`SELECT` / `WHERE` / JSON 展开 / `TRY_CAST` / 字符串与时间函数 / 计算列 / 脱敏）→ **Iceberg REST Catalog** | 覆盖 75–80% 真实入湖场景；清洗后的数据落进 Iceberg，下游可随时按任意时间窗口（1h/7d/30d）批查与重算。 |
| **KEEP（P0 核心）** | 坏行拦截入 **DLQ**（At-Least-Once、防循环、`include_raw_payload=false`）+ 50% 坏行熔断 | 95% 毒丸数据发生在 JSON/UTF-8 解码期；逐行拦截既不阻塞整批，也不泄露敏感 PII。 |
| **KEEP（P0 核心）** | 唯一状态仅存 **Iceberg Table Properties**（`source_topic_id` + `offsets`） | **零外部状态库**，Data Broker 保持 100% 无状态、秒级扩缩容无负担。 |
| **DEFER（P1 可选）** | **短滚动窗口（`≤ 5~15 分钟`）**，仅限可合并聚合（`COUNT/SUM/MIN/MAX/AVG`），重启直接重放 Kafka | Borges S3 冷读已达 **813 MiB/s**，重放 5 分钟数据仅需数秒，无需引入外部状态快照。 |
| **CUT（永久不做）** | **1 小时+ 长窗口、双写 NVMe/S3 `state_uri` 快照、滑窗/会话窗、双流 Join、CEP、精确 `COUNT(DISTINCT)`** | 外部 `state_uri` 每天产生 2,880 个孤儿文件、与 Iceberg `remove_orphan_files` 冲突、且 DataFusion `Partial` 态跨版本不兼容。长窗口与重状态计算交给 Flink/Arroyo。 |
| **CUT** | **Kafka 事务输出（Kafka→Kafka EOS）/ 自研 `LSO` 引擎** | 嵌入式 ETL 终点是 Iceberg，不是写回 Kafka；省掉整套事务协调器。 |
| **CUT** | **Spill-to-disk / 递归二分坏行 / 3 层 Runtime / 5 桶手工内存记账** | 无状态有界 Micro-batch（固定 `4 MiB`）天然不会 OOM；砍掉这些防呆壳子直接删掉 ~50% 代码量与 Bug 面。 |
| **CUT** | **动态多租户 URL / SSRF / 自研密钥库 / 多 Catalog / 独立裸 Parquet Sink** | Catalog 地址与凭证由管理员静态配置在 Broker 配置文件中，用户 SQL 只引用 `catalog_name + table`；Iceberg 底层即 Parquet。 |

---

## 2. 端到端极简架构

```text
+-----------------------------------------------------------------------------+
|                        Borges Broker (Single Binary)                        |
|                    (Optional: --features embedded-etl)                      |
|                                                                             |
|  [broker-io-rt]  Kafka TCP / WAL / Raft Heartbeat / S3 Streamset Flusher    |
|        │                                                                    |
|        │ Pull Fetch (bypass_warm_cache_insert = true, Fail-Closed OOR)      |
|        ▼                                                                    |
|  [pipeline-rt]   Dedicated Bounded Runtime (max(1, cpus/4) threads, no nice)|
|        │                                                                    |
|        ├─ 1. Bounded Micro-batch (max 4 MiB / batch)                        |
|        │     └─ Decode / JSON errors ──► Optional DLQ (At-Least-Once)       |
|        │                                                                    |
|        ├─ 2. DataFusion Stateless Batch SQL                                 |
|        │     (SELECT / WHERE / JSON / TRY_CAST; default-deny plan validator)|
|        │                                                                    |
|        ├─ 3. iceberg-rust DataFileWriter (spawn_blocking for Parquet/Zstd)  |
|        │     (PARQUET:field_id + stats + partitioning + UUID filenames)     |
|        │                                                                    |
|        └─ 4. Single Atomic Iceberg REST Commit                              |
|              (fast_append Parquet + Table Properties offsets + CAS)         |
+-----------------------------------------------------------------------------+
```

### 2.1 编译与部署隔离
- **独立 Crate**：`crates/borges-pipeline`，通过 Cargo feature `embedded-etl` 可选编译（**默认关闭**，确保纯 Broker 构建体积和依赖零膨胀）。
- **Day-1 依赖对齐 Spike（P0 前置门禁）**：在写业务代码前，先用最小 `Cargo.toml` 验证 `datafusion` + `datafusion-functions-json` + `iceberg` + `arrow` / `parquet` 版本在集成边界无冲突，并验证 `iceberg-rust` 支持单次 REST 请求同时执行 `fast_append + set-properties`。

---

## 3. 资源隔离与反压（结构性有界，拒绝过度设计）

> **决策理由**：放弃 v2 中复杂的 3 层 Runtime + `nice +10`（易引发优先级反转）+ 5 桶手工内存预留，改用“**结构性有界**”原则——每个阶段硬上限写死，用极少代码实现极稳的隔离。

1. **2 层 Tokio Runtime**：
   - `broker-io-rt`：服务 Kafka TCP、WAL、Raft 心跳与主读写路径（与现有 Broker 一致）。
   - `pipeline-rt`：独立 Tokio Runtime，线程数上限 `max(1, cpus / 4)`，**不设 `nice +10`**；CPU 密集型 Parquet/Zstd 编码放进 `spawn_blocking`。
2. **结构性内存上限**：
   - 单次拉取上限 `max_fetch_bytes = 4 MiB`（无预取缓冲队列）；
   - 单管道使用 DataFusion 原生 `GreedyMemoryPool`（硬上限默认 `128 MiB`）；
   - 单管道 Iceberg 分区写入器上限 `max_open_writers = 32`，单 RowGroup 上限 `32 MiB`；
   - 单 Broker 最大并发管道数上限 `max_pipelines`（默认 `16`）。
3. **Pull 反压 + 缓存保护**：
   - Pipeline 以 **Pull 模式**消费，下游 S3/Iceberg 变慢时自然降低拉取频率，**绝不反压 Broker `Produce` 路径**。
   - 历史冷回填时携带 `bypass_warm_cache_insert = true`（仅读不写 `WarmSegmentCache`，并用全局 `Semaphore(4)` 限制并发冷读 S3 GET 数），避免冲刷在线消费者的热缓存。
   - 遇到 `OffsetOutOfRange`（数据已被过期清理）时 **Fail-Closed**：暂停管道并告警，绝不静默跳过丢失历史数据。

---

## 4. SQL 校验器与坏行处理（DLQ）

### 4.1 默认拒绝型 `LogicalPlan` 校验器（~100 行代码）
- 使用精简 `SessionStateBuilder`（移除 DDL/DML/表函数如 `generate_series`），通过 `LogicalPlan::apply_with_subqueries` 遍历整棵计划树。
- **P0 仅放行**：`TableScan`（仅允许绑定的源 Topic）、`Projection`、`Filter`、`SubqueryAlias`。
- **P0 一律拒绝**：`Aggregate`（`GROUP BY`）、`Join`、`Window`、`Sort`、`Limit`、`Union`、`Distinct` 以及放大内存的函数（如 `repeat` / `array_repeat`）。标量函数按 `Volatility::Immutable` 放行，兼顾易用性与安全性。

### 4.2 务实的 DLQ 策略
- **解码期逐行拦截**：UTF-8 / JSON 解析失败的单行直接写入可选的 DLQ Topic（`<source>.dlq`），不中断整个 Micro-batch。
- **SQL 执行期错误**：不搞复杂的递归二分定位；鼓励用户在 SQL 里显式使用 `TRY_CAST` 处理脏类型，未捕获的批级 SQL 错误直接标记管道 `FAILED` 并暴露明确报错。
- **安全与隐私底线**：
  - 严格要求 DLQ 写入 ACK 成功后才推进源偏移量（绝不静默丢坏行）；
  - 默认 `include_raw_payload = false`（仅记录 topic/partition/offset/error_msg，防止 PII 泄露）；
  - 禁止消费 `*.dlq` 作为源 Topic（防止死循环写爆 WAL）；
  - 单批坏行比例超过 `50%` 立即熔断暂停管道（防止 Schema 变更把全量正常数据灌进 DLQ）。
- **明确声明**：DLQ 语义为 **At-Least-Once**（崩溃重启可能重复投递未提交窗口内的坏行），下游按 `(pipeline_id, source_topic_id, partition, offset)` 幂等处理。

---

## 5. Iceberg 写入与原子提交协议（修复 v2 全部协议漏洞）

### 5.1 写入规范
- **仅支持 Iceberg REST Catalog**（管理员在 Broker 静态配置文件中定义命名 Catalog 与凭证，`CREATE PIPELINE` 只引用 `catalog_name` 和 `table`）。
- 使用 `iceberg-rust` 原生 `DataFileWriter` + `ParquetWriterBuilder`（确保正确的 `PARQUET:field_id`、列级统计信息与按天/小时分区裁剪）。
- 数据文件采用全局随机 UUID 命名（天然幂等防覆盖，不依赖不同 S3 兼容存储表现不一致的 `If-None-Match`）。
- **默认提交间隔 `60~300s`**（或累计达 `64 MiB` 提前提交），避免 30s 高频提交制造每天 2,880 个小文件风暴。

### 5.2 单次原子提交与 409 / 超时恢复（无外部状态库）
- 在同一笔 Iceberg REST Commit 中同时完成：
  1. `fast_append` 新生成的 Parquet 数据文件；
  2. 更新 Table Properties：
     - `borges.pipeline.<id>.source_topic_id`（Topic 不可变 UUID，防止删建同名 Topic 污染）；
     - `borges.pipeline.<id>.offsets`（各分区 `next_offset` JSON 映射）。
  3. 携带 `assert-ref-snapshot-id(main, expected_parent_id)`（新空表为 `null`）与 `assert-current-schema-id`。
- **遇到 `409 Conflict`（如后台 Iceberg Compaction / `expire_snapshots` 推进了 `main`）**：
  - 重新加载最新 Table Metadata；
  - 若 `props.offsets == my_start_offsets`（说明是外部维护任务推进了快照，而非另一个 Worker 抢跑），**直接用新 `parent_id` 重试本次 `fast_append`（无需重写 Parquet 文件）**；
  - 若 `props.offsets != my_start_offsets`，说明已有新接管者推进了进度，当前 Worker 立即退位。
- **遇到 HTTP 超时（不确定提交是否落地）**：
  - 不再做无效的 `parent-snapshot-id` 链式回溯；
  - 直接重新加载最新 Table Metadata 并比对 `props.offsets`：
    - 等于 `my_end_offsets` → **已提交成功**，继续下一批；
    - 等于 `my_start_offsets` → **未落地**，安全重试；
    - 其他值 → 立即退位。
- **空批心跳提交**：若连续多个周期所有消息都被 `WHERE` 过滤掉（0 行输出），仍定期仅更新 `props.offsets`，防止源位点长期停滞触发 `OffsetOutOfRange`。
- **交付语义清晰声明**：单活跃 Worker + 单次原子 Iceberg 提交下实现 **End-to-End Exactly-Once**；若目标 Catalog 不支持空快照围栏，则明确降级文档化为 **At-Least-Once**（并在表内暴露 `_kafka_partition` / `_kafka_offset` 供下游幂等去重）。

---

## 6. 极简路线图与验收门槛

| 阶段 | 交付内容 | 验收标准（DoD） |
| :--- | :--- | :--- |
| **P0（80/20 MVP）** | ① `arrow/parquet/datafusion/iceberg-rust` 依赖对齐 Spike；<br>② `crates/borges-pipeline`（`--features embedded-etl`）：Pull 消费 + 4 MiB 微批 + 解码 DLQ + 默认拒绝 SQL 校验器 + `iceberg-rust` REST 原子提交 + 409/超时恢复；<br>③ 声明式配置 + `start/stop/status/reset` + 5 个核心指标（`state` / `lag` / `dlq_total` / `commit_failures` / `memory_used`）。 | ① 官方 Kafka Producer → DataFusion SQL 过滤/JSON 展开 → DuckDB/Trino 查 Iceberg 端到端跑通；<br>② 故障注入测试（重启、409 Compaction 并发、Catalog 断网、DLQ 失败、OOR）全部通过；<br>③ 开启 ETL 后 Broker `Produce` 吞吐下降 `< 10%`、P99 增幅 `< 15%`。 |
| **P1（按需增强）** | 可选 `≤ 5~15 分钟` 短滚动窗口（仅可合并聚合，重启直接重放 Kafka，不引入外部状态快照）+ Schema 演进自动重建 Writer。 | 重启 5 分钟窗口回放 `< 10s`、结果精确一致。 |
| **P2（按需隔离）** | 独立 `--role=pipeline-worker` 进程模式（给需要严格物理隔离的大集群使用）。 | Worker OOM/崩溃对 Broker 零影响。 |
