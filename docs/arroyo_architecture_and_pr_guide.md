# Arroyo 源码架构速览与高价值 PR 切入指南

> 本地仓库已克隆至 `/usr/local/google/home/warrenzhu/arroyo`（上游：`https://github.com/ArroyoSystems/arroyo`，Apache 2.0）。
> **背景动态**：Arroyo 已于 2025 年 4 月被 **Cloudflare** 收购，用于驱动 Cloudflare Pipelines（对接 R2 对象存储与 Iceberg Data Catalog），但核心仓库保持活跃开源（最新 0.16.x 引入了 `worker-leader` 模式以支撑数千条并发管道）。对于熟悉 **Rust + Apache DataFusion + Kafka/Iceberg** 的工程师来说，Arroyo 是极佳的流计算学习样本和高含金量 PR 标的。

---

## 一、技术栈与 Borges / DataFusion 的高度重合

打开 `Cargo.toml` 就能看到 Arroyo 的核心依赖：
- **SQL 与向量化执行底座**：`datafusion = "=54.1.0"`、`arrow = "=58.4.0"`、`parquet = "=58.4.0"`
- **云原生存储层**：`object_store = "0.13.2"`（原生支持 S3 / GCS / R2 / 本地盘）
- **RPC 与控制面**：`tonic`（gRPC）+ `axum`（HTTP/OpenAPI）

这意味着你之前在 **Apache DataFusion**（内存聚合、Spill、向量化执行）和 **Borges**（Kafka 协议、`object_store`、Parquet/Iceberg）积累的经验，在 Arroyo 里几乎可以 **100% 直接复用**！

---

## 二、核心模块地图（按阅读优先级排序）

不必从头通读全库，按下面 **5 个核心 Crate** 顺序读，1–2 周就能吃透整个流计算引擎骨架：

1. **`crates/arroyo-planner`（SQL 规划器 — 最推荐第一站）**
   - 看 Arroyo 如何把 **Apache DataFusion** 的批处理逻辑计划（`LogicalPlan`）改写成流式算子图（Tumbling / Sliding / Session Window、Watermark 水位线、Updating Aggregations、Windowed Join）。
   - 如果你刚改过 DataFusion，这一层读起来会非常亲切。
2. **`crates/arroyo-worker`（流式执行引擎）**
   - 算子调度、网络 Shuffle、背压（Backpressure）传递、Watermark 推进，以及 Chandy-Lamport Barrier（分布式一致性快照屏障）如何在算子间流动。
3. **`crates/arroyo-state` & `crates/arroyo-storage`（云原生状态与 Checkpoint）**
   - 看它如何抛弃 Flink 传统的本地 RocksDB 大状态，直接用 **Parquet + `object_store`（S3/R2）** 做增量 Checkpoint、状态恢复与扩缩容重切分。
4. **`crates/arroyo-connectors/`（连接器生态）**
   - `arroyo-connector-kafka`：Kafka Source / Sink（可直接连我们的 Borges 联调！）。
   - `arroyo-connector-filesystem`：Parquet / Delta Lake / **Apache Iceberg Sink**（Cloudflare 最看重的核心落地场景之一）。
5. **`crates/arroyo-controller`（控制面与 `worker-leader`）**
   - 任务调度、Checkpoint 协调、故障重启与最新 0.16 引入的轻量多管道控制面。

---

## 三、如何高效切入发高含金量 PR（兼顾学习与大厂背书）

因为 Arroyo 团队现在归属 **Cloudflare Data Platform / Pipelines**，选 PR 方向时优先瞄准他们真实生产痛点，既有极高合并率，又能直接展示你的硬核系统能力：

1. **方向 1（最快上手）：DataFusion 算子 / 内存与性能瓶颈**
   - Arroyo 用 DataFusion 做批/微批计算，在 `arroyo-planner` 和 `arroyo-worker` 的表达式求值、聚合状态内存占用、Spill/反压、Arrow `RecordBatch` 零拷贝转换上，很容易用你在 DataFusion 里的经验做出实打实的 Benchmark 提升 PR。
2. **方向 2（Cloudflare 核心关注点）：`arroyo-connector-filesystem`（Iceberg / Parquet Sink）与 `arroyo-connector-kafka`**
   - Iceberg Sink 的小文件合并、Schema Evolution、高吞吐写入与故障恢复（Exactly-Once 两阶段提交）是 Cloudflare Pipelines 的核心场景；Kafka Connector 的消费者组、高分区扇出与背压优化同样很受欢迎。
3. **方向 3（极强辨识度）：`arroyo-sql-testing` 端到端正确性与边界测试**
   - 流式窗口、乱序 Watermark、Checkpoint 恢复后的精确一次语义（Exactly-Once）永远有边界 Bug，补一个带复现测试的 Bug Fix PR 往往比大功能更快被核心作者（Micah Wylde 等）关注和 Review。

---

## 四、本地快速验证命令

```bash
cd /usr/local/google/home/warrenzhu/arroyo
# 先只编核心规划器或单测，避免全量编译重型连接器
cargo test -p arroyo-planner
cargo test -p arroyo-state
```
