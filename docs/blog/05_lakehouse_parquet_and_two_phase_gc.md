# 第五篇：流批一体底座：后台 Parquet 压缩、两阶段 GC 与 Fail-Closed 防丢设计

在传统的数据架构里，消息队列（Kafka）和湖仓（S3 + Parquet / Iceberg）是两套彼此割裂的系统：上游先往 Kafka 写一份，中间再养一套 Flink 或 Kafka Connect 集群把 Kafka 里的数据读出来、反序列化、攒批、写 Parquet 到 S3。这不仅让存储和网络成本翻倍，更带来了两条独立数据管道的运维噩梦。

Borges 的做法是**原生零 ETL（Zero-ETL）流批一体**：底层 S3 已经是消息队列的真实持久化存储，那么在后台静默把老化的 Streamset（`.bst`）压缩转换成 Apache Parquet，并让 Kafka 消费者在原始 Streamset 回收后无缝穿透读取 Parquet，一切都水到渠成。

但这里面有三个非常尖锐的工程权衡：
- 为什么不直接在写入路径同步写 Parquet，而要先写 Streamset 再异步压缩？
- 删除旧 Streamset 的 GC 过程怎样保证**绝不会把正在冷读的消费者脚下的地板抽掉**？
- 孤儿对象清扫器遇到 S3 或元数据短暂故障时，怎样保证**绝对不误删有效数据**？

---

## 一、为什么先写 Streamset 再异步转 Parquet，而不是直接写 Parquet？

有人会问：“既然最终都要存 Parquet，为什么不在 `Produce` 刷 S3 的时候直接生成 Parquet 文件，省掉一次读写转换？”

这是一个典型的吞吐、延迟与列式存储物理特性的冲突：

- **写入延迟与小文件爆炸**：消息队列的写入追求几十毫秒到几秒的可见性，每批数据通常只有几百 KiB 到几 MiB，而且混杂了几十个不同 Topic 的分区。如果直接按 Topic 写 Parquet，要么攒十几分钟导致端到端延迟不可接受，要么每几秒写出成千上万个几百 KiB 的小 Parquet 文件，把下游 DuckDB / DataFusion / Spark 的查询性能彻底拖垮（S3 LIST 与 Footer 读取开销爆炸）。
- **CPU 与 Schema 耦合**：Parquet 编码需要做列式转置、字典编码、RLE/Zstd 压缩，CPU 消耗远高于直接透传 Kafka 原始 RecordBatch 字节。把列式转换留在热写路径里，会让核心 Broker 的 P99 写延迟和 CPU 占用大幅恶化。

**Borges 的两阶段存储流转**：
1. **第一阶段（热写聚合 Streamset `.bst`）**：`StreamsetFlusher` 把同一时间窗口内多个 Topic/Partition 的原始 Kafka RecordBatch 零拷贝拼成一个大号 Streamset 对象（`.bst`）上传 S3，在 Raft 元数据里记录每个分区的精确 `[byte_offset, byte_len]` 与 `max_timestamp_ms`。单次 S3 PUT 摊薄了所有分区的 API 成本，写入延迟最低，且消费者按 Byte-Range GET 立即可读。
2. **第二阶段（后台异步 `LakehouseCompactor` 转 Parquet）**：后台压缩任务（既支持 Broker 内嵌循环，也支持通过独立 Compactor Worker 选项隔离 CPU/内存资源）定期扫描达到压缩阈值的冷 Streamset，按 `(topic, partition)` 聚合解码成大号列式 Apache Parquet 文件，**完整保留每条消息的精确 `offset`、`timestamp`、`key`、`value` 与 `headers`**，并通过 Raft 元数据原子提交 Parquet 覆盖索引。

这样一来，分析引擎（DuckDB、DataFusion、Trino、Spark）可以直接零拷贝扫描 S3 上的大号 Parquet 文件；而实时写入路径永远保持极致轻量与低延迟。

---

## 二、两阶段垃圾回收（Two-Phase GC）：防止抽掉冷读消费者的地板

当一份 Streamset 的所有分区数据都已经安全写入 Parquet（或者已经超过 Topic 配置的 `retention.ms` 保留期），我们需要把老的 `.bst` 文件从 S3 删掉以节省存储费。

这里有一个极其隐蔽的分布式并发 Bug：
> 时刻 T0：冷消费者 A 查了元数据，得知 Offset 0..1000 在 `streamset-42.bst` 里，正准备发起 S3 Range GET。
> 时刻 T1：Compactor 把 `streamset-42.bst` 转成了 Parquet，并立刻从 S3 物理删除了 `streamset-42.bst`。
> 时刻 T2：消费者 A 的 S3 GET 撞上了 `404 NoSuchKey`！

**Borges 的两阶段 GC（Two-Phase GC）彻底消除了这个竞态**：
1. **Phase 1：逻辑摘除（Mark / Prune Metadata）**：
   - 元数据状态机先把符合条件（已由 Parquet 完整覆盖，或 `max_timestamp_ms` 超过 `retention.ms`）的 Streamset 从活跃分区索引中逻辑移除，并推进 `log_start_offset`（若是保留期淘汰），同时将该对象移入**待回收队列（Pending GC Queue）**，打上 `eligible_delete_after = now + grace_period` 的宽限期时间戳。
   - 从这一刻起，任何新的冷读请求都会自动路由去读新的 Parquet 索引（或返回 `OFFSET_OUT_OF_RANGE`），不会再有人拿到旧 `.bst` 的引用。
2. **Phase 2：宽限期后物理删除（Physical S3 Delete）**：
   - 后台 GC 循环只物理删除已经超过宽限期（确保所有在 T0 之前已经开始读该对象的在飞 HTTP 请求全部结束）的 `.bst` 文件。
   - 在元数据层面，我们还修复了“已裁剪段复活（Pruned-Segment Resurrection）”边界：一旦段被裁剪，即使旧的重复提交或滞后消息到达，状态机也绝不允许它重新复活。

---

## 三、精确 `retention.ms` 淘汰与时间戳保真

在早期的原型和很多开源竞品的简化实现中，消息过期往往只是粗糙地拿“文件上传到 S3 的墙钟时间”来算，或者在转 Parquet 时丢失了 Kafka 消息原有的事件时间戳。

Borges 在这方面做了两项关键补齐：
- **`max_timestamp_ms` 真实提取**：`StreamsetFlusher` 在打包每个分区的 RecordBatch 时，会解析批次头部记录的真实 `max_timestamp` 并随 `CommitStreamset` 一并持久化到 `SegmentEntry.max_timestamp_ms` 中。基于时间的 `retention.ms` 淘汰和 `ListOffsets(timestamp)`（按时间戳定位偏移量，支持 `-2` 最早、`-1` 最新以及任意正毫秒时间戳）都基于真实消息时间戳工作，绝不糊弄。
- **Parquet 时间戳保真**：`crates/borges-lakehouse` 在写入和回读 Parquet 时严格保留原始毫秒级时间戳，确保即使原始 Streamset 已经被 GC 删掉，消费者回溯读 Parquet 拿到的每一条记录的时间戳、Offset 和字节内容依然与当初写入时一模一样。

---

## 四、Fail-Closed 孤儿对象清扫器：宁可多留一天，绝不误删一字节

在存算分离架构下，还有一类必然存在的垃圾文件：**孤儿对象（Orphan S3 Objects）**。例如，某个 Broker 把 `streamset-99.bst` 成功 PUT 到了 S3，但在调用 Raft `CommitStreamset` 之前进程被 `SIGKILL` 杀死了，或者因为租约过期被 `StaleLeaseEpoch` 拒绝了。这份文件已经躺在 S3 上，但 Raft 元数据里永远不会有它的记录。

清扫孤儿对象的思路很直观：列出 S3 上所有前缀为 `.bst` 且创建时间超过安全年龄（避免误删正在上传中的文件）的对象，减去 Raft 元数据中活跃索引 + 待 GC 队列里的集合，剩下的就是孤儿，可以删掉。

**但这里有一个致命陷阱（Fail-Open 灾难）**：
如果清扫器在拉取 Raft 元数据活跃集合时，因为网络抖动或控制面切主拿到了一份**空列表或错误**，而代码不小心把它当成了“当前没有任何活跃文件”，那么清扫器就会在几秒钟内把整个生产集群的 S3 数据全部删光！

因此，Borges 的孤儿清扫器严格执行 **Fail-Closed（故障即安全中止）铁律**：
- 任何元数据读取失败、不完整或线性化校验超时，清扫器**立即中止本轮扫描，一条对象也不删**；
- 扫描过滤器严格限定只处理 `.bst` 后缀对象，绝不碰 Parquet 文件、控制面快照或同一 Bucket 下的其他用户文件；
- 我们在 `crates/borges-storage` 中专门固化了回归测试 `orphan_s3_sweeper_fails_closed_on_metadata_error`：强制注入元数据报错，断言 S3 上已存在的有效对象 100% 完好无损。
