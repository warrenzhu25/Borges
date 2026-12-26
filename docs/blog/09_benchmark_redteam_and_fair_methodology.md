# 09 — 给自己的 Benchmark 做红队对抗：哪些数字经得起推敲，哪些只是测试伪影？

在基础设施领域，最容易骗到别人的东西是 Benchmark；但更危险的是，**Benchmark 最容易先骗到作者自己**。

当我们在 4 核 `ext4` 上跑出“Borges `1,000p-512b` Produce 比 Redpanda 快 79%–126%、Fetch 快 4.4 倍、内存省 3 倍”的漂亮数据时，第一反应不该是发一篇胜利通稿，而是反问自己：**如果把这份脚本和原始数据丢到 Hacker News、Redpanda 或 Apache Kafka 社区，资深存储工程师会在 10 分钟内从哪里把我们撕碎？**

本文记录了对 Borges（`8037c4a`）全套基准测试脚本（`benchmarks/run_fair_steady_state.sh`、`benchmarks/run_s3_tiering_bench.sh`、`borges-bench bench-autoscale-handover`）进行三方独立红队对抗审计的完整结论。文章不藏短板，直接把“水分”挤干，把**真实架构优势**、**测试伪影**和**下一代公平标尺设计**摊在桌面上。

---

## 一、红队自审：当前标尺里最容易被社区当场撕碎的 6 个硬伤

### 1. 最大硬伤：WAL-only 模式下，Borges 只是一个 512 MiB 有界环形缓存，不是全量持久化日志

在 `run_fair_steady_state.sh` 中，Borges 运行在未接入 S3 的纯本地 WAL-only 模式：底层是 4 个预分配的 128 MiB 环形 WAL 文件（合计约 513 MiB），上层是上限 512 MiB 的内存 `TailCache`。按 `16p-4k` 的 `75 MiB/s` 持续写入计算，大约 **7 秒**后环形 WAL 和 `TailCache` 就会开始淘汰最早的批次；跑完 5 秒预热 + 15 秒闭环 + 15 秒开环后，早期写入的数据已不在可回放范围内。

而 Redpanda 在同一测试中保留了 100% 写入的历史日志（`16p-4k` 落盘约 1.5 GiB，`1000p-512b` 约 2.0 GiB），完整维护每分区的 segment 文件、索引与 Raft 日志。把“有界环形窗口”直接和“完整历史日志引擎”做对比，在存储工程上是语义不对等的。

### 2. Fetch “快 4.4 倍” 是典型的 Apples-to-Oranges 伪影

在 `1,000p-512b` Fetch 中，Borges 跑出了 `3,414.9 MiB/s`（614 万 batches/s），看起来是 Redpanda（`778.2 MiB/s`）的 4.4 倍。但拆开底层事实就能看出问题：

- **读的不是同一份数据**：Borges 因为 `TailCache` 淘汰推进了 `log_start_offset`，本次 Fetch 只读了留在内存里的尾部 **456 MiB**，耗时仅 **0.127 秒**，本质上是一次短脉冲内存 `memcpy`；而 Redpanda 读的是全量历史数据，并涉及 1,000 个独立分区的磁盘/自管缓存扫描。
- **反证就在隔壁**：在 `16p-4k` Fetch 中，哪怕 Borges 同样只读了 536 MiB 内存尾部，Redpanda 在回放 1.49 GiB 完整日志时依然跑出 `2,842.1 MiB/s`，**比 Borges 的 `2,222.8 MiB/s` 还快 28%**。任何只宣传 `1000p` 4.4× 而不提 `16p` 落后的文章，都会被社区直接判为 cherry-picking。

### 3. Redpanda 在测试中被“绑住了手脚”

检查 `run_fair_steady_state.sh` 启动 Redpanda 的参数，能一眼挑出 4 个对 Seastar 引擎极其不利的配置：

- **传了 `--overprovisioned`**：这个参数等价于关闭 Seastar 的线程绑核、关闭 busy-poll 轮询与 AIO 轮询，改回内核 `epoll_wait`。在已经用 `taskset -c 0-3` 独占 4 核的前提下，开 `--overprovisioned` 会人为引入调度唤醒抖动与 L1/L2 缓存失效——Redpanda 开环 P99（112 ms）很可能相当一部分来自这里。
- **未运行 `rpk iotune`**：缺少 `io-properties.yaml` 校准文件时，Seastar 的异步 I/O 调度器退化为保守默认值，无法发挥底层存储并发。
- **文件系统是 `ext4` 而非 `XFS`**：Redpanda 官方明确要求生产使用 `XFS`。在 `ext4` 上，Seastar 的 `O_DIRECT` 追加写和文件扩展会频繁触发 `i_rwsem` 锁与 `jbd2` 日志序列化，在 1,000 分区频繁建段时尤其吃亏；而 Borges 的预分配定长环形文件恰好绕过了 `ext4` 的元数据增长路径，形成了单向偏置。
- **内存统计混淆了“预算”与“用量”**：Redpanda 启动时显式分配了 `--memory 4G`，Seastar 会主动用这部分内存做内部 batch/chunk 缓存；而 Borges 的 `TailCache` 上限只有 512 MiB。把 `843 MiB` 对标 `2,581 MiB` 是在对比两个配置上限，而不是同等保留量与同等缓存命中率下的真实内存效率。

### 4. 持久性等级不对等：`RF=1` 本地 WAL ≠ 生产 Kafka `RF=3 acks=all`

Borges 面向生产的默认耐久模式是 `--ack s3`（每次同步落对象存储，RPO=0）；而压测里与 Redpanda 对比的却是 `--ack wal`（单节点本地盘 fsync，任何节点宕机或所有权切换都会丢失未上传 S3 的尾部数据）。即便是 `RF=1`，Redpanda 依然走完整的 Raft 日志与偏移映射路径；而生产 Kafka/Redpanda 的真实基线是 **3 节点 `RF=3`、`min.insync.replicas=2`、`acks=all`**。单机 `RF=1` 的 WAL 吞吐只能证明“单机热路径很快”，绝不能包装成“生产级耐久写入全面超越 Kafka/Redpanda”。

### 5. 负载形态与实验纪律不够真实

- **微批单记录负载**：自研压测客户端 `bench-kafka` 每个请求只打 **1 条 Record**（相当于 `linger.ms=0`），测的是单请求/秒与 `fsync` 往返，而非真实 Kafka 生产环境常见的 `batch.size=64KB–1MB`、`linger.ms=1–5ms`、多分区合并请求与 LZ4/Zstd 压缩负载，且未开启 Kafka 3.x 默认的幂等校验。
- **缺少饱和度曲线与多次统计**：`--in-flight` 从 5 改到 6 时，Borges 吞吐跃升 33%（18.9k → 25.2k batches/s），说明系统在 `in_flight=5` 下并未饱和；开环测试也只测了 `5,000/s` 这一个轻载点（不到容量的 35%），且只跑了 1 轮、总是固定先跑 Borges 再跑 Redpanda（后跑者容易撞上云盘/SSD 的写放大与 GC 尾部），未做 ABBA 交错与 95% 置信区间统计。
- **硬件口径**：当前测试机是云端虚拟机（GCE VM + LVM `ext4` 盘），脚本标题却写着 `Bare-Metal`，必须如实标注为 VM 环境。

### 6. S3 分层与扩缩容微基准的“本地幻觉”

- **`run_s3_tiering_bench.sh` 的 `866.7 MiB/s` 并非真实冷 S3**：SeaweedFS 跑在同一台机器的 `127.0.0.1` 上（RTT < 0.5 ms，无 TLS、无 `503 SlowDown`），且冷读前没有执行 `drop_caches`，所谓“0% 缓存冷读”实质是在读 Linux OS Page Cache；另外优雅 `SIGTERM` + 复用本地 `meta.redb` 属于“空 WAL 重启”，不等价于 `SIGKILL` 强杀后的真正无状态跨机接管。
- **`bench-autoscale-handover` 的 `0.19 ms` Live Produce**：该微基准内部使用的是 `WalMode::Null` + `AckMode::Wal`（既不 `fsync` 也不等 S3），测出的是零持久性的纯内存调度延迟；32 个冷消费者锁步从同一 offset 起读也是 `S3Singleflight` 的最理想情况（真实多消费组通常存在 lag 错峰）。

---

## 二、挤干水分后：为什么 Borges 在特定场景下确实快？

红队审计的价值在于**把“测试伪影”和“真实架构红利”彻底剥离开**。把上述不公平因素全部剔除后，Borges 真正站得住脚、且经得起第一性原理推敲的优势集中在这 4 点：

| 指标 / 机制 | 真实性判定 | 底层原因解释 |
| :--- | :--- | :--- |
| **高分区小消息写入（`1,000p-512b` Produce）** | **大概率是真实架构优势**（需在 XFS + 调优 Redpanda 下复测确认幅度） | Borges 将 1,000 个分区的稀疏小写入多路复用到 **4 个共享 WAL 分片**，单次 `pwrite + fdatasync` 合并成批落盘，彻底消除按分区维护独立日志段、频繁建段/滚段与随机小 I/O 风暴。传统按分区落盘引擎在分区数上千时元数据与段文件开销显著放大。（代价需坦承：后续异步按分区拆包上传 S3 存在二次写放大。） |
| **预分配定长顺序写 + 无 `i_size` 增长** | **部分真实**（在 `ext4` 上被放大，换 `XFS` 后差距会收窄） | 提前 `fallocate` 并原地顺序覆写，完全消除了文件系统 extent 分配与元数据日志刷盘抖动；但必须配合“未落 S3 绝不覆写”的背压机制才具备完整持久性语义。 |
| **零数据搬迁的无状态扩缩容 & 故障切换** | **真实架构级代差** | 3 节点 Raft 只管元数据，数据面 100% 无状态且以共享对象存储为权威底座。实机多节点 E2E 已验证 3→4 扩容、4→3 排空与 `kill -9` 切主均在亚秒级完成，无需像传统 Kafka/Redpanda 那样按 GB/TB 级跨节点复制副本。 |
| **`S3Singleflight` 并发冷读合并** | **机制真实**（`1.00×` 为锁步最优值） | 当多个消费组在切主或扩缩容后同时回溯同一段历史数据时，Singleflight 把 N 次重复 S3 GET 合并为 1 次，直接压低冷读费用和对象存储读放大。 |
| **Rust 轻量常驻基线 & 零拷贝 `RecordBatch` 透传** | **真实但幅度温和** | 无 JVM GC、空闲 RSS 仅 ~13 MiB、热路径原地修补 `baseOffset` 免解压重编；但在大 batch 下与 C++ Seastar 差距很小。 |
| **`1000p` Fetch 4.4×、峰值 RAM 省 3×、Open-Loop P99 省一半** | **当前数据多为测试伪影** | 分别受内存尾部 vs 磁盘全量、`--memory 4G` 预算差异、以及 Redpanda `--overprovisioned` 影响，**必须撤下，等公平重测后再给结论**。 |

---

## 三、下一代“社区级抗拷打标尺”的 5 套必补实验

为了让未来的每一组公开数据都能坦然接受 Hacker News、Kafka 和 Redpanda 社区的逐行复现，我们的标尺升级路线固定为以下 5 套标准实验与统计铁律：

1. **等持久性生产矩阵（官方客户端 / OMB）**：
   - **生产主力档**：Borges `--ack s3`（默认 RPO=0）对比 3 节点 Redpanda `RF=3 acks=all` 与 3 节点 Apache Kafka 4.x KRaft `RF=3 acks=all`，使用标准 OpenMessaging Benchmark（Java / `librdkafka` 客户端，`1 KiB` 记录、`linger=1–5ms`、`batch=128KiB–1MiB`、开启幂等与 LZ4/Zstd，覆盖 `100 / 1,000 / 10,000` 分区）。
   - **单机吞吐档**：Borges `--ack wal`（强制非覆盖或等量落盘保留）对比单机调优后的 Redpanda `RF=1`（去掉 `--overprovisioned`、`XFS`、`rpk iotune`、`--cpuset` 独占物理核、同 cgroup `memory.max`）。
2. **完整的延迟-吞吐拐点曲线（30 分钟稳态）**：
   - Open-loop 到达率从 10% 扫到 110% 容量，画出完整拐点曲线；每组跑 5 轮、采用 **ABBA 交替顺序**、每轮间隔 `fstrim`，使用 HdrHistogram 输出 P50/P99/P99.9/P99.99 与 95% 置信区间。
3. **等保留量冷热读 + 读写并发**：
   - 强制校验 `bytes_fetched == bytes_produced` 且 CRC 零错误；拆分测试 **256 MiB 热追尾（边写边读）** 与 **32 GiB 超内存冷回溯（`drop_caches` 后）**，并在 1 写 3 读混合负载下同时观测 Produce P99 干扰。
4. **真实云端 S3（或跨机 MinIO + `tc netem`）长稳与成本对账**：
   - 持续运行 1 小时以上覆盖 Lakehouse Compaction、两阶段 GC 与 S3 `503` 限流；测试消费组**错峰 lag**（Singleflight 最坏情况）与**锁步冷启**（最好情况）；公开 S3 PUT/GET 次数、写放大与 `$/TiB` 真实成本。
5. **粗暴 `SIGKILL` 崩溃恢复 RPO / RTO 压测**：
   - 高压写入中途直接 `kill -9` 数据节点与 Raft 控制器，销毁本地盘，用独立远端元数据接管，实测 RPO（必须为 0）与恢复首条读写的 RTO，并把 `--ack wal` 的失尾窗口透明量化。

---

## 结语

Borges 真正的核心竞争力，从来不是“在单机回环 `ext4` 上靠有界环形缓存把 Redpanda 刷出一张好看的图”，而是**用更简洁的共享 WAL + 无状态 S3 架构，在高分区密度、弹性扩缩容、跨 AZ 成本与 Zero-ETL Lakehouse 上解决传统 Kafka 最昂贵的运维痛点**。

哪怕在去掉 `--overprovisioned`、换上 `XFS`、对齐全量持久化之后，我们在某些场景下的领先幅度从 79% 收敛到 20%，或者在 `--ack s3` 下客观呈现“延迟略高于本地盘但扩缩容从小时降到秒级、总成本下降数倍”，**一个经得起社区复现的诚实结论，远比一个 10 分钟就会被拆穿的 4.4× 更有生命力。**
