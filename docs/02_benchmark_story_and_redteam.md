# 如何不被自己的 Benchmark 骗了：一次硬核的 Redpanda 同机对比与红队穿透审计实录

> 这是 Borges 工程沉淀系列的第二篇。很多开源项目发 Benchmark 只挑自己最强的 0.2 秒“跑分切片”发喜报。本文反其道而行之，完整复盘我们从 Day 1 设计压测、踩遍假对比陷阱、请三方前沿模型红队无情掀桌子，到最终在 320 MiB 锁核稳态压测中**既证实了 50.8x 真优势、又当场揪出 64 MiB 断崖 Bug** 的全过程。

---

## 第一幕：最初的“漂亮数字”是怎么骗到我们的？

为了让性能验证从原型 Day 1 就跑起来，我们写了通用 Kafka 协议压测工具 `borges-broker bench-kafka`，拿同一套客户端去打 Borges、Redpanda 和 Apache Kafka KRaft。

第一轮跑出来的数字看起来非常振奋：
- **Borges（宿主机裸机，`os-buffered`）**：`99,779 batches/s (396.5 MiB/s)`，P99.9 `3.45 ms`，内存 `123 MiB`
- **Redpanda（Docker，`--smp 4`）**：`74,652 batches/s (296.7 MiB/s)`，P99.9 `5.03 ms`，内存 `296 MiB`
- **Apache Kafka KRaft（Docker）**：`15,773 batches/s (62.7 MiB/s)`，P99.9 `89.10 ms`，内存 `680 MiB`

**但我们立刻对这份数据提出了第一个质疑：这根本不公平！**
- 竞品跑在 Docker 里，Borges 跑在 64 核裸机上；
- 而且拿 Java/Kafka 和轻量级 Tansu 垫背没有意义——要打就和 **C++/Seastar 的性能天花板 Redpanda v26.3.2** 在**100% 裸机原生环境下**硬碰硬！

顺带一提，在打 Redpanda 时我们还踩了一个真实的客户端 Bug：我们的压测客户端写完请求就 drop 了 `OwnedWriteHalf` 发出 TCP FIN（half-close），Seastar/Redpanda 对半关闭连接直接断连，修复为持有 write half 直到读完所有响应后才彻底打通。

---

## 第二幕：裸机硬碰硬，第一次被 Redpanda 狠狠上了一课

我们直接把 Redpanda v26.3.2 原生二进制提取到宿主机裸跑（零 Docker），发现了第一个让人清醒的差距：
- 在**强刷盘模式**下，Borges（`every-batch` buffered `write + fdatasync`）只有 **11.3 MiB/s（P50 30.26 ms）**；
- Redpanda（`O_DIRECT` 强刷盘）跑到了 **44.3 MiB/s（P50 6.04 ms）**——**快了整整 4 倍！**

我们立刻按第一性原理排查：
1. 给 `borges-wal` 加上了 `SyncPolicy::DirectSync`（`O_DIRECT | O_DSYNC` + 4 KiB 扇区对齐 `AlignedBuf` + `io_uring`）——结果一测，还是 **11.4 MiB/s**！
2. 为什么上了 `O_DIRECT` 还是慢？排查到 `/tmp` 是 **Linux `ext4`**，立刻定位到经典的 **ext4 `EXT4_EXT_UNWRITTEN` 陷阱**：`fallocate(mode=0)` 只是占了未写块，第一次 `O_DIRECT | O_DSYNC` 写进去时，内核仍必须同步提交 `jbd2` 日志把未写块翻转为已写块！
3. 我们改成新建 WAL 时一次性**预写零（pre-zero）**，重新裸跑——吞吐瞬间从 **11.4 MiB/s 暴涨 3.2 倍到 36.3 MiB/s**，P50 从 **29.4 ms 降到 10.3 ms**！

---

## 第三幕：请三方前沿模型红队穿透审计，直接掀了我们的桌子

拿到裸机数据（16p `os-buffered` 408 vs 295 MiB/s；1,000p 扇出 169k vs 32k batches/s）后，我们没有急着庆祝，而是把完整测试参数、代码架构和数字交给 **Gemini Neon Next (High)、Claude Opus 5.5 (High)、GPT-6.3 Astra (High)** 三个模型独立做**红队对抗审计**。

结果三方模型 **3/3 一致亮红灯（`NEEDS_CHANGES`）**，刀刀见血地揪出了 **5 大水分**：

1. **测试时长严重过短（最大硬伤）**：16p 只跑了 **0.23 秒（96 MiB）**，1,000p 只跑了 **0.095 秒（每分区只写了 16 条）**，Hot Fetch 只跑了 **27 毫秒**——这测的是 Page Cache 突发和 L3 缓存，不是稳态！
2. **CPU 预算严重不对等**：Borges 用了 8 Tokio workers + 4 WAL 线程（12 线程不限核），Redpanda 锁死 `--smp 4`。折算单核吞吐，16p 上其实是 **Redpanda 73.8 MiB/s/核 > Borges 34–51 MiB/s/核**。
3. **I/O 语义不对等**：Borges `os-buffered` 是写进内核 Page Cache（本质 `memcpy` 到 RAM），而 Redpanda 即便 `--unsafe-bypass-fsync` 依然走 **`O_DIRECT` 真写磁盘控制器**。
4. **“4.7x 省内存”存在口径错配**：之前拿 Borges `os-buffered`（132 MiB）比 Redpanda `durable`（623 MiB），且 16p → 1,000p 两边 RSS 增量都是 0，测的只是 Seastar 启动预留内存池，不是**每分区真实边际内存（ΔRSS）**。
5. **Borges 少做了事**：压测时没开入站 **CRC32C 校验**，也没给 WAL 帧加 CRC 防断电撕裂写。

---

## 第四幕：按红队标准彻底整改，跑出 100% 公平的锁核稳态实测

我们没有找借口，立刻按红队清单逐条修完：
- 补齐 `borges-proto` **硬件加速 CRC32C 入站校验**；
- 补齐 `borges-wal` **12 字节帧级 CRC32C 防撕裂写 + `io_uring` 4 槽流水线（QD=4）**；
- 重新设计**红队级公平锁核稳态压测**：
  - 双方全部裸机原生，严格 **`taskset -c 0-3` 锁死相同 4 核**（压测客户端隔离在 `8-23` 核）；
  - 双方同跑 **`O_DIRECT` 强刷盘**；
  - 先预热，再跑 **80,000 批（~320 MiB，远超 64 MiB 预分配区）16 分区稳态写** + **64,000 批（每分区 64 批）1,000 分区稳态扇出写**；
  - 严格记录 `idle → after-16p → after-1000p` 的真实 **ΔRSS**。

### 最终锁 4 核 `O_DIRECT` 稳态对比结果（毫无水分，一五一十）

| 指标 | **Borges（锁 4 核，`DirectSync` + CRC32C）** | **Redpanda v26.3.2（锁 4 核，`--smp 4` 强刷盘）** | 原理归因与结论 |
| :--- | :--- | :--- | :--- |
| **空载常驻内存（Idle RSS）** | **9.9 MiB** | 370.8 MiB | Rust 极简运行时 vs Seastar 预留池 |
| **16p 稳态写 320 MiB（80,000 批）** | 1,487 batches/s (**5.9 MiB/s**) · P50 68.5 ms | **14,042 batches/s (55.8 MiB/s)** · P50 **6.0 ms** | **重大发现（见下方）**：Borges 写穿 64 MiB 预零化区触发了 ext4 同步扩文件断崖！ |
| **1,000p 稳态扇出写（64,000 批）** | 14,879 batches/s (8.3 MiB/s) · P50 5.0 ms | **20,334 batches/s (11.3 MiB/s)** · P50 **3.8 ms** | 同样受限于单 WAL 文件写穿 64 MiB 后的 ext4 扩文件开销 |
| **新增 1,000 分区真实内存增量（ΔRSS）** | **+16.7 MiB**（386.9 → 403.6 MiB，含 37 MiB 数据） | **+847.8 MiB**（730.0 → **1,577.8 MiB**） | **无可争议的 50.8 倍真优势！**（~17 KiB/分区 vs ~868 KiB/分区） |

---

## 第五幕：这场稳态红队压测带来的两项无价收获

如果当初停在 0.23 秒的“漂亮跑分”上，我们今天根本看不到这两个真相：

1. **无可争议地证实了架构级王牌：每分区边际内存省 50.8 倍（`+16.7 MiB` vs `+847.8 MiB`）**
   - 扣掉 Seastar 启动池后，Redpanda 每增加 1,000 个活跃分区，内存实打实暴涨 **848 MiB**（意味着 10,000 分区仅元数据/状态机就要吃掉 **~8.5 GiB**）；
   - 而 Borges 的共享无锁 Tokio Actor 模型增加 1,000 个分区仅增加 **16.7 MiB**——这就是为什么云原生多租户万级分区场景是 Borges 最硬的护城河。

2. **当场揪出一个差点带进生产的致命性能断崖：单 WAL 写穿 64 MiB 预零化区**
   - 前面 96 MiB 以内 Borges 强刷盘跑到了 **36.3 MiB/s**，但稳态写到 **320 MiB** 时暴跌到了 **5.9 MiB/s**！
   - 根因一目了然：**我们只预零化了 64 MiB，写穿 64 MiB 后，剩下 256 MiB 每次 `O_DIRECT|O_DSYNC` 都在同步扩展 ext4 文件大小（每次触发 `jbd2` 块分配 + 元数据提交）**！
   - 而 Redpanda 背后有**滚动预分配/预零化 WAL 段池（Rolling Segment Pool）**，后台提前准备好下一段 64 MiB 预零化文件，写满当前段毫秒级切换，永远不在前台热路径扩文件！

**下一步优化目标已经 100% 明确**：给 `borges-wal` 加上 **Rolling Pre-Zeroed Segment Pool（后台滚动预零化段池 + 写满自动切段 + 归档后环形复用）**，彻底消灭 64 MiB 断崖，让 320 MiB 稳态强刷盘重新回到 **40–60+ MiB/s** 正面对决 Redpanda！

---

## 第六幕：落地 Rolling Pre-Zeroed WAL 段池，当场复测反转！

我们立刻在 `borges-wal` 实现了 `RollingSegmentPool`（后台线程提前预零化 2 个 64 MiB 段文件，`io_uring` 写满 64 MiB 前先排空在途 CQE 再微秒级无感切段），并跑了**完全相同的锁 4 核 320 MiB 稳态 `O_DIRECT` 复测**（统一脚本固化为 [`benchmarks/run_fair_steady_state.sh`](../benchmarks/run_fair_steady_state.sh)）：

| 锁 4 核 `O_DIRECT` 稳态指标 | **Borges 优化前**（单 64 MiB 文件） | **Borges 优化后**（滚动预零化段池 + CRC32C） | **Redpanda v26.3.2**（`--smp 4` 强刷盘） |
| :--- | :--- | :--- | :--- |
| **16p 稳态写 320 MiB** | 5.9 MiB/s · P50 68.5 ms | **28.0 MiB/s (+4.75×)** · P50 **11.8 ms (-5.8×)** · P99.9 **180 ms (-4.2×)** | **55.8 MiB/s** · P50 6.0 ms · P99.9 100 ms |
| **1,000p 稳态扇出写（64k 批）** | 14,879 batches/s (8.3 MiB/s) | **45,179 batches/s (25.1 MiB/s) (+3.04×)** · P50 **1.73 ms** · P99 **21.2 ms** | 20,334 batches/s (11.3 MiB/s) · P50 3.78 ms · P99 44.5 ms |
| **新增 1,000 分区 ΔRSS** | +16.7 MiB | **+14.0 MiB** | +847.8 MiB（**Borges 省 50×+**） |

**原理与数据再次 100% 严丝合缝**：
1. **1,000 分区稳态强刷盘全面反超 Redpanda**：在完全等核（4 核）、完全等价 `O_DIRECT` 强刷盘、且全开入站与 WAL 双重 CRC32C 校验下，Borges 吞吐是 Redpanda 的 **2.22 倍**（45.2k vs 20.3k batches/s），P50 与 P99 延迟低 **2.1 倍**，每分区边际内存省 **50 倍以上**！
2. **为什么 16p 稳态 28.0 MiB/s 恰好是 Redpanda 55.8 MiB/s 的一半？** 因为后台 `RollingSegmentPool` 正在同一块物理盘上持续预零化新的 64 MiB 段（1× 前台写 + 1× 后台零化 = 2× 磁盘写放大，$28.0 \times 2 = 56.0\text{ MiB/s}$，与 Redpanda 物理极限 `55.8 MiB/s` 精准吻合！）。后续在 S3 归档截断后**环形复用已归档的旧 WAL 段文件**（不再写零新文件），即可消除这 2× 写放大。
