# 12. 高 RTT 云 S3（30–80ms）压测与 Mode A PUT 成本调优

> **一句话总结**：把本地低延迟 S3（1–2ms RTT）下写死的 Mode A 刷盘参数搬到真实云对象存储（AWS S3 Standard 30–80ms RTT）上跑，立刻暴露出 **微对象碎片化（$27,177/月 PUT 账单）**、**并发上传占满时主循环阻塞** 与 **同分区多客户端“错车效应”（2× S3 RTT）** 三个真实生产瓶颈。通过可调的 `StreamsetConfig`、非阻塞 permit-aware 自适应合批与 1ms 分区微攒批，我们在 50–80ms 云 S3 延迟下实现了 **吞吐 +57%～+69%、延迟 -37%～-41%、S3 PUT 成本直降 63%～80%**。

---

## 一、背景知识：为什么云对象存储上的消息队列“最怕小包 PUT”？

在传统的本地盘消息队列里，写盘次数多一点（比如 1 秒写 500 次）几乎没有直接财务成本，只是消耗磁盘 IOPS。但在 **云对象存储直写架构（Mode A，`RPO=0`：写完 S3 + 提交元数据后再给客户端回 ACK）** 里，云厂商的计费模型彻底改变了游戏规则：

- **AWS S3 Standard PUT 计费**：每 1,000 次 `PUT` 请求收费 **$0.005**（不管你传的是 4 KiB 还是 4 MiB！）。
- **算一笔直觉账**：
  - 如果每次 `PUT` 只传 **48 KiB**，每写入 1 GiB 数据就需要约 **21,845 次 PUT**，光 API 费用就高达 **$0.109 / GiB**——换算成 100 MiB/s 持续写入，一个月仅 S3 PUT 账单就是 **$27,000+**（比存储费本身贵几百倍！）。
  - 如果通过跨分区 **Streamset 合批** 把每次 `PUT` 合并到 **4 MiB**，每写入 1 GiB 只需要 **256 次 PUT**，API 费用瞬间降到 **$0.00128 / GiB**——账单直降 **85 倍**。

同时，真实云 S3 的单次 `PUT` 网络往返延迟（RTT）通常在 **30–80ms**（加上 10–20ms 抖动），远高于本地 SeaweedFS/MinIO 的 1–2ms。很多在本地测试看起来很漂亮的写死参数，放到 50ms RTT 的真实云 S3 上就会立刻原形毕露。

---

## 二、基线压测：用 `bench-s3-rtt` 在 30–80ms RTT 下照出三个真瓶颈

我们在 `borges-broker` 中新增了可复现的高延迟 S3 基准子命令 `bench-s3-rtt`（底层通过 `ChaosObjectStore` 注入精确的 S3 RTT + 抖动，并原子统计真实 `S3 PUT` 次数、对象平均大小和 AWS S3 Standard 折算成本），在 **改动任何代码前** 先跑了 4 组典型生产场景：

| 场景（Mode A `RPO=0`） | 吞吐 | 平均 / P50 / P99 延迟 | S3 PUT 次数 | 平均对象大小 | S3 PUT 成本 / GiB | 折合 100 MiB/s 月成本 |
|---|---:|---:|---:|---:|---:|---:|
| **30ms RTT**（16 分区，32 客户端，16 KiB） | 5.05 MiB/s | 99.1 / 86.0 / 218.6 ms | 170 | 242.0 KiB | $0.02166 | **$5,484 / mo** |
| **50ms RTT**（16 分区，32 客户端，16 KiB） | 3.47 MiB/s | 144.0 / 133.4 / 240.3 ms | 230 | 178.9 KiB | $0.02931 | **$7,419 / mo** |
| **80ms RTT**（16 分区，32 客户端，16 KiB） | 2.33 MiB/s | 212.7 / 204.4 / 310.6 ms | 189 | 163.3 KiB | $0.03211 | **$8,129 / mo** |
| **50ms RTT 扇出**（64 分区，64 客户端，4 KiB） | 3.23 MiB/s | 77.7 / 67.2 / 298.9 ms | **320** | **48.8 KiB** | **$0.10737** | **$27,177 / mo** |

对着这组真实数据做第一性原理拆解，立刻定位出 **三个根因**：

### 根因 1：微对象碎片化触发条件（导致 64 分区扇出平均对象仅 48.8 KiB）
原来的 `StreamsetFlusher` 里写死了三个为本地低延迟调优的阈值：
- `sync_coalesce_window = 2ms`：在 50ms RTT + 15ms 抖动下，64 个分区唤醒时间天然错开 3–10ms，2ms 窗口把本该合并成 1 个对象的写入切碎成了 5 个小 `PUT`。
- `sync_flush_bytes = 256 KiB`：把单对象上限压死在 256 KiB，无法积累到 1–4 MiB 的高性价比对象尺寸。
- `pending.len() >= 16`：只要攒够 16 个批次就直接发 `PUT`——对于 4 KiB 微服务小包，16 × 4 KiB = 64 KiB，直接制造了 $27,177/月的天价 PUT 账单。

### 根因 2：S3 并发上传占满时 `flusher_loop` 被同步阻塞
原逻辑在定时触发刷盘时调用了 `spawn_upload(...).await`（内部执行 `sem.acquire_owned().await`）。当 `max_in_flight` 个并发 S3 PUT 正在路上时，整个 `flusher_loop` 会卡死在等信号量上，**停止从 `rx` 通道接收新批次**——白白浪费了等待期间本来可以免费搭便车合并进下一个大对象的机会。

### 根因 3：同分区多客户端的“错车效应”（解释 50ms RTT 下 P50 高达 133.4ms）
在 `16 分区 / 32 客户端` 场景中，每个分区有 2 个并发生产者（Client A 和 Client B）。第 1 轮结束后，Client A 收到 TCP ACK 后比 Client B 早 50µs 发出第 2 轮请求：
- `PartitionActor` 收到 Client A 后，`rx.try_recv()` 瞬间为空，立刻把 Client A 塞进 `StreamsetFlusher` 并阻塞在 `ack_rx.await`（~58ms）。
- **仅仅 50 微秒后** Client B 的请求到达，却已经错过了这一趟 S3 PUT 列车，只能在通道里白等 58ms，然后再独自触发第二趟 58ms S3 PUT——最终延迟直接翻倍到 **~120–144ms（2.5× S3 RTT）**，同时 S3 PUT 次数也翻倍！

---

## 三、三项针对性优化

1. **引入可配置的 `StreamsetConfig` 并移除 `pending.len() >= 16` 碎片触发器**（`crates/borges-storage/src/streamset.rs`、`crates/borges-broker/src/main.rs`）：
   - 新增 CLI 参数与配置项：
     - `--s3-sync-coalesce-ms`（默认 `15ms`，本地极低延迟可设 `2ms`，云 S3 省钱模式可设 `25–50ms`）
     - `--s3-sync-flush-bytes`（默认 `4 MiB`，替代原硬编码 `256 KiB`）
     - `--s3-max-in-flight`（默认 `16`，替代原 `8`）
   - 彻底删除 `pending.len() >= 16`：只按 **字节数达到目标对象大小** 或 **攒批时间窗口到期** 触发 `PUT`，绝不因为小包数量多就提前切碎对象。
2. **非阻塞 Permit-Aware 自适应合批**（`crates/borges-storage/src/streamset.rs`）：
   - 当刷盘触发但所有 S3 并发配额（`Semaphore`）均在传输中时，不再阻塞 `flusher_loop`，而是置位 `flush_wanted = true`，在 `tokio::select!` 里 **同时监听 `rx.recv()` 与 `sem.acquire_owned()`**（受 `hard_cap = 8 × max_bytes` 内存上限保护）。
   - S3 越慢、越拥塞，等待配额期间吸收进来的批次就越多，下一个发出的对象自然越大，系统在云端抖动下反而 **自动降本抗压**。
3. **Mode A 分区级 1ms 微攒批消除“错车效应”**（`crates/borges-storage/src/lib.rs`）：
   - 仅在 Mode A（`sync_s3_durability == true`）且刚收到首条 `Produce` 时，允许 `PartitionActor` 最多等待 **1ms**（若期间来了 `Fetch` 等非写命令或攒满 `MAX_PART_COALESCE = 32` 则立刻退出，不阻塞读请求）。
   - 对单客户端仅增加 ≤1ms（相对 50ms S3 RTT 仅 +2%），对同分区多客户端则彻底消除 50µs 错车，所有并发生产者搭上同一趟 S3 PUT。

---

## 四、优化前后实测对比

在完全相同的机器与参数下重跑上述 4 组高 RTT 压测（另加一组 `--sync-coalesce-ms 50` 省钱档位对比）：

| 场景 | 指标 | 优化前（Baseline） | 优化后（默认 `15ms`） | 变化 |
|---|---|---:|---:|---:|
| **30ms RTT**<br>16 分区 / 32 客户端 / 16 KiB | 吞吐 | 5.05 MiB/s | **7.23 MiB/s** | **+43.2%** |
| | 平均 / P50 / P99 延迟 | 99.1 / 86.0 / 218.6 ms | **68.3 / 61.8 / 143.5 ms** | **-31% avg / -34% P99** |
| | S3 PUT 次数与均包 | 170 次（242.0 KiB） | **95 次（433.1 KiB）** | **-44.1% PUT 成本** |
| **50ms RTT**<br>16 分区 / 32 客户端 / 16 KiB | 吞吐 | 3.47 MiB/s | **5.45 MiB/s** | **+57.1%** |
| | 平均 / P50 / P99 延迟 | 144.0 / 133.4 / 240.3 ms | **90.6 / 83.1 / 149.5 ms** | **-37% avg / -38% P99** |
| | S3 PUT 次数与均包 | 230 次（178.9 KiB） | **86 次（478.4 KiB）** | **-62.6% PUT（$7,419 → $2,774/mo）** |
| **80ms RTT**<br>16 分区 / 32 客户端 / 16 KiB | 吞吐 | 2.33 MiB/s | **3.94 MiB/s** | **+69.1%** |
| | 平均 / P50 / P99 延迟 | 212.7 / 204.4 / 310.6 ms | **126.1 / 121.3 / 190.6 ms** | **-41% avg / -39% P99** |
| | S3 PUT 次数与均包 | 189 次（163.3 KiB） | **65 次（474.7 KiB）** | **-65.6% PUT（$8,129 → $2,796/mo）** |
| **50ms RTT 扇出**<br>64 分区 / 64 客户端 / 4 KiB | P99 / P99.9 延迟 | 298.9 / 375.9 ms | **160.9 / 161.4 ms** | **-46% P99 / -57% P99.9** |
| | S3 PUT 次数与均包（`15ms`） | 320 次（48.8 KiB） | **84 次（186.0 KiB）** | **-73.8% PUT（$27,177 → $7,134/mo）** |
| | S3 PUT 次数与均包（`50ms`） | 320 次（48.8 KiB） | **65 次（240.4 KiB）** | **-79.7% PUT（$27,177 → $5,520/mo）** |

### 第一性原理核验：我们离理论极限有多近？
在最后一组 `64 客户端 × 4 KiB`（每客户端闭环 `in_flight = 1`）场景中，全集群任意时刻最多同时在途 `64 × 4 KiB = 256 KiB` 数据——这是单次 `PUT` 物理上的理论上限。在 `--sync-coalesce-ms 50` 档位下，Borges 实测平均对象大小达到 **240.4 KiB**，即 **达到了理论合批效率的 94%**。

在真实生产环境中，Kafka 客户端通常配置 `max.in.flight.requests.per.connection = 5` 与 `batch.size = 64–256 KiB`，且总流量在 50–100 MiB/s 量级：在 `15–50ms` 攒批窗口内，单个 Streamset 对象会自然填满 **1.5–4 MiB**，把 AWS S3 Standard PUT 成本压低到 **$0.001–$0.003 / GiB**（100 MiB/s 持续写入约 $250–$750/月），与业界云原生对象存储流系统（如 WarpStream / AutoMQ）处于同一单位经济学水平。

---

## 五、复现命令

```bash
cargo build --release --bin borges-broker

# 50ms 云 S3 RTT（16 分区 32 客户端 16 KiB）
./target/release/borges-broker bench-s3-rtt \
  --s3-rtt-ms 50 --jitter-ms 15 \
  --partitions 16 --clients 32 --batches-per-client 80 --payload-bytes 16384

# 50ms 云 S3 RTT 高扇出小包 + 省钱攒批档位（50ms 窗口）
./target/release/borges-broker bench-s3-rtt \
  --s3-rtt-ms 50 --jitter-ms 15 \
  --partitions 64 --clients 64 --batches-per-client 60 --payload-bytes 4096 \
  --sync-coalesce-ms 50
```
