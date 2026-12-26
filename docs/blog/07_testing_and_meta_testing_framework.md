# 第七篇：如何确保测试不是“假绿”？Borges 的七层验证体系与元测试实战

做分布式存储最容易掉进的陷阱不是“不写测试”，而是**“写了一大堆看似全绿的测试，结果一上真实环境就爆出 P0 级数据丢失或协议错乱”**。

我们在开发 Borges 的过程中，借鉴了兄弟项目 Rudis 的教训以及 FoundationDB / TigerBeetle 的工程实践，停下来专门做了一次彻底的“测试框架体检”，最终把测试体系升级成了 **七层防御纵深 + 四套自动化元测试（Meta-Testing，“给测试本身验毒”）**。

这一篇是整个博客系列里含金量最高的一篇之一——讲清楚我们是怎么做到让测试框架**自己抓出自己的漏洞**的。

---

## 一、为什么传统测试会“假绿”？四大结构性盲区

在升级测试体系前，我们总结了分布式系统测试最常见的四个“假绿”根源：

1. **黑盒断言只看有没有报错，不看内部不变式**：接口返回 200 OK 不代表没有孤儿对象泄漏、不代表没有数据静默丢失、也不代表旧世代 Broker 真的被拦住了。
2. **多条并行路径各自测试，缺乏自差分等价校验**：Borges 有热 TailCache、温 WarmSegmentCache、冷 S3 Streamset、冷 Parquet 四条读路径，以及 Mode A 和 Mode B 两条写路径。单独测通路径 A，完全不能保证路径 B 在边界条件下没有漂移。
3. **测试脚本“没干活也返回 0”**：比如压测或混沌脚本要求注入 `SIGKILL`，结果进程启动太慢没撞上注入窗口，或者找不到外部依赖二进制静默 `exit 0`，CI 居然亮绿灯！
4. **所谓的“确定性仿真（DST）”偷偷混进了真实时钟与系统随机数**：一旦核心状态机里混进了一处 `Instant::now()`、`SystemTime::now()` 或非种子 `HashMap` 遍历，同样的 Seed 就无法 100% 复现 Bug，确定性仿真就退化成了“假确定性”。

---

## 二、Borges 的七层验证纵深

为了把 Bug 扼杀在合并代码之前，Borges 的测试不是平铺的，而是按“反馈速度 vs 真实度”严格分层的七道防线：

### 第 1 层：编译期 AST 级确定性护栏（1 秒拦截）
- 在 `crates/borges-storage/clippy.toml` 中配置了 Clippy 禁用清单，并在 `raft_meta`、`bmc`、`sync_dst` 等核心确定性模块开启 `#[deny(clippy::disallowed_types, clippy::disallowed_methods)]`：只要有人不小心在状态机里写了 `SystemTime::now()`、`Instant::now()` 或 `std::collections::HashMap`（非确定性哈希），**编译器直接拒绝通过**。
- 配套的 `scripts/lint_invariants.sh` 在 CI 最开头运行，秒级拦截反模式并执行校验器自检。

### 第 2 层：有界模型检测（BMC，5 类状态机深度穷举）
- 位于 `crates/borges-storage/src/bmc.rs`。对控制面状态机（`RaftMetaState`）的租约切换、段提交、幂等去重、不确定提交 Fencing、GC 裁剪与快照兼容性做有界状态空间探索，并内置 Golden V0 快照反序列化兼容性测试，确保老版本持久化快照升级后不会崩溃。

### 第 3 层：真确定性同步仿真（Sync DST + 20 组固定 Seed 调度）
- 位于 `crates/borges-storage/src/sync_dst.rs` 与 `dst.rs`。在单进程、完全受控的虚拟时钟（`SimClock`）和确定性随机数驱动下，模拟跨组件（Broker 租约 + Raft 元数据 + S3 故障 + 乱序投递 + 节点崩溃）的协同演化。
- 同一个 Seed 跑一万遍产生逐事件完全一致的执行轨迹（`dst_determinism_same_seed_produces_identical_trace`）；任何非法 `BORGES_DST_SEED` 环境变量直接 `panic!`，绝不静默回退。

### 第 4 层：内部四读两写自差分等价校验 + 协议 Fuzz
- `self_differential_four_read_paths_and_two_write_paths_match_byte_for_byte`：同一组数据分别走 Mode A 和 Mode B 写入，并强制从热层、温层、冷 Streamset、冷 Parquet 四条读路径各自读出，逐字节比对必须 100% 一致。
- `crates/borges-proto` 跑 5,000 次随机畸形帧 Fuzz 与 66 MiB 解压炸弹测试；`crates/borges-wal` 跑全量逐字节前缀截断与单字节翻转恢复测试。

### 第 5 层：真实外部客户端一致性矩阵（单节点 + 3 节点 Raft 集群）
- 我们没有自己造一套玩具客户端来测自己，而是直接拉取业界最严苛的 Go Kafka 客户端 **`twmb/franz-go`（锁定 Commit SHA `d440928e`）的官方 `pkg/kgo` 测试套件**，分别跑在单节点与 **3 节点 Persistent Raft + SeaweedFS S3 集群**上：
  - 实测结果：**154 PASS / 0 FAIL / 2 SKIP**，强制门禁 `MIN_KGO_PASS=145`、`MAX_KGO_SKIP=5`，且检测 `no tests to run` 直接失败。
- 同时覆盖 `librdkafka`（含错误密码负向校验）、Java `kafka-clients` 烟雾测试（彻底消除静默 `exit 0`）。

### 第 6 层：真实 Apache Kafka 4.0.0 KRaft 逐字节差分 Fuzzer（Differential Oracle）
- 光自己说自己兼容 Kafka 还不够，**最好的标准答案就是 Apache Kafka 本体**！
- 我们编写了 `borges-bench diff-kafka` 和 [run_kafka_differential_oracle.sh](../../benchmarks/run_kafka_differential_oracle.sh)：在本地同时拉起一个真实运行的 **Apache Kafka 4.0.0 KRaft** 和一个 **Borges**，把完全相同的 6 大核心协议场景 + **100 步随机有状态命令流**（涵盖建删 Topic、扩分区、Produce、Fetch 越界、ListOffsets、Consumer Group 生命周期、OffsetCommit、OffsetFetch 等）同步发给两边，逐字段、逐错误码、逐字节比对两边返回！
- 实机运行结果：**6/6 场景 + 100/100 随机有状态步骤 100% 逐字节吻合**。实际上，这套差分 Fuzzer 在刚上线第一天就帮我们揪出了越界 `Fetch` 的 `high_watermark` 归一化差异与 `CreatePartitions` 空分配列表的协议细节！

### 第 7 层：实机多节点混沌、弹性扩缩容与 Jepsen 风格 `SIGKILL` 浸泡测试（Nightly CI）
- [run_live_chaos_e2e.sh](../../benchmarks/run_live_chaos_e2e.sh)（4 节点实时混沌注入）
- [run_stateless_autoscale_e2e.sh](../../benchmarks/run_stateless_autoscale_e2e.sh)（3 -> 4 -> 3 无状态弹性扩缩容 + Broker #4 真实接管证据校验）
- [run_3node_cluster_failover.sh](../../benchmarks/run_3node_cluster_failover.sh)（3 节点 Raft 控制面切主恢复）
- [run_multibroker_cg_and_gc_e2e.sh](../../benchmarks/run_multibroker_cg_and_gc_e2e.sh)（多 Broker 消费组 + 后台 Lakehouse GC 联动）
- [run_jepsen_soak_e2e.sh](../../benchmarks/run_jepsen_soak_e2e.sh)（Jepsen 风格持续 `SIGKILL` 无状态节点 #4 与控制面节点 #3，同步监控 VmRSS 22–30 MiB、文件描述符 FD 28–39 无泄漏、以及 `redb` 快照健康，并验证 1,200/1,200 条已确认消息零丢失、零重复、零乱序）。

---

## 三、元测试（Meta-Testing）：怎么给测试框架本身“验毒”？

最关键的问题来了：**你怎么知道上面这七层测试不是纸老虎？如果以后某人改坏了校验脚本，测试会不会又悄悄变成假绿？**

Borges 落地了三套硬核的自动化元测试机制：

1. **16 类内置“毒药”缺陷库（Injected Defect Catalog）**
   - 在 BMC 中内置 5 类故意注入的毒药缺陷，在 Sync DST 中内置 11 类毒药缺陷（涵盖丢失租约校验、允许段重叠、跳过幂等去重、允许已裁剪段复活、破坏跨 Epoch 切分等共计 **16 类经典分布式存储致命 Bug**）。
   - 每次 `cargo test` 都会运行元测试：把这 16 颗毒药一颗一颗放进仿真器，**强制断言验证器必须全部红灯抓出来！** 只要有任何一颗毒药逃逸，测试套件本身直接失败。
2. **`cargo-mutants` 源码级自动变异测试**
   - 我们对协议层（`borges-proto`）、WAL 层（`borges-wal`）和协调器（`coordinator.rs`）系统性运行了超过 **620 个自动源码变异体**（自动把代码里的 `>=` 改成 `>`、`&&` 改成 `||`、删掉关键分支等），并把高信号的安全关键存活变异体全部补写单测彻底击杀（例如 `coordinator.rs` 72 个变异体中 15 个安全关键存活体 100% 击杀）。
3. **统一历史校验器 `OrderedHistoryOracle` 与反例自检 + 正面证据门禁**
   - 所有实机混沌、扩缩容、浸泡脚本共享同一个精确值集与有序性校验器 [benchmarks/verify_history.py](../../benchmarks/verify_history.py)。
   - 它自带 `--self-test`（5/5 反例自检，已锁进 `lint_invariants.sh`）：故意喂给它缺失记录、重复记录、单分区乱序、空账本和幽灵未确认记录，强制断言校验器必须返回非零退出码！
   - 所有混沌和 DST 测试都实行**正面证据门禁**：要求注入的 `SIGKILL` 故障必须真实命中（`confirmed_faults >= 1`），要求扩容测试中 Broker #4 必须真实服务过数据流，绝不允许“啥也没发生所以测试全绿”。
