# 第四篇：极速扩缩容的秘密：3 节点持久化 OpenRaft 元数据集群与无状态秒级接管

在第一篇里我们提到，Borges 最核心的架构野心之一就是让消息集群像无状态 Web 服务一样做到**秒级扩缩容**，同时在任意数据节点或控制面节点遭遇 `SIGKILL` 断电时，绝对不产生脑裂（Split-Brain）或脏写。

这一篇我们掀开 Borges 控制面的引擎盖，讲清楚三个关键问题：
- 为什么我们选择了成熟的 **OpenRaft + `redb`**，而不是自己手写 Raft？
- 控制面和数据面之间是如何通过 **Lease（租约）+ Epoch Fencing** 彻底杜绝僵尸 Broker 写脏 S3 的？
- 当集群从 3 节点弹性扩容到 4 节点再缩回 3 节点时，底层到底发生了什么，为什么完全不需要数据迁移？

---

## 一、为什么用 OpenRaft + `redb`，绝不手写 Raft？

分布式共识协议（Raft / Paxos）看起来论文只有十几页，但在真实生产里，日志截断、任期回退、成员变更（Joint Consensus）、快照安装与网络分区下的边界条件极其凶险。自己从零手写 Raft 几乎必然会埋下极难复现的隐蔽 Bug。

因此，Borges 的控制面直接采用 Rust 生态经过广泛生产验证的 **`openraft`** 作为共识内核，自己只实现存储适配器（`RedbRaftStorage`）和业务状态机（`RaftMetaState`），并且**把 `openraft` 官方自带的存储一致性测试套件（`openraft_official_storage_suite`）直接接进了我们的 `cargo test --workspace`**，每次提交都会用官方最严苛的协议用例拷打我们的存储适配层。

在底层持久化引擎的选择上，我们没有用 RocksDB（C++ 编译慢、内存占用大、配置项上百个），而是选择了纯 Rust、零外部 C 依赖、单文件 COW B-Tree ACID 数据库 **`redb`**：
- **单事务原子快照（Atomic Snapshot）**：在早期的原型里，如果快照元数据和快照体分两次写盘，刚好在中间断电就会导致重启后状态机损坏。现在我们把 `KEY_SNAP_META` 和 `KEY_SNAP_DATA` 放进同一个 `redb` 写事务中原子提交，并加上单调递增的 `last_log_id` 守卫，彻底消除半截快照问题。
- **增量状态机复制 + 全量 S3 灾备恢复**：控制面变更（如 `CommitStreamset`、`CreateTopic`、`CommitOffset`）作为极轻量的 Raft Log 同步到 3 个控制面节点，同时支持把控制面快照备份到 S3（带 Schema 版本号强校验，防止误加载不兼容版本）。
- **在线平滑替换损坏的控制面节点**：哪怕 3 个控制面节点里有一台机器彻底报废丢盘，Borges 支持在线触发控制器替换（`three_node_raft_online_controller_replacement_with_snapshot_catchup`），新节点加入后自动通过快照追平并恢复 3 节点多数派健康度。

---

## 二、为什么只用 3 个控制面节点，而且它们不参与数据面流量？

很多刚接触存算分离架构的同学会疑惑：“如果我有 50 台数据 Broker，只靠 3 台控制面节点，它们不会成为性能瓶颈吗？”

算一笔简单的账就明白了：
- 数据面的一条 4 KiB 消息并不是发一条就写一次 Raft！
- 在 Mode B（或 Mode A 组提交）下，数据节点会把成百上千条消息打包成一个几兆到几十兆字节的 **Streamset 对象** 上传到 S3，整个过程数据字节直接走“客户端 -> 数据节点 -> S3”，**1 字节都不经过控制面**。
- 直到整个 Streamset 上传成功，数据节点才向 3 节点控制面发送一条**只有几百字节的 `CommitStreamset` 元数据请求**（记录 S3 文件名、各分区起止 Offset、字节区间、最大时间戳和 Producer 幂等状态）。
- 也就是说，数据面 1 GB/s 的吞吐，折算到控制面可能仅仅是每秒几十到几百次轻量级元数据写入——3 台普通 2 核小机器轻轻松松扛下十倍以上的规模！
- 而且，为了把高频读元数据（比如每次 `Fetch` / `Metadata` 请求查分区归属）彻底从 Raft 路径上剥离，每个数据节点都在本地维护了一份实时同步的只读元数据镜像，只有在关键写操作或强制线性读（带 5 秒超时的 `ensure_linearizable`）时才需要走控制面共识。

---

## 三、Lease Fencing：如何彻底杜绝“僵尸 Broker”写脏数据？

在分布式系统里，最可怕的故障不是机器宕机，而是**“假死”**：假设 Broker #1 负责分区 P0（租约世代 `epoch = 1`），突然 Broker #1 遭遇了 15 秒的 GC 停顿或网络分区（但进程还没死）。

1. 10 秒后，控制面的 `HeartbeatTracker` 发现 Broker #1 租约过期，立刻把 Broker #1 踢出存活列表，并把分区 P0 重新分配给 Broker #2，同时把控制面世代推进到 `epoch = 2`（注意：我们对新注册的 Broker 专门加了宽限期，避免刚上线还没来得及发第一次心跳就被误杀；且心跳超时驱逐任务严格绑定当前 Raft Term，只有真 Leader 才会发起 `client_write` 驱逐，避免旧 Leader 干扰）。
2. 此时 Broker #2 接管了 P0，开始写入 Offset 100..200 并提交到 S3。
3. 就在这时，失联 15 秒的“僵尸”Broker #1 突然苏醒了！它手里还攥着自己旧内存里的 Offset 100..150，试图继续把它上传的 Streamset 提交给控制面！

**Borges 如何让僵尸 Broker #1 的脏写 100% 必败？**
靠的是**三道连环 Fencing（栅栏）防线**：

- **第一道防线（本地租约预检）**：每个数据节点基于发出心跳的本地单调时间点 `t_send`（而不是收到回包的时间，防止网络慢包虚增租约寿命！）计算本地租约是否依然有效。一旦本地租约过期，Broker #1 自己就会主动拒绝新的 `Produce`/`Fetch`，直接给客户端返回 `6 (NOT_LEADER_OR_FOLLOWER)`。
- **第二道防线（控制面 `lease_epoch` 强校验）**：就算 Broker #1 时钟漂移或卡在网络发包瞬间，它的 `CommitStreamset` 请求里必须携带自己领到的 `(broker_id, lease_epoch = 1)`。3 节点 Raft 状态机在 `apply` 时会做原子比对：当前 P0 的合法 Leader 已经是 `(Broker #2, epoch = 2)`，直接拒绝并报错 `StaleLeaseEpoch`！僵尸 Broker 传上 S3 的那份孤儿 `.bst` 文件永远不会被写进元数据索引，消费者一字节都读不到，稍后会被 Fail-Closed 孤儿清扫器安全删除。
- **第三道防线（Broker 重生防撞）**：如果同一台 `broker_id` 进程崩溃重启并带着新 `incarnation_id` 回来，控制面会递增世代号，老进程残留的任何在飞 RPC 都会因为世代不匹配被当场拦截。

---

## 四、3 -> 4 -> 3 无状态极速扩缩容全流程实测

现在我们可以把整个扩缩容过程连起来看——当业务高峰来临，运维（或自动扩缩容控制器）拉起一台全新的无状态数据节点 Broker #4（`--no-raft-voter`，本地空盘，只指向同一套 S3 Bucket 和 3 节点控制面）：

1. **毫秒级注册**：Broker #4 启动后向控制面注册心跳，进入存活列表。
2. **确定性重路由**：控制面使用 Rendezvous 哈希对全集群分区重新计算归属，大约 `1/4` 的分区租约平滑转移给 Broker #4（其余 `3/4` 分区不受任何影响），相关分区世代号 `epoch` 递增。
3. **零数据搬迁秒级接管**：
   - 客户端在收到旧 Leader 的 `NOT_LEADER_OR_FOLLOWER` 后，刷新一次 `Metadata`，立刻把这 `1/4` 分区的读写切到 Broker #4。
   - 写入直接在 Broker #4 上顺着 Raft 元数据里的最新 `next_offset` 往下写，无需拷贝任何历史数据！
   - 消费如果读新数据直接命中 Broker #4 的热缓存，如果读历史数据则无缝穿透到 S3 Streamset / Parquet（并受 Singleflight 与 256 MiB 温缓存保护）。
4. **优雅缩容（Draining）**：当高峰过去，给 Broker #4 发送 `SIGTERM`：Broker #4 立刻把 `/readyz` 探针置为 503（通知负载均衡摘流），刷完本地未提交批次后主动注销租约，3 个原有节点在几百毫秒内无损接回全部分区。

这套流程不只是画在 PPT 上的设计——我们把它写进了自动化实机测试 [run_stateless_autoscale_e2e.sh](../../benchmarks/run_stateless_autoscale_e2e.sh)（每天在 Nightly CI 实机跑 3->4->3 扩容缩容并用 `OrderedHistoryOracle` 验证零丢失、零重复、且确有流量真实由 Broker #4 接管），并且专门写了 `bench-autoscale-handover` 压测工具，在模拟 **50ms 高 RTT + 10ms 抖动的真实公有云 S3** 环境下反复验证冷接管延迟，确保云上弹性扩缩容真正可用、可量化。
