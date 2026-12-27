# Borges V4 极简架构设计文档：从“叠加式复杂”走向清晰可控的云原生消息队列

> 本文档面向没有逐行读过全仓 2.7 万行代码的读者，力求做到**自洽可读**：每引入一个模块或术语，都会先用通俗语言讲清它是什么、旧代码当初为什么这么写、在实际运行中暴露了什么问题，再讲清 V4 为什么选择新方案、放弃了什么、得到了什么。
> 为适配 Kindle 与移动端阅读，全文采用纯文字、段落叙事与紧凑表格，不使用容易折行错位的 ASCII 框图或 Mermaid 图表。

---

## 第一章：为什么系统会变得这么复杂？先分清“物理必然”和“历史包袱”

Borges 从一个单机原型一路演进到能跑 3 节点容错、自动扩缩容、通过 `franz-go` 154 项 Kafka 协议一致性测试的系统，代码量膨胀到了约 27,670 行。读代码时会产生一种很强的直观感受：“只是做一个读写消息队列，为什么里面概念这么多、层次这么深？”

要给系统做减法，必须先回答一个最根本的问题：**这些复杂度到底是谁带来的？是不是因为我们支持了本地盘缓冲（WAL）才把整个系统拖复杂的？**

经过对写路径、读路径、共识元数据、Lakehouse 与 GC 四个子系统以及低延迟 WAL 专题的交叉复核，答案非常清晰：**不是。大约 70% 的复杂度根本不是 WAL 造成的，而是迭代过程中“只做加法、没做减法”的历史包袱。**

### 1.1 什么是“30% 不可避免的物理本质复杂度”？

先理解什么叫 **WAL（Write-Ahead Log，预写日志）**。在传统消息队列（如 Kafka）里，客户端发一条 Produce 消息过来，如果直接等对象存储（S3）写完再回复成功，S3 一次网络写入要 30~80 毫秒，很多低延迟业务受不了。于是大家会在 Broker 本机插一块高速 SSD，先把消息追加写进本机 WAL 文件，1~5 毫秒就给客户端回复“成功（ACK）”，再在后台慢慢把数据攒批上传到 S3。

但是，只要你**在数据还没进 S3 之前，就凭本地盘给客户端回了 ACK**，物理学就会立刻把这台 Broker 变成**“已提交数据的唯一持有者（Sole Copy Holder）”**。一旦踩过这条红线，有 4 个分布式难题是任何设计都绕不开的：

1. **单机磁盘故障会丢热尾**：本地盘坏了，已经回复 ACK 但还没来得及传上 S3 的那几百毫秒数据就永久丢失了（除非你像 Kafka 那样把 WAL 复制到另一台机器，或者改用云厂商的多挂载共享云盘）。
2. **扩缩容和切主必须“排空（Drain）”**：因为本地盘里攥着还没上 S3 的已提交数据，缩容或滚动升级时不能直接 `kill` 进程，必须先停写、等后台把本地尾巴全部上传 S3 并确认落盘，才能交出分区所有权。
3. **强制单写主（Partition Leader）与租约栅栏（Lease / Epoch Fencing）**：因为要在进 S3 之前就当场给消息分配连续递增的 Offset（比如 100、101、102），同一时刻每个分区只能有一台 Broker 负责写。为了防止老 Leader 卡死恢复后（俗称“僵尸节点”）继续往 S3 乱写覆盖新 Leader 的数据，必须给每次主权交接发一个单调递增的“任期号（Epoch）”，并在每次写 S3 和提交元数据时校验任期号。
4. **崩溃重启回放与去重**：Broker 突然断电重启后，必须扫描本地 WAL 文件，把没传上 S3 的尾巴重新发给后台上传，同时还要和 S3 里已经上传成功的边界对齐，避免同一批消息被重复写两遍。

这四件事，就是本地 WAL 带来的 **30% 物理本质复杂度**。只要想用本地盘换 1~5ms 的写入延迟，这四件事就必须老老实实面对。

### 1.2 什么是“70% 可以直接砍掉的历史包袱”？

回头翻 Borges 现有的代码，真正让人头大、最容易出联调 Bug 的，其实绝大多数跟上面那 4 件 WAL 物理难题毫无关系，而是早期一路往上“叠罗汉”叠出来的：

* **缓存裂成了三瓣**：最早单机写了内存热尾缓存（`TailCache`）；后来接 S3 时没有统一缓存模型，又顺手加了一套温段缓存（`WarmSegmentCache`）；再后来为了防冷读并发把 S3 打爆，又在外面挂了一套 `S3Singleflight`。三套东西各自管自己的锁、容量和淘汰。
* **Kafka 读路径硬塞了 Parquet 逆向解码**：后来我们做了 Lakehouse（把消息转成 Parquet 列式文件方便数仓分析），当时为了省一点 S3 存储费，顺手在后台导出 Parquet 后就把原始 `.bst` 日志删掉了，同时在 Kafka 的 `Fetch` 读路径里塞了一个 `ColdReader` 插件——读不到 `.bst` 时就去读 Parquet 再硬拼回 Kafka 二进制格式。结果把“实时消息读路径”和“离线数仓格式”死死绑在了一起。
* **元数据层套了四层壳**：从最早的单机嵌入式数据库（`RedbMetaStore`），一路往上叠加了 `RaftMetaStore`、`NetworkRaftMetaStore`、`StatelessClusterMetaStore` 四套接口和大量同步/异步胶水；无状态 Broker 甚至每 500 毫秒就把整棵集群元数据树序列化成一整块大 JSON 拉一遍。
* **消费组（Consumer Group）绑死在 Broker 内存里**：早期为了快，消费组成员表直接放在 Broker 内存里，用一致性哈希（HRW）决定哪台 Broker 管哪个消费组。一旦 Broker 扩容或缩容，哈希环变动，消费组归属漂移，必然触发全组消费暂停重平衡（Stop-the-World Rebalance）。
* **Raft Leader 兼职干重体力活**：为了避免多台节点重复跑 Compaction 和垃圾回收（GC），最省事的写法就是“只有 Raft Leader 才跑后台任务”。结果负责集群心跳和元数据共识的 Raft Leader，一边扛着客户端请求，一边在同一个进程里做大文件压缩和 Parquet 编码，CPU 和磁盘 IO 互相打架。
* **WAL 本身也写重了**：为了在跑分里压榨极限吞吐，WAL 自己手写了 4 分片 `O_DIRECT` 环形缓冲区、每分区一个 Tokio 独立协程（`PartitionActor`），再加上跨 S3 上传的全局链式提交栅栏（`Chained Commit Barrier`）。实际上普通追加写文件配合批量 `fdatasync` 就能做到同样的 1~5ms 延迟，代码量却只有几分之一。

想明白这一点，重构路线就豁然开朗了：**我们完全不需要因为想保留低延迟，就忍受这 70% 的历史包袱；也不需要为了简化架构，就仓促把低延迟能力一刀切死。**

V4 的总体思路分成清晰的两步：
* **Phase A（立刻动手，完全不影响现有 WAL 功能）**：先把与 WAL 无关的 70% 架构复杂度全部砍掉——统一读路径与缓存、消费组权威状态进 Raft、收口元数据客户端、抽离独立后台 Worker 与统一 GC。
* **Phase B（写路径抽象与延迟路线定案）**：把写路径的持久层收口到一个极薄的 `CommitBackend` 接口里，默认跑极简纯 S3-Native（配合 S3 Express One Zone / GCS Rapid 可做到 10~20ms、RPO=0、完全无状态），同时保留按需插入 `<5ms` 后端（共享云盘 WAL 或极简本地 Append-Only WAL）的扩展口。

---

## 第二章：V4 架构的五条设计铁律

为了防止系统在未来的迭代中再次走回“只做加法”的老路，V4 确立五条不可妥协的设计铁律：

1. **Kafka 协议永远只读 `.bst`，Parquet 永远只是单向导出物**：`.bst`（Borges StreamSet）是 Borges 原生的分段日志文件，里面直接存着 Kafka 原生二进制 `RecordBatch`，读取时零解码、零重组、字节完全保真。Parquet / Iceberg 只用于给 Spark、Trino、DuckDB 等分析引擎查数，绝不允许反向耦合进 Kafka 的 `Fetch` 或 `ListOffsets` 路径。
2. **全进程只有一套对象块缓存，且必须防扫描污染**：不再区分“这个缓存在这里、去重在那里”。所有从 S3 读回来的不可变字节块统一归 `ChunkCache` 管理，并发去重（Singleflight）直接内建在缓存里，并采用防扫描污染的淘汰策略，确保历史数据大回溯不会把实时热数据挤出内存。
3. **控制面权威状态全部收口进 3 节点 Raft，不引入外部协调组件**：保留自包含的 3 节点 OpenRaft（底层快照存 Redb），零外部 ZooKeeper/etcd 依赖。不仅 Topic、分区和段索引在 Raft 里，Consumer Group 的成员表、代次（Generation）、分区分配方案和静态成员也统一存进 Raft。从此 Broker 扩缩容对消费组完全透明。
4. **严格区分进程角色（Controller / Broker / Worker / Dev）**：控制面共识（`controller`）、在线协议转发与缓存（`broker`）、离线大文件整理与垃圾回收（`worker`）物理隔离，单机开发测试则通过 `dev` 模式一键内嵌启动。
5. **写层持久性关进“笼子”里**：只有写路径最底层的一个窄接口知道数据是直接写 S3、写 S3 Express、还是先写本地 WAL 再异步刷 S3。系统其余 90% 的代码（读路径、消费组、元数据、Worker、GC）永远只面对统一的逻辑偏移量和 `.bst` 对象，对本地磁盘完全无感。

---

## 第三章：模块一（读路径与缓存）——为什么要砍 Parquet 回退、统一 `ChunkCache`？

### 3.1 为什么坚决砍掉 Kafka Fetch 里的 Parquet 回退（`ColdReader`）？

**旧设计是怎么做的**：
Borges 会把多条分区的消息打包成一个 `.bst` 文件上传到 S3。旧代码里，后台 `LakehouseCompactor` 会把 `.bst` 里的消息一条条解压出来，转成列式存储的 Parquet 文件，然后**立刻把元数据里的 `.bst` 指针剪掉，并在宽限期后把原始 `.bst` 文件从 S3 删掉**。这样一来，如果某个 Kafka 消费者想从头消费历史数据，发现 `.bst` 没了，就只能触发 `ColdReader` 去 S3 拉 Parquet 文件，再把每一行数据逐条重新打包成 Kafka `RecordBatch` 返回给客户端。

**为什么这成了一个大坑**：
1. **数据保真度天然有损**：Kafka 的 `RecordBatch` 里不仅有 key、value、timestamp，还有压缩格式、Header、ProducerId、Epoch、Sequence、事务标记、CRC 校验等大量协议元信息。转成只有 5 列（partition/offset/timestamp/key/value）的 Parquet 再拼回 Kafka 格式，大量元信息丢失，单条打包还导致网络包膨胀、CPU 飙升。
2. **冷读极其脆弱且拖慢编译**：存储核心 crate（`borges-storage`）被迫为冷读预留 `ColdReader` 钩子，Broker 必须拉入整套 Arrow + Parquet 解码依赖；一旦消费者在 `ListOffsets` 按时间戳查找，或者并发消费刚刚跨过“`.bst` 刚删、Parquet 刚写完”的边界，极易出现游标跳变或找不到数据的边界 Bug。
3. **省钱的算盘其实算反了**：S3 标准存储每 GB 每月只要约 2.3 美分，把保留期（比如 7 天）内的 `.bst` 原样留着几乎花不了多少钱；而为了省这一点存储费去维护一整套“双格式无缝切换 + 逆向重建”的复杂代码，工程成本和线上故障风险高出百倍。

**V4 的选择**：
* 彻底删除 `ColdReader` 接口以及 `borges-lakehouse` 里的 Parquet 逆向读代码。
* Lakehouse 导出变成**严格单向操作**：后台把 `.bst` 转成 Parquet 供分析引擎查询，但**绝不删除仍在 Kafka 保留期内的 `.bst` 指针**。
* Kafka 的 `Fetch` 和 `ListOffsets` 从此永远只面对原生 `.bst` 一种格式。历史冷数据如果碎片太多，由 Worker 在后台把多个小 `.bst` 合并成大 `.bst`（L0→L1 Compaction），依然是原生二进制，读取直接零拷贝返回。

### 3.2 为什么合并为防扫描污染的 `ChunkCache` + 内建 `Detached Singleflight`？

先解释两个听起来很学术、其实道理极其朴素的概念：

**概念一：什么是“防扫描污染（Scan-Resistant）”？**
旧代码里的 `WarmSegmentCache` 用的是最简单的先进先出队列（FIFO）：新读进来的数据块往队尾塞，容量满了就把队头最老的踢出去。
这在生产环境有一个经典灾难：假设有 10 个线上实时消费组正在反复读最近 5 分钟的热数据，命中率 99%。突然有个数据分析师起了一个临时任务，把 3 天前的 50 GB 历史数据从头扫一遍。这 50 GB 历史数据每个块只会被读一次，但 FIFO 缓存会傻傻地把它们全部塞进内存，瞬间把那 10 个实时消费组的热数据全部挤出缓存！于是整个集群的实时读取全部打穿到 S3，延迟瞬间暴涨。

V4 的 `ChunkCache` 采用工业界最经典且极简的 **2-Queue 分层淘汰（Probation 25% + Protected 75%）**：
* 任何新从 S3 拉回来的数据块，先进入 25% 容量的“考察区（Probation）”。
* 只有当这个数据块被**第二次访问**时，才证明它不是“只扫一遍就扔的冷数据”，这时把它晋升到 75% 容量的“保护区（Protected）”。
* 当历史回溯任务一口气扫过 50 GB 冷数据时，这些只读一次的数据块只会在 25% 的考察区里自己互相淘汰，**永远碰不到 75% 保护区里的热数据**。

**概念二：什么是“内建 Detached Singleflight（脱离调用方的并发去重）”？**
当刚扩容出一台空缓存的新 Broker，或者 20 个消费组同时读同一个冷段时，如果不做去重，这 20 个请求会同时向 S3 发 20 次一模一样的 `GET` 请求，俗称“惊群效应（Thundering Herd）”。Singleflight 的作用就是：第一个请求去 S3 拉，后面 19 个请求挂起等着蹭同一个结果。

旧代码里的 `S3Singleflight` 有一个隐蔽缺陷：它是**直接借用第一个请求自己的协程（Future）去拉 S3**的。如果第一个客户端刚好超时断开了 TCP 连接，它的协程被 Tokio 取消（Drop），正在等它结果的另外 19 个无辜客户端就会集体收到错误，然后集体重试再把 S3 打一遍！

V4 把 Singleflight 直接内建进 `ChunkCache`，并改为 **Detached（脱离式）**：
* 缓存未命中时，`ChunkCache` 自己 `tokio::spawn` 一个独立的后台拉取任务（受最大并发信号量限制）。
* 拉完后，这个独立任务直接把结果写进 `ChunkCache`，再广播唤醒所有等待者。
* 哪怕发起请求的第 1 个客户端中途断网了，后台拉取任务依然不受影响地完成，剩下 19 个客户端全部顺利拿到数据，且结果已经留在了缓存里。

**顺便回答：为什么 Phase A 里还保留着一小块 `TailCache`？**
因为在 Phase A 我们明确承诺“不影响现有 WAL 功能”。在本地 WAL 模式下，消息刚写完本地盘就回 ACK 了，此时它还没传上 S3，还没有 `(object_key, byte_offset, byte_len)` 这个 S3 地址，所以这几百毫秒还没上传的热尾仍然暂存在分区内存 `TailCache` 里；一旦上传进 S3，所有对象读与并发去重全部由统一的 `ChunkCache` 接管。

---

## 第四章：模块二（共识、元数据与消费组）——如何实现扩缩容 0 Rebalance？

### 4.1 为什么把 Consumer Group 权威状态迁入 3 节点 Raft？

**旧设计是怎么做的**：
Kafka 的消费组需要一个协调者（Group Coordinator）来记住“这个组里现在有哪几个消费者、谁分到了哪些分区、当前是第几代（Generation）”。旧代码里，每台 Broker 都在自己内存里维护了一张 `GroupCoordinator` 表，并用一致性哈希（HRW）按 `group_id` 算出归哪台 Broker 管。

**为什么这跟“云原生极速扩缩容”天生冲突**：
每次集群扩容加一台 Broker，或者缩容删一台 Broker，一致性哈希的归属表就会变化。原本归 Broker #2 管的消费组，现在变成了归 Broker #4 管。但 Broker #4 内存里是空的！于是客户端发心跳时收到 `NOT_COORDINATOR`，被迫重新 `FindCoordinator -> JoinGroup -> SyncGroup`，整个消费组全部暂停消费，做一次完整的 Rebalance。扩缩容越频繁，消费抖动越严重。

**V4 的选择**：
消费组的成员变更（Join / Leave / Sync / 心跳超时剔除）本来就是极低频的控制面操作，数据量极小（每个消费组只有几 KB）。把消费组的权威状态（成员列表、Generation、分配方案、KIP-345 静态成员 `group.instance.id`）以及 Offset 提交直接放进已经存在的 **3 节点 OpenRaft 状态机**里：
* 任何一台无状态 Broker 收到消费组请求，都只是轻量转发给 Controller（或读本地同步的轻量缓存）。
* 无论数据面 Broker 扩容 10 台还是缩容 10 台、哪怕直接 `kill -9` 某台 Broker，消费组状态在 3 节点 Raft 里纹丝不动，客户端重连到任意活着的 Broker 就能无缝继续消费，实现真正的 **扩缩容 0 Rebalance**。

### 4.2 为什么要把 4 套 `MetaStore` 合并为 1 个 `async MetaClient`，并干掉 500ms 全量 JSON 拉取？

**旧设计是怎么做的**：
为了兼容单机测试、本地磁盘持久化、多节点 Raft、以及无状态 Broker 远程访问，代码里长出了 4 套高度重复的元数据实现（`InMemoryMetaStore`、`RedbMetaStore`、`NetworkRaftMetaStore`、`StatelessClusterMetaStore`）。而且 `MetaStore` trait 被定义成了同步阻塞接口（为了迁就最早的同步 Redb），导致异步网络 RPC 不得不在里面各种 `block_in_place` 和手写重试循环。
更糟糕的是，无状态 Broker 为了跟上集群元数据变化，后台起了一个死循环，**每 500 毫秒调用一次 `GetState` 把整个集群所有 Topic、所有分区、所有历史段索引打包成一整份 JSON 全部拉回来覆盖本地**。一旦集群有几千个分区、几十万个段，每半秒一次全量序列化会直接把 Controller 内存和网卡打满。

**V4 的选择**：
* 对外收口为唯一的异步 `MetaClient` 接口：单机 `dev` 模式直连进程内状态机，分布式模式通过长连接 RPC 访问 3 节点 Controller，内部统一处理 Leader 重定向与退避重试。
* 用基于单调递增版本号（`meta_revision`）的 **增量 `WatchDelta` 长轮询** 替代 500ms 全量 JSON 拉取：平时 Controller 有变更时只推那几百字节的增量事件（比如新增一个 Topic、某分区追加了一个段）；只有当某个 Broker 掉线太久落后超过窗口时，才回退做一次快照全量同步。

---

## 第五章：模块三（Lakehouse、Compaction 与统一 GC）——解放 Raft Leader

### 5.1 为什么必须抽出独立的无状态 `worker` 进程？

**旧设计是怎么做的**：
后台的 Parquet 导出、分段清理和 S3 垃圾回收直接作为后台协程跑在 Raft Controller 进程里，通过 `if is_raft_leader()` 来保证集群里只有一个节点在干活。

**为什么这是生产环境大忌**：
Raft Leader 是整个集群的心脏，负责处理所有元数据写入、心跳和任期维护。一旦它在同一个进程里开始把几百 MB 的 `.bst` 文件拉下来解压、转 Parquet、做 Zstd 压缩，很容易把 CPU、内存带宽或磁盘 IO 吃满，导致 Raft 心跳超时，进而触发**不必要的集群选主抖动（Leader Flapping）**。

**V4 的选择**：
把所有离线重体力活全部移出 Controller，交给独立的无状态 `worker` 进程（可部署 1 个或多个，通过 Controller 上的轻量租约认领任务）：
1. **L0 → L1 原生 `.bst` Compaction**：在线写入为了压低延迟，每隔几十毫秒就会往 S3 刷一个较小的 L0 `.bst` 对象（几百 KB 到几 MB）。长期累积下来，消费者读历史数据时可能要发几千次小 S3 GET。`worker` 会在后台把同一分区连续的多个 L0 小对象，直接按二进制原样拼接成一个 64~256 MiB 的 L1 大 `.bst` 对象，再通过一次原子 Raft 提交替换索引区间。
2. **单向标准 Apache Iceberg v2 导出**：废弃之前自研的 `current.snapshot.json` 私有格式，直接按开源标准 Apache Iceberg v2 规范写出 Manifest 与 Parquet 数据文件，让 Spark、Trino、DuckDB、DataFusion 零插件直接查数。
3. **统一逻辑 `upload_epoch` 垃圾回收（GC）**：旧代码里存在两套容易打架的清理逻辑（一套基于两阶段墓碑表删已合并段，一套基于文件名时间戳扫孤儿对象）。V4 统一为一个极其简单的数学不变量：每个上传到 S3 的 `.bst` 对象都在创建时绑定一个来自 Controller 的单调递增逻辑号 `upload_epoch`。任何 S3 对象只要同时满足两个条件——**(a) 不再被当前权威元数据引用**，且 **(b) 它的 `upload_epoch` 小于当前所有活跃写入租约的最小安全水位 `safe_gc_epoch`**——就可以被 `worker` 安全删除。一套极简逻辑同时通杀“Compaction 替换后的老小文件”、“Retention 过期文件”、“Topic 删除残留文件”以及“Broker 写完 S3 还没来得及提交 Raft 就崩溃留下的孤儿文件”。

---

## 第六章：模块四（写路径与低延迟路线）——为什么不赌单一延迟方案？

在讨论简化架构时，有一个非常现实的产品权衡：**如果只支持标准 S3，Produce 到 Consume 的端到端延迟大约是 40~80ms（激进调优到 5ms 攒批 + Hedged PUT 也要 25~35ms）。这够用吗？**

先区分两种常被混淆的延迟：
* **热尾 Consume 延迟本身已经很快（`< 1~2 ms`，0 次 S3 GET）**：写入完成时数据会顺手写进 Broker 的内存缓存（Write-Through），配合 Soft-Affinity 路由和内存 `watch` 唤醒，消费者追最新消息根本不走 S3。
* **真正的瓶颈在 Produce 确认以及 Produce→Consume 端到端延迟**：因为消息必须“持久化提交”后才能对消费者可见，标准 S3 一次 PUT 的网络往返（RTT）就是物理下限。

对于日志收集、可观测性、AI 训练数据管道、异步事件总线，25~80ms 完全没有问题；但对于在线交易、实时风控、低延迟 RPC、实时数据库 CDC，几十毫秒确实太高。

业界把云原生消息队列的端到端延迟压到 `< 20ms` 甚至 `< 5ms`，一共有 4 条成熟路线，各有明确的物理代价：

| 路线 | 典型 E2E 延迟 (P50) | 数据持久性 (RPO) | 架构与代码复杂度 | 极速扩缩容体验 | 典型代表与核心取舍 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **路线 1：纯 S3 架构 + S3 Express One Zone / GCS Rapid**（可选多 AZ 2/3 Quorum） | **10~20 ms** | **RPO = 0** | **极低**（几乎 0 额外代码） | **满分**（100% 无状态、无 Leader、0 Drain） | **WarpStream 路线**。利用云厂商的高速对象存储，彻底绕开全部 4 个 WAL 物理难题，能覆盖约 95% 的流式业务。 |
| **路线 2：共享云盘 WAL（AWS EBS Multi-Attach / GCP Regional PD）** | **2~5 ms** | **单机故障 RPO = 0** | **中等**（云盘挂载、Fencing、重放，绑定云厂商） | **好**（秒级切换云盘归属） | **AutoMQ 路线**。把 WAL 写在云厂商底层的三副本块存储上，不需要自己写跨机复制协议，是强需求 `<5ms` 且不丢数据时的最优解。 |
| **路线 3：双节点热尾复制（Kafka-lite）** | **2~5 ms** | **跨 AZ RPO = 0** | **极高**（重造 Kafka ISR + 跨 AZ 流量费） | **差** | **三方明确否决**。一旦自建跨机复制，云原生 S3 架构省跨 AZ 流量费、免运维的核心优势就荡然无存。 |
| **路线 4：极简本地 Append-Only WAL**（去掉复杂 O_DIRECT 环形池） | **1~5 ms** | **RPO > 0**（本地盘坏丢热尾） | **低~中**（需保留 Leader/Lease/Drain） | **一般**（缩容需 Drain） | 适合追求极致低延迟、且允许单机磁盘物理损毁丢最近几百毫秒数据的场景；**必须明确标为 `durability=local`（类比 Kafka `acks=1`），绝不可伪装成 `acks=all`**。 |

### V4 的务实定案：把写路径关进 `CommitBackend` 笼子里

V4 不在今天盲目押宝某一条路线，而是在 Phase A 砍掉 70% 非 WAL 复杂度之后，在 Phase B 把写路径收口为一个极薄的 **`CommitBackend` 接口**（只对外暴露 `visible_offset` 可见偏移量和 `uploaded_offset` 已入对象存储偏移量）：

1. **核心默认跑纯 S3-Native**：标准 S3 开箱即用，换一个高速 Bucket Endpoint 即可零代码享受 **路线 1（S3 Express One Zone / GCS Rapid，10~20ms、RPO=0、完全无状态）**。
2. **保留 `<5ms` 扩展口**：如果实测和真实业务场景确实要求 `<5ms`，再在 `CommitBackend` 这个笼子里面按需选择保留**路线 4（瘦身后的极简 Append-Only WAL，显式标注 `acks=1`）**，或者接入**路线 2（共享云盘 WAL）**。无论笼子里换哪种后端，读路径、缓存、消费组、元数据和 Worker **一行代码都不用改**。

---

## 第七章：分阶段原子实施路线图与验收门禁

为了保证重构过程零失控、不引入回归，每个子步骤拆成独立的小粒度原子 Commit，且每一步都必须通过全量单元测试（含确定性仿真测试 DST / BMC）、`clippy -D warnings` 与静态护栏检查。

### Phase A：不影响现有 WAL 功能的无条件瘦身（已落地）
* **A1（已完成 `a56dfd5`）**：移除 Kafka Fetch 路径中的 `ColdReader` Parquet 回退，让 `borges-lakehouse` 成为纯单向导出器，不再删除保留期内的 `.bst` 分段。
* **A2（已完成 `0926b7d`）**：用单一防扫描污染 2-Queue `ChunkCache`（内建 Detached Singleflight）替换分散的 `WarmSegmentCache` + `S3Singleflight`。
* **A3（已完成 `141b9cb`、`d6656fd`）**：将 Consumer Group 权威状态（成员、Generation、Assignment、KIP-345 静态成员）迁入 3 节点 OpenRaft 状态机，`GroupCoordinator` 懒加载并持久化，实现扩缩容与故障切换 0 Rebalance。
* **A4（核心已完成 `49e3e78`、`97ef62c`）**：为 `GetState` 增加 `known_last_applied` 版本号门控（`StateUnchanged` 跳过无变更全量 JSON 传输），并为并发启动选主窗口加上 15 秒 `register_self` 重试保护；后续可进一步收口 `async MetaClient` 抽象。
* **A5（核心已完成 `210dc50`、`1db4cba`）**：解除 `serve` 进程无条件起 `LakehouseCompactor` 线程池的耦合，提供独立无状态 `borges-broker worker`（含原生 AWS S3 与 `--once` 模式）并修复 `DeleteTopics` 透传 `--gc-grace-secs`；后续可在 `worker` 中继续补齐 L0→L1 `.bst` Compaction 与标准 Apache Iceberg v2 输出。

### Phase B：写路径 `CommitBackend` 抽象与延迟优化（已落地）
* **B1（已完成 `0bd906f`）**：抽出极薄零分配 `CommitBackend` 笼子（`S3Native` / `LocalWal`），将写路径持久层与 `PartitionActor` 及系统其余模块物理隔离。
* **B2（已完成 `91ea05e`）**：在 `StreamsetFlusher` 中实现可选 Hedged S3 PUT（`--s3-hedge-put-ms`），向同一不可变 `.bst` 对象键对冲长尾慢写，零孤儿对象且正常路径零额外 PUT 费用。
* **B3（已完成 `c2c6448`）**：移除死 `WalMode::IoUring` 与每分片后台预分配线程（改为按需懒打开 `SegmentRing`），并在 CLI/日志中显式标注 `--ack wal/local` 为 `durability=local (acks=1 semantics)`。

### 里程碑验收门禁
1. **每次原子 Commit**：`cargo test --workspace` 全绿、`rustfmt --edition 2024 --check`、`cargo clippy --all-targets -- -D warnings`、`./scripts/lint_invariants.sh` 全绿。
2. **阶段实网验收（A1~A2、A3~A4、A5 三个节点）**：在真实多节点环境下复跑 3 节点 Chaos E2E、Autoscale 扩缩容 E2E、多 Broker CG & GC E2E 以及 `franz-go` 154 项协议一致性测试，确保容错与兼容性零退化。
