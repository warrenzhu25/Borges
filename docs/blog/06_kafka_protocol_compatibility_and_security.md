# 第六篇：兼容真实 Kafka 生态的坑与防线：协议边界、SASL/TLS、Topic 级 ACL 与解压炸弹防护

“兼容 Kafka 协议”是市面上最容易说出口、也最容易在真实业务上线第一天翻车的承诺。

很多自研流存储引擎自己写个 Demo 跑通 `Produce` 和 `Fetch` 就宣布兼容 Kafka 了，结果客户一接上真实的 `franz-go`、`librdkafka`、`kcat` 或 Java `kafka-clients`，五分钟之内就会撞上各种莫名其妙的超时、断连、死循环重试或静默错位。

这一篇记录我们在用真实客户端和 **Apache Kafka 4.0.0 KRaft 差分测试** 反复拷打 Borges 之后，踩过的所有协议边界深坑，以及我们在生产安全防线上做出的全部加固。

---

## 一、真实 Kafka 客户端最容易踩穿的 7 个协议细节

1. **`Produce(acks=0)` 绝不能回写任何字节**
   - 不少实现以为 `acks=0` 只是“不刷盘就回个 OK”。错！根据 Kafka 线协议规范，当 `acks == 0` 时客户端根本不会去读响应帧；如果服务端多写了一个响应包，客户端下一条请求的响应解析就会彻底错位，直接把整条 TCP 连接撕裂！
   - Borges 在 `finish_produce_request` 中严格对 `acks == 0` 返回空 `Bytes::new()`，写循环检测到空字节完全跳过 `write_all`，同时依然保证单连接上排在它后面的 `acks=1` 请求按序落盘并正确回包。
2. **KIP-511 `ApiVersions` 降级协商**
   - 现代客户端（如 `franz-go`、Kafka 4.x CLI）建连后第一帧往往发 `ApiVersions v4`。如果服务端只支持到 `v3` 而直接把连接断了，客户端会直接报错退出。
   - 按照 KIP-511 规范，收到高于支持版本的 `ApiVersions` 请求时，必须用 **v0 格式** 回复错误码 `35 (UNSUPPORTED_VERSION)` 并附带服务端支持的 `api_keys` 列表，客户端拿到后会在同一条连接上无缝降级到 `v3` 继续工作。
3. **`OffsetFetch(topics=null)` 的全量枚举语义**
   - 很多客户端（特别是 `franz-go` 和 Kafka CLI 查看消费组进度）会传 `topics = null` 来一次性查询某个 Consumer Group 提交过的所有 Topic 分区位点。如果只按传入数组遍历就会返回空，导致消费组进度监控全瞎。我们在全部 `MetaStore` 实现里补齐了全量 Group Offset 枚举。
4. **五种压缩编解码器与不可重试错误码映射**
   - 真实生产流量混合着 None、Gzip、Snappy、LZ4、Zstd 五种压缩格式。我们在 `crates/borges-proto` 中完整支持了全部 5 种编解码器的端到端往返与重压缩。
   - 更关键的是**错误码分类**：如果客户端发来超大消息或损坏压缩包，服务端千万不能笼统返回 `-1 (UNKNOWN_SERVER_ERROR)` 或 `7 (REQUEST_TIMED_OUT)`，否则客户端会触发无限重试风暴把集群打死！Borges 精确映射了非重试错误码：`10 (MESSAGE_TOO_LARGE)`、`76 (UNSUPPORTED_COMPRESSION_TYPE)`、`45 (OUT_OF_ORDER_SEQUENCE_NUMBER)`、`47 (INVALID_PRODUCER_EPOCH)`，以及可重试并触发元数据刷新的 `6 (NOT_LEADER_OR_FOLLOWER)` 和 `16 (NOT_COORDINATOR)`。
5. **诚实的 `DescribeConfigs` 与 `IncrementalAlterConfigs`**
   - 早期我们遇到一些运维工具会查或改 Topic 的 `retention.ms`、`cleanup.policy` 等配置。Borges 现在对支持的配置项真实持久化并生效（支持 `SET` 和 `DELETE` 操作），绝不做表面返回 OK 实际丢弃的假实现。
6. **`CreateTopics` 的 `validate_only` 与合法 Topic 名校验**
   - 严格校验 Topic 名称格式（长度 1–249，仅允许 `[a-zA-Z0-9._-]`，禁止 `.` 和 `..` 防止对象存储路径穿越），支持 `validate_only = true` 干跑检查，并且仅允许管理员权限或显式开启策略时通过 `Metadata` 自动建 Topic，防止拼错名字的客户端把集群塞满垃圾 Topic。
7. **`CreatePartitions` 与 `DeleteTopic` 的元数据清理**
   - 删除 Topic 时，控制面状态机会同步清理对应的 `consumer_offsets`（通过 `SmDelta.deleted_offsets` 持久化传播），防止重建同名 Topic 时意外继承到已删除历史 Topic 的旧消费位点！

---

## 二、安全与抗滥用防线：从 TLS/SASL 到 Topic 级 ACL 与解压炸弹拦截

把一个用 Rust 写的网络服务直接暴露到生产内网甚至公网，协议能跑通只是及格线，**抗畸形报文、防资源耗尽、防越权访问**才是生产级底线。Borges 在 `crates/borges-broker/src/security.rs` 和 `crates/borges-proto` 中构筑了五道纵深防线：

1. **TLS 传输加密 + 10 秒握手超时 + 监听器弹性容错**
   - 支持配置 `--tls-cert` / `--tls-key` 强制 TLS 加密，明文连接直接拒绝；
   - TLS 握手加上严格的 **10 秒超时**，防止 Slowloris 类慢连接攻击长期占住协程；
   - `listener.accept()` 遇到临时系统错误（如 `EMFILE` / 连接重置）时记录日志并短暂退避，绝不让整个 Broker 进程退出；
   - 同时通过 `--max-connections` 信号量严格控制最大并发连接数，连接关闭时通过 RAII 守卫确保计数与许可 100% 归还。
2. **SASL/PLAIN 认证 + 密文脱敏 + 明文告警**
   - 支持从独立的权限文件加载凭据（`--sasl-users-file`，逐行解析，安全兼容密码中包含逗号的复杂口令），解析出错时**严格脱敏，绝不在日志或报错里回显任何密码明文**；
   - 严格校验 SASL `authzid`（拒绝伪造代理身份）；
   - 如果开启了 `--sasl-users` 却没有配置 TLS，Broker 启动时会打印醒目的 `WARN` 安全告警，提醒运维避免凭据在网络明文传输。
3. **认证前 512 KiB 帧上限（Pre-Auth Frame Cap）**
   - 在客户端完成 SASL 认证之前，单帧大小被死死限制在 **512 KiB** 以内（而不是认证后的大包上限），彻底堵死未认证攻击者发一个声明 100 MiB 的假包就把 Broker 内存打爆的 DoS 向量。
4. **集群管理 ACL 与 Topic 级 Read/Write ACL（`--sasl-acls`）**
   - 管理类操作（`CreateTopics`、`DeleteTopics`、`CreatePartitions`、`IncrementalAlterConfigs`、`DeleteGroups`）受管理员 ACL 保护，非管理员返回 `31 (CLUSTER_AUTHORIZATION_FAILED)`；
   - 数据面支持细粒度 Topic 级读写权限控制：`--sasl-acls "alice:rw:orders-*,bob:r:orders-*,carol:w:logs-*"`（支持 `r` / `w` / `rw` 权限以及 `*` 前缀通配符）。越权写入 `Produce` 或越权读取 `Fetch` / `ListOffsets` 时，精准返回标准 Kafka 错误码 **`29 (TOPIC_AUTHORIZATION_FAILED)`**。
5. **64 MiB 解压炸弹拦截 + 5,000 次畸形帧 Fuzz 免疫**
   - 攻击者可以构造一个只有不到 300 KiB 的合法 Gzip 压缩包，里面塞满 66 MiB 的零字节（Zip Bomb）。如果服务端盲目 `read_to_end` 解压，几百 KiB 流量就能瞬间吃光几百 MiB 内存。
   - Borges 在 `crates/borges-proto` 的所有解压路径上实施了流式 **64 MiB 硬上限**，超出立刻中止解压并安全拒绝。我们在单元测试中固化了 `fuzz_5000_randomized_malformed_frames_and_decompression_bomb_never_panic`：每次 CI 都会跑 5,000 次随机截断、位翻转、非法头部的畸形帧 Fuzz 外加真实 66 MiB Gzip 解压炸弹验证，确保零 panic、零 OOM。
