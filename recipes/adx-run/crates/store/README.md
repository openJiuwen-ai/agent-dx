# Agent 产品状态存储

`AgentState` 保存不可变 Template、AliasConfig 和 AgentBinding 元数据；`Repository` 提供原子条件持久化。生产使用 Redis，`test-memory` 仅供显式启用的测试，不作为故障降级存储。

每个排队请求在入口只注册一次本地通知，重试和分页期间共用该通知。每个活跃池由一个本地任务批量续租；准入以 Redis 中的 FIFO 顺序为准。

Run Ingress 使用独立的 AgentState 连接执行共享请求的准入和结算。会话、排队记录、成员并发和收据采用与 Activator 相同的条件事务。Redis 的 `service-waiters` 键空间通知用于唤醒容量计算，Activator 按池合并事件，定期分页复查。每页最多 32 个池，单副本最多并行处理 8 个池，同一池在本副本内串行处理。Run Ingress 订阅 `service-member` 的变更唤醒本地队首，并定期复查队列。

每个 Run Ingress 最多缓存 1024 个池和版本组合的候选分页游标。游标仅用于选择下一页起点，读取成员和提交事务时不持有游标锁。准入冲突后重新读取权威状态，由同一 Redis CAS 校验池、队列、会话、收据和成员版本。

TTL 为 0 的请求成功准入后，Session 进入 `closing` 并撤销同一 Session 的排队请求。最后一个在途请求结算时，Store 原子删除映射与活跃索引并更新成员计数。相同 Session ID 可随新请求 ID 立即重新准入，已结算收据独立保留 24 小时。

共享成员的 Binding 使用 `service-binding`，不进入普通 Binding 的分页、灰度桶或重建扫描。Run 保留 `pool-<UUID>` 和对应的 `adx-pool-<UUID>`，禁止通过普通 Binding 或实例直连绕过共享准入。

故障成员隔离且转发结清后，Store 删除旧会话映射与活跃索引，更新成员计数并解除等待请求的旧成员约束。成员排空进入 `deleting` 时，同一事务归还服务名额。对已发起创建的成员，Activator 复用普通 Binding 的幂等删除流程。明确删除成功或 DELETE 返回 NotFound 后，释放卷和快照关联，再按原成员身份清理记录。删除结果未知时保留记录重试。详见[共享池说明](../../reference.md)。

AgentState 为不可变模板提供最多 1024 条 FIFO 本地缓存，键包括 tenant/name/version；克隆 AgentState 共享该缓存，同键在途加载合并。不存在和错误结果不缓存，模板发布仍执行原权威条件写。AgentBinding 查询始终访问 Repository，不使用模板缓存作为存储故障降级；Activator 自身可缓存已验证的成功激活绑定，见 [Activator](../../activator/README.md#激活缓存)。

AgentBinding scope 包含 tenant、template、template_ref、binding_id。template_ref 是 version 或 alias 的显式引用。首次条件写提交 generation 和 current（真实 version、environment_id），并发创建返回胜出的同一记录。产品 Active/Deleting 不代表 Environment 运行状态。删除在平台确认 Deleted 或明确返回 NotFound 后按 revision 条件清理Binding 及其 parameters，旧 generation 的清理不能影响同名新环境；超时、鉴权失败和未知结果不触发最终清理。

每条记录使用 UUID revision。事务先检查全部条件再修改；不持久化 Environment 运行状态或操作流水。

查询索引 `binding-index:{shard}` 是整个命名空间共享的 250 个 ZSET，成员为完整记录键，score 为 0。Alias 另按 `binding-bucket:{A}:{bucket}` 保存 1,000 个 SET，成员为原始 binding_id。固定版本只写查询索引。首个成员写入时建键，最后一个成员移除后自动回收。创建和最终删除在 Lua CAS 中维护索引，原地更新不改索引，Deleting 仍可见。

列表按分片号和片内键排序，Lua 每次探测至多 32 片，再 MGET 选中的正文。并发删除可触发补读。列表和后台扫描共用独立命令连接和并发预算。分页令牌在升级后失效。

连接仅执行 PING，不读写 schema 标记，不自动补建索引。存量库切换前必须停写，从 Binding 正文离线重建，见[升级步骤](../../deploy/helm/README.md#存量-binding-索引升级)。

`OutcomeUnknown` 可能已经提交。调用方读取原身份，不能换一个 Environment ID 绕过未知结果。Redis 断线后允许重新连接，不能自动重放结果未知的写入。

## Redis 配置

- 独立 `adx:v2:<namespace>:` 命名空间，不访问 Platform 私有键。
- 单一权威写入端点，不承诺 Redis Cluster 跨 slot 事务。
- 连接建立和命令响应使用 Repository 配置的超时预算；不使用 Redis 客户端隐含的较短默认值。准入、重连和命令执行仍受同一次操作的外层 deadline 约束。
- 持久化和故障切换配置决定确认写入的可靠性，Lua 原子性不等于异步复制零丢失。
- 元数据需要 PING、GET、MGET、SET、EVAL、TYPE、DEL。在线索引需要 ZADD、ZREM、ZSCORE、ZRANGEBYLEX、SADD、SREM、SSCAN。管理目录的范围枚举和索引分页使用后台连接和并发预算。目录还需要 SCAN。离线工具另需 SCARD、ZCARD、SISMEMBER，清理使用 UNLINK。
- 单事务最多 128 个条件、CAS 最多 32 次，具体上限见 core/limits.rs。

完整引用下的 Binding 分页复用分片索引。每次脚本最多访问 32 个分片，达到页面大小加一条后停止，再通过 MGET 读取记录。稀疏或空引用可能需要检查全部 250 个分片。完整 Binding 标识或精确的模板版本可用 GET 直接读取。

模板、别名、非精确版本列表和跨引用或按实际版本筛选的 Binding 列表仍使用 SCAN。跨引用按完整 Binding ID 查询时，MATCH 同时限定可用前缀和编码后的 ID 后缀。这样只读匹配记录的值，SCAN 仍需遍历键空间。键名去重后先按查询条件和游标选页，模板只取本页各模板的最新版本。普通范围查询仅对本页键执行一次 MGET，空页无需读取正文。按实际版本筛选时需检查候选 Binding 的 current 和 secondary，每批最多读取 100 条，只保留本页记录并统计匹配总数。遇到空值时，单批额外执行一次 EVAL，仅对缺失项在 Redis 内部用 GET 区分并发删除与类型错误。并发删除可能使返回条数少于选页时的统计。

每个 AgentState 最多保留最近一次可分页枚举的键名。携带游标、查询范围相同且在 10 秒内命中时，跳过 SCAN，仍从 Redis 读取本页记录。首屏始终重新枚举。超时、跨副本或其他范围替换后重新枚举。

枚举最多保留 100,000 个不同键，去掉命名空间后的键名合计不超过 32 MiB。超限返回参数错误，请缩小查询范围。SCAN 循环的总时限取 10 秒和 Redis 命令超时的较大值，各命令仍有独立超时，上层调用也受请求截止时间约束。

```sh
make -C recipes/adx-run test
ADX_AGENT_TEST_REDIS_URL=redis://127.0.0.1:6379/0 \
  cargo test --manifest-path recipes/adx-run/Cargo.toml --locked -p adx-agent-store --tests -- --ignored --nocapture --test-threads=1
```

真实测试仅使用一次性数据库；连接恢复用例会关闭该数据库的普通连接。测试使用独立 namespace，但会留下记录。

### 共享池准入负载测试

在仓库根目录设置 `ADX_AGENT_TEST_REDIS_URL` 指向一次性 Redis，启用 `notify-keyspace-events` 的 `K$g` 事件后执行以下命令。

```sh
cargo test --manifest-path recipes/adx-run/Cargo.toml --locked -p adx-agent-gateway --lib two_ingresses_admit_distinct_sessions_under_load -- --ignored --nocapture --test-threads=1
```

测试使用 1000 个 Ready 成员，单成员并发上限为 1。进程内两个 Ingress 交替提交 128 个不同的新 Session，最多同时执行 8 个请求。测试保留全部准入占用，检查 128 个 Session 分别绑定到不同成员。P95 和 P99 从 `prepare_agent_data` 开始计时，到请求取得 `PreparedSession` 为止，包含请求解析、认证和准入，不包含网络传输或业务执行。

## Activator 注册目录

`RedisRegistry` 使用相同 namespace 下独立的 `activators:leases`（ZSET）和 `activators:records`（HASH）。注册/续租通过 Lua 原子更新，score 为 Redis TIME 得到的服务端到期毫秒；每个活跃 ID 绑定进程 incarnation，旧 incarnation 不得修改新租约。最多 4096 个活跃成员；续租时清理过期记录，发现查询仅返回未过期成员，不扫描产品元数据。

Gateway 的发现客户端延迟建立独立连接，不执行 schema 初始化，也不访问 Template/AgentBinding；发现错误不覆盖已有本地快照。注册目录需要 EVAL、TIME、HGET/HSET/HDEL、ZADD/ZREM/ZCARD/ZSCORE/ZRANGEBYSCORE/ZREMRANGEBYSCORE。部署可将 Gateway Redis 凭据限制在注册键及读取所需命令；注册写入凭据仅提供给 Activator。

parameters 与 Binding 在同一条件写中持久化，当前使用明文。并发创建返回已落库的胜出记录，不比较不同调用方的参数。已存在 Binding 的新输入是否忽略由上层共享激活流程控制；存储层不参与模型配置解释、凭据加解密或 Environment 状态管理。

## Alias 与两 Env 引用

AliasConfig 保存最新版本权重及有序 rules。Store 外壳中的 revision 和 previous_revision 用于 CAS 和检查增量是否连续。仅允许引用已发布版本，seed 不可变。首次创建省略 expected_revision，更新提供上次读取的 revision，冲突后重读。

AgentBinding 的 current 与 secondary 在同一记录内原子更新。prepare_binding 先保存候选实际 ID；switch_current 同时检查最新 Alias revision、Binding generation/Active 及准备引用，交换 current 并将旧引用标为 retiring；clear_secondary 只清除调用方已确认清理的同一引用。版本选择已匹配时仍需处理 secondary。Volume ID/UID 在平台创建前按同一 Binding 生命周期固定。

后台只枚举当前负责分片，每页最多 128 条。权重变更仅扫描目标变化的桶，规则变更点查或按前缀查范围。增量基线不完整时补扫对应 Alias。无周期全量扫描。

通知使用独立 Pub/Sub 连接订阅 `__keyspace@<db>__:adx:v2:<namespace>:{alias,binding}:*`，仅作唤醒信号，不保存消息流水。先确认订阅再扫描；断线重连补读最新状态。部署需启用 `notify-keyspace-events 'K$g'`（或包含这些事件的更大集合），并授权 Activator `CONFIG GET notify-keyspace-events`、PSUBSCRIBE。库检查配置但不修改 Redis；配置不满足时拒绝启用收敛。


模板发布接收 TemplateDraft，不接受调用方指定版本。`template-sequence:[tenant,name]` Record 保存最后分配的 u64；序号推进与不可变模板写入在同一 CAS 事务中提交，多个 Activator 不共享进程内计数器。每次成功发布分配一个新版本，即使内容相同；未知写入结果不自动重放。序号耗尽或未初始化序列与既有记录冲突时返回 Conflict，不扫描、重编号或迁移旧记录。运维必须在旧数据切换前保存既有最大编号及转换映射，并初始化序列；删除模板数据时也不得丢弃该高水位。


`AgentBinding.creation_attempts`按仍被current/secondary引用的Env ID保存创建请求元数据：`number`、`retry_after_unix_ms`和`backoff_seconds`，缺省为空。首次尝试序号为0；仅上层确认分配前取消时CAS增加序号。旧Env仍活跃的观察只推进退避时间，不改序号。退避为5→10→20→40→60秒封顶；相同原尝试的并发更新只提交一次。记录不保存Platform生命周期、占用快照或历史流水；退休引用清理时移除对应元数据。未知提交仍读回同一Binding，不能盲目重复递增。

Run the optional two-client admission load test from `recipes/adx-run` with
`ADX_AGENT_TEST_REDIS_URL` pointing to a disposable Redis instance.

```sh
cargo test -p adx-agent-store --all-features --test service_session admission_load_across_two_ingress_clients -- --ignored --nocapture
```
