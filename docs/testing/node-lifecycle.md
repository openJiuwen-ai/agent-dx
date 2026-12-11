# adxlet 生命周期与降级

adxlet 拥有实例串行状态机。Coordinator 提供归属校验、Redis 持久化和路由发布；暂停等节点操作由 API Server 缓存命中后直达节点；手动恢复与 Ingress 流量唤醒统一调用 Coordinator `EnsureRunning`。

快照目录的发布、查询、删除、巡检和回收等待存储时，不持有 Coordinator 全局调度状态锁，避免慢元数据操作阻塞正常心跳。发布在读取归属后，仍由同一 Redis CAS 比较 epoch、原始 Environment 记录和 `node-session` 标记；节点替换或源实例变化会拒绝迟到的发布。同一 artifact 的发布单独串行，避免两个快照 ID 重复认领。回收已消费的输入引用时，也比较原始持久归属，防止扫描后实例更新或重建导致误释放。

调度恢复检查通过独立的原子标记判断 inspection inventory 是否已初始化，避免仅检查就绪状态也排在元数据写锁后。目录内容仍等待原锁，不能读取未提交视图；写入失败或取消时，guard 释放会关闭标记并要求权威恢复。

`rpc::snapshot_publication_tests` 使用私有真实 Redis 暂停写入，同时提交目录读取、删除、节点巡检和 GC，验证普通心跳仍能完成；并覆盖持久节点会话替换及相同 artifact 的并发发布。RPC 快照回归继续校验租户隔离、失效源实例、引用保留和物理回收确认。

## 运行策略

`EnvironmentSpec.lifecycle` 包含 `idle_timeout_seconds`、`idle_action`（默认 delete）、可选 `pause` 和可选 `restart`。HTTP 对应 `idleTimeoutSeconds`、`idleAction`、`pauseOptions`、`restartPolicy`；Python SDK 对应 `idle_timeout`、`IdleAction`、`PausePolicy`、`RestartPolicy`。自动和手动暂停后的鉴权业务流量均可唤醒，无需额外开关。

- 空闲超时为 0 时不回收。启用后，运行实例的 Execd 活跃客户端请求数与 Relay 流计数必须同时为 0，且活动版本在整个空闲窗口内未改变。后台命令仍计入 Execd 状态与活动版本，但客户端退出后不会仅因命令仍运行而阻止回收。观测断流或活动版本改变会重置窗口。adxlet 默认执行删除；`idle_action=pause` 在同一窗口结束后进入自动暂停，要求正数空闲超时和可用的 checkpoint 能力。
- RuntimeDriver 确认执行退出后，节点先退役路由、确认旧执行清理，再标记 Failed。启用重启时，按照指数退避和累计重试上限重新申请本机资源，并分配新的执行 ID，Environment ID 与归属代次保持。
- `restart_attempts` 和 `restart_pending` 随实例结果写入 Redis／降级日志。进程重启不重置次数。显式删除取消重启。清理未确认时保留资源，禁止启动替代执行。
- 可配置 `execd_health_failure_threshold`；省略时不以健康探测失败触发重启。控制流持续不可用达到重连窗口后，仍须先确认旧执行清理。明确健康探针失败由 Execd 主动上报。
- 初次 Start 失败、超时或应答丢失均判定创建 Failed；不会触发运行中退出的自动重启策略。创建进入 Failed 即释放资源预留并提交结果；清理失败或超时不阻止释放。Failed 控制器继续清理残留及迟到执行，不转成 Running。节点重启按权威目录对账。

## 权威记录对账与事件驱动

Coordinator 在启动或异常写入恢复时从 Redis 加载状态。Environment 变更提交后更新内存记录；快照与执行引用的提交同步更新 inspection 缓存。`InspectNode` 从这些缓存构建完整目录，正常读取不访问 Redis。写入结果不确定或被取消时使相关缓存失效，恢复成功后再服务目录。

Environment 记录目录同时维护按 node_id 分组的共享记录。`InspectNode` 在身份检查期间只取得本节点的记录句柄和目录变化标记，释放 State 后转换响应；返回前再次核对任期、恢复代次、连接、session、存储连接代次及节点成员变化。构造响应期间已捕获记录的归属变化会要求重新查询；捕获之后的正常新分配保留既有对账语义。索引迁移同步移除旧节点成员并加入新节点，启动与权威恢复发布完整替换。共享制品引用与 Snapshot/hold 的读取仍有全局扫描成本，不能把节点记录索引的复杂度当成整个 `InspectNode` 的复杂度。接口、锁顺序及测试见[节点成员索引](node-index.md)。

后台待恢复意图扫描和失联休眠对象的到期扫描也从 Coordinator 已提交缓存选择候选；具体恢复、退役仍通过 Redis CAS 校验和持久化。恢复意图或退役写入被取消、结果不确定时，先重载权威记录，再继续缓存扫描。

心跳由单一上报任务串行发送，独占注册请求和 `heartbeat_sequence`；它使用独立的 gRPC 客户端句柄，不等待 runtime inventory、`InspectNode` 或实例恢复。每次只复制最近发布的容量、运行时能力和压力观测，单个 RPC 保留超时，不产生重叠的上报。`report_interval_seconds` 的默认行为与节点失效时限保持不变。

首次权威恢复和资源账本准备完成前，上报保持 reconciling 且不接纳新分配；第一阶段恢复完成后可在后续心跳开放准入，完整核对完成时立即请求上报。正常周期对账保留已验证的健康准入，InspectNode 查询失败留待后续重试。发现地址切换只替换上报客户端；成功上报或查询返回的新 Coordinator epoch 只推进观测值，同一有效节点会话继续接单。注册上报返回 FailedPrecondition 时沿用会话失效处理，关闭新分配并要求重新握手；旧代次的核对结果不能开放准入。上报任务随进程服务运行，Relay drain 期间继续保活；服务结束时取消上报，再按退出意图执行 unregister，Preserve 不发送 unregister。

注册响应中的升级隔离指令先关闭新执行入口，再等待已经接纳的执行结束。该等待由上报任务持续推进，期间心跳继续发送；重复指令共享同一次完成结果，对账握手等待隔离真正完成后才继续。RPC 超时只约束网络请求，不取消本地隔离等待。对账定时器使用 Skip：慢对账之后跳过积压的触发次数，按正常周期继续。

ADXlet 启动或节点会话重新接管时，在准入屏障内排空已接纳的生命周期操作，并执行一次运行时清单恢复，接管既有执行并清理无主资源。`report_interval_seconds` 控制心跳、容量上报和权威记录核对；日常核对保持创建准入开放，只比较归属、generation、revision 和已提交记录，使用实例串行队列收敛记录差异，并采样后端清单回收迟到的无主执行；匹配的健康实例不重复启动或做逐实例就绪探测。`InspectNode` 要求证书匹配且会话未过期，不要求关闭分配入口。
完整恢复分两阶段，独立对象的 I/O 并发上限为 4，单实例始终走同一串行队列：

1. 关闭生命周期准入并排空、冻结已有 Controller；验证完整权威目录，读取包含停止证明和待清理制品的 Journal，此时不补交结果。恢复 CPU、内存、磁盘和设备账本，再核对实际执行，包括已撤销归属但尚未确认清理的旧执行。占用允许超过新容量，但超额期间不接纳新分配。以不读文件、不访问远端对象存储的引用 pin 保护必要输入，随后向 Relay 同步完整的当前归属目录；暂不可用的实例保留 Suspended 条目。账本可信、目录同步完成后开放生命周期准入和对应的容量上报，不等待输入回源或全部实例发布成功。
2. 每个 Controller 在自己的串行队列中按需物化缺失输入、完整校验回源副本，按序补交本地结果并核对权威版本，再接管执行、恢复订阅和路由或确认清理。物化、探测或发布失败只限制对应实例，保留占用及引用保护，独立重试。健康实例可继续控制、暂停及接纳容量允许的新分配。未知占用未清理时仅关闭新增分配；目录、清单或账本整体不可信时保留节点级限制。

无引用 UUID 目录扫描只在第一阶段、生命周期仍关闭且已经持有必要输入的文件访问保护时进行；输入尚待物化或存在未解决孤儿时跳过扫描，不阻止开放准入。开放准入后不再用这份旧目录扫描新捕获。Drain 等待完整恢复阶段结束后再判断清理准入。未使用缓存的清理、LRU 或后台校验失败不阻塞就绪；周期核对仅重试已选定的私有缓存项和配额维护。后台校验保留暂时 I/O 失败或因执行 pin 让出的条目，后续继续限速校验；已完成的条目不反复重扫。真正恢复某个实例前仍完整校验其检查点，见[存储契约](snapshot-storage.md)。

同一实例最多一个待完成核对任务。读取目录前记录本机 Controller 身份，期间新接纳的 Controller 不会因缺席旧目录被删除；旧代际不能覆盖新执行。节点会话失效和启动恢复仍限制准入；普通周期目录获取失败保持原有目录与准入，后续重试收敛，不能把失败当作空目录。状态提交失败保留待发布结果，由该实例自己的重试截止时间恢复。

已认领但创建 RPC 尚未到达的初始 `Pending`（revision 为 0、无执行结果）在日常核对中保留，等待原创建流程；已注册但尚未开始的 Controller 同样不会被转成 Failed。目录中暂时没有某条记录，不能证明在途 Claim 已被拒绝，本机预留由明确的声明结果或原身份重试收敛。启动恢复不采用这一豁免：旧进程可能启动过尚未提交的执行，仍须核对并清理。

初次发布带 checkpoint/输入制品或 Volume 的 `Running` 结果时，Coordinator 按制品保护、对象发布锁、inspection 锁的顺序进入元数据队列，再读取被比较的 header；不同恢复不能携带排队前的旧 header 耗尽 CAS 重试。队列只覆盖权威元数据发布，不覆盖后端恢复、就绪探测或业务命令。epoch、header、原记录、业务计数、节点会话、归属与 Request ID 回执校验保持不变；不附带制品或 Volume 的初始发布仍可跨对象并行。

已发布本地结果领先于目录时，仅重新核对该 Environment，不采用旧目录、不关闭整个
节点准入，也不阻止该对象的删除等生命周期操作。网络策略等可变 Spec 字段发生变化时，
同一归属下先确认结果已发布并比较 revision，再检查 Spec；旧目录不能将已发布的更新
判为冲突。未被已释放权威结果取代的 Journaled 记录先补交成功；当前版本的 Spec 或归属冲突仍限制对应
Controller，直到权威核对通过。同归属、同 Spec 的较新 Paused 权威记录，在无资源占用且无待重启时，先确认本地执行清理，再采纳权威恢复点和版本；不会用旧本地结果反复补交而持续拒绝接单。较旧目录仍不能覆盖已发布的新结果；较旧的 Paused 目录要求先重放本地 Journaled 恢复结果，不会回滚已恢复的执行。清理或发布失败也只限制对应 Controller；下一轮重试，
其他对象继续服务。
运行实例核对失败后保留该实例的恢复待办。状态补交成功后，后续核对仍须完成执行就绪检查并恢复
对应执行的 Relay 绑定；恢复再次失败或目录仍旧时继续保留待办，直到新目录确认恢复完成。
恢复完成后的普通健康核对不重复执行就绪检查。
已撤销归属的清理排在该对象先前接纳的操作之后，后续迟到操作不能重新启动旧执行。

节点必须配置 `runtime_control`，与运行环境内的 Execd 同时升级。Execd 上报 Ready、明确探针失败、checkpoint 请求和活动版本变化。活动变化合并上报，代理通过一条节点级 UDS 订阅发送首次全量和后续增量，只有对应实例被唤醒。断流清除观测，重连发送完整当前状态；没有新鲜的两侧活动信息时不启动空闲计时。


每个 Controller 等待后端退出通知并维护自己的空闲、重启、重试和 checkpoint 到期截止时间。sandboxd 的 Wait 使用长等待，不套普通 RPC 截止时间。Execd 异常断流后给予重连窗口，再按需确认后端；确认已退出时按退出流程清理。配置 `execd_health_failure_threshold` 时，持续断流且后端仍存活也触发清理，重连窗口为该值乘 5 秒；省略时窗口为 5 秒，后端仍存活则继续等待重连。成功重连取消断流确认。暂停、删除的最终结果由 adxlet 在后端完成后提交。

独立的 `metrics_interval_seconds` 默认为 15 秒，只读取运行中实例的 CPU、内存。资源采集和指标写回均在生命周期队列外执行，并发上限 32 只约束后端 Stats 请求；checkpoint 等生命周期操作不占用采样额度。写回在独立内存缓存中原子校验控制器身份、执行代次和运行状态，暂停、退出或控制器替换后的迟到样本被丢弃。样本失败不改变实例状态。日志回收在启动接管完成后从节点已知执行记录取得保留集合；未确认清理的执行继续保留日志，不再为回收日志扫描运行时。异常清理重试采用 1–32 秒退避；已设置的重试截止时间不会因后续被动核对命令而后移。

工作负载主动 checkpoint 请求在瞬时状态提交或 ACK 失败后，由实例自己的退避截止时间继续处理，无需新的状态通知。待办保留操作 ID、执行身份和首次观察到的截止时间；重复通知不延长预算。已捕获的结果通过现有幂等判断继续提交和确认，不重复执行后端捕获；后端结果不确定时仍走清理和失败处理。断流期间保留待办，重连完整状态可确认请求是否已结束。

## 休眠与按需恢复

`pauseOptions.retention` 为 `{"kind":"ttl","ttlSeconds":90000}`（默认）或 `{"kind":"forever"}`。
有限 TTL 从制品发布完成开始计算，与空闲窗口分别计时；永久恢复点的过期时间为空，
保留至显式删除或替换。`timeoutSeconds` 默认 300（1–3600），约束后端捕获 RPC，
不覆盖 OBS 上传等后续步骤的整体耗时。`storage` 为 configured（默认）、local 或 shared；
SDK 使用 `CheckpointStorage` 枚举。shared 要求节点已配置共享对象存储，发布失败不能返回暂停成功。

自动暂停先通过 Relay 的活动版本原子关闭新流准入，再通过 Execd 的活动版本关闭
客户端操作准入并复核需求。已接纳请求不会被当成空闲；捕获前的新需求取消本次暂停，
捕获开始后只排队等待，不取消不确定的 checkpoint，随后由同一恢复入口恢复。
后台命令仍沿用原先的空闲检测语义，可由后端冻结保存。

Ingress 先完成租户和数据面策略校验，再发出 `EnsureRunning`；被动订阅、health/metrics
不产生唤醒需求。Coordinator 在 Redis CAS 中记录恢复意图和固定 operation ID，并按
Environment 串行驱动；多个 Ingress、手动恢复和后台重试共用它。先尝试原节点的本机
资源准入；只有明确 NoCapacity 或旧执行已失效且有共享恢复点，才选择兼容节点。
RPC 超时、应答丢失和发布失败保留当前归属，避免启动第二份执行。全部节点拒绝时，
一个容量轮次排除已经拒绝的节点，30 秒后重试资源，不在节点间持续改写归属。

adxlet 在普通队列入队前合并同一 Environment 的恢复请求，等待入队、排队和执行中共用一份结果，包括失败结果。EnsureRunning 不按 operation ID 或本次运行时长拆分，首个受理请求提供执行元数据；新到的 EnsureRunning 也等待其他在途恢复。显式 Resume 仅合并完整请求相同的调用；Recover 按当前归属下的 recovery operation ID 合并，允许 Coordinator 携带更新的进度 revision。其他异键恢复返回 Conflict。单个等待者超时不会取消已受理任务；任务完成后的下一次请求仍可按既有策略重试，本次不改变 Coordinator 重试频率或退避规则。

显式 `Delete` 使用独立优先通道，不等待普通队列空位；带 revision 的过期删除和失败回收仍按普通 FIFO 执行。删除意图发布前临时关闭恢复准入，意图发布失败会重新开放；发布成功即受理，之后调用方超时、清理失败或结果发布失败都不撤销门禁。恢复文件准备、执行恢复和 readiness 等待响应删除信号；同节点自动 checkpoint 故障恢复与 reload 的 checkpoint 恢复也响应该信号。尚未进入执行的恢复返回 Conflict；已经进入执行的恢复中止返回 Unavailable。删除意图发布失败前已经被信号中止的恢复不会自动续跑，由调用方重试。确认执行停止后才释放恢复占用及输入文件，删除可用同一 Environment ID 重试。

删除优先不跳过安全屏障：已经开始的 checkpoint 捕获仍须完成；sandboxd 已接纳且未确定结果的 Start 由适配器等待其完成，再确认后端删除，不能把取消本地等待视为后端停止。因此删除仍可能等待一次在途操作或清理超时，但不会再排在多轮重复恢复之后。此准入屏障属于当前 Controller 的内存状态；进程重启仍依赖既有权威记录对账，不新增持久化删除意图。

节点失效将 Paused 标记为归属失效并释放资源，仍保留 Paused；不进入 Running/Failed
对象的主动故障恢复。自动故障恢复过程中的中间 Paused/recovery.pending 并非用户休眠，目标再次失效仍续走原有故障恢复。首次需求再触发休眠对象跨节点恢复。Coordinator/adxlet 重启按 Redis
意图、generation 和节点进程会话对账，清理未提交执行后才能恢复。TTL 到期或显式
删除与恢复提交通过串行节点任务及 Redis 版本校验竞争；失联休眠对象由 Coordinator
退役，迟到结果不能复活它。原节点回来对账时，先排空旧控制器操作并清理执行，再根据
完整全局引用目录回收无人引用的 checkpoint；其他节点或待完成恢复仍在引用的制品必须保留。
仅本机目录不构成删除共享制品的依据。对象删除失败可在下次对账重试。

组件测试 `on_demand.rs` 使用真实 Redis、Coordinator/Node gRPC 和多个真实 Ingress；
执行内存与对象存储为可控夹具。Execd idle admission 测试启动生产二进制，用 FIFO
模拟 checkpoint handoff。它们不构成此次真实 Firecracker/OBS 部署验收。

## 资源与指标

`resource_source` 选择以下之一，也可保留既有 `capacity_file`。两者不能同时配置。

```json
{"kind":"sandboxd","socket":"/run/sandboxd/resource.sock","valid_for_seconds":30}
```

sandboxd 的 `/resource` 通过 Unix Socket 提供 CPU 核数、内存／存储字节数和整卡设备 ID；节点先验证 sandboxd 健康 RPC，再转换为调度器毫核单位。健康检查覆盖 sandboxd 内部资源刷新有效期。

```json
{"kind":"auto","disk_path":"/opt/adx/data","valid_for_seconds":30}
```

自动模式读取当前 Linux 进程的 CPU 可用并行度、cgroup v1/v2 层级限制、cpuset、内存上限与目标磁盘可用空间。它不虚构 GPU/NPU 清单；需要设备清单的部署选择 sandboxd 源或带设备信息的观测文件。

采集只更新容量，不重置已有资源预留。CPU、内存和磁盘容量均允许为 0，
也允许低于已有预留；成功读取的零容量样本立即替换旧容量并刷新有效期。
首次收到零容量样本也可注册节点和维持心跳。节点本地与 Coordinator 使用同一容量口径，
可分配量为 `max(capacity - reserved, 0)`，资源匹配自然拒绝无法满足的新请求。
容量下降不终止已有执行，也不修改已有预留；后续容量增加或业务退出释放预留后，
按新的可分配量恢复调度。Environment 请求的 CPU 和内存仍必须为正数。

首次无有效样本时等待；后续采集失败或样本过期时继续沿用最近一次有效容量和设备清单，
失败不刷新样本有效期。样本新鲜度用于诊断，过期本身不关闭新准入。负数、溢出和格式错误
仍属于无效输入。资源观测新鲜和准入标志分别表示样本有效期与节点是否允许资源匹配；
CPU 或内存为零的新鲜样本仍可保持这两个标志为真，但不满足正 CPU／内存请求。磁盘为零时仍可匹配不请求磁盘的实例。

首次容量样本成功后，容量、pressure、存储挂载与运行时能力在后台独立于心跳采集。
心跳只读取最近发布的快照，不等待本轮采样完成。容量与 pressure 各自串行采样，
一轮未返回时不启动下一轮；容量阻塞不影响 pressure 更新，反之亦然。
运行时能力首次成功观测前保持新准入关闭；后续能力观测失败或超时保留最近成功的运行时
清单，成功观测仍替换清单。挂载核验失败或超时撤回对应的存储资格，无卷任务的节点准入
不受挂载核验影响。首次容量样本仍是启动注册的前置条件。

配置 sandboxd 的节点独立运行后台 healthcheck，使用现有 `ListAvailableRuntimes` RPC，
与 `resource_source` 类型无关。检查周期为 `report_interval_seconds`，单轮超时取
`rpc_timeout_seconds` 与检查周期的较小值。仅在连续失败次数达到
`sandboxd_health_failure_threshold`（默认 3），且从首次失败起持续达到
`sandboxd_health_failure_seconds`（默认 30 秒）时关闭节点新准入；两个配置均须为正数。
任一成功检查重置连续失败计数和起点，并解除 healthcheck 准入限制。
持续失败期间心跳和已接纳的执行继续，容量、设备与能力快照保持各自的更新规则。
维护、压力、升级与停机等准入条件独立生效。

`pressure` 为可选配置，`memory_enabled` 和 `disk_enabled` 分别控制内存和磁盘，默认均为 `true`。
内存 pressure 只读取当前 Linux 节点的 `/proc/meminfo`，使用
`(MemTotal - MemAvailable) * 100 / MemTotal` 的整数百分比；普通容器与 Pod 部署中
这是所在 Linux 节点的水位，在虚拟机中则是该虚拟机的水位。该指标不读取进程或祖先
cgroup 的内存用量与上限；自动容量探测仍按 cgroup 限额计算可分配容量。
整节点 pressure 不提供局部 cgroup 的 OOM 提前保护：即使节点水位低，服务 slice 或容器
仍可能触及各自的硬内存上限。容量账本限制 Environment 的资源预留，无法代替这些
cgroup 中系统服务、文件缓存等实际用量的监控；部署时仍需分别设置和监控相应上限。
仅对启用资源进行采样和阈值校验，高／低阈值默认分别为 90%／80%。
有效样本中任一启用资源达到高阈值时关闭 pressure 准入，所有启用资源都降到低阈值或以下时恢复。
正常连续采样时，高低阈值之间保持先前的准入状态。
仅内存模式配置 `memory_enabled: true`、`disk_enabled: false`，允许省略 `disk_path`，
不调用磁盘空间采样；磁盘启用时才要求此路径。两项均关闭时不运行 pressure 采样。
禁用资源不参与自动 Pause，其压力指标和心跳资源字段均省略。
压力采样或采样任务失败时记录告警，立即解除 pressure 隔离并重置滞回状态；
最近成功样本的百分比、等级和观测时间保留用于诊断，连续失败计数递增。
恢复采样后的首次有效观测重新建立各资源的滞回状态，需要新的高阈值样本才能再次隔离；
处于高低阈值之间的样本保持放行，并将对应资源等级更新为 Normal。
容量与设备账本、维护状态及其他节点准入条件独立生效。

配置 `metrics_listen` 后提供 `/metrics`。实例 CPU／内存经 RuntimeDriver Stats 定时采样，并携带采样年龄；资源预留和节点准入也作为指标导出。日志由部署环境收集。

## SQLite 降级契约

`degradation_journal` 为可选本地 SQLite 路径。

1. 正常操作完成后，adxlet 经 Coordinator 提交结果。没有待补写日志时不创建本地数据库。
2. 只有 Coordinator 不可用才尝试 SQLite 落盘，WAL 使用 FULL 同步。明确的权限、归属和版本拒绝不会降级。落盘失败不会报告 Journaled。
3. SQLite 保存有序、去重的待补写结果，不保存完整实例目录。暂停后恢复等连续操作必须按序补写，不能只保留最后状态。
   同一 JournalSink 的本地数据库操作通过异步队列串行执行，队列不包围 Coordinator
   请求或运行时操作；阻塞任务持有队列锁直到 SQLite 执行完成，调用方取消不能提前释放。
   不同 Environment 的日志追加先以 `BEGIN IMMEDIATE` 取得写事务，再读取前一条记录，
   避免 WAL 读快照在升级为写事务时因其他写者已提交而立即失败。保持既有两秒锁等待、
   FULL 同步和版本／归属校验；持续锁占用或落盘故障仍返回不可用，不冒充持久化成功。
4. 本地操作已完成不等于集群可见。内部 RPC 返回 Journaled；公共暂停／恢复 API 返回暂不可用并说明集群发布待完成。Ingress 仍使用缓存路由，由 Relay 复核本机绑定。
5. 当前节点进程在已对账的状态下可继续处理生命周期操作，心跳恢复后补写日志。补写成功后清理旧制品。
6. 重启后先验证 Coordinator 完整目录，读取 Journal 并完成第一阶段占用和输入保护，再由每个 Controller 按原顺序补交。恢复必须携带完整 `record`、`stopped_runtime_ids` 和 `cleanup_artifacts`，不能只恢复最终状态。归属由 Coordinator 确定，撤销归属的日志不再授权执行，但仍提供清理和计量事实。同归属下网络策略等可变字段的待发布更新按 revision 重放；不可变规格冲突只冻结该实例。已确认发布且没有额外证明的结果可清除；带停止证明的幂等补交仍须提交证明，清理新发现的迟到执行也必须补交停止证明。旧 Paused 目录不能覆盖较新的待补交 Running，单条补交失败不阻断健康实例。
7. Coordinator 不可用时不能以 SQLite 缺记录为由清理或重建运行实例。SQLite 损坏也不能解释为空目录。

本地目录是降级可用性的条件；删除日志意味着丢失其中尚未进入 Redis 的结果。日志不是 Ingress 的发现或路由来源。

## 验证

Rust 用例位于 adxlet 的 `journal.rs`、`resources.rs`、`pause_resume.rs` 与 Coordinator 的 `storage.rs` 测试。真实 Redis 用例覆盖 Redis 进程中断、节点持久化组件重建、有序暂停／恢复补写与重启次数保护。

`resources.rs` 覆盖仅内存模式的 90%／80% 边界与采样失败放行。
`memory_pressure_procfs.rs` 使用真实采样入口，在每个测试的独立 Linux mount namespace
中绑定 `/proc/meminfo` 与 cgroup 元数据夹具，验证节点水位低而 cgroup 水位高、
cgroup 文件损坏或缺失、90%／80% 滞回及 meminfo 采样失败后的恢复；另覆盖 2 GiB
服务 slice 中可回收文件缓存占主导、节点水位为 3%–5% 时，内存与磁盘均启用的
准入门从原先高水位状态恢复的场景。
这组测试需要 `CAP_SYS_ADMIN` 和 util-linux 的 `unshare`、`mount`，默认标记为 ignored；
在具备这些条件的 Linux 测试容器或主机中显式执行：

```sh
cargo test --locked -p adxlet --test memory_pressure_procfs -j 2 -- --ignored --test-threads=1
```

`build/e2e/firecracker/sdk_node_lifecycle.py` 在显式指定的 Linux 测试部署中通过公共 SDK 验证后端异常退出重启、Coordinator 失联空闲删除、SQLite 日志、节点进程重启等待、恢复补写和资源源断开。脚本中的 Redis／backend 查询是验收证据，生命周期正常操作仍使用公共 API。

后端首次启动使用独立的 `runtime_ready_timeout_seconds`（默认 120 秒）作为单轮就绪探测窗口。连接失败或一轮探测超时后，adxlet 按 `report_interval_seconds` 继续等待外部 sandboxd；等待期间不注册节点、不启动 RPC 服务，也不开放实例准入。配置错误仍立即退出。日常 `rpc_timeout_seconds` 只控制单次 RPC，避免后端资源初始化时间挤占日常故障降级预算。

## 本地验收（2026-09-16）

独立 Lima `adx-fc`，运行目录 `/var/lib/adx-pause-r7`，ARM64 原生 KVM + Firecracker，`package-v6`，源码包含未提交修改。继承同节点 checkpoint 5 项用例全部通过，新增 5 项真实运行时故障用例全部通过：

- 后端执行实例被删除后，按策略自动重启并使用新的执行身份。
- Coordinator 被暂停时，节点空闲删除写入 SQLite，Redis 保留旧状态，未冒充全局提交成功。
- 此时重启 adxlet，等待 Coordinator 对账，保留已有运行实例。
- Coordinator 恢复后，重放删除日志并恢复已有实例路由，SQLite 待同步记录归零。
- 资源采集 socket 暂时不可访问时保留最近有效容量和资源账本，样本过期不关闭准入；首次尚无有效容量时等待采集，已有实例继续运行。

同一轮最终目录中实例全部 Deleted，资源已释放，sandboxd 清单与 checkpoint 目录为空，服务正常停止。
证据位于 `out/ci/pause-resume/fc-r7/evidence/`，包括 `sdk/result.json`、`lifecycle/result.json`、`catalog-final.json`、`inventory-final.txt` 和 `result.json`；构建/部署完整日志位于 `out/ci/stage-2/{linux-2,package-2,fc-r7}.log`。回归日志为 `rust-5.log`（141 项测试，Clippy 通过）及 `clients-4.log`（Go 检查及 138 项 SDK 测试）。这些是本地证据，Kubernetes 验收尚未包含新增生命周期场景。

首次 Running 结果发布在读取 header、Volume catalog 和计数器前取得同一对象的发布锁；
准备期间只有读取，读取失败或等待取消不会污染已提交的目录。仅在提交 Redis EVAL 前
启用不确定写入跟踪，此后超时或取消仍要求对账，不能当作未写入处理。
本地回归覆盖 512 个制品结果和 64 个共享 Volume 结果并发发布，校验每个结果、
请求回执和 Volume 引用；这不代表集群启动／恢复吞吐已经完成验收。
