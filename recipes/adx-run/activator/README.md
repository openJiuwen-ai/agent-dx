# Activator 进程

`adx-activator` 是独立运行的无状态控制进程。多个副本连接同一个 Redis 命名空间，通过条件写提交唯一的 AgentBinding 身份，并调用 API Server 的 Environment HTTP 管理接口。副本可通过 Redis 注册成员租约，启用别名收敛后按 Rendezvous Hash 分工。运行环境的健康恢复由平台负责。

Agent 网关通过 `ActivatorClient` 向独立的 `adx-activator` 发起 HTTP 请求。网关负责公开入口的认证和业务流量转发，Activator 管理模板和绑定状态。[Agent 进程配置](../reference.md#进程配置)

Agent 的 `CreateEnvironment`/`ExecutionSpec` 在本 crate 的 `environment_request` 转成通用 Environment 创建请求；`HttpEnvironment` 统一处理请求映射、操作 ID 和响应解释。API Server 负责将 Environment 请求转为 Platform EnvironmentSpec 并注入 runtime。创建预算取 `request_timeout_seconds`，默认 60 秒；HTTP 调用等待仍受请求剩余期限约束，提交后超时保留原 ID 并返回 OutcomeUnknown。

Activator 创建请求统一携带内置 `restartPolicy`：最多重启 3 次，首次退避 5 秒、最大退避 60 秒。该策略由 Platform 执行，不增加模板字段，也不在 Binding 中复制参数或策略快照；已存在 Env 的规格不会随 Activator 升级改变。

`adx-activator` 将 `redis_url`、`namespace`、`request_timeout_seconds`、`binding_cache`、`registration` 和网络配置放在 `ADX_ACTIVATOR_CONFIG` 指向的 JSON 顶层。

独立进程同时配置自身的 HTTP 监听和连接 API Server 所需的字段，示例见 [local.json](examples/local.json)。入口与平台调用共用的服务凭据为 `ADX_ACTIVATOR_SERVICE_TOKEN`；`environment_url` 指向 API Server（示例端口 8081 须与其 `listen` 配置一致）。默认无需预先枚举静态租户 key：当租户未出现在可选的 `environment_api_key_envs` 映射中且进程设置了 `ADX_ACTIVATOR_SERVICE_TOKEN` 时，Activator 发送 `x-adx-agent-authorization`（服务密钥）与 `x-adx-tenant`（目标租户 ID）由 API Server 按该租户非管理员作用域鉴权；即使创建了新租户也无需重启或更新配置。如确需为特定租户指定独立 Platform API Key，仍可通过 `environment_api_key_envs` 映射到环境变量（例如 `{"tenant":"ADX_PLATFORM_TENANT_API_KEY"}`）；配置了映射时不得使用跨租户管理员 key。HTTP 明文必须显式允许，否则客户端需要 TLS 和受信任 CA。

可信单租户部署可以省略 `environment_api_key_envs`，并在 Run Ingress 和 Core API Server 上配置相同的 `unauthenticated_tenant`。Agent v2 请求使用该租户，无需发送 `X-ADX-AUTH`。Activator 和 Run Ingress 的服务间请求使用 `ADX_ACTIVATOR_SERVICE_TOKEN`。

模板发布者通过 `auto_prepare_snapshot: true` 启动 Golden Snapshot 制备。Activator 基于不可变模板版本构造匿名制备任务，通过原生 Environment HTTP 接口提交给 API Server 和 Coordinator。版本与入队使用同一事务，后台扫描持久任务并沿原 UUID 重试，取得 Platform 制品保护后回填对应版本。新 Environment 的 Golden Snapshot 选择按版本和已提交的决议执行。部署需同步更新使用 Agent 模板类型的 Gateway 和 Activator。业务镜像须遵守模板声明的就绪契约，并在首次认证连接后绑定真实工作区。新制备的版本 3 契约不注入 `GOLDEN_PHASE`，且 `restore_env` 必须为空；版本 2 的预热配置不用于新分配，已有 Binding 的固定决议仍保留原预热配置中的环境变量。升级前在途任务完成时仍先取得制品保护。使用契约版本 3 的 Golden Snapshot 需发布新模板版本。模板发布者负责可进入种子和快照的环境配置，Activator 不按变量名或内容实施 Golden Snapshot 专属过滤。

后台按索引游标分页领取制备任务。遇到损坏的索引成员、缺失的任务正文或任务身份与键不匹配时，记录告警并继续处理后续任务。修复记录后，后续扫描会重新读取该任务。

模板版本的 `prefer_golden_snapshot_source: false` 仅在新建 Environment 使用 Golden Snapshot 时生效。共用请求构造保留 `snapshotId`，并通过现有 `scheduleAffinities` 提交 `ADX_CHECKPOINT_STORAGE Exists` 软节点亲和；共享快照的合格节点获得相同加分，Coordinator 跳过默认源节点偏好。发布含 `false` 的模板之前，先更新所有读取 Agent 模板的 Gateway 和 Activator。

内部端点统一为 POST `/internal/adx/v1/`：

| 后缀 | 请求 | 行为 |
| --- | --- | --- |
| `templates/publish` | tenant、不含 version 的 template | 原子分配数字版本，返回完整 TemplateVersion |
| `templates/get` | tenant、name、version | 查询模板 |
| `aliases/get` | tenant、template、alias | 查询最新配置和 revision |
| `aliases/put` | config、expected_revision? | 校验已发布版本并 CAS 保存完整分布 |
| `bindings/get` | scope | 查询产品元数据 |
| `bindings/view` | scope | Activator 解析版本或别名，返回同一次读取的 `{binding, template}`；尚无 Binding 时 binding 为 null，不创建或激活 Env |
| `bindings/resolve` | activation（scope、expected_generation?、bypasscache?、parameters?）、service（protocol、port?） | Activator 选择实际版本并在创建前校验服务，返回 `{target, port}`；热命中不读取 Redis/Platform |
| `bindings/list` | tenant、template、template_ref、page_size?、page_token? | 有界分页查询产品元数据，不访问 Environment |
| `bindings/activate` | scope、expected_generation?、bypasscache?、parameters? | 供数据面使用，返回 `{target}`。热命中续期返回已缓存的绑定；未命中或显式 bypass 时读取 Redis 并查询/创建 Environment。Environment 仍在创建中或尚未就绪时返回 NotReady，不等待 |
| `bindings/activate-status` | scope、expected_generation?、bypasscache?、parameters?、wait_ready? | 对应 Gateway 的显式激活，返回 `{binding, runtime_phase, ready, failure}`。热命中时复用已缓存的绑定，并查询一次 Platform 得到运行状态；未命中或显式 bypass 时读取 Redis 并查询/创建 Environment。`wait_ready` 默认 false，Environment 尚未就绪时照常返回其状态。为 true 时在请求期限内轮询同一个 Binding 的 Environment 直到就绪，无论绑定是否来自缓存。命中缓存时按 Platform 返回的状态判断是否可用，规则与未命中时相同。请求只跟随第一次选定的 Binding 代次和 Environment，等待期间二者发生变化时返回 Conflict，不会重新选择或创建。轮询间隔从 200 ms 起逐步加大，最长 1 s；每次平台读取都限定在请求期限之内。接近请求期限仍未就绪，或 Platform 在等待期间不响应时，返回 NotReady，不会以结果未知结束 |
| `bindings/status` | scope | 从 Redis 读取 Binding 并查询 Platform，返回 `{binding, runtime_phase, ready, failure}`；不创建或唤醒 Environment |
| `bindings/pause` | scope、timeout_seconds? | 调用 `Environment::pause` 后返回 `{binding, runtime_phase, ready, failure}`，其中是 Platform 确认本次暂停已提交时的状态。Binding 正在删除或存在 secondary 时返回 Conflict，不调用 Platform；已经是 Paused 时直接返回 |
| `bindings/resume` | scope | 调用 `Environment::resume`，Platform 提交 Running 后返回 `{binding, runtime_phase, ready, failure}`，其中是 Platform 确认本次恢复已提交时的状态；已经是 Running 时直接返回，不调用 Platform；请求期限已过时不再提交恢复，等待 Platform 的时间以请求剩余时间为限 |
| `bindings/delete` | scope、expected_generation? | 提供代次时，在标记删除的条件写入中核对，冲突返回 409。平台确认删除或明确返回 NotFound 后条件清理元数据 |

仅可信服务可传入租户 scope；公网租户认证在 Gateway 完成。端点不持有用户流量。普通 Binding 不限制 HTTP/WS/SSH 并发，共享池通过准入事务限制成员并发。`x-adx-deadline-ms` 传递入口绝对期限，创建 Environment 时以剩余期限限制 API Server HTTP 等待。API Server 当前不接受此绝对期限：`createTimeoutSeconds` 使用固定配置，使相同创建操作的重试请求体保持一致；后端可能继续运行到自己的期限。参与调用的主机需要同步时钟。写入响应超时不表示拒绝，调用方复用原身份查询或重试。

列表默认每页 50 条，最多 100 条，返回 `bindings` 和 `next_page_token`。分页 token 绑定租户、模板及 template_ref，非法参数或跨范围 token 返回 Invalid；模板不存在返回 NotFound。列表包含 Deleting 元数据，不表示平台运行状态，并发更新期间不提供快照。删除完成后的独立回源请求可重建同名 AgentBinding；回源发现 Deleting 返回 Conflict。其他副本的热缓存允许短暂陈旧，删除中的并发请求可能成功或失败。

`bindings/status`、`bindings/pause` 和 `bindings/resume` 每次都从 Redis 读取权威 Binding，不使用激活缓存；运行状态每次向 Platform 查询，Activator 不保存它，也不做后台恢复。`runtime_phase` 为 null 表示 Platform 当前没有该 Environment 的记录，包括已删除的 Environment。暂停的 `timeout_seconds` 依次取请求值、模板 `lifecycle.pause.timeout_seconds`、300 秒，它加上 15 秒的发布等待必须落在请求剩余时间内。请求值放不下时返回 Invalid，不调用 Platform。由模板或默认值得到的值只是检查点时间的上限，放不下时 Activator 把它缩小到请求剩余时间减 15 秒；剩余时间不足 16 秒时返回 Invalid。Platform 拒绝暂停时 Activator 重新查询一次，已经是 Paused 则按成功处理。暂停或恢复没有得到确定结果时返回 OutcomeUnknown，Binding 身份不变。暂停和恢复的响应取 Platform 对本次操作的返回值，操作完成后不再重新查询；并发的请求随后改变了运行状态时，由 `bindings/status` 反映。

同一次 HTTP/WS 用户请求在 Gateway 内部重试时，携带首次选定的 `expected_generation` 和 `bypasscache: true`。元数据已删除或属于新 generation 时返回 Conflict，不重新创建或转到另一次生命周期；`expected_generation` 不属于用户的调用参数。

`/health/live` 表示进程存活；未启用别名收敛时 ready 表示启动完成，后续存储故障由回源明确返回。启用收敛时 ready 还要求订阅恢复和初始扫描完成；断线期间 alias 缓存不作为最新状态。不会周期全表扫描或进行 Environment 健康轮询；成员续租与列表刷新独立运行。

发布文件使用 TemplateDraft，不含 version。不带发布幂等键时每次成功发布生成新数字版本（即使内容相同）。有 `Idempotency-Key` 时沿原键重放返回原版本；没有键的超时应查询权威记录。序列按 tenant/template 隔离，并与快照原子提交；旧数据必须先经运维转换，服务不会自动编号旧字符串版本。

对私有 OCI 镜像，可在共用配置添加 `"image_registry_auth_file": "/registry/.dockerconfigjson"`，并为 Activator 只读挂载 Docker auth 文件。仅在发布时查询文件 `auths` 中匹配的 registry。凭据键可用仓库主机名和端口，也可带 HTTPS scheme 或 `/v1/`、`/v2/` 后缀。registry 和 Bearer 鉴权地址须同源且使用 HTTPS。查询成功时，镜像的 digest 引用作为模板版本记录的内部字段保存，公开模板继续显示原 tag。查询失败或未配置时，模板沿用原引用。自动制备和恢复 Golden Snapshot 使用相同的有效镜像。解析成功时预热配置记录 `image_digest`，沿用 tag 时省略该字段。新 Binding 遇到与有效镜像不兼容的历史预热配置时使用冷启动，模板仍可查询。建议为生产 registry 配置认证文件，以固定可变 tag 在发布时指向的内容。Activator 创建 Env 时使用版本已保存的引用，历史模板缺少 digest 时也继续使用原引用。创建和恢复过程沿用运行时自己的镜像拉取与缓存机制。

启用镜像解析前先完成所有 Activator 副本的滚动升级。旧版 Activator 读取带内部字段的新模板会失败。

## 激活缓存

模板缓存位于 Activator 持有的 AgentState，按 tenant/name/version 隔离，容量 1024，采用 FIFO。模板成功读合并在途请求；模板缺失或存储错误不作为结果缓存。Gateway 也保留同样的不可变模板缓存；版本管理查询和首次预热决议读取制备结果，不会永久缓存 pending。

AgentBinding 缓存按完整 scope 保存已确认的 Target（含 generation、environment_id、service），采用 LRU 和滑动 TTL。`binding_cache.capacity` 默认 200000，设为 0 禁用；`binding_cache.idle_seconds` 默认 18000（5 小时），必须为正。每次命中更新最近访问顺序和时间；持续访问可以无限续期。闲置过期只在下一次请求访问时检查，不触发后台工作。容量满时淘汰最久未访问的条目，不删除权威 AgentBinding 或 Environment。

`bindings/resolve` 和原始激活的全热请求均使用同一绑定缓存；resolve 在 Activator 校验协议/端口并返回确定的端口，Redis 和 Environment API 均为零次。未命中或 bypass 先取消旧成功标记，再读取 Redis；平台返回身份一致的 Running/ready 或 Pausing/Paused/Resuming，且元数据复核通过后才填充。失败或取消不恢复旧成功标记，较早在途结果不能覆盖后发刷新。删除入口主动失效本副本缓存；启用 registration 时通过 Redis Binding 通知失效其他副本缓存，传播期间允许短暂陈旧；未启用时保留按请求刷新。TTL 管理闲置数据，不保证实时状态一致，删除过程中请求允许成功或失败。

`bypasscache` 默认为 false；true 跳过 AgentBinding 成功绑定，不绕过不可变模板、认证或身份校验，不强制重建 Environment。已有 Running Environment 通过 GET 复用；未确认的首次创建继续原 Environment ID，已确认创建成功的 current 经认证查询缺失后，以新 Environment ID 按需重建。HTTP/WS 既有的一次发送前目标重试强制 bypass，并固定 generation；同名重建返回 Conflict，不切换生命周期。SSH 没有新增自动重试。Platform/Environment API 不变。

### 内存容量

默认容量为 200000 条。缓存包含 Binding parameters，其内存占用随参数数量和长度增加。当前字段布局新增后尚未重新测量 RSS，不使用旧结构体的测量值估算本版容量。

更长标识、多 service、请求在途状态和内存分配器都会改变占用。容量按需调整，无按字节硬限额。可运行：

```sh
cargo test --locked -p adx-activator --lib binding_cache_memory_profile -- --ignored --nocapture --test-threads=1
```

## 实例注册

`registration` 为可选配置；配置后同时启用下述别名后台收敛，要求 Redis 通知能力就绪；缺省使用静态地址并按请求处理。示例：[discovery.json](examples/discovery.json)。`instance_id` 在活跃副本之间必须唯一，建议重启后保持稳定；`advertise_url` 必须是 Gateway 可直达的单实例地址，不能使用 `0.0.0.0` 或多实例随机负载均衡地址。地址及认证/TLS 校验沿用 ActivatorClient 的传输策略。

进程绑定监听端口后先注册，再开始服务；注册失败会拒绝启动。默认租约 15 秒，心跳 5 秒；`lease_seconds` 范围 6–300，`heartbeat_seconds` 至少 1 且不超过租约的三分之一。Redis 服务端时间决定租约是否到期，与 AgentBinding 的 5 小时滑动 TTL 独立。成员记录的 `ready` 在请求处理能力就绪（Activator 入槽）后才置位；`draining` 翻转在一个轮询周期（250ms）内被续租写入并 `publish_changed` 通告，Gateway 不必等心跳间隔加刷新周期即可感知排空。正常退出时先停心跳并注销，然后结束 HTTP 服务；成员移除始终由显式 shutdown 或租约过期承担（draining 成员保持可观察而非消失），异常退出靠租约过期被发现端移除，Gateway 默认最多还需一个刷新周期才看到变更。

incarnation 在进程生命周期内保持稳定：初始化重试复用同一身份，续租对自身未过期租约幂等，重试不再自撞 Conflict。同一个活跃 ID 的其他 incarnation 无法续租或注销它；异常退出后立即用相同 ID 启动仍可能在旧租约到期前返回 Conflict，调用方应在租约到期后重试。后续续租失败会产生 tracing 警告；不会修改 AgentBinding 元数据或发起 Environment 恢复。成员 ID 同时用于请求亲和与后台 Binding 分工，任何 Activator 仍可通过 Redis 恢复 AgentBinding 身份。排空期新请求被拒绝为 HTTP 503 并附带 `adx-not-accepted: true` 响应头，Gateway 客户端据此以同一请求体安全换成员重试。

## Environment HTTP 适配契约

- 创建：`POST /api/environment/v1/environments`，将 `adx-<uuid>` 拆为 namespace/name，保留镜像、隔离 runtime、资源、业务 env、模板 service 端口、渲染后的 mounts、模板 lifecycle、`init_timeout_seconds`、`readiness_probe` 和 `inheritEntrypoint=true`。Activator 将模板和部署出站规则合并到 `network`。模板 readiness 支持 HTTP、TCP 或 exec 单动作，Activator 映射为公共 Environment 的 `readinessProbe`；runtime profile 由 API Server 注入。显式启动覆盖与保留环境变量在提交前拒绝。
- 查询：`GET /api/instances?instance_id=<id>`，检查单条记录的 ID，Running 才标记 ready。记录中的 `failure` 原样转换为 `RuntimeFailure`；该字段无法解析时返回 Unavailable。没有返回的 runtime ID 不合成；仅 HTTP 404、结构化 `NOT_FOUND / never / terminal` 和匹配的 `error.environmentId` 才表示缺失；空响应、代理错误、损坏或身份不符均返回查询失败。
- 删除：`DELETE /api/environment/v1/environments/<id>`，API Server 确认成功返回 Deleted；明确 HTTP 404 返回 NotFound，Activator 对这两种结果均按 generation 条件清理 Binding 及其 parameters。断连、超时或不完整响应保留 OutcomeUnknown，不清理绑定。删除请求的 HTTP 等待受入口剩余期限和 Activator `request_timeout_seconds`（默认 60 秒）约束，不自动叠加模板 `lifecycle.termination_grace_period_seconds`；若退出宽限期长于可用请求预算，客户端可能先超时并保留 Deleting 记录，此时应增大请求预算后用同一 AgentBinding 重试删除，不能据此清理或重建绑定。
- 暂停：`POST /api/environment/v1/environments/<id>/pause`，只提交检查点捕获预算。请求头 `x-adx-request-id` 以 `pause-activator-` 加由租户和 Environment ID 计算的哈希开头。显式暂停（`bindings/pause`）在后面附加一个每次请求新生成的后缀：Platform 只接受一个操作 ID 对应的一次状态变化，Environment 恢复之后再次暂停如果沿用之前的 ID，请求会被拒绝。API Server 返回 Paused 后才算成功；HTTP 409 映射 Conflict，400 映射 Invalid，其余失败和不可读的响应为 OutcomeUnknown。
- 恢复：`POST /api/environment/v1/environments/<id>/resume`，请求头 `x-adx-request-id` 为 `resume-activator-` 加同样的哈希。API Server 同步等待 Running 提交后返回，返回的 Environment ID 一致且状态为 `running` 才算成功，否则为 OutcomeUnknown。HTTP 404 和 409 映射 Conflict，400 映射 Invalid，501 映射 Unsupported，401 和 403 表示上游鉴权不可用。
- 删除使用由动作、tenant 和 Environment ID 确定的 `X-Request-Id`；创建还包含持久化的尝试序号，在确认分配前排队取消，或当前分配的精确终态 CREATE 回复并再次确认缺失后推进；同一组 Activator 副本须使用一致的创建规格、网络配置与 `request_timeout_seconds`，未完成操作期间改变请求体会被 API Server 的幂等校验拒绝。禁止重定向及自动重放。HTTP 400/409 映射 Invalid/Conflict，查询 403 和本地缺少凭据返回错误，不能作为不存在；创建/删除 403 和所有 401 表示上游鉴权不可用，不触发删除收尾。读响应丢失为 Unavailable，写响应丢失为 OutcomeUnknown。

旧配置中的 `ADX_ENVIRONMENT_SERVICE_TOKEN` 已移除；Activator 默认使用 `ADX_ACTIVATOR_SERVICE_TOKEN` 通过 `x-adx-agent-authorization` + `x-adx-tenant` 委托调用 API Server 管理地址（也可选配 `environment_api_key_envs` 显式按租户指定 Key）。Ingress 不再提供 `/api/environment/v2/instances`。

## 模板沙箱网络隔离

在共用的 Activator 配置中设置 `egress_isolation`。每条平台规则的 `priority` 由部署者配置，`template_priority` 应低于沙箱池和节点池拒绝，高于内网兜底拒绝。优先级沿用 Env 网络策略的数值，值越大越先执行。部署者可以用更高优先级放行平台 DNS 网关的 UDP/TCP 53。

```json
{
  "egress_isolation": {
    "template_priority": 200,
    "egress": {
      "allow": [
        {"cidr": "10.233.16.1/32", "protocol": "udp", "ports": {"first": 53, "last": 53}, "priority": 400},
        {"cidr": "10.233.16.1/32", "protocol": "tcp", "ports": {"first": 53, "last": 53}, "priority": 400}
      ],
      "deny": [
        {"cidr": "10.233.16.0/20", "protocol": "any", "priority": 300},
        {"cidr": "192.168.0.0/16", "protocol": "any", "priority": 300},
        {"cidr": "10.0.0.0/8", "protocol": "any", "priority": 100}
      ]
    }
  }
}
```

业务模板声明地址、协议和可选端口范围。所有模板规则由 Activator 使用部署配置的同一优先级提交。

```json
{
  "network": {
    "egress": {
      "allow": [{"cidr": "10.247.149.23/32", "protocol": "tcp", "ports": {"first": 4000, "last": 4000}}]
    }
  }
}
```

平台规则的 `allow` 和 `deny` 合计最多 64 条，每个模板的 `allow` 和 `deny` 合计最多 128 条。Activator 只在新建 Environment 时提交合并后的规则。空规则省略 `network`。有规则时使用 stateful 策略，入站和出站均默认拒绝。部署者可通过最低优先级的 IPv4 全网放行规则开放未被更高优先级规则覆盖的出站流量。已有 Environment 的创建配置保持原样。

节点配置 `network_baseline` 时，每条显式放行规则都须符合节点的权限上限。范围为 `0.0.0.0/0` 的放行也受同样校验。

部署时按环境配置 IPv4 CIDR 和所需端口，并同步发布声明业务例外的新模板版本。模板 service 端口经 Environment `ports` 提交，Platform 继续管理 Execd 与业务端口的转发。

## 休眠实例的解析

模板 `lifecycle` 的空闲窗口、暂停保留期、超时和存储设置映射到 `idleTimeoutSeconds`、`idleAction`、`pauseOptions`；可选 `hooks` 映射到 `lifecycleHooks`，`termination_grace_period_seconds` 映射到 `terminationGracePeriodSeconds`。默认策略不额外写入请求字段。生命周期状态只作为平台观察值，不持久化到 `AgentBinding`。暂停相关状态返回稳定的目标身份，`ready` 仍为 `false`。业务请求通过鉴权后，由网关发起 `EnsureRunning` 唤醒环境。缓存命中、缓存未命中和显式绕过缓存时均使用这一流程。[自动暂停与按需恢复](../reference.md#自动暂停与按需恢复)

`bindings/status`、`bindings/pause` 和 `bindings/resume` 由请求触发，经 `Environment` 接口的 `pause` 和 `resume` 访问 Platform。`Environment::resume` 默认返回 `Unsupported`，HTTP 适配器调用 Platform 的恢复接口。Activator 仍不实现恢复控制器，不在后台轮询或恢复 Environment。

激活请求的 parameters 为原始 URL 表单字节，由共享激活流程仅在 Binding 缺失时解析。已有 Binding 完全忽略输入；并发创建复用成功落库的参数。Template.env 与 mounts.host_path 使用持久化参数渲染。参数当前明文存储，无独立 prepare 或模型专用 launch 配置。

创建连接断开后，Activator 在原请求期限内查询原身份并退避重试。受管卷的定义、固定 UID、绑定关联和迟到激活补偿详见 [受管卷](../reference.md#受管卷)。

卷管理操作重试时沿用已保存的绑定和原请求期限。凭据或请求被明确拒绝、资源缺失、返回的身份冲突时立即失败。连接异常导致结果不明，或 `ensure` 返回成功但缺少 UID 时，结果仍视为未知。卷 ID 可以包含 1 至 256 个 ASCII 字母、数字、点、下划线或连字符，排除 URL 规范化使用的 `.` 和 `..`。

## 别名收敛配置

`adx-activator` 由 `registration` 自动启用后台协调，没有单独的 `reconciliation` 配置字段或启停开关。示例见 [discovery.json](examples/discovery.json)：

```json
{
  "registration": {
    "instance_id": "activator-1",
    "advertise_url": "http://activator-1:8091",
    "lease_seconds": 15,
    "heartbeat_seconds": 5
  }
}
```

配置 registration 后自动完成成员注册、租约续租、变更监听、启动恢复扫描和成员变化接管。后台默认并发 8、单次工作期限 60 秒、成员刷新间隔 5 秒；这些是内部默认值，不是部署配置项。省略 registration 时不注册成员、不启动后台协调，保留按请求处理及请求触发缓存刷新。

参与后台收敛的所有副本使用相同 Redis URL/namespace 和各自稳定且唯一的实例 ID。Gateway 请求侧通过同一 Redis 注册目录发现可调用的 Activator。

启用 registration 时，部署者配置 Redis `notify-keyspace-events 'K$g'`，授权 CONFIG GET、PSUBSCRIBE 和[元数据命令](../crates/store/README.md#redis-配置)。断线时订阅就绪检查失败。订阅恢复并清空旧缓存后即可使用热缓存，前台就绪不等待后台扫描。成员列表默认每 5 秒刷新，订阅连续时成员变动保留热缓存。

Scope 请求示例：`{"scope":{"tenant":"tenant","template":"app","template_ref":{"alias":"production"},"binding_id":"workspace"}}`。版本引用改用 `"template_ref":{"version":"1"}`。内部 Scope 保留类型，外部 URN 只通过 reference 是否纯数字解析版本或 Alias。返回的 AgentBinding current/secondary 包含真实版本及 EnvID；Binding generation 在升级期间不变。

Alias 配置统一通过 Gateway 的公开 Agent 管理 API 写入，使用同一路径与租户 API Key，身份规则与模板发布一致。Gateway 从凭据确定 tenant，从 URL 确定 template/alias；请求体不接受 tenant 覆盖。内部 aliases/put 仅供 Gateway→Activator 服务间 RPC，运维不需要直连该端点或 Redis。

先发布 app 的版本 1、2，再保存完整目标态：

```sh
curl --fail-with-body -X PUT "$ADX_SERVER_ADDRESS/api/agent/v2/templates/app/aliases/production" \
  -H "X-ADX-AUTH: Bearer $ADX_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary '{"seed":"stable","versions":[{"version":"1","weight":9},{"version":"2","weight":1}],"expected_revision":null}'
```

响应包含 `alias.config`、`alias.revision` 和按版本统计的 `effective_buckets`。更新时 GET 最新 revision 填入 expected_revision，保持 seed 不变，提交完整权重及规则。409 时重读，超时先核对状态。可用 `"rules":[{"pattern":"^internal-.*$","version":"2"}]` 让内部账号优先选 2，清空时显式提交 `[]`。参见[规则契约](../reference.md#别名目标态与灰度升级)。

找不到 Alias、记录损坏或策略校验失败时，后台记录警告并暂停该 Alias 的收敛，其他 Alias 继续处理。修复配置并收到 Alias 通知后，副本补扫自己负责的该 Alias 范围。Redis 连接故障仍会触发重连和恢复扫描。

后台扫描每处理一页就将未完成的工作移到队尾。遇到无法解码的索引成员、损坏的 Binding 正文、Scope 与键不匹配或悬空索引成员时记录告警。扫描使用原始索引成员的字节推进游标，继续处理健康记录。管理列表和离线索引校验仍报告损坏。

灰度桶中无效或归属错误的 Binding ID 按成员跳过，Redis 类型错误时跳过当前桶。订阅丢弃格式错误的通知，成员发现跳过损坏或缺失的登记。Worker 跳过损坏的 Binding 正文。修好后可通过有效的元数据通知或滚动重启 Activator 重新补扫。

后台按 250 个查询分片分工。启动和断线重连恢复本副本负责的分片，成员变化仅补扫新接管分片。页内跳过已收敛的 Active Binding。就绪队列达到 10,000 条时暂停批量取页，通知和 Worker 继续推进。延迟重试按到期时间排队，不计入取页阈值。单条 Binding 通知在各副本失效缓存，负责人将通知合并到该 Scope 的待办中。执行期间和退避期间收到的 Binding 通知都遵守本轮重试时间。Alias 变更命中该 Scope 时可以提前唤醒已排队的重试。Alias 更新按变化桶、ID 或前缀范围处理。仅被单个精确键隔开的前缀区间合并扫描，页内核对目标。revision 不连续时补扫本副本负责的该 Alias 范围。

存量库首次切换须先停写并[离线重建索引](../deploy/helm/README.md#存量-binding-索引升级)。命令使用 `ADX_ACTIVATOR_CONFIG` 和已有 Redis 凭据，执行后退出，不注册成员或调用 Platform。

目标模板缺失时不创建新的 secondary。已有 Preparing 候选缺失模板时记录带 scope、版本与 EnvID 的错误，先 CAS 标记 Retiring，再清理候选 Env/卷关联，确认完成后 CAS 清除 secondary；current 保持不变。清理失败或结果未知保留退役引用，后台重试；不会把模板 NotFound 当作完成，也不会因重试不断生成新的候选身份。

用户删除在持久化 Deleting 后，即使前台返回失败或结果未知，owner 仍会接续删除。暂时故障、冲突与未知结果默认约 5 秒后重试；尚需下一步时约 1 秒继续。Invalid/Unsupported 记录阻塞警告后停止主动重试，等待相关变更或恢复扫描；未成功保存 Deleting 的失败不代表删除意图已提交。可通过 Binding GET/list 查看 Deleting/current/secondary，并结合 `Binding convergence waiting or blocked` 的 scope/error 日志排查。未启用 registration 时仍需请求方重试。

current 切换后调用既有 delete，不新增退役协议、连接计数或排空等待。Platform 优雅退出属于外部能力缺口，本次不实现；当前删除会直接清理运行时。删除确认/NotFound 后释放旧 Env 的卷 owner，再 CAS 清除 secondary；未知结果保留引用。Binding 整体删除覆盖两个引用。

真实 Redis 测试（一次性数据库；重连用例会关闭该数据库的普通或 Pub/Sub 连接）：

```sh
ADX_AGENT_TEST_REDIS_URL=redis://127.0.0.1:6379/0 \
  cargo test --locked -p adx-activator --test reconciliation -- --ignored --test-threads=1
```

这些测试使用模拟 Platform，不证明真实运行时、共享文件系统、连接排空或集群端到端行为。


### 休眠沙箱升级时立即 checkpoint

候选 E2 在创建门确认旧 current E1 已休眠后才创建，但 E2 从开始创建到就绪 Running 期间，新请求仍由 E1 服务，E1 可能被 Gateway 的 EnsureRunning 拉起（见 [休眠实例的解析](#休眠实例的解析)）。因此在 E2 就绪、即将 `switch_current` 之前，reconcile 在唯一决策点重新查询 E1 当前相态，按 E1 此刻是否休眠分叉：

- E1 休眠（Paused/Deleted/absent）：`checkpoint_candidate` 立即把 E2 pause 成 checkpoint，再 `switch_current`。切换后 E2 仅占存储，砍掉"E2 空转到模板 pause 超时才休眠"的窗口。
- E1 活跃（Running）：E2 保持 Running 不 pause，直接 `switch_current`。切换后流量走 E2，省掉一次唤醒恢复。

该判断只读取 E1 相态、只 pause E2，不主动 pause E1，也不改变请求路径对 E1 的拉起行为。`previous_environment_dormant`（获取 E1 → 校验 tenant/id → 匹配 Paused/Deleted）是创建门与切换决策点共用的共享函数，两处共用同一份"dormant"定义。E2 就绪时若已是 Paused（创建后被外部 pause），走 `Paused => ()` 直接切换，不再发起 pause。

`pause` 能力是 dormant 升级的硬依赖：`Environment::pause` 默认返回 `Unsupported`，部署的 Environment 适配器必须实现 `pause` 才能让休眠沙箱走"立即 checkpoint 再切换"路径。未实现的部署在候选就绪、E1 已休眠时，`checkpoint_candidate` 会返回 `Unsupported`，reconcile 与 `Invalid` 同等处理——记录警告后**停止主动重试**，等待外部变更（alias 改动、成员变化、进程重启）再检查，**不降级为"不 checkpoint 直接切"**。active 升级路径（E1 活跃、E2 保持 Running 切换）不调用 pause，不受此影响。

### 候选 Checkpoint 与失败恢复

别名收敛的单轮预算默认 120 秒，下限 60 秒，后台任务另为 Pause 发布留出 15 秒。旧 Environment 已休眠时，Activator 需要至少 60 秒剩余预算才发送候选 Pause。预算不足时将候选保留为 Running，交给下一轮处理。候选 Pause 的捕获预算固定为 60 秒。HTTP 适配器在捕获预算之外最多再等 15 秒，以接收 Paused 发布结果。同一候选的 Pause 请求 ID 固定。结果未知时，下一轮先查同一候选，必要时重放原请求。

Pause 返回 Invalid 或 Conflict 后，Activator 重新查询候选。已 Paused 就提交切换。仍为 Running 时保留候选，按普通错误处理，Conflict 可重试，Invalid 记录阻塞并等待变更或恢复扫描。过渡中的候选留待下一轮检查。

候选进入 Failed、Deleted，或 Pause 被拒后确认候选已不存在时，Activator 先将候选标记为 Retiring，并在同一次提交中预留后继 Environment ID。后继沿用候选已固定的版本、镜像和快照选择；如果有快照，先为后继取得引用，再清理旧候选。确认旧环境已删除或不存在、释放其关联资源后，secondary 才替换为 Preparing 后继。删除结果未知时保留清理进度，不启动后继；清理遇到临时故障时继续处理同一个候选。期间 current 继续服务。

同一 Binding generation 连续重建同一目标版本时，后台从失败候选清理完成起依次等待 5、10、20、40、60 秒，后续每次等待 60 秒，已保存的 Preparing 后继也遵守该等待。重试清理只算一次候选失败。等待期间释放 Worker，Binding 通知和仍选中同一版本的策略更新都保留原截止时间。切换成功、目标版本变化、Binding 删除或更换 generation 后清除退避。同一 Activator 实例中的按需请求与后台协调共享这份退避。退避仅保存在该实例内存中，进程重启重新计数，订阅重连保留。分片归属变化只清理失去归属且没有在途使用的退避槽位，不统一重置所有退避。

### 创建排队取消与退避

`HttpEnvironment` 适配器保留 Platform 的 `adx_core::scheduling::SchedulingFailure`，映射为 `EnvironmentError::SchedulingCancelled`。确定排队取消允许发起下一次创建尝试；HTTP 必须同时为504且包含 `DEADLINE_EXCEEDED / never / not_started / schedulingFailure`。普通超时、响应丢失、单独的 Env 不存在、损坏诊断和任意业务启动失败均不构成推进尝试的依据。Platform 的排队超时保持原行为；API Server 的完成缓存仍保留600秒，成功重放会检查现有本地 Env 目录：当前 Running Env 返回其信息及创建 requestId；确认不存在或执行终止返回已有终态错误。

Activator 将每个仍被 Binding 引用的 Env 的当前尝试序号、下次检查时间和退避秒数保存在 `creation_attempts`。收到确定取消，或当前分配的精确终态 CREATE 回复并再次确认缺失后，按 Binding generation、活动引用和原尝试元数据做 revision CAS，仅推进一次序号；同一个 Env ID、版本、规格及 Volume UID 不变。序号0保持原 Request ID，后续 Request ID由tenant、Env ID和序号派生；多副本及进程重启复用同一尝试身份。结果未知继续查询或重放原身份，不能通过新序号续开未知操作的预算。单独的终态 CREATE 回复或单独的普通 GET 缺失均不授权推进尝试；已保存成功确认的原 Environment 经认证查询不存在后，改用新的 Environment ID，见[按需重建](#已删除-environment-的按需重建)。

确认取消后，退避为5、10、20、40、60秒并在60秒封顶。后台将对象放回待处理队列，等待期间不占worker；Alias 变化、成员变化或进程重启可能提前唤醒检查，但持久化的下次创建时间仍生效。每轮先查询候选 Env；已有 Pending/Starting、重启恢复、Paused或Failed 执行均直接观察，不再 CREATE。候选不存在且达到检查时间后，统一查询旧current Env，不区分无卷、共享卷或独占卷模板：旧Env仍在运行、启动、暂停中、恢复或失败时只延后检查，不发创建请求、不推进尝试序号；旧Env已Paused/Deleted或查询不存在时才提交候选创建。这项升级策略在候选第一次创建前即生效，也适用于后续重试；Binding首次激活current不检查旧Env。Running仅表示旧Env尚未暂停，不证明有活跃连接；该检查不主动pause旧Env，也不构成查询与创建之间的原子排空保证。仅查询不存在不授权改变Request ID，结果未知仍保留原尝试身份。

Activator不读取卷occupancy；卷的实际占用、释放与准入始终由Platform判定。独立 Binding 仅对尚未保存 UID 的卷调用既有 Ensure，并以 Binding generation 持有 owner；已有 UID 的卷直接填入 mount，由 Platform 固定引用和执行授权校验。共享池成员沿用原有 Environment owner 流程。

## 已删除 Environment 的按需重建

新建 Binding 从首次 Ensure 开始持有代际卷 owner。已有实验 Binding 按[停机升级与回退](../deploy/README.md#停机升级与回退)清理重建，不隐式迁移卷关联或补造创建确认。

Environment 使用普通 UUID，复用 API Server 现有 600 秒完成缓存及平台删除回执；它们不提供跨服务重启的全局创建围栏。`creation_attempts` 的 `acknowledged` 只记录成功 CREATE 或身份匹配的 Running/合法 Pause 观察，不复制 Platform 生命周期。保存过成功确认的 current 经认证 GET 确认不存在时，下次访问复用同一 Binding generation、版本、参数和固定卷 UID，准备新 Environment ID；适用于 Platform 已完成回收或手工删除的执行。TTL 判断与 Resume 仲裁由 Platform 负责，recipe 不因快照过期自行认定 Environment 不存在。普通 Pause/Resume 保持原 ID，仍存在的 Failed 执行由 Platform 处理。

首次创建结果未知且未观察到确认运行时，继续原 ID/Request ID，不因普通 404、Conflict 或超时更换身份。当前首次分配收到精确终态 CREATE 回应且再次认证查询缺失时，复用已有创建尝试退避，以原 Environment ID 和下一次 Request ID 继续。未确认的候选仅在收到匹配 Environment ID/Request ID 的既有 cached-terminal 409 后，再次认证查询不存在，才准备后继。鉴权、凭据和传输失败均不作为不存在。若回复丢失且原运行记录、原请求完成结果均不可用，则继续原身份查询或重试；不保证此时自动换新 ID，也不额外隔离迟到的旧 CREATE。Volume Ensure 结果未知时同样保留原 Binding 身份；不新增跨服务迟到请求围栏。

同一 Activator 进程内，按需请求和后台协调共用按 Binding scope 串行的候选失败退避，
以 generation 和目标版本区分，首次清理完成后等待 5 秒，连续失败最多等待 60 秒。
清理尝试失败后，同进程对同一 generation 和待退役 Environment ID 统一等待 5 秒再重试；
后继创建退避期间，按需请求仅按递增间隔检查其他副本是否已完成切换。
排队和退避都受当前请求 deadline 约束；其他 Binding 不等待该 scope 的平台 I/O。
该退避仍为进程内状态，不提供跨副本或重启后的统一重试时钟。
另一 Activator 可以在原副本等待期间推进同一候选；多个副本仍通过 Binding CAS 和
Platform 幂等创建复用同一 Environment 身份，不保证跨副本统一的最短重试间隔。
固定版本与 Alias 使用实际目标版本决定是否提前唤醒；Alias 目标变化后仍须遵守同一个退役 Environment 的清理退避。
新 current 已可服务时，旧 Retiring 清理失败保留待办并继续重试，不阻止返回新 current。
显式激活发现替换实例仍在启动时，`wait_ready=false` 直接返回候选阶段和 `ready=false`，
原 current 保持到候选就绪；`wait_ready=true` 复用激活的递增轮询间隔和截止时间预留。
已知候选仍在启动或尚处于创建退避，等待预算耗尽时返回 `not_ready`。
创建退避内尚未提交 CREATE 时，`wait_ready=false` 立即返回 `ready=false`、`runtime_phase=null`。
等待轮询取得的成功观察会保存为该候选的创建确认；若随后权威查询确认该候选消失，使用预留的新 ID
继续重建，保持原 Binding generation 和固定启动、卷决议。
正常删除集中释放一次 Binding generation owner；迟到的旧代 Ensure 仍执行代际补偿。

重建复用 Preparing/Retiring、幂等创建及 Ready 后 CAS 切换，并发和中断沿用已保存的候选。创建尝试在并发期间已变化时，先校验原 generation 和活动引用，再重新查询；同一候选已由其他副本切换为 current 时复用该结果，不把正常进度变化当作平台业务冲突。快照引用交接阶段的同代引用推进同样重新读取，删除、换代及平台业务拒绝仍直接返回。候选已得到成功确认，或收到上述精确终态回复，并经认证查询不存在时，才在 Retiring 引用中预留后继 ID，清理后转为 Preparing；后继保留候选已固定的版本及镜像或 Golden 决议，不重新选择 Golden。固定 Golden 先取得后继引用，再释放原候选引用；后继提升或取消与当前别名修订在同一 Binding CAS 中仲裁，取消的后继先进入已有 Retiring 再清理，不凭旧的别名查询直接删除；请求中断或重启继续同一预留 ID，删除 Binding 或切换目标会同时清理预留引用。未确认或查询失败保留原身份。候选固定原版本、参数、Golden 决议和卷 UID；固定 Golden 不可用时不能降级镜像。首次创建把卷 owner 与 Binding generation 关联；Environment 替换不释放它，删除 Binding 时释放。重建不再调用 Ensure 或追加 owner，只挂载已保存的 UID；卷缺失或 UID 不符由 Platform 的固定引用与挂载授权拒绝，不作为 Binding CAS 冲突重试，也不创建空卷替代。SFS→OBS 卷归档恢复属于 #120，本实现不提供。

成功缓存保持原热路径，不逐请求查询生命周期；过期、显式刷新或转发失败后的 bypass 才回源。后台收敛继续已有候选，不为稳定 Binding 额外扫描登记。

跨版本升级中，Alias目标变化会先退役原候选；清理完成时同时移除该候选的创建尝试元数据，不改Binding generation。同版本按需重建先沿用已保存的候选完成恢复。此机制不会改变业务请求对current的解析、主动暂停旧Env或保留休眠状态的既有灰度行为。

### 共享别名成员就绪

Activator 启动后自动对账共享池。控制器在别名配置提交后逐批持久化并创建固定版本成员。Platform 报告 `Running`、`ready=true` 和运行 ID 后，成员进入 `ready`。Run 记录观察到的分配代次和创建代次，已隔离的成员不能被迟到的就绪响应重新启用。Activator 无需访问 Run Ingress。

实际接收请求的 Run Ingress 在准入后等待本地订阅出现与该 Environment 和运行 ID 匹配的可连接路由。路由传播延迟不改变全池的成员状态。

共享池按 `(tenant, template, alias)` 管理。启用注册时，Activator 订阅 Redis 中的等待队列变更，按池汇集 100 ms 内的变化，定向计算容量和调度成员，每秒全量对账以补偿跨副本或丢失的通知。成员对账负责检查排空超时，扩容依据未绑定的等待会话和可用转发名额。每个 Run Ingress 副本对有本地等待者的池合并续租，名额释放时唤醒对应成员或版本的队首。其他入口副本订阅 Redis 的成员变更，并以 150 ms 周期检查补偿丢失的通知。多个副本通过条件事务复核池修订、等待组与成员状态。弹性创建先登记唯一 ID 并预留服务名额，随后转换成同一 ID 的成员。并发准入与排空竞争同一条成员记录。详情见[共享池管理](../reference.md#共享池管理)及[运维设置](../reference.md#自动扩缩容及运维配置)。
