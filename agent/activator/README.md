# Activator

Activator 是无状态产品控制模块，可作为独立进程 `adx-activator`，也可嵌入 API Server 所在进程。多个副本连接相同 ADX Redis namespace，通过条件写提交唯一 AgentBinding 身份。独立模式调用 API Server 的现有 Environment HTTP 管理接口；嵌入式模式直接调用 API Server 的 Environment 应用服务。独立模式可通过 Redis 注册成员租约；启用别名目标态收敛后按 Rendezvous Hash 分工，无选主或逐 Binding 排他工作锁，不承担 Environment 健康恢复。

Gateway 在独立模式通过 ActivatorClient 发起 HTTP 请求，在嵌入式模式通过 LocalControl 直接调用 Activator。公开认证与业务流量转发留在 Gateway；Activator 管理 Template/AgentBinding 状态。配置见[Agent 进程配置](../README.md#进程配置)。

Agent 的 `CreateEnvironment`/`ExecutionSpec` 在本 crate 的 `environment_request` 转成通用 Environment 创建请求；`HttpEnvironment` 与 `LocalEnvironment` 共用映射、操作 ID 和响应解释。API Server 只转换自己的 Environment 请求到 Platform EnvironmentSpec，并负责 runtime 注入。嵌入式适配通过 `EnvironmentApplication` 调用同一 `EnvironmentService.create_request()`，不依赖 Ingress mapper，也不在 Agent 层构造 Platform 类型。两种模式的创建预算均取 `request_timeout_seconds`，默认 60 秒。调用等待仍受请求剩余期限约束；提交后超时保留原 ID 并返回 OutcomeUnknown。

Activator 创建请求统一携带内置 `restartPolicy`：最多重启 3 次，首次退避 5 秒、最大退避 60 秒。该策略由 Platform 执行，不增加模板字段，也不在 Binding 中复制参数或策略快照；已存在 Env 的规格不会随 Activator 升级改变。

两种部署共用 `ActivatorConfig`。独立进程将 `redis_url`、`namespace`、`request_timeout_seconds`、`binding_cache`、`paused_rebuild_enabled`、`registration` 和网络配置放在 `ADX_ACTIVATOR_CONFIG` 指向的 JSON 顶层；嵌入式部署将相同字段放在 `ADX_AGENT_CONFIG` 的 `embedded` 对象中。

独立进程同时配置自身的 HTTP 监听和连接 API Server 所需的字段，示例见 [local.json](examples/local.json)。入口服务凭据为 `ADX_ACTIVATOR_SERVICE_TOKEN`。`environment_url` 指向 API Server（示例端口 8081 须与其 `listen` 配置一致），`environment_api_key_envs` 将租户映射到保存该租户 Platform API Key 的环境变量名，例如 `{"tenant":"ADX_PLATFORM_TENANT_API_KEY"}`。这里的 Platform API Key 用于 Environment 管理，与最终用户的模型 API Key 无关。凭据内容不写入 JSON；配置了映射时，未配置租户的查询返回 NotFound，创建/删除在提交请求前返回 Unavailable。每项 key 必须属于对应租户，不能使用跨租户管理员 key；现有查询响应不含租户字段，Activator 无法独立验证配置归属。HTTP 明文必须显式允许，否则客户端需要 TLS 和受信任 CA。

连接可信单租户的免 Key API Server 时，可省略 `environment_api_key_envs` 或设为 `{}`；Environment 管理请求将不带 Authorization，由 API Server 决定是否接受。配置映射中的空 Key 也会省略该请求头。Gateway 与 API Server 的 `unauthenticated_tenant` 必须一致，使 AgentBinding 与 Environment 归属同一租户；默认 API Key 鉴权服务仍拒绝缺失或错误的凭据。

模板发布者通过 `auto_prepare_snapshot: true` 启动 Golden 制备。独立与嵌入式 Activator 都基于不可变模板版本构造匿名制备任务，通过原生 Environment 接口提交给 API Server 和 Coordinator。版本与入队使用同一事务，后台扫描持久任务并沿原 UUID 重试，取得 Platform 制品保护后回填对应版本。新 Environment 的 Golden 选择按版本和已提交的决议执行。部署需同步更新使用 Agent 模板类型的 Gateway 和 Activator，启用嵌入式 Activator 时同步更新承载它的 API Server。业务镜像须遵守模板声明的就绪契约，并在首次认证连接后绑定真实工作区。新制备的版本 3 契约不注入 `GOLDEN_PHASE`，且 `restore_env` 必须为空；版本 2 配方不用于新分配，已有 Binding 的固定决议仍保留原配方环境。升级前在途任务完成时仍先取得制品保护。使用版本 3 Golden 需发布新模板版本。模板发布者负责可进入种子和快照的环境配置，Activator 不按变量名或内容实施 Golden 专属过滤。

模板版本的 `prefer_golden_snapshot_source: false` 仅在新建 Environment 使用 Golden 时生效。共用请求构造保留 `snapshotId`，并通过现有 `scheduleAffinities` 提交 `ADX_CHECKPOINT_STORAGE Exists` 软节点亲和；共享快照的合格节点获得相同加分，Coordinator 跳过默认源节点偏好。发布含 `false` 的模板之前，先更新所有读取 Agent 模板的 Gateway 和 Activator；嵌入式部署更新承载它们的进程。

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
| `bindings/activate` | scope、expected_generation?、bypasscache?、parameters? | 热命中续期返回 AgentBinding 绑定；未命中或显式 bypass 时读取 Redis 并查询/创建 Environment |
| `bindings/delete` | scope | 平台确认删除或明确返回 NotFound 后条件清理元数据 |

仅可信服务可传入租户 scope；公网租户认证在 Gateway 完成。端点不持有用户流量，不限制 HTTP/WS/SSH 并发。`x-adx-deadline-ms` 传递入口绝对期限，创建 Environment 时以剩余期限限制 API Server HTTP 等待。API Server 当前不接受此绝对期限：`createTimeoutSeconds` 使用固定配置，使相同创建操作的重试请求体保持一致；后端可能继续运行到自己的期限。参与调用的主机需要同步时钟。写入响应超时不表示拒绝，调用方复用原身份查询或重试。

列表默认每页 50 条，最多 100 条，返回 `bindings` 和 `next_page_token`。分页 token 绑定租户、模板及 template_ref，非法参数或跨范围 token 返回 Invalid；模板不存在返回 NotFound。列表包含 Deleting 元数据，不表示平台运行状态，并发更新期间不提供快照。删除完成后的独立回源请求可重建同名 AgentBinding；回源发现 Deleting 返回 Conflict。其他副本的热缓存允许短暂陈旧，删除中的并发请求可能成功或失败。

同一次 HTTP/WS 用户请求在 Gateway 内部重试时，携带首次选定的 `expected_generation` 和 `bypasscache: true`。元数据已删除或属于新 generation 时返回 Conflict，不重新创建或转到另一次生命周期；`expected_generation` 不属于用户的调用参数。

`/health/live` 表示进程存活；未启用别名收敛时 ready 表示启动完成，后续存储故障由回源明确返回。启用收敛时 ready 还要求订阅恢复和初始扫描完成；断线期间 alias 缓存不作为最新状态。不会周期全表扫描或进行 Environment 健康轮询；成员续租与列表刷新独立运行。

发布文件使用 TemplateDraft，不含 version。不带发布幂等键时每次成功发布生成新数字版本（即使内容相同）。有 `Idempotency-Key` 时沿原键重放返回原版本；没有键的超时应查询权威记录。序列按 tenant/template 隔离，并与快照原子提交；旧数据必须先经运维转换，服务不会自动编号旧字符串版本。

对私有 OCI 镜像，可在共用配置添加 `"image_registry_auth_file": "/registry/.dockerconfigjson"`，并为 Activator 只读挂载 Docker auth 文件。仅在发布时查询文件 `auths` 中匹配的 registry。凭据键可用仓库主机名和端口，也可带 HTTPS scheme 或 `/v1/`、`/v2/` 后缀。registry 和 Bearer 鉴权地址须同源且使用 HTTPS。查询成功时，镜像的 digest 引用作为模板版本记录的内部字段保存，公开模板继续显示原 tag。查询失败或未配置时，模板沿用原引用。自动 Golden 制备与恢复使用相同的有效镜像。解析成功时配方记录 `image_digest`，沿用 tag 时省略该字段。新 Binding 遇到与有效镜像不兼容的历史配方时使用冷启动，模板仍可查询。建议为生产 registry 配置认证文件，以固定可变 tag 在发布时指向的内容。Activator 创建 Env 时使用版本已保存的引用，历史模板缺少 digest 时也继续使用原引用。创建和恢复过程沿用运行时自己的镜像拉取与缓存机制。

启用镜像解析前先完成所有 Activator 副本的滚动升级。旧版 Activator 读取带内部字段的新模板会失败。

## 激活缓存

模板缓存位于 Activator 持有的 AgentState，按 tenant/name/version 隔离，容量 1024，采用 FIFO。模板成功读合并在途请求；模板缺失或存储错误不作为结果缓存。Gateway 也保留同样的不可变模板缓存；版本管理查询和首次预热决议读取制备结果，不会永久缓存 pending。

AgentBinding 缓存按完整 scope 保存已确认的 Target（含 generation、environment_id、service），采用 LRU 和滑动 TTL。`binding_cache.capacity` 默认 200000，设为 0 禁用；`binding_cache.idle_seconds` 默认 18000（5 小时），必须为正。每次命中更新最近访问顺序和时间；持续访问可以无限续期。闲置过期只在下一次请求访问时检查，不触发后台工作。容量满时淘汰最久未访问的条目，不删除权威 AgentBinding 或 Environment。

`bindings/resolve` 和原始激活的全热请求均使用同一绑定缓存；resolve 在 Activator 校验协议/端口并返回确定的端口，Redis 和 Environment API 均为零次。未命中或 bypass 先取消旧成功标记，再读取 Redis；平台返回身份一致的 Running/ready 或 Pausing/Paused/Resuming，且元数据复核通过后才填充。失败或取消不恢复旧成功标记，较早在途结果不能覆盖后发刷新。删除入口主动失效本副本缓存；启用 registration 时通过 Redis Binding 通知失效其他副本缓存，传播期间允许短暂陈旧；未启用时保留按请求刷新。TTL 管理闲置数据，不保证实时状态一致，删除过程中请求允许成功或失败。

`bypasscache` 默认为 false；true 跳过 AgentBinding 成功绑定，不绕过不可变模板、认证或身份校验，不强制重建 Environment。已有 Running Environment 通过 GET 复用，平台确认不存在时才按原身份 CREATE。HTTP/WS 既有的一次发送前目标重试强制 bypass，并固定 generation；同名重建返回 Conflict，不切换生命周期。SSH 没有新增自动重试。Platform/Environment API 不变。

### 内存容量

默认容量为 200000 条。缓存包含 Binding parameters，其内存占用随参数数量和长度增加。当前字段布局新增后尚未重新测量 RSS，不使用旧结构体的测量值估算本版容量。

更长标识、多 service、请求在途状态和内存分配器都会改变占用。容量按需调整，无按字节硬限额。可运行：

```sh
cargo test --locked -p adx-activator --lib binding_cache_memory_profile -- --ignored --nocapture --test-threads=1
```

## 实例注册

`registration` 为可选配置；配置后同时启用下述别名后台收敛，要求 Redis 通知能力就绪；缺省使用静态地址并按请求处理。示例：[discovery.json](examples/discovery.json)。`instance_id` 在活跃副本之间必须唯一，建议重启后保持稳定；`advertise_url` 必须是 Gateway 可直达的单实例地址，不能使用 `0.0.0.0` 或多实例随机负载均衡地址。地址及认证/TLS 校验沿用 ActivatorClient 的传输策略。

进程绑定监听端口后先注册，再开始服务；注册失败会拒绝启动。默认租约 15 秒，心跳 5 秒；`lease_seconds` 范围 6–300，`heartbeat_seconds` 至少 1 且不超过租约的三分之一。Redis 服务端时间决定租约是否到期，与 AgentBinding 的 5 小时滑动 TTL 独立。成员记录的 `ready` 在请求处理能力就绪（Activator 入槽）后才置位；`draining` 翻转在一个轮询周期（250ms）内被续租写入并 `publish_changed` 通告，Gateway 不必等心跳间隔加刷新周期——嵌入宿主即使在下一次常规续约前退出，成员也已可见为 draining。正常退出时先停心跳并注销，然后结束 HTTP 服务；成员移除始终由显式 shutdown 或租约过期承担（draining 成员保持可观察而非消失），异常退出靠租约过期被发现端移除，Gateway 默认最多还需一个刷新周期才看到变更。

incarnation 在进程生命周期内保持稳定：初始化重试复用同一身份，续租对自身未过期租约幂等，重试不再自撞 Conflict。同一个活跃 ID 的其他 incarnation 无法续租或注销它；异常退出后立即用相同 ID 启动仍可能在旧租约到期前返回 Conflict，调用方应在租约到期后重试。后续续租失败会产生 tracing 警告；不会修改 AgentBinding 元数据或发起 Environment 恢复。成员 ID 同时用于请求亲和与后台 Binding 分工，任何 Activator 仍可通过 Redis 恢复 AgentBinding 身份。排空期新请求被拒绝为 HTTP 503 并附带 `adx-not-accepted: true` 响应头，Gateway 客户端据此以同一请求体安全换成员重试。

## Environment HTTP 适配契约

- 创建：`POST /api/environment/v1/environments`，将 `adx-<generation>` 拆为 namespace/name，保留镜像、隔离 runtime、资源、业务 env、模板 service 端口、渲染后的 mounts、模板 lifecycle、`init_timeout_seconds`、`readiness_probe` 和 `inheritEntrypoint=true`。Activator 将模板和部署出站规则合并到 `network`。模板 readiness 支持 HTTP、TCP 或 exec 单动作，Activator 映射为公共 Environment 的 `readinessProbe`；runtime profile 由 API Server 注入。显式启动覆盖与保留环境变量在提交前拒绝。
- 查询：`GET /api/instances?instance_id=<id>`，检查单条记录的 ID，Running 才标记 ready。没有返回的 runtime ID 不合成；404 表示当前不可见，不能确认已删除。
- 删除：`DELETE /api/environment/v1/environments/<id>`，API Server 确认成功返回 Deleted；明确 HTTP 404 返回 NotFound，Activator 对这两种结果均按 generation 条件清理 Binding 及其 parameters。断连、超时或不完整响应保留 OutcomeUnknown，不清理绑定。
- 删除使用由动作、tenant 和 Environment ID 确定的 `X-Request-Id`；创建还包含持久化的尝试序号，仅在确定分配前取消，或 CREATE 明确终态且再次确认 Env 不存在后推进；同一组 Activator 副本须使用一致的创建规格、网络配置与 `request_timeout_seconds`，未完成操作期间改变请求体会被 API Server 的幂等校验拒绝。禁止重定向及自动重放。HTTP 400/409 映射 Invalid/Conflict，查询 403 映射 NotFound；创建/删除 403 和所有 401 表示上游鉴权不可用，不触发删除收尾。读响应丢失为 Unavailable，写响应丢失为 OutcomeUnknown。

旧配置中的 `ADX_ENVIRONMENT_SERVICE_TOKEN` 已移除；Activator 使用 API Server 管理地址与 `environment_api_key_envs`。Ingress 不再提供 `/api/environment/v2/instances`。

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

模板 lifecycle 的空闲窗口、pause retention/timeout/storage 映射到 `idleTimeoutSeconds`、`idleAction`、`pauseOptions`；默认策略不额外写入请求字段。生命周期状态只作为 Platform 观察值，不持久化到 AgentBinding。暂停相关状态返回稳定 Target，ready 仍为 false；真正的鉴权业务流由 Gateway EnsureRunning 唤醒。该行为对热缓存、冷缓存及 bypass 一致，不增加 Agent 自己的恢复控制器。配置与边界见 [自动暂停与按需恢复](../README.md#自动暂停与按需恢复)。

激活请求的 parameters 为原始 URL 表单字节，由共享激活流程仅在 Binding 缺失时解析。已有 Binding 完全忽略输入；并发创建复用成功落库的参数。Template.env 与 mounts.host_path 使用持久化参数渲染。参数当前明文存储，无独立 prepare 或模型专用 launch 配置。

Volume 定义、固定 UID、Binding 关联及迟到激活补偿见 [Agent 受管卷](../README.md#受管卷)。创建连接断开在原请求期限内查询原身份并退避重试；不增加持久化创建等待队列。

Volume management retries preserve the saved Binding and original deadline.
Explicit credential/request refusals, missing resources and returned identity
conflicts fail immediately; transport ambiguity or a missing UID in an ensure
success remains an unknown outcome. Volume IDs use 1–256 ASCII letters, digits,
dots, underscores or hyphens, excluding the URL-normalized `.` and `..` segments.

## 别名收敛配置

独立和嵌入式 Activator 均由 `registration` 自动启用后台协调，没有单独的 `reconciliation` 配置字段或启停开关。独立模式示例见 [discovery.json](examples/discovery.json)，嵌入式模式在 `embedded` 内提供同样的 registration：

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

参与后台收敛的所有副本使用相同 Redis URL/namespace 和各自稳定且唯一的实例 ID。独立模式的请求侧可通过同一 Redis 注册目录发现可调用的 Activator。嵌入式 `advertise_url` 是注册身份地址，不新增内部 HTTP 监听或改变本地调用模式；远程 ActivatorClient 的发现目录不能包含没有内部 HTTP 接口的嵌入式成员。

启用 registration 时，Redis 由部署者配置 `notify-keyspace-events 'K$g'`；Activator 仅检查，不自动修改。需要 CONFIG GET、PSUBSCRIBE 和普通元数据访问权限。启动先确认订阅，再扫描持久化 Binding；断线后先订阅再补读，恢复期间 readiness 返回 503 且 alias 缓存不作为最新状态。成员列表默认每 5 秒刷新，变化后重新分配 owner 并扫描，包括缩容和租约过期。没有周期全量 Binding 扫描；已开始工作的对象按结果短暂退避后继续核对。owner 只用于减少重复调用，CAS 与 Platform 幂等仍为正确性边界。

Scope 请求示例：`{"scope":{"tenant":"tenant","template":"app","template_ref":{"alias":"production"},"binding_id":"workspace"}}`。版本引用改用 `"template_ref":{"version":"1"}`。内部 Scope 保留类型，外部 URN 只通过 reference 是否纯数字解析版本或 Alias。返回的 AgentBinding current/secondary 包含真实版本及 EnvID；Binding generation 在升级期间不变。

Alias 配置统一通过 Ingress 的公开 Agent 管理 API 写入，独立和嵌入式模式使用同一路径与租户 API Key，身份规则与模板发布一致。Ingress 从凭据确定 tenant，从 URL 确定 template/alias；请求体不接受 tenant 覆盖。内部 aliases/put 仅供 Gateway→独立 Activator 服务间 RPC，运维不需要直连该端点或 Redis。

先发布 app 的版本 1、2，再保存完整目标态：

```sh
curl --fail-with-body -X PUT "$ADX_SERVER_ADDRESS/api/agent/v2/templates/app/aliases/production" \
  -H "Authorization: Bearer $ADX_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary '{"seed":"stable","versions":[{"version":"1","weight":9},{"version":"2","weight":1}],"expected_revision":null}'
```

响应为 `{"alias":{"config":{...},"revision":"..."}}`。更新前 GET 同一路径，将 `alias.revision` 填入 expected_revision，并提交最新完整分布；seed 保持不变。409 表示并发修改，应重读后编辑；超时可能已写入，先查询同一 Alias，不能盲目重试。首次配置和改权都只保存目标态，由后台主动准备，不等待流量触发。

Alias 更新仅分页读取该 tenant/template/alias 的现有 Binding 索引，再按 owner 分工。启动、订阅恢复和成员变化仍进行全量恢复扫描；单个 Binding 通知只入队该对象并失效缓存。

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

别名收敛的单轮预算默认 120 秒，下限 60 秒，后台任务另为 Pause 发布留出 15 秒。旧 Environment 已休眠时，Activator 需要至少 60 秒剩余预算才发送候选 Pause。预算不足时将候选保留为 Running，交给下一轮处理。候选 Pause 的捕获预算固定为 60 秒。HTTP 和进程内适配器在捕获预算之外最多再等 15 秒，以接收 Paused 发布结果。未知结果在其他副本和后续轮次仍可用原操作 ID 和相同请求体重放。确认 Pause 被拒绝且候选仍为 Running 时推进尝试序号，最多四个序号。权威状态已是 Paused 时直接提交切换。

确认候选进入 Failed 或 Deleted 后，Activator 先提交退役意图，再经 Platform 清理 Environment 和关联。连续四次明确拒绝 Pause 的候选也按此流程退役。同一 Binding generation 和版本变更的重建间隔为 5 秒、15 秒、45 秒、2 分钟和 5 分钟，后续每 5 分钟重试。冷却期间继续使用原 current。进入分钟级冷却时记录 Binding scope、源版本、目标版本和失败次数。切换完成或 Binding 删除时清除这组重试元数据。

### 创建排队取消与退避

HTTP 与进程内 Environment 适配器保留 Platform 的 `adx_core::scheduling::SchedulingFailure`，映射为 `EnvironmentError::SchedulingCancelled`。确定排队取消允许发起下一次创建尝试；HTTP 必须同时为504且包含 `DEADLINE_EXCEEDED / never / not_started / schedulingFailure`，进程内调用使用协议的取消标记。HTTP 与嵌入式模式还支持下述已结束创建的重试。普通超时、响应丢失、单独的 Env 不存在、损坏诊断和任意业务启动失败均不构成推进尝试的依据。Platform 的排队超时保持原行为；API Server 的完成缓存仍保留600秒，成功重放会检查现有本地 Env 目录：当前 Running Env 返回其信息及创建 requestId；确认不存在或执行终止返回已有终态错误。

Activator 将每个仍被 Binding 引用的 Env 的当前尝试序号、下次检查时间和退避秒数保存在 `creation_attempts`。收到确定取消后按 Binding generation、活动引用和原尝试元数据做 revision CAS，仅推进一次序号；同一个 Env ID、版本、规格及 Volume UID 不变。序号0保持原 Request ID，后续 Request ID由tenant、Env ID和序号派生；多副本及进程重启复用同一尝试身份。结果未知继续查询或重放原身份，不能通过新序号续开未知操作的预算。

确认取消后，退避为5、10、20、40、60秒并在60秒封顶。后台将对象放回待处理队列，等待期间不占worker；元数据通知、成员变化或进程重启可能提前唤醒检查，但持久化的下次创建时间仍生效。每轮先查询候选 Env；已有 Pending/Starting、重启恢复、Paused或Failed 执行均直接观察，不再 CREATE。候选不存在且达到检查时间后，统一查询旧current Env，不区分无卷、共享卷或独占卷模板：旧Env仍在运行、启动、暂停中、恢复或失败时只延后检查，不发创建请求、不推进尝试序号；旧Env已Paused/Deleted或查询不存在时才提交候选创建。这项升级策略在候选第一次创建前即生效，也适用于后续重试；Binding首次激活current不检查旧Env。Running仅表示旧Env尚未暂停，不证明有活跃连接；该检查不主动pause旧Env，也不构成查询与创建之间的原子排空保证。仅查询不存在不授权改变Request ID，结果未知仍保留原尝试身份。

Activator不读取卷occupancy；卷的实际占用、释放与准入始终由Platform判定。重试前仍按既有流程ensure并固定Volume UID，不新增卷管理接口。

### 已删除 Env 的请求触发重试

HTTP 模式复用线上既有 CREATE 错误协议：409 的 `message` 必须精确为 `environment create has a terminal result; query its failure`，且 `error` 为 `CONFLICT / never / not_started`，`environmentId`、`requestId` 必须与本次 CREATE 相符。此时再次查询原 Env；只有确认仍不存在，才通过已有 `creation_attempts` 的 CAS 推进序号并保存退避，返回 `CreationDeferred`。后续请求在退避结束后沿用原 Env ID、Binding generation、模板版本、参数和 Volume UID，以新序号派生 Request ID。多个副本复用同一次 CAS 结果，不建立新 Env 引用或 secondary，不清理 SFS。

创建序号用于派生唯一 Request ID，覆盖此前已确认取消及删除恢复的尝试；成功后不清零，也不作为 Env 生命周期内的恢复次数上限。每次终态确认最多通过 CAS 推进一次并返回 `CreationDeferred`，后续请求仍受持久化退避和单请求 deadline 约束。退避秒数也跨删除事件累积，成功不归零：同一 Env 引用后续恢复继续按5、10、20、40、60秒封顶推进，不会每次删除都从5秒开始；只有引用退役并清除创建尝试元数据后才重置。正在删除的 Binding、当前仍存在的 Env、普通409、身份不符及未知结果不会推进序号。没有新增健康扫描或后台同版本重建控制器。嵌入式 API Server 仅为 CREATE 保留同一条精确的 FailedPrecondition 终态原因；Activator 再执行相同的当前 Env 确认及 CAS，不新增错误协议或字段。

API Server 在重放 CREATE 成功缓存前校验现有本地 Env 目录，Activator 直接使用已确认的 CREATE 成功响应，不再增加成功后的 GET。该 Activator 行为需要配套 API Server 的成功缓存校验修复；终态 409 后确认原 Env 不存在的 GET 仍保留。

Alias目标变化会先退役原候选；清理完成时同时移除该候选的创建尝试元数据，不改Binding generation。此机制不会改变业务请求对current的解析、主动暂停旧Env或保留休眠状态的既有灰度行为。

## 暂停到期后的按需重建

`paused_rebuild_enabled` 默认 `false`。独立 Activator 将其放在顶层，嵌入式部署放在 `embedded` 内。先同步更新 Coordinator、adxlet、API Server、Gateway 和 Activator，再开启此配置。本次更新会改变 Binding 持久化格式，不支持新旧 Activator 读写端混跑；整体更新时先停止旧读写端，完成组件更新后再启动。普通 Pause/Resume 保持同一个 Environment ID；暂停保留期到期并确认退役后，激活同一个 Binding 会分配新 ID。

```json
{
  "embedded": {
    "redis_url": "redis://127.0.0.1:6379/0",
    "namespace": "adx-environment-local",
    "paused_rebuild_enabled": true
  }
}
```

激活先为当前分配保留租户和 owner 隔离的 Platform observation，并以固定 UID 保留 `binding-<generation>` 卷引用。登记意图先写入 Binding，外部写入结果未知时沿原身份补做。开启功能的 Binding 不直接返回成功缓存，显式 resolve 与业务访问都检查权威生命周期；关闭此功能的未登记 Binding 保持原有热缓存路径。`observation_pending` 只允许尚未首次提交的分配预登记，不把存量 Environment 的缺失当作新分配。

关闭配置后，已登记 Binding 及其升级候选继续维护既有 observation 和卷保留引用，直到 Binding 删除时释放；配置关闭只停止自动重建。

Platform 先仲裁 Resume 与到期清理。已接受的 Resume 持有原暂停恢复点直至操作完成；清理先取得准入时，后续 Resume 返回可重试的不可用。Activator 等待 `retiring` 结束，只在 `retired` 且 `pause_retention_expired=true` 时准备 `secondary.purpose=paused_rebuild`。404、缺少快照、普通删除或失败都不授权自动重建。

重建复用 Preparing/Retiring、创建幂等和 Ready 后 CAS 切换。候选固定原版本、参数和卷 UID；固定的启动 Golden 不可用时保留候选等待处理，请求返回未完成，不改用镜像。原 Binding 未固定 Golden 时使用原发布版本的有效镜像和启动配置。新候选直接保持 Running，不走升级候选的立即 Pause 分支。并发请求、超时和进程重启继续同一候选 ID。

配置 `registration` 时，启动、订阅恢复和成员变化的恢复扫描也登记固定版本 Binding，并继续已持久化的重建候选；没有候选的闲置 Binding 不主动重建。省略 registration 时仅由下一次激活登记/续作。迁移存量 Binding 必须在其暂停保留期到期前完成登记；已经失去 Environment 且没有持久 observation 的记录不会推断为已退役，需要运维核查。开启前应预留登记窗口，避免以短 TTL 验证代替存量迁移。

切换后确认旧 Environment 删除，再释放旧分配 observation、卷引用及启动快照引用；删除整个 Binding 时再释放 Binding 卷引用。释放写入短期 fence，阻止迟到的登记重新加入已删除生命周期。仍被 Binding 保留的退休 observation 不依赖 600 秒短回放回执，Coordinator 重启后仍可查询；释放后随回放窗口和后台清理回收。托管 Create 携带 `allocationOwner`，其观察记录必须与租户和 owner 一致，迟到的旧 ID 不可重新占用。

本链路保留在线卷，固定 UID 缺失或改变时明确失败，不创建空卷替代。SFS 卷归档到 OBS、归档状态及恢复接口属于 Issue #120，尚未由本实现提供；本地/组件回归也不证明跨主机 SFS 或 OBS 归档恢复。

暂停恢复点的远端对象和节点缓存分别回收。Deleted 权威发布后，adxlet 主动释放共享暂停快照的节点 cache/staging/index，不依赖缓存超预算驱逐；尚未发布的删除和仍有执行输入 pin 的文件会保留。远端由 Coordinator 按制品引用清理，删除重试保留相同的清理载荷。
