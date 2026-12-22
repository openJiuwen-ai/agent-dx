# adx-run 接口与配置参考

从发布模板到发起第一次请求的步骤见 [快速开始](quickstart.md)。

## 统一 HTTP/WS 访问

HTTP 使用 `/agent/http[/业务路径]`。WebSocket 使用 `/agent/ws`，模板目标可追加业务路径。WebSocket 握手使用 `GET` 和 `Upgrade: websocket`，HTTP 入口拒绝协议升级。通过 `target` 指定目标，重复路由参数返回 HTTP 400。

| 参数 | 路径与认证 |
| --- | --- |
| `target=urn:adx:template:<name>:<reference>` | 使用 v2 租户密钥认证。数字 `reference` 指向模板版本，其他值指向别名。 |
| `X-ADX-Binding-Id: <binding_id>` | 可选请求头。指定要创建或复用的绑定，省略时由服务端生成新 ID。 |

URN 各段按 UTF-8 百分号编码，作为 URL 查询参数时还需对整个值编码。租户来自认证，绑定 ID 单独放在 `X-ADX-Binding-Id` 请求头中。这个请求头仅用于模板目标。请求和响应中的绑定 ID 均只做一次 UTF-8 百分号编码，`+` 表示字面加号。空白、逗号、百分号及非 ASCII 字符需编码。解码后的 ID 必须非空、最多 512 字节且不含控制字符。重复请求头、空值或非法编码返回 HTTP 400。目标端口必须匹配模板的 `service` 声明，所用协议只有一个端口时可省略端口参数。

```sh
curl --get 'https://gateway.example/agent/http/chat' \
  -H "X-ADX-AUTH: Bearer $ADX_TOKEN" \
  -H 'X-ADX-Binding-Id: demo' \
  --data-urlencode 'target=urn:adx:template:assistant:1'
```

使用 Binding 路径访问模板目标时，HTTP 和 SSE 响应、WebSocket 101 响应，以及选定身份后的失败响应都带 `X-ADX-Binding-Id`。网关覆盖后端的同名响应头，并移除后端的 `X-ADX-Binding-Urn`。这个响应头表示绑定身份已确定，创建结果仍由响应状态表示。每次省略请求头的新请求都会生成新 ID，同一次请求的内部重试复用原 ID 和代次。后续访问使用相同的模板目标，并原样回传响应中的绑定 ID。

HTTP 和 WebSocket 入口与 Agent v2 管理端点共用监听地址和租户鉴权。入口处理 `target`、`port` 及平台请求头，将业务路径、`Authorization` 和其余查询参数原样转发给应用。其余查询参数（包括 `instance` 与 `token`）保留重复键、无等号的键、空值、顺序和原始编码。HTTP 响应体按流转发，WebSocket 升级后双向转发字节。共享数据面管理 Relay 连接和路由。直接按 Environment ID 访问可使用 `/direct` 或 CONNECT 等入口。

### 共享别名的亲和键请求

Run Ingress 直接在共享 Redis 中检查亲和键归属、请求身份、排队顺序和成员容量，并原子提交绑定与并发名额。请求体保留在收到请求的 Ingress。转发前核对路由、运行代次和收据，长连接续租和结束结算也由该入口提交。共享请求要求显式配置 `affinity_store`，部署假定 Redis 中的元数据可用且连续。

Activator 负责创建、回收和故障查证。它暂时不可用时，已就绪且路由有效的成员仍可接收共享请求，前提是鉴权、Redis 和数据面可用。新增容量和故障改投需等待控制面恢复，等待期限照常生效。

HTTP、SSE 和 WebSocket 握手通过请求头 `X-ADX-Affinity` 指定共享池亲和键，目标须为开启共享池的别名。该头只能出现一次，值为非空的可见 ASCII 字符串，最多 512 字节，不含逗号，按原值使用，不做 URL 解码。入口消费该头及 TTL 头，不转发给 Harness。

URL 查询参数 `sessionId` 由业务使用，保留原始编码、顺序和重复值。它可以与请求头取不同的值。缺少 `X-ADX-Affinity` 且未指定池成员时沿用普通 Binding 路径，即使带有 `sessionId` 也不会触发共享池查询。


同一租户、模板、别名和亲和键 ID 在亲和有效期内使用原成员和运行代次。请求头 `X-ADX-Affinity-TTL-Seconds` 接受无符号 32 位十进制秒数。省略取 30 秒，0 允许本次请求并将亲和置为 `closing`。每次成功准入更新有效 TTL。正数 TTL 从最后一项活动确认结束后开始计时。等待、拒绝和重复请求保留已有 TTL 和亲和。

当 TTL 为 0 的请求成功准入时，系统撤销同一亲和键的排队请求，关闭期间拒绝后续准入。最后一个在途请求结算时，系统在同一事务中删除亲和映射和活跃索引，释放成员的亲和名额。原 Binding 留在池中。

正数 TTL 到期后，Run Ingress 在重新准入时或 Activator 在后台清理时执行解绑。两种方式解绑后，查询原亲和返回 404。使用相同的 `X-ADX-Affinity` 和新请求 ID 可立即按当前别名重新调度，可能选中原成员或其他成员。已结算的请求收据独立保留 24 小时，期间重复提交原请求不会再次执行业务请求。

```http
POST /agent/http/chat?target=urn:adx:template:chat:prod&sessionId=business%2F1&sessionId=extra
X-ADX-Affinity: S1
X-Request-Id: chat-001
X-ADX-Affinity-TTL-Seconds: 120

GET /agent/http/events?target=urn:adx:template:chat:prod
Accept: text/event-stream
X-ADX-Affinity: S1
X-Request-Id: events-001

GET /agent/ws/chat?target=urn:adx:template:chat:prod
X-ADX-Affinity: S2
X-Request-Id: chat-002
X-ADX-Affinity-TTL-Seconds: 0
Upgrade: websocket
```

WebSocket 客户端还需生成标准握手头。每个 HTTP 请求、SSE 请求或 WebSocket 连接各占一个名额。共享调用不接受启动参数。

| 目标与请求字段 | 调度方式 |
| --- | --- |
| 共享别名和 `X-ADX-Affinity` | 首次按版本选健康成员，绑定有效期间只用原成员。满载在原处等待 |
| 共享别名、`X-ADX-Affinity` 和 `X-ADX-Binding-ID` | 仅可指定池内就绪成员，普通 Binding ID 返回 400，已有亲和与指定成员冲突时返回 409 |
| 共享别名和内部池成员 ID，无亲和键 | 仅为本次转发占用并发名额，定向请求同样遵循 FIFO。固定版本和跨池请求拒绝 |
| 无 `X-ADX-Affinity` 且未指定池成员 | 沿用普通 AgentBinding，业务查询参数 `sessionId` 透传 |

共享成员使用 `pool-<UUID>` 形式的内部 Binding ID。禁止经普通 Binding、实例直达或 SSH 绕过共享池准入。

共享请求准入后，Run Ingress 仅使用本地订阅中与准入记录的 Environment ID、Runtime ID 匹配的运行中路由，并在连接前校验租户。路由尚未到达时，在原请求期限和准入租约预算内等待订阅更新，无需按需查询或唤醒 Environment。仅因路由缺失不会更换亲和所属实例。转发前等待超时返回 503、`affinity_unavailable`、`outcome=not_started`，并结算本次请求的并发额度。

准入等待预算依次使用别名配置、实际模板版本的 `admission_wait_timeout_ms` 或默认 2000 ms，并受总期限约束。已绑定成员暂不可用时，请求进入同一队列，受相同的等待预算和队列上限约束。等待原成员恢复期间保留亲和，不计入新亲和扩容需求。成员恢复或旧映射安全解除后，仍沿用首次入队的截止时间和排队顺序。没有就绪成员时，新亲和可以排队等待冷启动。默认每个亲和键最多等待 32 个请求，每池最多 1000 个。队列已满返回 429 和 `admission_queue_full`。容量超时且确认未准入时返回 429、`RESOURCE_EXHAUSTED`、`admission_wait_timeout` 和 `outcome=not_started`。请求总期限或路由查证超时返回 503。关闭中的亲和和重复请求 ID 返回 409。已排队请求在截止前重试时，如果原等待记录已被撤销或清理，也返回 409，避免旧请求进入新映射。

网关向 Harness 透传 `X-Request-Id`，未给出时生成 UUID。准入后仅向已绑定的运行代次发送请求。转发结果未知时通过原请求 ID 查询收据并核对业务结果，不自动重放。

客户端提前结束共享 HTTP 请求时，Run Ingress 关闭该请求的上游转发后结算原收据。结算只扣除本次请求的计数。有效 TTL 为正且亲和键没有其他在途或排队请求时，开始空闲计时。该结算表示转发已结束，Harness 内业务任务的取消由业务自身处理。遇到结果未知的上游传输错误时，保留收据供核对。

只有原入口可对已隔离运行代次上确认未转发的预留重新申请准入，沿用请求 ID、原始截止时间和收据关联。路由暂缺、已发出或结果未知均不能触发业务重放。

## 文件与命令访问

`/agent/files/*` 和 `/agent/exec/*` 按 Binding 访问 Environment 内 Execd 的文件接口和命令接口，调用方不需要知道 Environment ID。寻址方式与 [统一 HTTP/WS 访问](#统一-httpws-访问) 相同，使用查询参数 `target=urn:adx:template:<name>:<reference>`，但 `X-ADX-Binding-Id` 请求头必须提供。Binding 不存在时返回 404，不会像 `/agent/http` 那样隐式创建；Binding 正在删除时返回 409。

| 入口 | 方法 | 转发到的 Execd 路径 | 用途 |
| --- | --- | --- | --- |
| `/agent/files/invoke` | POST | `/invoke` | 文件操作，动作为 Execd 的 `file.read`、`file.write`、`file.list` 等 |
| `/agent/files/upload` | POST | `/upload` | 上传文件或 tar 包，请求体流式转发 |
| `/agent/files/upload/status` | GET | `/upload/status` | 查询分片上传的进度 |
| `/agent/files/upload/commit` | POST | `/upload/commit` | 提交分片上传 |
| `/agent/files/download` | GET | `/download` | 下载文件，支持 `Range` 请求头 |
| `/agent/exec/invoke` | POST | `/invoke` | 命令操作，动作为 Execd 的 `process.start`、`process.get`、`process.wait`、`process.kill` 等 |
| `/agent/exec/commands/watch` | GET，WebSocket 升级 | `/commands/watch` | 订阅命令状态变化 |

这些入口遵循以下规则：

- 只转发上表列出的路径和方法的组合，其余返回 404。Execd 的 `/pty`、`/control/v1/*`、`/healthz` 和 `/metrics` 不能通过这两个前缀访问。入口不检查 `invoke` 请求体中的动作。两个前缀下的 `invoke` 转发到同一个 Execd 接口，入口不按动作区分它们，因此不构成文件操作与命令操作之间的权限隔离；`agent-files` 和 `agent-exec` 两项能力也总是同时提供。
- 查询参数中出现 `port` 时返回 400。Execd 的端口由部署决定，见 [进程配置](#进程配置)。
- 除 `target` 外的查询参数按原始编码转发。Execd 使用百分号解码读取 `path` 等参数，入口不会重新编码。
- 请求体和响应体原样转发，支持流式上传、下载和断点范围。Execd 的错误响应使用 Execd 自己的格式，与管理端点的错误格式不同。请求和响应的格式见 [Execd 接口契约](../../platform/api/http/runtime-data.md)。
- `/agent/exec/commands/watch` 必须是 WebSocket 升级请求，其他路径不接受升级。客户端发送 `{"op":"subscribe","commandIds":["<id>"]}`，服务端推送 `{"op":"state","commandId":"...","status":"...","stateVersion":1}`。状态事件只包含命令状态，不包含输出内容；Execd 不提供命令运行过程中的增量输出。命令结束后，通过 `/agent/exec/invoke` 的 `process.get` 取得 stdout、stderr 和退出码。这条连接是到 Execd 的透明转发：每个客户端连接对应一条 Execd 下游连接，入口不解析这些帧，也不使用 `/api/environment/v1/commands/watch` 在多个订阅之间复用下游连接的机制。
- 入口移除调用方的 `Authorization`、`X-ADX-AUTH`、`x-auth` 和 `X-ADX-Parameters`，再由共享数据面注入 Execd 令牌。调用方提供的这些请求头不会到达 Environment。
- 请求不自动重试，因为重复的上传或启动命令可能执行两次。
- 部署没有配置 Execd 访问时，这些请求返回 501。

```sh
curl --get 'https://gateway.example/agent/files/download' \
  -H "X-ADX-AUTH: Bearer $ADX_TOKEN" \
  -H 'X-ADX-Binding-Id: demo' \
  --data-urlencode 'target=urn:adx:template:assistant:1' \
  --data-urlencode 'path=/workspace/report.pdf' \
  -o report.pdf
```

## 模板与绑定管理

Agent v2 管理端点默认使用 TLS。启用租户 API Key 鉴权时，使用 `X-ADX-AUTH` 发送裸租户 API Key 或 `Bearer <key>`。缺失、无效或过期的凭据返回 401，重复头或合并的多值返回 400。可信单租户部署可为 Run Ingress 和 Core API Server 配置相同的 `unauthenticated_tenant`，此时管理、HTTP 和 WebSocket 请求都使用该租户，无需发送 `X-ADX-AUTH`。

启用固定租户时，所有能访问 Run Ingress 的客户端都可以以该租户身份调用管理端点，包括发布模板、更新 Alias 和删除 Binding。将 Run Ingress 和 Core API Server 的入口与不可信客户端及沙箱网络隔离。

Alias 的公开管理入口为 `GET/PUT /api/agent/v2/templates/{name}/aliases/{alias}`。PUT 请求为 `{seed, versions, rules?, expected_revision?, service_pool?, operation_id?}`，返回 `{alias:{config,revision,service_pool?}, effective_buckets}`。Gateway 从调用者凭据解析租户。共享别名更新须携带 `operation_id`，已有别名须携带当前 `expected_revision`。同一操作 ID 可原样重试并回读原修订。省略整个 `service_pool` 时沿用已保存的策略。提交完整策略并省略其中的 `admission_wait_timeout_ms` 时清除别名覆盖。示例见 [Alias 配置](activator/README.md#别名收敛配置)。

共享别名 PUT 示例首次配置版本 7 的 2 个目标位置。

```json
{
  "seed": "chat-v1",
  "versions": [{"version": "7", "weight": 100}],
  "operation_id": "prod-initial",
  "service_pool": {
    "reserved_replicas": 2,
    "max_replicas": 8,
    "target_concurrency": 6,
    "admission_wait_timeout_ms": 15000
  }
}
```

`reserved_replicas` 是全池保底，可为零。`max_replicas` 限制跨版本可服务实例数。`target_concurrency` 限制单实例转发并发。共享池还可按别名配置弹性参数：`scale_in_window_seconds`（默认 60）、`scale_out_cooldown_seconds`（默认 0）、`scale_in_cooldown_seconds`（默认 0），均通过现有别名更新接口在线调整并参与别名修订校验；未配置时使用默认值。共享池必须只有一个正权重版本，规则只能指向该版本。普通别名仍支持多版本。创建中和仍能服务原亲和的排空成员预占名额，已隔离且排空、仅待清理的成员不占名额。准入时预留一个名额，HTTP 流、SSE 或 WebSocket 转发结束后归还。在线调低不会中断存量转发。

### 自动扩缩容及运维配置

同一亲和键的多个未绑定请求合并为一个需求。排除已绑定等待、取消和过期请求。Activator 按池汇集 100 ms 内的需求，从等待亲和数扣除空闲转发名额和在建容量，按单实例并发上限向上取整。创建与排空通过同一个池预算串行提交。启用注册发现后，Activator 按租户、模板和别名复用已有分片分工。成员变化后由新的分片负责人通过周期复查接管。分工用于减少重复工作，写入仍由 Redis 条件事务和平台幂等保证。

每池一个 Redis FIFO 队列。新亲和与已绑定亲和竞争同一成员时按入队顺序准入。已绑定到其他成员的等待请求不阻塞当前成员。首次绑定后，同亲和键其余请求保留原排队位置。跨入口通知丢失时定期复查。

亲和空闲到期解绑后，成员连续 `scale_in_window_seconds` 秒无亲和、在途转发和待服务需求，且 `scale_in_cooldown_seconds` 允许缩容、回收后仍满足保底，才进入空闲回收。扩容计划撤销但未实际下发创建任务时不消耗 `scale_out_cooldown_seconds`；空池且无待创建任务时可以立即冷启动。排空成员的告警观察阈值由 Activator 运维配置 `drain_alert_seconds`（默认 60 秒）控制，超过阈值后由周期扫描输出告警日志。

Run Ingress 启动时读取 `ADX_RUN_AFFINITY_QUEUE_LIMIT`（默认 32）和 `ADX_RUN_POOL_QUEUE_LIMIT`（默认 1000）。前者限制每个亲和键的等待请求数，后者限制每池等待请求总数。两个值均为正的 32 位无符号整数，非法值导致启用共享池的入口启动失败。所有入口副本须保持一致，修改后重启生效。

SSH 使用同一 Activator resolve 结果校验服务、连接目标 Env；文件入口从 Activator 的只读 Binding/模板联合结果读取实际版本配置与 EnvID，不重新根据 Alias 选择模板，也不因查询元数据创建 Env。业务会话鉴权、下载令牌与文件范围检查仍由 Ingress 负责。

受管接口使用 `/api/agent/v2/templates/{name}/versions/{version}/bindings/{binding_id}`，GET/DELETE 对应查询和删除；AgentBinding 由访问流量触发创建，也可以通过 `activate` 显式创建。`POST .../{id}/resolve` 接受 `{protocol, port?, bypasscache?}`，返回 `{environment_id, port, protocol, activation, resolved_version, generation}`。`activation` 是这次解析的来源，取值为 `cold`（新建 Environment）、`binding_reuse`（复用已有的 Binding）或 `unknown`。`binding_reuse` 只表示复用了 Binding，不表示 Environment 正在运行。`resolve` 只确定访问目标，不唤醒 Environment：Environment 处于暂停或恢复过程中时返回 `unknown`，它会在后续业务请求到达时被唤醒；`resolved_version` 是实际选中的模板版本，使用别名时可能与请求中的引用不同；`generation` 是 Binding 的生命周期标识。`bypasscache` 为布尔值，默认 false。true 强制当前 Activator 读取 Redis AgentBinding 并查询 Environment，跳过 AgentBinding 成功绑定，不绕过不可变模板缓存、租户/service 校验或 generation 隔离。平台刷新失败、不就绪或请求被取消后，本次绑定不作为成功缓存保留；较早的在途响应不能覆盖更新的刷新结果。启用别名收敛时，各 Activator 订阅 Binding 更新并失效已有缓存；传播是异步的，目标失效仍通过 Gateway 发送前 bypass 重试修正。未启用监听时保留请求触发刷新语义。HTTP/SSH 重试固定原 generation；WS 仅在尚未发送后端握手或业务字节时允许一次删除/换代刷新，复用原始 deadline 和初始化参数。

版本和别名下的 Binding DELETE 均可携带 `?expected_generation=<generation>`。传入该条件时，Activator 在每次标记删除的条件写入前校验 generation。代次已变化时返回 409，保留新的 Binding。空值、重复或其他参数返回 400。省略时按当前绑定执行删除。

例如强制刷新 HTTP 目标：

```json
{"protocol": "http", "port": 8080, "bypasscache": true}
```

该参数仅属于 resolve 的 JSON 请求和内部激活请求，不作为 `/agent/http`、`/agent/ws` 的路由 query 参数。HTTP/WS 在业务请求尚未发送时的既有一次目标重试自动携带 bypasscache=true；不会重放结果未知的业务请求。HTTP/WS 通过 [统一入口](#统一-httpws-访问) 触发激活；共享转发使用真实 Environment ID。

`GET /api/agent/v2/templates/{name}/versions/{version}/bindings` 返回 `bindings` 和 `next_page_token`。可传 `page_size`（默认 50，范围 1–100）和 `page_token`；token 绑定认证租户、模板与版本。列表仅返回产品元数据，包含删除中的记录，不查询平台健康状态；并发创建/删除期间不保证分页快照。模板不存在时返回 404。

### 只读目录查询

目录由 Activator 读取现有 Agent 元数据，Console 仅通过 Gateway HTTP API 访问，不直连 Redis。Gateway 与 Activator 必须同时具备目录接口；旧部署的 404 不代表空目录。

| GET 路径（前缀 `/api/agent/v2`） | 筛选条件 | 返回列表字段 |
| --- | --- | --- |
| `/templates` | `name`：名称前缀 | `templates` |
| `/templates/{name}/versions` | `version`：精确数字版本 | `versions` |
| `/templates/{name}/aliases` | `name`：别名前缀 | `aliases` |
| `/bindings` | `template`、`ref_kind=versions\|aliases`、`ref`、`binding_id`、`actual_version` | `bindings` |

各接口支持 `page_size`（默认 50，范围 1–100）及 `page_token`，通过 `next_page_token` 获取下一页。游标限定查询范围及筛选，后续页可调整每页条数。空的 `name` 或 `version` 视为未指定该筛选条件。重复或未知参数返回 400。`ref` 需要与 `ref_kind` 配对；`actual_version` 匹配 Binding 当前或 secondary 的实际版本。租户由 `X-ADX-AUTH` 确定，不能用查询参数覆盖。

模板摘要的 `configuration_summary` 提供最新版本的 `cpu_millis`、`memory_mib` 和 `service_count`。目录响应包含 `total`，但指定模板和完整引用的 Binding 索引分页只在首屏已返回全部结果时提供总数。调用方应根据 `next_page_token` 判断是否还有下一页。

同时给出 `template`、`ref_kind` 和 `ref` 时，附带 `binding_id` 可直接读取单条记录，不能同时传入 `page_token`。未指定 ID 和 `actual_version` 时按已有分片索引分页。其余 Binding 查询按最具体的可用前缀枚举记录。跨引用查询完整 `binding_id` 时同时匹配键后缀，同一 ID 可对应多个模板或引用。

范围枚举最多匹配 100,000 个不同键，去重后的键名总长最多 32 MiB。超限返回 400，需缩小查询范围。携带游标翻页时，同一 Activator 可能复用最近 10 秒内同一范围的键名，本页记录仍会重新读取。去掉游标可从首页重新枚举。

目录查询不创建 Environment，不触发激活或恢复。读取失败明确返回错误，不返回部分结果。并发写入期间不承诺跨页快照；运行状态仍通过 Platform 查询。

Rust CLI 的当前管理能力与配置见 [CLI 使用说明](cli/README.md)。HTTP CLI 支持方法、Header、文件/stdin 请求体、逐块响应和 stdout AgentBinding 通知；SSH CLI 使用系统 OpenSSH。

### 显式激活、状态、暂停与恢复

四个接口与 `resolve` 使用相同的路径前缀，只更换最后的动作名。把 `versions/{version}` 换成 `aliases/{alias}` 时，按别名引用模板。

| 接口 | 请求体 | 成功时返回 |
| --- | --- | --- |
| `POST .../{binding_id}/activate` | `{parameters?, wait_ready?}`，可以为空 | `BindingStatus` |
| `GET .../{binding_id}/status` | 无 | `BindingStatus` |
| `POST .../{binding_id}/pause` | `{timeout_seconds?}`，可以为空 | `BindingStatus`，`runtime_phase` 为 `paused` |
| `POST .../{binding_id}/resume` | 无 | `BindingStatus`，`runtime_phase` 为 `running` |

`BindingStatus` 是 `{binding, runtime_phase, ready, failure}`。`binding` 是 Binding 的权威记录。`runtime_phase` 是 Binding 当前 Environment 的运行阶段，取值为 `creating`、`running`、`pausing`、`paused`、`resuming` 或 `failed`。为 `null` 表示 Platform 当前没有这个 Environment 的记录。Environment 在平台侧被删除后，Platform 的查询接口按记录不存在应答，因此也表现为 `null`。`ready` 表示可以访问。`failure` 是 Platform 记录的失败原因，包含 `reason`（例如 `OomKilled`、`ProbeFailed`）、`exit_code` 和 `message`，没有时为 `null`。

`pause` 和 `resume` 返回的是 Platform 确认本次操作已提交时的状态。操作完成后，如果有业务请求又唤醒或暂停了 Environment，以 `status` 查询到的状态为准。

- **激活**：Binding 不存在时，用 `parameters` 创建 Binding 和 Environment。`parameters` 是名称到值的 JSON 对象，名称和值的限制与下文的 `X-ADX-Parameters` 相同，只在创建时生效。Binding 已存在时直接返回，忽略新的参数。`wait_ready` 默认为 `false`，Environment 仍在创建中时立即返回 200，其中 `ready` 为 `false`。`wait_ready` 为 `true` 时等到 Environment 可用才返回；到请求截止时间仍不可用，或等待期间 Platform 没有响应，返回 503 `not_ready`，此时 Binding 已经保存，可以用 `status` 查询进展或再次调用 `activate`。等待依据的是 Platform 对选定 Environment 的观察，Binding 已被服务端缓存时也是如此。按需重建期间，与候选就绪有关的状态来自 `binding.secondary.environment`；非等待激活在候选启动时及时返回其 `runtime_phase` 和 `ready=false`，`binding.current` 保留到就绪并完成切换。已知候选仍在启动或处于创建退避且等待预算耗尽时返回 `not_ready`；创建结果未知时仍返回 `outcome_unknown`。若候选仍处于创建退避且尚未发起 CREATE，`wait_ready=false` 返回 `runtime_phase=null` 和 `ready=false`。等待期间 Binding 被删除、重新创建，或者选定的 Environment 被其他请求更换时，返回 409 `conflict`。若确认成功的重建候选随后经权威查询确认缺失，当前请求可以用同一代 Binding 下已预留的后继 ID 继续重建。Platform 报告 Environment 已经失败时也返回 409 `conflict`。Platform 确认旧 Environment 不存在时，若已确认它曾创建成功，`activate` 保留 Binding generation 并创建新 Environment ID；若首次创建结果仍未知，则沿用原 ID 处理。普通代理 404 或查询失败不会触发换 ID。显式激活不会唤醒已暂停的 Environment：这时即使 `wait_ready` 为 `true` 也立即返回，`runtime_phase` 为 `paused`，需要先调用 `resume`。
- **状态**：只读取 Binding 和 Platform，不创建 Binding 或 Environment，也不唤醒 Environment。
- **暂停**：Platform 保存检查点并释放运行资源，Binding 的 `generation` 和 Environment ID 不变。`timeout_seconds` 是检查点捕获的超时时间，可以省略。省略时使用模板的 `lifecycle.pause.timeout_seconds`，模板没有配置时为 300 秒。这个时间只是上限，实际保存检查点通常只需要几秒钟。

  检查点时间加上 15 秒的发布等待必须放得进请求的剩余时间，否则这次请求等不到 Platform 的确定结果。两种来源的处理方式不同：

  - 调用方传入的 `timeout_seconds` 放不下时返回 400 `invalid`。入口默认的请求时限是 60 秒，这时能传入的最大值约为 44 秒。
  - 省略 `timeout_seconds` 时取到的值放不下，服务端自动把它缩小到请求剩余时间减 15 秒，因此 `pause` 传空请求体即可成功。检查点在缩小后的时间内没有保存完时，Platform 中止保存并返回错误，Environment 保持运行，需要调大请求时限后重试。
  - 请求剩余时间不足 16 秒时返回 400 `invalid`。

  Environment 已经暂停时直接返回，不再请求 Platform。Binding 正在灰度升级时返回 409。
- **恢复**：等到 Platform 提交运行状态后返回，可能耗时较长。Environment 已经在运行时直接返回。请求超时返回 503 `outcome_unknown`，用 `status` 查询实际的运行阶段。

Binding 不存在时，四个接口都返回 404 `not_found`。Binding 正在删除，或者 Environment 处于无法暂停或恢复的阶段时返回 409 `conflict`。暂停或恢复的请求已发出但没有得到确定结果时返回 503 `outcome_unknown`，此时 Binding 的身份没有变化，用 `status` 查询后再决定是否重试。显式暂停不会阻止唤醒：暂停之后继续通过 `/agent/http` 等入口访问，Environment 仍会被唤醒，见 [自动暂停与按需恢复](#自动暂停与按需恢复)。

```sh
curl --fail-with-body -X POST "$ADX_SERVER_ADDRESS/api/agent/v2/templates/assistant/versions/1/bindings/demo/activate" \
  -H "X-ADX-AUTH: Bearer $ADX_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary '{"parameters":{"workspace":"w-user"},"wait_ready":true}'
```

### 能力声明

`GET /api/agent/v2/capabilities` 返回 `{capabilities: [...]}`，列出当前部署支持的功能。它不接受查询参数，由入口直接应答。

| 能力 | 对应接口 |
| --- | --- |
| `binding-activate`、`binding-status`、`binding-pause-resume` | 上文的激活、状态、暂停与恢复 |
| `agent-files`、`agent-exec` | [文件与命令访问](#文件与命令访问) |
| `template-list`、`template-version-list`、`alias-list` | [只读目录查询](#只读目录查询)中的模板、版本和别名查询 |

`agent-files` 和 `agent-exec` 只在部署配置了 Execd 访问时返回。Gateway 和 Activator 需要一起升级，并先升级 Activator。Gateway 先升级时，它会声明 Activator 尚未支持的功能，调用这些功能时 Gateway 返回 503 `unavailable`：请求没有被执行，可以在 Activator 升级后重试。

### 共享池管理

共享池管理路径前缀为 `/api/agent/v2/templates/{name}/aliases/{alias}/service-pool`。池状态、成员分页和亲和查询与模板、别名管理共用 Run Ingress 和租户认证。启用租户 API Key 时携带 `X-ADX-AUTH`，由认证结果确定操作范围。配置固定租户时，所有能访问管理入口的调用方都可以查询该租户的池与亲和。

| 操作 | 路径和参数 |
| --- | --- |
| 查看池状态 | `GET /`，返回 `pool.scale_revision`、目标数量、已占用服务名额 `committed_slots`、可服务实例数 `serving_members`、待清理数 `cleanup_pending`、状态计数、准入压力和 Ready 缺口 |
| 分页看成员 | `GET /members?page_size=50`，`page_size` 默认 50、范围 1–100；继续使用返回的 `next_page_token` |
| 查看亲和和收据 | `GET /affinities/{affinityId}` 或 `GET /affinities/{affinityId}/requests/{requestId}` |

成员列表的 `page_token` 是不透明游标，绑定认证租户、模板和别名，不能跨池复用。仅 `/members` 接受查询参数；非法 `page_size`、非法或跨作用域 `page_token`，以及其他池管理查询携带查询参数均返回 400。并发成员变化期间不保证分页快照一致。不存在的池、亲和或请求收据返回 404；亲和解绑后查询亲和返回 404，已结算的请求收据在保留期内仍可通过收据路径独立查询。

请求收据查询返回当前 `phase`、`forwarding_unix_ms` 和 `updated_unix_ms` 等字段。`forwarding_unix_ms` 是请求首次从 `reserved` 进入 `forwarding` 时的 Store 时间，之后续租和结算均保留该值；没有进入转发的请求可能因无可用路由直接结算，此时 `phase` 为 `completed` 且 `forwarding_unix_ms` 为 `null`。`completed` 仅表示收据已结算，`forwarding_unix_ms` 非空只说明入口曾进入转发阶段，不证明 Harness 已接收或执行业务请求。

切版后，新亲和键按最新正权重选择版本。已有亲和键继续访问原运行代次。权重归零或已移除版本的目标数为零。池满时仍保留新版本的预留目标，旧成员隔离并排空后释放服务名额。超出目标的成员按亲和数和在途数排空，已就绪的排空成员仍接纳其存量亲和键。

Activator 观察到 Environment 已消失、进入失败或删除终态、已记录的分配代次、创建代次或运行 ID 发生变化时，永久隔离原成员。短暂查询错误不会触发替换。转发结清后可解除旧映射，无需等待亲和 TTL 到期。Run 按当前目标补建。原成员排空后复用普通 Binding 的幂等 DELETE，确认已删除或明确返回 NotFound 后释放卷、快照关联并清理元数据。未发起创建的成员可直接清理关联。创建结果未知时保留原身份继续查证，查询缺失和传输错误都不能代替 DELETE 确认。Core 自行决定资源回收，服务名额归零不代表物理资源已释放。

入口每 5 秒尝试续租，租期为 15 秒。续租失败时入口取消转发。入口失联后由 Activator 按 Redis 时间结算过期收据，重复扫描或迟到的完成通知不会再次扣减并发。已转发但结果未知的收据保留为 `suspect`，释放转发名额并禁止自动重放。Harness 内部任务可能继续执行。

解绑后查询亲和返回 404。使用相同的 `X-ADX-Affinity` 和新请求 ID 发起请求时，系统按当前别名选择健康成员。排队请求沿用原等待截止时间。新实例没有旧实例的内存上下文，已结算的请求收据仍独立保留 24 小时。

## SSH 交互终端

设置 `ADX_SSH_CONFIG` 后，`adx-run-ingress` 会启动独立 SSH 监听端口。原实例使用路由用户名 `yr:instance:<id>[:port=<port>][:trace=<id>]`，受管目标使用 `adx:target:<百分号编码的完整template-URN>[:binding_id=<百分号编码的ID>][:port=<port>][:trace=<id>]`。两种目标共用 listener，分别检查配置中的公钥授权表；路由用户名不是租户或后端 Linux 用户。

SSH 首版只提供一个连接一个交互式终端，要求 PTY 和 shell 请求，支持输入输出、窗口调整、退出码与连接关闭。受管 SSH 在鉴权和 PTY/shell 请求完成后调用 Activator resolve；服务校验失败直接拒绝，其他结果在连接后端前通过 stdout 提示选定的 AgentBinding 身份，激活失败也可能提示原身份供重试。提示不表示 Environment 已就绪或后端 SSH 握手成功。省略 `binding_id` 时当前连接只生成一个 ID；终端提示 `AgentBinding ID` 和 template `Target`，重连时使用相同 target 和独立的 `binding_id` 选项。仅认证或打开 channel 不创建资源。inline 直接定位实例，默认端口 22，不调用 Activator，不生成 AgentBinding。

后端复用共享 L4 connector → Relay → Environment sshd；没有新建数据通道或本地目标缓存。使用未修改的 russh 0.63.3，不发送认证 Banner。首版不提供 SSH 远程 exec、SFTP 或端口转发。已有 Environment-ID SSH/CONNECT 转发入口保持原有行为。

配置字段如下，路径相对进程工作目录；公钥使用实际 OpenSSH 公钥文件内容：

| 字段 | 含义 |
| --- | --- |
| `bind` | 必填监听地址，例如 `0.0.0.0:2222` |
| `host_key` | Gateway SSH 主机私钥文件，必填 |
| `backend_key` / `backend_user` | Gateway 连接后端 sshd 的私钥文件和登录用户，必填 |
| `backend_host_keys` | 可信后端主机公钥字符串数组，至少一个；不接受未知主机密钥 |
| `inline_authorized_keys` | inline 客户端授权数组，每项 `{public_key, tenant_id}`，默认空 |
| `agent_authorized_keys` | 受管客户端授权数组，每项 `{public_key, tenant_id}`，默认空；非空时需要 `ADX_AGENT_CONFIG` |
| `auth_timeout_seconds` | SSH 身份认证期限，默认 15 秒 |
| `connect_timeout_seconds` | 模板校验、激活与后端握手共享期限，默认 60 秒 |
| `max_connections` | SSH 客户端连接上限，默认 256 |

两张客户端授权表独立匹配，不互相回退，至少配置一张。普通租户只能访问自己实例；inline 的 system 租户 `0` 可访问其他租户实例，受管分支仍严格匹配租户。SSH 使用公钥认证，不读取 JWT 或 Platform API Key。网络来源限制复用现有 Ingress client ACL。

部署时预置 Gateway 主机私钥，把它的公钥通过可信渠道加入客户端 known_hosts；将 backend_key 对应公钥加入镜像中 backend_user 的 authorized_keys，把镜像 sshd 的主机公钥加入 backend_host_keys。后端主机密钥轮换时先加入新公钥，再更新镜像，最后移除旧公钥。私钥文件应限制读取权限，不放进 Template 或 Redis。镜像需预装 sshd 并声明对应 service，不要求修改 Platform。

Template 的 service 声明 HTTP/WS/SSH 协议及端口，例如 `[{"protocol":"http","port":8080},{"protocol":"ws","port":8080},{"protocol":"ssh","port":22}]`。受管 SSH 无端口参数时必须恰好匹配一个 SSH service。用户直接调用 Harness 自定义接口，审计轨迹能力暂缓。

## 组件与职责

入口 `adx-run-ingress` 在进程内使用 `IngressExtension` 组合共享数据面，并直连工作节点上的 `adx-relay`。`adx-activator` 以无状态服务独立部署，多个副本使用同一状态命名空间，并通过公开 Environment HTTP API 访问 `adx-apiserver`。部署拓扑和配置示例见 [部署说明](deploy/README.md)。

| 目录 | 职责 |
| --- | --- |
| `crates/core` | 产品类型、协议、Environment 能力边界及通用校验 |
| `crates/store` | Template/AliasConfig/AgentBinding 元数据、Redis 原子条件写；内存实现仅供测试 |
| `activator` | 产品管理、稳定逻辑身份激活及别名目标态收敛；通过公开 Environment HTTP API 访问平台 |
| `api` | Activator HTTP 客户端、AgentBinding 身份选择、解析结果校验 |
| `gateway` | `adx-agent-gateway` 库与 `adx-run-ingress` 二进制：组合 `data-plane-gateway` 与 Agent v2 路由、统一 `/agent/*` 及 SSH；`/agent/files` 和 `/agent/exec` 把 Binding 换算成 Environment ID 后交给共享数据面转发 |
| `cli` | Rust 用户命令行 `adx`；Template 发布/查询、AgentBinding 分页查询/删除、HTTP 流式调用、SSH 交互终端 |

AgentBinding 对应一个长期存在的逻辑实例；current 保存当前实际版本与 Environment ID，别名升级时可更换 Env 而保留 Binding generation。指定 AgentBinding 的首次访问会幂等创建元数据，再激活 Environment；多副本复用同一身份。无效模板或未声明的 service 不创建 AgentBinding。Environment 状态、健康、暂停/恢复与运行载体 0–1 由 Platform 保证。产品删除确认后，新访问可以重建同名 AgentBinding，generation 隔离旧生命周期。

公开 API、认证、路由和连接实现位于 Gateway。HTTP/WS/SSH 通过普通方法调用 Agent 的 `ManagedService` 选择逻辑 AgentBinding 身份，再由 Activator 统一选择实际版本并校验 service 协议和端口的唯一匹配；逻辑身份选择本身不创建元数据或 Environment。HTTP 响应头、SSH 终端提示与协议转发仍由 Gateway 处理。

Gateway 对同一次请求的目标失效重试强制绕过 Activator 的成功激活缓存。HTTP/SSH 固定首次选定的 generation。WS 在发送任何后端握手或业务字节前，若权威元数据确认 Binding 已删除或换代，可在原 deadline 内重新解析同一逻辑 Binding 一次；缺失时使用本次初始化参数创建，已存在时忽略参数。Deleting、鉴权失败、draining 及同 generation 的其他冲突不触发重选。已开始发送后不切换生命周期，不重放业务请求。

用户 Harness 由 Execd 启动，自行定义业务接口。Binding 路径保持 HTTP/WS/SSH 透明转发。共享别名的亲和键路径按池策略限制并发，见 [共享别名的亲和键请求](#共享别名的亲和键请求)。Ingress 的 Inline 管理、exec/files 和旧 JWT/IAM 适配已移除；Environment 生命周期由 API Server 管理。

## 镜像启动与 Environment 配置

Agent 模板使用业务镜像的 ENTRYPOINT/CMD、WORKDIR 和 USER，不接受 `entrypoint` 或 `working_dir` 覆盖。创建规格设置 `inherit_entrypoint=true`；Platform 注入部署侧 runtime 并生成进程配置，Execd 据此启动业务进程。业务镜像不需要预装 Execd 或额外进程 JSON。模板工作目录覆盖暂不支持；可通过 mounts 声明 Local bind 挂载。

### 自动制备 Golden Snapshot

发布 `TemplateDraft` 时设置 `auto_prepare_snapshot: true` 即为该版本启用基于模板的 Golden Snapshot 制备。模板可使用 tag 或 digest 引用的 runsc 镜像，并须提供明确的 readiness probe，以及由 `${workspace}` 参数生成 ID 和路径的一个可创建、可写的独占目录 Volume。卷目录末段使用 `${workspace}`，挂载目标固定。模板环境可以使用该参数作为工作区身份。Golden Snapshot 制备不再按环境变量名称、控制字符或 URL 内容追加业务凭据过滤；模板公共字段校验和参数渲染仍然生效。发布者负责模板内容，内联公开 CA、环境级 Keenable Key 和其他模板配置会原样写入模板、种子制备任务与快照，因此只有可被该模板所有克隆实例共同使用的值才适合放在这里。镜像和启动配置也必须符合匿名制备契约，用户凭据在恢复后通过业务鉴权引入。

发布事务同时写入不可变模板版本和基于该版本的持久制备任务，立即返回 `snapshot_preparation.status: pending`。Activator 复用模板镜像、镜像入口、运行时、资源、端口、探针和环境，替换成该任务专用的工作区目录及 Volume，并赋予 `adx-agent-seed-` 匿名工作区身份。制备期间关闭用户实例的空闲暂停策略。业务应在种子阶段只初始化可安全复用的运行时状态，释放临时卷上的文件句柄，不接收业务请求。Platform 沿同一任务 UUID 制备，清理种子 Environment，并对制品就绪和兼容性进行检查。原生 Catalog 在制品存续期保留种子卷的引用，恢复的目标实例挂载自己的卷。Activator 取得快照退役保护后为同一版本回填 `prewarm_recipe`。模板查询返回 `ready` 和预热配置或 `failed` 和原因。预热配置包含 `snapshot_id`、`restore_profile_digest`、`handoff_contract_version`，以及可选的 `image_digest` 和 `restore_env`。配置 `image_registry_auth_file` 且解析成功时，Activator 保留公开 tag，并把制备和克隆固定到解析出的 digest。未配置或解析失败时，两者沿用 tag。可变 tag 被重新推送时，冷启动可能使用与已制备 Golden Snapshot 不同的镜像内容。发布支持按租户和 `Idempotency-Key` 重放，同键不同草稿返回冲突。

`prewarm_recipe` 由服务端回填到 `TemplateVersion`。发布请求中的 `TemplateDraft` 携带该字段时，`POST /api/agent/v2/templates` 返回 HTTP 400。

`prefer_golden_snapshot_source` 是发布时固化的布尔值，默认 `true`；旧模板版本缺少该字段时也按 `true` 读取，查询响应可省略默认值。可在启用 Golden Snapshot 制备的模板草稿中设置：

```yaml
auto_prepare_snapshot: true
prefer_golden_snapshot_source: false
```

省略或设为 `true` 时，共享 Golden Snapshot 的新建请求沿用 Coordinator 的默认源节点加分。设为 `false` 时，新建请求仍使用选定的 Golden Snapshot，共享快照在满足后端要求的节点间按常规规则调度，例如 `spread` 可选择更空的节点。本地快照仍限于源节点。该字段不改变种子制备、普通冷启动或已有 Environment 的 Resume；同一次创建重试沿用 Binding 固定的模板版本。

新自动制备使用 `handoff_contract_version: "3"`，不注入 `GOLDEN_PHASE`，预热配置的 `restore_env` 必须为空。恢复合同摘要包含该契约版本。模板仍引用带阶段标记的版本 2 预热配置时，新 Binding 和 Alias 升级候选走普通启动。已有 Binding 的启动决议仍按其固定快照和原预热配置重放，包括原有 `restore_env`；升级前在途制备任务完成时仍须取得 Catalog 退役保护。已发布模板不会因升级原地重制备，使用新契约需要发布新模板版本。

自动制备任务从发布起有 15 分钟制备窗口。同一任务重启后沿用原 UUID 和截止时间。过期时，Platform 拒绝首次登记，但已启动的任务仍须按原 UUID 对账。Coordinator 先持久化种子卷规格和清理意图，再建立卷持有。种子卷失败由 Coordinator 记录终态并清理。到期仍为 Registered 的 Agent 制备先关闭启动，再清理可能残留的卷持有。超时未确认制品时，模板查询显示失败，内部跟踪记录仍保留。若随后确认制品，Activator 先持久化退役意图，待 Catalog 接受退役后再结束跟踪。截止前已持久化的制品继续按原决议登记。Coordinator 会清理已失败并已完成源沙箱清理的过期 Agent 制备家族，以及制品已实际回收的 Agent 制备家族。

匿名源 Environment 清理确认后释放其专用 Volume owner。快照仍引用卷时保留定义，快照回收后移除无引用定义。Volume 清理不删除外部存储目录中的数据。

首次 Binding 和 Alias 升级候选由 Activator 按实际选中的模板版本决议。模板合同摘要匹配且 Platform 确认为同租户的就绪 Golden Snapshot 时，先将待登记的快照 ID 与新 Environment ID 一起持久化。Activator 用 Binding ID 和 Environment ID 在 Catalog 登记持有，确认后提交启动方式，再请求创建 Environment。登记结果未知时沿用原分配对账。候选创建沿用 Alias 的旧 Environment 暂停及卷确权规则。快照制备中、失败、不可用、预热配置与有效镜像不兼容或已封住退役时，新分配走普通启动。模板基础元数据校验独立于可选的预热配置 `prewarm_recipe`。已有决议在重试中保留版本、Environment ID、用户卷和已选启动方式。恢复用目标身份及目标卷，并通过运行时交接提供目标工作区身份。应用负责识别运行时交接、打开用户数据及接收业务鉴权。自动制备和回填不会修改 Alias 或已有 Binding。

业务入口使用认证主体的稳定 Binding ID 跨模板引用查找已有 Binding。Agent Store 在同一事务中写入主体的 Binding scope 指针与新 Binding，查找使用该指针和当前 scope 的点读。两个 Alias 并发首绑时复用先提交的 Binding 及其启动决议，并按模板版本决定是否使用自动制备的 Golden Snapshot。

`DELETE /api/agent/v2/prewarm-artifacts/{snapshotId}` 由 Catalog 原子撤下该快照的模板版本引用并关闭新登记。已登记的首绑和 Alias 候选仍可用原 Environment ID 恢复。存在持有者时返回冲突；最后一个引用释放后自动进入删除状态，Coordinator 核对执行和制品持有后回收物理制品。退役的快照需以新的快照 ID 替换。

### 服务与资源配置

```json
{"name":"assistant","image":"registry.example/assistant:v1","isolation_runtime":"runc","env":{"APP_MODE":"production"},"resources":{"cpu_millis":1000,"memory_mib":1024},"service":[{"protocol":"ws","port":8080}]}
```

模板 `resources.cpu_millis` 与 `memory_mib` 是调度预留。可选的 `cpu_limit_millis` 与 `memory_limit_mib` 是运行上限，省略时各自等于对应预留；上限必须大于等于预留。例如 `{"cpu_millis":500,"memory_mib":1024,"cpu_limit_millis":2000,"memory_limit_mib":4096}` 按 0.5 CPU / 1 GiB 调度，允许运行时使用至 2 CPU / 4 GiB。Activator 将上限映射为 Environment API 的 `cpu_limit`、`mem_limit`。上限不计入调度预留，也不保证所有 Environment 同时获得上限资源；已有 Environment 不会因模板内容变化被原地调整或重建。

### 与平台的连接

独立 `adx-activator` 的 `environment_url` 指向 API Server 管理监听地址。创建调用 `POST /api/environment/v1/environments`，查询调用 `GET /api/instances?instance_id=...`，删除调用 `DELETE /api/environment/v1/environments/{id}`。Environment ID `adx-<uuid>` 映射为 namespace=`adx`、name=`<uuid>`。默认无需为每个租户预先配置 Platform API Key：当未命中 `environment_api_key_envs` 映射且配置了 `ADX_ACTIVATOR_SERVICE_TOKEN` 时，Activator 会通过 `x-adx-agent-authorization` + `x-adx-tenant` 进行服务委托鉴权（按目标租户非管理员作用域访问），也仍保留 `environment_api_key_envs` 作为可选显式覆盖，详见 [Activator 配置](activator/README.md)。创建时的 runtime 注入由 API Server 部署配置负责。

文件访问与 Execd `/direct` 复用 `data-plane-gateway` 通用 `environment_files` 能力；配置示例见 [Gateway 文档](../../gateway/README.md#common-environment-file-access)。

Agent 模板无需逐镜像注册预装 profile。Environment Running 仍不等于业务端口通过自定义就绪检查。

## 共享服务模板发布字段

模板版本可以声明 `"shared_service": true`，表明 Harness 支持在同一个进程中隔离多个亲和键。
启用时需要声明 HTTP 或 WebSocket 端口、就绪探针，保持 `lifecycle.idle_timeout_seconds` 为 0，
并确保环境变量、挂载和卷无需依赖请求参数。准入等待预算在共享别名上设置。

## 自动暂停与按需恢复

模板可声明 `lifecycle`，由 Activator 透传至公共 Sandbox 创建接口：

```json
{"lifecycle":{"idle_timeout_seconds":600,"idle_action":"pause","pause":{"retention":{"kind":"forever"},"timeout_seconds":300,"storage":"shared"}}}
```

省略策略时空闲超时为 0，不自动回收；`idle_action` 默认 delete，pause 要求正数空闲窗口。`pause` 可选，默认保留 90000 秒、捕获超时 300 秒、使用节点配置的存储。显式保留策略可选 `{"kind":"ttl","ttl_seconds":86400}` 或 `{"kind":"forever"}`；`storage` 可选 configured/local/shared，shared 要求可用的共享对象存储。保留期从 checkpoint 发布完成开始，与空闲计时分开；forever 保留至删除或替换。模板策略变更需要新版本，只影响新建 Sandbox。

Platform 检测空闲、保存 checkpoint 并释放执行资源。持续 HTTP/WS/SSH 业务流仍视为活跃；长时间连接会阻止空闲暂停，断开后才开始计时。不能把网关连接存活检查的 `idle_timeout_seconds` 当成模板空闲回收策略。后台进程本身不一定阻止休眠，具体语义见 [节点生命周期](../../docs/testing/node-lifecycle.md)。

模板 `lifecycle` 还可声明暂停/恢复钩子和运行中实例的优雅退出宽限期，由 Activator 透传为公共 Environment 的 `lifecycleHooks` 与 `terminationGracePeriodSeconds`：

```yaml
lifecycle:
  hooks:
    pre_pause:
      exec:
        command: ["/app/hooks/pre-pause.sh"]
      timeout_seconds: 10
    post_resume:
      exec:
        command: ["/app/hooks/post-resume.sh"]
      timeout_seconds: 10
  termination_grace_period_seconds: 30
```

钩子命令直接执行 argv，不经隐式 shell，执行身份、工作目录和环境与 Exec 探针一致；仅 Pause/Resume 执行，冷启动、快照制备、克隆、reload 和主动 checkpoint 不触发。`pre_pause` 在关闭准入后、捕获检查点前执行，失败或超时记录后继续；暂停撤销且钩子已成功 spawn 时，恢复流程最多补偿一次 `post_resume`。正常恢复在恢复执行上下文后、就绪检查前执行 `post_resume`。退出宽限期为正时，运行中实例的 DELETE、`/stop` 和空闲删除先关流并确认，再由 Execd 向受管业务进程组发送 SIGTERM；全部退出即清理，到期强制回收。删除已暂停实例不唤醒运行时。完整语义与边界见 [Environment 生命周期 API](../../gateway/apiserver/docs/environment-lifecycle-api.md#lifecycle-hooks-and-graceful-termination)。

Paused/Pausing/Resuming 保留原 AgentBinding generation 和 Sandbox ID；`resolve` 在冷缓存和 bypass 查询时都可以返回该身份，不创建第二个 Sandbox，也不调用 resume。鉴权后的业务 HTTP/WS/SSH 或文件访问经共享 Gateway 请求 Platform EnsureRunning，等待已提交 Running 路由后转发。并发首请求的恢复去重由 Platform 负责；管理查询、未授权访问和被动健康探测不唤醒。`Target` 表示可路由身份，不保证业务进程已 Ready；Failed/Deleted 和未就绪的创建仍返回原有错误。恢复超时沿用原身份重试，不能据此重建实例。

调用方也可以主动暂停和恢复：`pause` 请求 Platform 保存检查点，`resume` 请求 Platform 恢复运行并等到提交 Running 后返回，两者都不改变 Binding 的 generation 和 Environment ID，见 [显式激活、状态、暂停与恢复](#显式激活状态暂停与恢复)。显式暂停不会阻止唤醒，暂停后继续访问业务入口仍会恢复 Environment。恢复由请求触发，Activator 不在后台轮询或恢复 Environment。

已成功确认的旧 Environment 经认证查询不存在时，首次激活沿原 Binding generation、模板版本和参数准备新的 Environment ID，原卷 UID 保持不变。固定过的启动 Golden 继续使用原快照；未固定则使用原发布版本的有效镜像与配置。新实例 Running/Ready 后才切换 current。普通 Pause/Resume 仍沿用原 Environment ID。触发条件是 Platform 已完成回收或手工删除；recipe 不以 TTL 到期代替权威缺失判断。首次创建未知结果继续原 ID；没有成功确认且记录、600 秒回执均消失后仍保持未知，不保证无限迟到旧创建的隔离。详细行为与边界见 [已删除 Environment 的按需重建](activator/README.md#已删除-environment-的按需重建)。

灰度别名升级是触发 checkpoint 的另一种场景：候选 E2 就绪后，若旧 current E1 已休眠，Activator 立即把 E2 pause 成 checkpoint 再切换，砍掉"E2 空转到模板 pause 超时才休眠"的窗口；若 E1 仍活跃则 E2 保持 Running 切换，省一次唤醒恢复。pause 预算取自 reconcile 步骤的剩余 deadline（clamp 到 API 契约 1..=3600），客户端等待预算与步骤预算对齐。详见 [休眠沙箱升级时立即 checkpoint](activator/README.md#休眠沙箱升级时立即-checkpoint)。

## 受管卷

模板可声明 `volumes`，并以 `mounts[].volume_id` 挂载；内联 host_path 继续保留。例如：

```json
{"volumes":[{"id":"workspace-${workspace}","source":{"type":"directory","storage_domain":"sfs","path":"workspaces/tenant-a/${workspace}"},"access_mode":"exclusive","create_if_missing":true,"create_options":{"uid":10001,"gid":10001,"mode":"0700"}}],"mounts":[{"type":"bind","volume_id":"workspace-${workspace}","target":"/workspace","options":["rw"]}]}
```

首次激活先保存 Binding，再用不可变模板和已保存参数 ensure 卷并关联 Binding，固定返回的 UID 后创建 Environment。已有定义为准，不覆盖其路径或模式；默认 shared，exclusive 显式声明。多个 Binding 可以关联同卷。激活超时保留关联；删除 Binding 先收敛 Environment 与引用，最后一个关联解除且没有其他使用后删除卷定义，底层数据保留。

创建连接失效后，Activator 在原总期限内查询同一个 Environment ID，并仅在无 Environment 时幂等重试创建；退避带抖动。已有 Creating 仍返回 NotReady，生命周期继续由 Platform 处理。Binding 在平台操作后已删除或换代时，Activator 补偿清理旧身份，不删除新 Binding 的 Environment。不新增后台激活恢复或 Platform Binding 删除标记；进程在副作用后、后置检查前崩溃不获得孤儿清理保证。

部署配置、公共接口和验证范围见 [Volume API](../../platform/api/http/volumes.md)；真实存储及运行时验收仍按 [P7](../../docs/development/platform-volume-design.md) 执行。存量固定版本 Binding 转到 Alias、存储域配置和首次卷交接须在停写窗口内按经审查的运维清单执行，不提供自动转换接口。

## 模板挂载与 Binding 参数

模板支持 `mounts: [{"type":"bind","host_path":"/mnt/sfs/workspaces/${workspace}","target":"/home/jiuwen","options":["rw"],"create_if_missing":true}]`。Agent 支持 Local bind 和 VolumeRef；Environment API 仍支持 image/S3 等内联来源。最多 32 个挂载，目标路径不得重复；options 支持 ro、rw、nosuid、nodev、noexec，拒绝重复项及 ro/rw 同时出现。

首次访问通用 `/agent/ws` 或 `/agent/http` 时，可通过 `X-ADX-Parameters: workspace=w-user&model_api_base=https%3A%2F%2Fmodel.example%2Fv1` 提供 URL 表单参数。共享解析/激活流程仅在 Binding 不存在时解析和校验，原子保存参数后激活。已有 Binding 完全忽略新参数，包括缺失、不同值和格式错误；并发创建以成功落库的 Binding 为准。删除 Binding 后再次访问重新初始化。没有独立 prepare 阶段或接口。

创建 Binding 时也可以调用 `activate`，在请求体的 `parameters` 中传入 JSON 对象，例如 `{"parameters":{"workspace":"w-user"}}`。它适用于程序化创建 Agent 的调用方，规则与请求头方式相同：参数只在 Binding 不存在时生效，之后调用 `activate` 传入的参数被忽略。

Template 的 `mounts[].host_path`、`mounts[].volume_id`、Volume 定义和 `env` 值支持 `${name}` 渲染。挂载参数按相对子目录校验，环境变量参数允许普通字符串；不执行 Shell 展开或递归展开。参数仅能替换模板声明的占位符。参数当前明文保存并出现在 Binding 元数据中；模型 Key 的后续加解密由业务 Gateway/AgentServer 管理，ADX 不提供模型专用私有启动配置。参数 Header 由 Ingress 消费，不转发到业务服务。

```yaml
env:
  API_BASE: "${model_api_base}"
  API_KEY: "${model_api_key}"
mounts:
  - type: bind
    host_path: "/mnt/users/${workspace}"
    target: /home/agentos
```

参数名为 1–64 个 ASCII 字母、数字或下划线，最多 64 项，每个值最多 8192 字节且不能包含 NUL；编码输入最多 65536 字节，并受 HTTP Header 总大小限制。用于 host_path 的值必须是非空相对路径，拒绝绝对路径、空分量、`.`/`..`、反斜杠、控制字符及再次展开。挂载模板必须保留固定绝对根目录，渲染后路径最长 4096 字节；沙箱目标为无占位符的绝对路径。路径语法检查不代表节点符号链接授权或共享文件系统挂载完整性检查。

挂载可声明 `create_if_missing`（默认 false）。为 true 时，adxlet 在创建或恢复沙箱前幂等创建缺失的源目录；父目录必须预先存在，拒绝符号链接路径，已有目录不清空或改变权限。该字段由模板经 Activator 原样传到 Platform，不需要节点目录配置。

需要为非 root 应用创建目录时，可同时声明 `create_options: {"uid":10001,"gid":10001,"mode":"0700"}`。三个字段均必填，UID/GID 为 0–4294967294 的整数，mode 为 `0000`–`0777` 的四位八进制字符串。仅允许与 `create_if_missing: true` 一起使用；只对新目录设置所有权和权限，已有目录保持原状，不递归 chown。未声明时保持原有 0755（受节点 umask 影响）及节点进程所有权。节点直接创建最终源目录，再通过目录描述符设置所有权和权限；设置失败则本次启动失败并保留目录，需修正残留权限。该过程不承诺原子初始化，并发首次使用可能看到尚未设置完成的权限。需要包含该能力的 adxlet；单独更新 Ingress 或模板不能使旧节点支持它。

Activator 在准备和激活时渲染 mounts 并通过 Environment HTTP 接口发送具体挂载，创建请求不传 parameters 或业务 user_id。独立 Binding 首次创建卷时使用 `binding-<generation>` 作为 owner，直到 Binding 删除后释放；重建直接挂载已保存的 UID，不再调用 Ensure。共享池成员继续使用实际 Environment ID 作为 owner。这些 owner 不代表业务用户。

使用 SQLite/WAL 的工作区必须保证旧 Sandbox 完全停止访问后才启用后继，不能同时运行新旧版本。详见[Volume 方案](../../docs/development/platform-volume-design.md)。

### 通过参数传递 API 密钥

LLM 的 API 密钥作为普通参数传递，用法与模型名称等参数相同，不需要专门的凭证接口。在模板的环境变量中声明占位符，创建 Binding 时传入参数：

```json
{"name":"codex","image":"registry.example/codex:v1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":1024},"env":{"OPENAI_API_KEY":"${llm_api_key}","OPENAI_MODEL":"${model}"}}
```

```json
{"parameters":{"llm_api_key":"sk-...","model":"gpt-5"}}
```

Activator 把密钥作为环境变量 `OPENAI_API_KEY` 写入 Environment，框架从环境变量中读取。这种做法有以下限制：

- 密钥明文保存在 Redis 的 Binding 记录和 Platform 的 Environment 记录中，没有加密。
- 查询 Binding 的接口会返回它的参数，其中包括密钥。列出 Binding 的接口会返回同一租户下所有 Agent 的密钥。
- 同一租户下的调用方使用同一个租户身份，都能读到这些密钥。需要隔离密钥时，为不同的使用者分配不同的租户。
- 参数只在 Binding 第一次创建时生效，更换密钥需要创建新的 Binding。密钥泄露后，在模型服务一侧作废这个密钥。
- 不要把密钥直接写在模板的 `env` 中。查询模板的接口会返回 `env`，而且使用这个模板的所有 Agent 共用同一个密钥。

密钥的加密保存和凭证注入不在当前范围内。

### Agent 框架的配置约定

同一份调用代码可以使用不同的 Agent 框架，例如从 Claude Code 切换到 Codex，每种框架对应一个模板。框架的配置在创建 Agent 时指定，做法由以下约定组成，服务端不提供专门的配置接口：

- 模板的 `env` 中预留配置占位符，例如 `"HARNESS_CONFIG": "${harness_config}"。调用方在 `activate` 的 `parameters` 中传入 `harness_config`。
- 镜像中提供启动脚本，读取 `HARNESS_CONFIG` 环境变量，把配置转换成框架自己的设置后启动框架。命令行型的框架不由启动脚本启动，由调用方通过 `/agent/exec` 启动。

环境变量的名称不能以 `ADX_` 开头，也不能使用 `EXECD_HTTP_TOKEN` 等 Platform 保留的名称，否则发布模板或创建 Environment 时被拒绝。占位符使 `harness_config` 成为必填参数，创建 Binding 时没有传入会返回 400。配置受参数限制：单个值最多 8192 字节，只在 Binding 第一次创建时生效，并且明文保存。运行过程中不能修改启动配置，需要修改时创建新的 Binding。

## 别名目标态与灰度升级

发布接口接收不含 `version` 的 TemplateDraft，原子分配同租户/模板下递增的数字版本并返回完整 TemplateVersion。版本为规范的正 u64 十进制字符串；`0`、前导零和溢出均拒绝。Alias 名不能为纯数字。通用 template URN 使用 reference 段；不存在自动 latest、版本优先回退查询或另一个 Alias URN 类型。已有字符串版本需通过人工运维转为数字快照和同名 Alias，不自动迁移存储。

AliasConfig 保存 `tenant/template/alias/seed/versions/rules`。versions 为 `{version, weight}` 列表，引用已发布且不重复的数字版本。权重为非负 u64，总和为正且不能溢出。seed 不可变。按数字版本升序将累计权重比例四舍五入到 1,000 个桶，重排和同比缩放不改变分布。极小正权重可能分到零个桶。`effective_buckets` 按版本返回应用定向规则前的桶数，不代表实际请求占比。

每个 Alias 最多 100 条有序规则，第一条命中生效，未命中才按桶选版。目标必须在 versions 中，可为零权重。以下请求只将 alice、bob 和 internal- 开头的 ID 定向到版本 2，internal-admin 留在版本 1。

```json
{
  "seed": "stable",
  "versions": [{"version":"1","weight":1}, {"version":"2","weight":0}],
  "rules": [
    {"pattern":"^internal-admin$","version":"1"},
    {"pattern":"^(alice|bob)$","version":"2"},
    {"pattern":"^internal-.*$","version":"2"}
  ]
}
```

每条 `pattern` 在 JSON 解码后最多 4,096 个 UTF-8 字节，包括锚点和转义符。每个 Alias 的精确规则和枚举项合计最多 2,048 个 ID，前缀不计入。单个枚举内的 ID 解转义后不得重复。不同规则可重叠，每次出现都计入上限。超限或枚举内重复返回 400。

只接受上述精确、枚举和非空前缀三种锚定写法，区分大小写。字面量中的 `\.^$|?*+()[]{}` 需转义，例如 ID 为 a.b 的 JSON 写作 `"^a\\.b$"`。创建可省略 rules。更新须提交 GET 的 `alias.revision` 作为 expected_revision。原有非空规则时必须提交 rules，显式 `[]` 清空。null、非法模式、规则超限和未知目标返回 400，revision 冲突返回 409。PUT 成功表示目标已保存。

查询不存在的 Alias 的 Binding 列表返回 404。Alias 已存在且没有 Binding 时返回 200，`bindings` 和 `rollouts` 均为空数组。

Alias 下单条 Binding GET 额外返回 `rollout`，列表额外返回与 bindings 同序的 `rollouts`。每项含 binding_id、target_version 及从 1 开始的 matched_rule，未命中时 matched_rule 为 null。目标按读取时配置计算，实际服务版本见 current。列表按分片号、片内键排序，首次升级后从第一页重新查询。

Scope 使用 `template_ref: {"version":"1"}` 或 `template_ref: {"alias":"production"}`。AgentBinding 保留 generation、parameters、跨版本 Volume ID/UID，并保存 current 及可选 secondary；Env 引用保存真实 version、environment_id、固定启动快照决议；secondary 另带 `preparing` / `retiring` 意图。固定版本 Binding 始终使用 current。目标版本只在管理视图中计算，Binding 正文不持久化 target_version。

升级为 `current=E1 → current=E1, secondary=E2/preparing → current=E2, secondary=E1/retiring → current=E2`。先保存候选 ID，再调用 Platform；候选 Ready Running 或已初始化 Paused 才进入切换决策点。切换前在唯一决策点重查旧 current E1 相态：E1 已休眠（Paused/Deleted/absent）则先 `checkpoint_candidate` 把候选 pause 成 Paused 再交换引用（切换后候选仅占存储）；E1 仍活跃则保持候选 Running 直接交换（切换后流量走 E2，省一次唤醒恢复）。候选已 Paused 时直接交换，不再 pause。交换引用前 CAS 核对最新 Alias revision 与 Binding 引用。配置连续变化时优先使用最新目标，但先清理不再需要的 secondary；已退役 Env 不再次提升，回退会准备新的 Env。每次平台调用使用保存的实际 ID，不从 BindingID 或 generation 反推。

切换后直接调用平台删除旧 Environment。删除会清理运行时，旧连接可能中断。删除结果未知时保留引用，确认删除且卷关联已释放后才清空。新环境先建立卷的持有关系，旧环境删除确认后释放原持有关系。独占卷可能需要等待旧执行释放。

启用方式、Redis 通知配置及受控 curl 配置入口见 [Activator 别名收敛](activator/README.md#别名收敛配置)，完整方案见 [Agent 别名目标态与灰度升级方案](../../docs/development/agent-alias-rollout-design.md)。管理页不在首期范围。公开 GET/DELETE/resolve 和分页路径也接受 `/api/agent/v2/templates/{name}/aliases/{alias}/bindings[/<binding_id>]`；读取 Alias 使用 `GET /api/agent/v2/templates/{name}/aliases/{alias}`，创建或更新使用同路径 PUT。公开入口的租户始终来自认证。

## 进程配置

```sh
cargo build --manifest-path recipes/adx-run/Cargo.toml --locked -p adx-activator -p adx-agent-gateway --bins
```

`adx-run-ingress` 在进程内组合共享 `data-plane-gateway` 与 Agent 扩展，通过 `ADX_AGENT_CONFIG` 连接独立 `adx-activator` 集群：

```json
{
  "timeout_seconds": 60,
  "execd_http_port": 50090,
  "activator": {
    "urls": ["https://activator.internal"],
    "token_env": "ADX_ACTIVATOR_SERVICE_TOKEN",
    "ca_path": "/etc/adx/ca.pem",
    "allow_plaintext": false
  }
}
```

`execd_http_port` 是 [文件与命令访问](#文件与命令访问) 使用的 Execd 端口，默认 50090，必须与 Environment 内 Execd 的监听端口一致。这两个入口还依赖环境变量 `ADX_ENVIRONMENT_FILES_CONFIG`：它指向一个 JSON 文件，内容为 `{"port", "token_env"}`，共享数据面根据它为发往 `port` 的请求注入 Execd 令牌，配置方式见 [Gateway 文档](../../gateway/README.md#common-environment-file-access)。`adx-run-ingress` 启动时核对这几项配置：

- `ADX_ENVIRONMENT_FILES_CONFIG` 没有设置时，能力声明不包含 `agent-files` 和 `agent-exec`，文件与命令请求返回 501。
- 设置后，文件中的 `port`、`execd_http_port` 和共享数据面的直连端口必须相同。直连端口由环境变量 `ADX_DATA_PLANE_INGRESS_DIRECT_PORT` 设置，默认 50090。不相同时 `adx-run-ingress` 启动失败，并报告这三个端口。Helm 部署把 `port` 和 `execd_http_port` 固定为 50090，直连端口使用默认值。
- Execd 端口取非默认值时，这几处还必须与 Environment 内 Execd 的监听端口一致。

详见[网络隔离配置](activator/README.md#模板沙箱网络隔离)和[部署说明](deploy/README.md)。

`timeout_seconds` 默认 60 秒且必须为正，由入口确定一次绝对 deadline。管理面在鉴权后统一处理 trace、请求读取、业务调用和 JSON 响应；HTTP/WS 目标激活的模板查询、激活和内部目标重试共用同一期限。客户端将剩余预算传给 Activator，地址重选不重置期限。纯读超时返回 Unavailable，可能写入的操作超时返回 OutcomeUnknown，重试使用原身份；已到期的内部重试直接拒绝。网络连接及 Environment 后端配置上限只能缩短剩余预算。每次调用的 `deadline_unix_ms` 不进入执行规格或 Redis；后台收敛的下一次核对使用新的有界等待预算，沿用同一已持久化 EnvID 和固定创建规格。`adx-activator` 用剩余期限限制 HTTP 等待，但现有 API Server 没有该绝对期限字段；创建请求中的 `createTimeoutSeconds` 固定取 Activator 配置，保持相同身份重试的请求体与操作 ID 稳定。API Server 可能在调用方超时后继续创建，超时返回 OutcomeUnknown，不自动重放或换 ID。激活期限不覆盖建立后的 HTTP 响应流、WS 或 SSH 会话；SSH 模板校验、身份提示和后端握手共用 SSH 连接期限。

Gateway 与 Activator 都缓存不可变模板，按 tenant/name/version 隔离，各最多 1024 条；同键在途读取合并，缺失和失败不缓存。Gateway 不缓存 AgentBinding/Target，每次解析都调用 Activator。Activator 的 AgentBinding 成功绑定采用 LRU，默认容量 200000，滑动 TTL 为 18000 秒（5 小时）；Binding 热命中直接返回并续期，不读 Redis、不调用 Environment API。TTL 只在请求访问时检查；别名收敛另由元数据事件及启动/重连/成员变化触发，不做周期全量 Binding 扫描；容量淘汰、闲置过期、重启和 bypass 会引起回源。缓存是派生状态，实际连通性由 Gateway/Relay 校验；删除中的并发请求允许成功或失败。Activator 进程与缓存内存测量见[进程说明](activator/README.md)，权威状态保证见[存储说明](crates/store/README.md)。

`adx-run-ingress` 通过 `ActivatorClient` 调用独立 `adx-activator` 进程，复用上述缓存及 bypass 语义。

### Activator 发现与 AgentBinding 亲和路由

静态 `activator.urls` 中的每个地址必须直达一个实例，不能是随机负载均衡到多个实例的地址。动态发现可以用 `activator.discovery` 替代 `urls`，两者互斥：

```json
{
  "timeout_seconds": 60,
  "activator": {
    "discovery": {
      "redis_url": "redis://redis.internal:6379/0",
      "namespace": "adx-production",
      "refresh_seconds": 5
    },
    "token_env": "ADX_ACTIVATOR_SERVICE_TOKEN",
    "ca_path": "/etc/adx/ca.pem",
    "allow_plaintext": false
  }
}
```

Activator 在相同 Redis namespace 注册实例 ID 和可直达地址。Gateway 启动后立即异步读取成员列表，默认随后约每 5 秒刷新（±20% 抖动），`refresh_seconds` 范围 1–300。选择 Activator 地址时只使用本地成员快照。共享亲和键准入另行访问 Redis。刷新失败保留上次快照；成功读取空列表则停止选路；首次尚无列表时受管请求返回 Unavailable。Gateway 仅使用 Store 的注册发现客户端，不读取或修改 Template/AgentBinding 元数据。

完整逻辑 AgentBinding scope（tenant/template/template_ref/binding_id）按固定 SHA-256 Rendezvous Hash 排序实例。所有 Gateway 使用相同成员集合时选择相同实例，成员顺序不影响结果；静态模式用规范化地址作实例 ID。resolve、bypass、单 AgentBinding 查询和删除使用相同选择规则，generation、当前实际版本和 EnvID 不参与选路。成员变更只重新分配受影响的 AgentBinding；短暂列表差异允许重复缓存，身份隔离仍由权威元数据和 generation 保证。只有连接失败且请求未发送时才尝试排名第二的实例，共用原 deadline，最多两个地址；响应超时或结果未知不自动重放。无单个 AgentBinding 的模板管理/列表请求仍轮询实例。

`adx-activator` 的请求亲和使用 Redis 注册发现；配置 `registration` 后自动启动注册续租、变更监听与后台收敛，无需单独配置 `reconciliation`；省略 registration 时只按请求处理。配置组合见 [Activator 收敛配置](activator/README.md#别名收敛配置)。成员分工不构成排他锁，仍由 CAS 与 Platform 幂等保护副作用。注册发现不改变 Platform 的发现机制。普通 HTTP/WS/SSH 的 scope 解析、别名选版及服务协议/端口校验统一由 Activator 完成，普通绑定的 Gateway 路径不读取 Alias 权重或自行选版；数字版本和 Alias 全热 resolve 均为 **1 次 Gateway→Activator、0 次 Agent Redis、0 次 Environment API**；后台成员刷新与实例续租单独计费，不属于单次解析访问。

## 创建重试与删除

预装镜像、Execd 与匹配的启动 profile 仍可用于验证。删除 Environment 明确返回 NotFound 时，Activator 条件清理对应 generation 的 Binding 及其 parameters；删除成功返回 Deleted 同样清理。超时、断连、权限错误或其他未知结果保留记录供重试。删除请求的 HTTP 等待上限取入口剩余期限与 Activator `request_timeout_seconds`（默认 60 秒）的较小值，不自动叠加模板的退出宽限期；当模板 `termination_grace_period_seconds` 超过可用请求预算时，请求可能先返回 OutcomeUnknown 并保留 Deleting 记录，调用方需增大入口或 Activator 超时后以同一 AgentBinding 重试，不能换成新身份重建。元数据清理不证明迟到的平台创建已被取消。idle 触发的自动 pause/resume 由 Platform 全权负责，不属于 ADX 适配范围；但灰度升级时 Activator 会主动对候选调用 `Environment::pause` 做 checkpoint（见 [休眠沙箱升级时立即 checkpoint](activator/README.md#休眠沙箱升级时立即-checkpoint)），pause 能力是该升级路径的硬依赖——`Environment::pause` 默认返回 `Unsupported`，未实现的部署在候选就绪且 E1 已休眠时会停止主动重试、等待外部触发，而非降级为"不 checkpoint 直接切"。模板可配置 `init_timeout_seconds` 和一次性 `readiness_probe`；Activator 通过 Environment 能力接口透传，Platform 在成功后才发布 Running 和绑定路由；模板也可配置周期 `healthcheck`（同样的 action/timing 字段，加正整数 `failure_threshold`，默认 3），由 Platform 执行并处理失败。

流量激活时会先保存稳定身份，再提交平台创建。创建失败、响应丢失或进程中断可能留下尚未激活成功的 AgentBinding；该记录供原身份重试，并非独立的创建功能。如果删除明确返回不存在，则清理绑定；如果删除结果未知，则保留 Deleting 记录并沿用原身份重试。冷启动还可能遇到 Running 与共享路由发布之间的短暂窗口；HTTP/WS 或 SSH 已返回 AgentBinding 身份后，调用方应使用该身份重试，不能通过换用新身份重试来绕过该绑定的生命周期。

创建排队重试由 Activator 管理：Binding 保存当前创建尝试序号及 5→10→20→40→60 秒封顶的退避时间，Env ID 保持不变。每轮先查询 Env；升级候选不存在时，在第一次创建及后续重试前统一检查旧 Env 已 Paused/Deleted 或不存在，不区分模板卷模式。旧 Env 尚未暂停只延后检查。确认分配前排队取消，或当前分配的精确终态 CREATE 回复并再次认证确认缺失后，可推进 Request ID；普通 GET 缺失和未知结果不能推进。终结的 secondary 候选复用既有替换流程，以新 Environment ID 继续。序号成功后不清零，持久化退避在引用退役清除元数据后重置。已保存成功确认的原 Environment 经认证查询不存在后，Activator 使用新 Environment ID，保留 Binding generation、模板版本、参数和 Volume UID。Activator 为创建请求注入统一的 3 次故障重启策略，由 Platform 执行。详见[创建排队取消与退避](activator/README.md#创建排队取消与退避)和[已删除 Environment 的按需重建](activator/README.md#已删除-environment-的按需重建)。

跨版本升级候选创建通过后，reconcile 在切换前还会再查一次旧Env相态：已休眠则立即把候选checkpoint再切换，仍活跃则保持候选Running切换；同版本按需重建保持新候选Running后切换（详见[休眠沙箱升级时立即checkpoint](activator/README.md#休眠沙箱升级时立即-checkpoint)）。

## 验证

运行 `make -C recipes/adx-run check` 与 `make -C recipes/adx-run e2e-test`。真实 Redis 测试将 `ADX_AGENT_TEST_REDIS_URL` 指向一次性数据库并显式使用 `--ignored`，测试会留下独立命名空间记录。组件测试的验证范围以代码和测试数据覆盖的契约为准。
