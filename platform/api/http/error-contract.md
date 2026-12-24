# ADX 管理面错误契约

本文定义 API Server、内部 gRPC 和 Environment SDK 之间稳定的错误语义。适用范围是 Environment 创建、查询、暂停、恢复、快照、删除、实例目录查询及管理员接口。Ingress → Relay → EXECD 的应用流量错误属于数据面协议，不使用本文的自动重试规则。

## HTTP 响应

成功响应继续使用 `code`、`message`、`data` 包装。失败响应保留数值型 HTTP `code`，并增加结构化 `error`：

```json
{
  "code": 503,
  "message": "reply lost",
  "data": null,
  "error": {
    "code": "OUTCOME_UNKNOWN",
    "retry": "same_operation",
    "outcome": "unknown",
    "requestId": "create-4f2...",
    "operationId": "pause-90a...",
    "environmentId": "environment-a"
  }
}
```

错误对象的 `requestId` 标识本次入参请求，始终存在并同时通过 `X-Request-Id` 返回。CREATE 的 SSE `accepted` 事件也使用本次入参请求 ID；成功结果的 `requestId` 则是当前 Env 最初创建时的请求 ID，复用或同名重建时允许与入参不同。成功结果的创建 ID 不参与调用方的重试身份匹配。`operationId` 只在暂停、恢复、快照等显式生命周期操作中出现；`environmentId` 仅在请求已经具有稳定实例身份时出现。调用方不能从错误文本推断是否重试。

SSE 创建的 `final` 事件保留 `errorCode` 数值字段，并携带同一个 `error` 对象。HTTP 连接中断且没有收到 `final` 时，SDK 按 `OUTCOME_UNKNOWN` 处理，并用原 Request ID 查询或重试。

## 重试和结果语义

`retry` 只有以下取值：

| 值 | 调用方行为 |
|---|---|
| `never` | 不自动重试；修改请求、凭据或由用户处理 |
| `same_operation` | 只能使用相同 Request ID、Operation ID 和 Environment ID 查询或重试，不能换 ID 重建 |
| `after_backoff` | 在整体 deadline 内退避后重试；有稳定操作身份时仍沿用原身份 |

`outcome` 只有以下取值：

| 值 | 含义 |
|---|---|
| `not_started` | 服务端确认目标操作没有越过执行边界 |
| `unknown` | 请求可能已经执行，调用方必须查询或以相同身份重试 |
| `terminal` | 已得到终态，例如资源不存在或持久化数据损坏 |

`retry=after_backoff` 不表示可以忽略整体 deadline；`outcome=unknown` 也不能降级成普通 404。

## 稳定错误码

默认部署要求用户 API Key，缺失、无效或过期的 Key 返回 401。可信单租户部署可配置
`unauthenticated_tenant`：公共请求统一使用配置的租户及管理员身份，不校验 API Key；
请求参数校验、资源状态和执行错误仍遵循下表。配置与使用方法见[无 TLS 部署](../../../docs/deployment/no-tls.md)。

| 稳定码 | gRPC | HTTP | retry | outcome | 说明 |
|---|---|---:|---|---|---|
| `INVALID_ARGUMENT` | `InvalidArgument`、`OutOfRange` | 400、413 | `never` | `not_started` | 请求格式、范围或不支持的字段组合无效 |
| `UNAUTHENTICATED` | `Unauthenticated` | 401 | `never` | `not_started` | 凭据缺失、无效或过期 |
| `PERMISSION_DENIED` | `PermissionDenied` | 403 | `never` | `not_started` | 已认证身份没有权限，包括创建请求的 host_path 不匹配 API Server 的 `allowed_host_paths` 或命中 `denied_host_paths`；实例接口可以为租户隔离映射成 404 |
| `NOT_FOUND` | `NotFound` | 404 | `never` | `terminal` | 权威状态确认资源不存在；删除接口可以将其视为幂等成功 |
| `CONFLICT` | `AlreadyExists`、`FailedPrecondition`、`Aborted` | 409 | `never` | `not_started` | 身份、规格、代次、状态或操作参数冲突 |
| `RESOURCE_EXHAUSTED` | `ResourceExhausted` | 429 | `after_backoff` / `never` | `not_started` / `terminal` | 准入、队列或资源暂时不足可退避；后端明确返回的创建限流失败为 terminal/never |
| `UNSUPPORTED` | `Unimplemented` | 501 | `never` | `not_started` | 当前版本不提供该能力 |
| `UNAVAILABLE` | `Unavailable` | 503 | `after_backoff` | `not_started` | 请求尚未进入执行边界，下游暂不可用 |
| `DEADLINE_EXCEEDED` | `DeadlineExceeded` | 504 | `never` / `same_operation` | `terminal` / `not_started` / `unknown` | 确认撤销未分配调度请求时为 not_started/never；节点确认创建失败时为 terminal/never；未确认超时保留原身份查询或重试 |
| `OUTCOME_UNKNOWN` | `Cancelled`、`Unknown`、`Unavailable`、`Internal` | 500、503 | `same_operation` | `unknown` | 写请求已越过执行边界，但最终应答未确认 |
| `DATA_LOSS` | `DataLoss` | 500 | `never` | `terminal` | 权威记录不完整、身份不一致或持久化数据损坏 |
| `INTERNAL` | 其他未分类状态 | 500 | `after_backoff` | `not_started` | 服务端在进入执行边界前失败；必须记录日志并补充明确分类 |

同一个 gRPC 状态可能映射成不同稳定码。例如 `Unavailable` 在写请求尚未提交时是 `UNAVAILABLE`，在 Adxlet 已经接受创建或生命周期操作后是 `OUTCOME_UNKNOWN`。API Server 根据请求是否越过执行边界作出映射；SDK 不重新猜测。

Coordinator 主切换/排空窗口对新的变更操作返回 `Unavailable` 并附带 gRPC trailer `adx-not-accepted: true`：该操作保证未入队、未产生任何效果，API Server 以同一请求身份对新主重试，对调用方表现为 `UNAVAILABLE / same_operation / not_started`，不进入 `OUTCOME_UNKNOWN`。已接纳操作的在途收尾回调（执行提交、卷初始化）与读路径在排空期继续服务。独立 Activator 的排空拒绝使用同名 HTTP 响应头（503 + `adx-not-accepted: true`），Gateway 客户端据此以同一请求体安全换成员重试。

内部 RPC 的连接拒绝、连接重置等传输不可用返回 HTTP 503。Tonic 在握手或重连期间将部分连接重置报告为 `Unknown / transport error` 或带有传输来源的 `Cancelled`；API Server 仅在错误来源链包含 `tonic::transport::Error` 时归一为 `Unavailable`，不会把应用返回的 `Unknown`、`Cancelled` 或 `Internal` 一律改成 503。RPC 超时归一为 504、`DEADLINE_EXCEEDED`；只有等待超时而没有确认终态时，仍使用 `outcome=unknown`、`retry=same_operation`。写请求的结果可能未知，创建重试沿用原 Request ID 和 Environment ID；尚未成功确认的执行可以重新分配 generation，并由对账回收残留。已确认成功和后续生命周期继续校验归属代次；不能因连接失败覆盖已有成功。

认证依赖 Redis Coordinator 发现时，共享发现库仅对瞬态连接故障在同一绝对期限内至多重读一次幂等发现脚本。锁等待、连接建立及两次查询共用发现预算；API Server 的一次未缓存凭据验证还将发现、channel 获取和 `VerifyApiKey` 纳入同一原始 RPC 预算。坏记录、缺失记录、epoch 不匹配、Redis 认证／配置和命令错误不触发传输重读，仍拒绝认证；认证依赖不可用或预算耗尽对原生 HTTP 入口保持 503，无效 API Key 保持 401。此恢复不重放 API 写操作。连接故障阶段、错误类别、尝试次数和耗时在服务端结构化记录，不将 Redis URL、凭据或原始错误文本写入诊断；用例和执行入口见 [发现库](../../crates/discovery/README.md)。

E2B 管理入口使用自己的协议错误响应。`POST /v2/sandboxes` 调用共享创建能力后，创建调用及后续控制记录/详情读取的 `Unavailable` 对外映射为 500，避免 E2B SDK 收到 503 后以新实例身份自动重建。创建前的认证、模板预检错误保留原映射；超时仍为 504，其他 E2B 路由不受影响。此规则仅作用于适配层，不改变上述原生错误合同，不增加跨请求幂等，也不因应答失败删除结果未知的实例。

`POST /sandboxes` 与 `POST /v2/sandboxes` 按 snapshot ID 创建时，缺失或已逻辑删除（Deleting/Deleted）的快照源返回 E2B 404；仍存在的其他非 Ready 源返回 409。上述错误均在共享创建调用前返回，不创建实例。租户权限检查先于快照状态判断，沿用上游读取的权限错误；适配层检测到非本租户执行规格时返回 404。已注册模板没有可用 Ready build 的情况仍为 409。

### 创建超时阶段

创建超时使用 HTTP 504 和 `DEADLINE_EXCEEDED`。节点确认该创建已失败时，返回
`retry=never`、`outcome=terminal`；`message` 指明 `backend preparation/runtime start`、
`Execd readiness` 或 `route activation`。生产方提供结构化阶段时，JSON 和 SSE 都返回可选的 `error.stage`。支持 `scheduling`、`runtime_prepare`、`runtime_start`、`readiness`、`route_activation`、`state_publish` 和 `unknown`。后端准备和运行时启动
属于同一次 sandboxd Start。后端明确返回的内部超时保留 `image pull (rootfs)`、
`image pull (volume <target>)` 或 `runtime start (<runtime>)` 及原始原因，即使创建总期限尚未到。
只有外层计时器先到且未收到后端阶段结果时，才使用合并的准备/启动阶段文案。
相同 Request ID 重放或查询后重放保留该失败原因，不重新启动原执行。
工作负载配置了 readiness probe 时，保留下文既有 `ProbeFailure` 契约。

API Server、Coordinator 和入口节点为创建错误回传预留最多 3 秒；节点失败状态发布
最多使用其中 1 秒。请求携带的绝对创建截止时间保持不变，后端启动、就绪等待和
路由激活均仍受原截止时间限制。该窗口不延长业务执行预算，也不等待物理清理。
失败控制器继续按既有对账路径清理资源。若此窗口仍未收到节点结果，错误文案说明
等待调度/节点初始化结果超时，`outcome=unknown`，不猜测某个底层步骤已完成。
断连、应答丢失等无法确认的结果继续使用 `OUTCOME_UNKNOWN`。
节点已判定超时，但失败记录未确认写入权威存储或本地持久日志时，同样返回
`DEADLINE_EXCEEDED` 和原阶段文案，附带发布未确认说明；此时使用
`outcome=unknown`、`retry=same_operation`，由后续对账补写，不能宣称已确认终态。

### 沙箱后端创建失败

Jiuwenbox 通过创建结果中的 `error_message` 提供可公开的失败原因。ADX 将它写入现有
HTTP `message`，沿用现有状态码与错误详情。Jiuwenbox 通过内部响应头
`X-Jiuwenbox-Public-Error: true` 确认该消息可公开。旧版响应仍使用通用文案。
内部异常和进程输出保留在 Jiuwenbox 日志。
sandboxd Start 的 gRPC 错误消息同样进入 HTTP `message`。创建完成日志同时记录错误消息
和请求 ID。

### 调度队列到期

调度队列继续等待至 `scheduleTimeoutSeconds`。Coordinator 只有在同一状态锁内确认
没有 assignment 或进行中的 local claim、成功撤销 pending 请求并完成相关引用释放后，才通过内部
`adx-scheduling-cancelled: true` 与类型化 JSON details 返回调度失败。API Server
对此使用 HTTP 504、`DEADLINE_EXCEEDED / never / not_started`；SSE 使用 HTTP 200，
在 `final` 事件中携带 `errorCode=504` 和相同的结构化 `error`。
`never` 表示本次队列等待已经结束，SDK 不自动重开等待预算；调用者可在资源或
放置条件变化后发起新的逻辑创建。已分配、状态存储不明、普通 RPC 超时和断连
继续遵循原有 `same_operation / unknown` 契约，不凭超时推断已取消或已清理。

`error.schedulingFailure` 提供当前锁定调度快照的诊断：

- `snapshotRevision`、`nodeCount`、`eligibleNodes`：快照版本、已知 worker 数、当前通过全部硬过滤器的 worker 数。
- `requested`、`maxCapacity`、`maxAvailable`：请求资源、逐维最大 worker 总容量、逐维最大可用资源。资源字段为 `cpu_millis`、`memory_bytes`、`disk_bytes`；可用量已扣除预留，最大值可能来自不同 worker，不能拼成一台可用机器。
- `compatibleResources` 为可选字段。其 `nodeCount`、`maxCapacity`、`maxAvailable` 只统计通过全部非标量硬约束的 worker。`fitsCapacityNodes` 统计在同一台 worker 的总容量上同时满足完整请求的数量。当前没有 eligible worker 且有标量不足、至少一台兼容时，零表示请求超过兼容机器总容量，正数表示已有预留阻碍放置。
- `device_fit` 可附加 `devices_reserved`、`device_kind_unavailable`、`device_model_unavailable`、`devices_unhealthy` 或 `insufficient_devices`，计数按 worker 聚合。
- `rejections`：各失败条件的节点计数，可重叠。标量不足使用 `insufficient_cpu`、`insufficient_memory`、`insufficient_disk`；其他键为失败过滤器名的下划线形式，如 `node_available`、`runtime_fit`、`device_fit`、`node_affinity`、`placement_groups`、`environment_affinity`、`topology_spread`。Volume 检查增加 `waiting_for_volume`（卷被占用）和 `volume_topology`（节点不可访问相关存储域）；同卷等待不阻塞其他请求，没有严格 FIFO。没有 worker 时为 `no_workers=1`。

诊断不包含节点 ID、标签、其他租户的实例或内部地址。它描述到期时的集群状态，
不证明未来扩容后仍无法调度。`eligibleNodes>0` 时可能只是队列预算先到，不能
伪造容量不足。过滤器自身执行失败继续报告原错误，不转成资源不足。
已确认撤销的响应进入普通完成缓存；同一 Request ID 的重放在缓存保留期间返回
原失败，不重新排队，也不生成运行时失败实例记录。

Activator 将完整的确定取消诊断与普通 RPC 超时分开处理：保持候选 Env ID和规格，CAS推进持久化的创建尝试序号，退避后使用新的 Request ID开始下一次尝试；旧 Request ID的缓存不被清除或刷新。结果未知、仅查询不到Env或已有执行启动/重启/恢复不会授权推进序号。该行为是Agent编排层开启新的已取消尝试，不改变SDK对单次 `retry=never` 的处理。详情见[Activator重试规则](../../../recipes/adx-run/activator/README.md#创建排队取消与退避)。

### 创建重放缓存

生命周期操作的重试身份表不以 `cache_entries` 为准入限制，不会因为保留的操作记录多而返回 429；实际节点资源或准入拒绝仍按原错误契约处理。

API Server 的已完成创建响应使用 600 秒 TTL 与 `cache_entries` 容量淘汰；缓存满只淘汰旧完成项，不产生 `RESOURCE_EXHAUSTED`。正在执行和结果未知的请求保留同一租户、Request ID、Environment ID 与规格，不受完成缓存容量限制。结果未知的重试在保留窗口内查询权威归属，或以原身份进入原子创建链路；不会仅凭传输超时将 Environment 标为 Failed 或释放节点预留。未知上下文的 `create_unknown_retention_seconds` 默认 600 秒，从首次未知结果计时，不因未决重试续期；到期后周期 GC 直接回收，不查询权威状态，执行中或仍有共享身份等待的请求不回收。GC 不改变 Environment 或资源状态。Coordinator 的成功 Request ID 回执从首次发布起保留 600 秒，重试不续期，Redis／Coordinator 重启不重置期限。在回执有效期内，同租户 Request ID 复用原结果；已删除结果不会复活，回执不会指向同名后续的新执行。回执过期后，仍存在的 Environment ID 继续复用当前结果；原 Environment 已删除时，旧 Request ID 不再保证去重，可以产生新创建。回执到期只回收幂等记录，不删除 Environment 或释放资源。

### sandboxd Start 失败

sandboxd 应用明确返回的 Start 超时使用 gRPC `DeadlineExceeded`，并携带内部 trailer
`sandboxd-start-failure: true`。adxlet 保留其阶段和原因，将节点失败结果按既有机制发布；
发布确认后 HTTP/JSON 与 SSE final 均为 `DEADLINE_EXCEEDED / never / terminal`。
本地 rootfs 缺失（sandboxd 明确报告 rootfs preparation 失败且本地 rootfs path 不存在，
非 `Unavailable`/`DeadlineExceeded`/`ResourceExhausted` 等瞬时分类）由 adxlet 识别，但仅在
记录已发布 `Failed` 且无 `restart_pending` 时按平台确认终态处理：以 `FailedPrecondition` 返回并携带
`adx-backend-failure: true` 与 `adx-create-terminal: true`，API 返回 HTTP 409 及
`UNAVAILABLE / never / terminal`。未发布、仅 `Journaled` 或 `restart_pending` 时保留原始后端错误分类
（例如 `BackendFailure(Unknown)` 保持 `Unknown`），不附加终态标记，继续按
`OUTCOME_UNKNOWN / same_operation / unknown` 语义允许原身份恢复。API Server 不跨 Request ID 缓存
rootfs 失败；重复 Create 保持 Coordinator 成功回执优先、未知结果按原身份刷新权威归属，以及同名重建后重放
重新读取当前环境并返回新环境的既有语义。
非超时 Start 失败保留后端 gRPC 分类和原始 message，不统一转换成 `Unavailable`。
镜像无效请求、认证失败、权限拒绝、不存在和限流分别映射为 `InvalidArgument`、
`Unauthenticated`、`PermissionDenied`、`NotFound` 和 `ResourceExhausted`，公开错误
继续遵循上表既有重试语义。后端限流属于该创建已失败的结果，返回
`RESOURCE_EXHAUSTED / never / terminal`；只有节点准入/容量不足继续使用
`after_backoff / not_started`，Coordinator 不将后端限流当作准入失败重试。
只对真实网络超时和明确的超时状态执行超时分类。
该 trailer 表示后端返回了应用失败，不表示物理资源已清理。没有该标记的 RPC 超时
继续按外层期限和结果确认状态处理，不能仅凭传输错误确认后端结果。

adxlet 未获得有效 Start 成功结果（失败、超时、应答丢失或无效载荷）时，将 Environment 创建判定为 `Failed`，不会重复启动同一执行，也不会把迟到后端接纳为成功实例。创建进入 Failed 即释放本机标量资源和 GPU/NPU 预留，并在清理之前提交 `resources_held=false`；查询、删除失败或清理超时不阻止资源释放。Failed 控制器独立重试清理迟到执行及补写未发布结果。节点重启按权威目录对账。

这与公开创建 HTTP 应答丢失的 `OUTCOME_UNKNOWN` 分开：客户端不知道服务端结果时，仍须查询或以相同身份重试。查得 Failed 后不能据此再次启动原执行；相同 Environment 的 create 会报状态冲突。checkpoint 的未知结果保护不受该 Start 契约影响。

## 工作负载 probe 失败

Readiness 的初始化预算耗尽，或恢复后的 readiness 失败，使用带
`ProbeFailure` JSON details 的 gRPC `FailedPrecondition`。API Server 将其映射为
HTTP 409、`code=UNAVAILABLE`、`retry=never`、`outcome=terminal`，并在
`error.probeFailure` 中保留 `kind`、`message`、`consecutive_failures` 和可选的
`exit_code` / `http_status`。SSE final 使用同一结构。该分类优先于普通
`FailedPrecondition → CONFLICT`；调用方不将已确认的 probe 失败当作结果未知重试。

Healthcheck 达到连续失败阈值后，由 adxlet 清理并按既有策略处理执行；查询的
`failure.reason=ProbeFailed` 和 `failure.probe_failure` 保存已提交的原因，
复用现有 OOM/退出失败模型。自动重启成功后该字段清空。

## SDK 契约

Python SDK 对结构化错误抛出 `EnvironmentHTTPError`，并公开 `status_code`、`code`、`retry`、`outcome`、`request_id`、`operation_id`、`environment_id` 和可选的 `probe_failure`、`scheduling_failure`。自动重试只能发生在 `same_operation` 或 `after_backoff`，且复用原身份；`never` 立即返回调用方。创建重试耗尽若最后收到完整服务失败，仍抛出 `EnvironmentHTTPError` 并保留状态码、载荷与诊断；连接/流中断才使用传输失败文案。旧服务没有 `error` 对象时，SDK 保留原有 HTTP 状态兼容路径，但无法给出稳定码。

命令的 watch-backed `wait()` / `wait_async()` 已读到非终态快照后，若后续可重试状态读取耗尽调用方等待期限，返回
`CommandResult(status=RUNNING, error_code="WAIT_TIMEOUT", exit_code=None)`，保留最后一次观测到的输出。
这表示本地等待结束；调用方可用同一 `command_id` 继续等待最终结果，SDK 不重放命令或发送 kill。
首次状态读取失败仍抛出原异常；首次异步读取的本地计时器到期仍报告 `COMMAND_STATE_UNAVAILABLE / same_operation / unknown`。
明确终态、不可重试错误，以及在调用方等待期限之前耗尽 30 秒读取重试预算的错误保留原有异常与诊断。

watch 传输连续不可用达到 30 秒时，SDK 唤醒该连接上的等待者，继续通过 HTTP 查询原 `command_id`，不将通知通道故障报告为命令失败。后续等待仍按最多 10 秒的间隔读取状态，并沿用调用方的等待期限；watch 可在后续等待区间重新连接。服务端明确拒绝订阅仍抛出 `CommandUnavailable`，HTTP 查询的鉴权、终态和不可重试错误保留原语义。

同一 watch WebSocket 内各命令订阅独立初始化，慢 Environment 不阻塞其他 Environment 的订阅和通知。单连接订阅数量上限同时覆盖初始化、已建立及正在清理的订阅，超限仍返回 `REJECTED`。退订或断开连接会取消相应订阅的初始化并释放订阅引用；命令执行继续由原生命周期管理。

创建请求未显式提供名称时，SDK 使用 `create-*` Request ID 中的 UUID 生成稳定名称。跨 API Server 重试因此仍得到相同 Environment ID；查询暂时返回 404 不能触发换名称或创建第二个实例。

实现位置：

- 稳定错误码、重试与结果语义：`crates/error/src/lib.rs`
- API Server 的 gRPC/HTTP 分类与序列化：`gateway/apiserver/src/errors.rs`、`src/http.rs`
- Python SDK 解析：`platform/sdk/environment/python/adx_environment/_transport.py`
- 系统可靠性验收：`docs/testing/system-reliability-gates.md`

## 原生 direct invoke 的 CONNECT 超时

Relay 在向 guest 建立 TCP 连接的预算用尽时，以 HTTP/2 CONNECT 504 结束该次尝试。
Ingress 确认尚持有未转发的原生 `POST /direct/{environmentId}/invoke` 请求后，返回 HTTP 504，携带
`X-ADX-Error-Code: RELAY_CONNECT_TIMEOUT` 和原 `X-Request-Id`。JSON 的 `error` 对象包含
`code: RELAY_CONNECT_TIMEOUT`、`retry: same_operation`、`outcome: not_started`、
`requestForwarded: false`、`requestId` 和 `environmentId`。这份响应只证明本次尝试的结果。

原生 Ingress 会剥除 guest 响应中的保留标记。SDK 要求状态、标记、JSON 契约及响应头和
JSON 中的请求 ID 均匹配。缺少证据的 504 和转发后的断连保留执行歧义。重试共用原操作 ID、
原截止时间及 Execd 的幂等契约。全部尝试均证实未转发时，SDK 抛出 HTTP 504
`EnvironmentHTTPError`，其中 `request_forwarded=False`。如果任一次尝试可能已经转发，
即使后来收到明确拒绝，整体仍报告 `OUTCOME_UNKNOWN / same_operation / unknown`。

`process.get` 的该错误只描述状态读取。首次读取失败会抛出异常，已取得运行快照的
等待可在其期限内继续读取同一命令。旧 SDK 收到新 Ingress 的 504 或新 SDK 收到旧
Ingress 的无标记 504 时，均沿用未知结果路径。

## OOM 原因与 SDK

OOM 分为命令级与 Environment 级，不由 HTTP 502/503 或 exit_code=137 推断。

- **用户进程**：Execd 只保留命令退出结果，不观测或判断 OOM。SDK `CommandResult.exit_signal` / `CommandInfo.exit_signal` 表示命令实际终止信号（如 SIGKILL=9），没有普通退出码时继续保留原来的 `exit_code=-1`。用户进程退出而 Execd/后端仍 Running 时，只是命令失败；普通 SIGKILL 不能证明 OOM。当前 sandboxd 接口没有单独的用户进程 OOM 事件，不提供 `PROCESS_OOM` 之类推断码。
- **整个运行环境**：Adxlet 观察到后端 Exited 后、删除前调用 sandboxd `Wait`，优先读取成功 RPC 的 `sandboxd-exit-reason` 元数据（`oom_killed`、`exited` 或 `runtime_stopped`）。旧 sandboxd 未返回该字段时才识别其固定的完整 OOM 消息，将已确认 OOM 转换为 `failure.reason=OomKilled`，同时保留后端 `exit_code`。`runtime_stopped` 映射为 `RuntimeStopped`，表示 VMM 或 shim 已停止且没有返回工作负载退出状态；此时数值来自后端。原因与同一个 Environment 记录一起持久化、发布到订阅目录。`GET /api/instances?instance_id=...` 和 SDK `get_info().failure` 可读取；成功启动/恢复的新执行清除旧原因。
- SDK direct invoke 的普通传输重试耗尽后，在原 deadline 剩余时间内进行一次最长 2 秒的认证目录查询。仅当目录已经提交 `status=failed` 且 `failure.reason=OomKilled` 时返回 `EnvironmentError(code=ENVIRONMENT_OOM, retry=never, outcome=terminal)`，`failure` 属性保留详情。这是 SDK 对已确认 Environment 终态的分类，不是新的管理面 gRPC 状态，也不改变数据网关的通用 502/503 响应。
- 当目录已提交 `status=failed` 且存在其他结构化 `failure` 时，返回 `ENVIRONMENT_FAILED / never / terminal`，不把普通退出猜测成 OOM。异常保留 `request_id`、`operation_id`、`environment_id`、`failure` 与首次数据路径错误 `first_error`。
- 网关直接拒绝 `ENV_UNAVAILABLE / never` 时，也会在剩余 deadline 内查询一次目录以补全已提交的后端失败原因，不重试被拒绝的操作。若目录没有确认后端失败，保持网关原错误及其 retry/outcome 语义。
- 原因尚未提交或目录 API 暂不可用时，不自动重放到不支持 invoke 的控制面接口，也不永久禁用后续 direct 调用。仅有已确认未发送的连接错误、连接池超时或缺失路由时，返回 `ENVIRONMENT_UNAVAILABLE / same_operation / not_started`；存在执行歧义时继续保留 `OUTCOME_UNKNOWN / same_operation / unknown`。失败查询不会刷新 deadline。之后可用 `get_info()` 确认原因，普通成功调用不会增加目录查询。
- 普通退出记录 `failure.reason=Exited`；后端已消失且没有可读取退出记录时为 `Missing`，不猜测 OOM。SDK 未知结果查询的权限与普通实例查询相同，不能跨租户读取原因。

### Guest file and command capacity

Direct uploads and file actions return HTTP 507 on ENOSPC
(`FILESYSTEM_NO_SPACE`) or EDQUOT (`FILESYSTEM_QUOTA_EXCEEDED`). Their flat JSON
contains `error_code`, `retry=never`, `outcome=terminal` and a `filesystem`
object with `scope=filesystem`, `operation` and optional numerical `errno`.
ENOSPC can include `available_bytes` and `available_inodes` sampled after the
operation. Filesystems may omit or change either counter. An upload can leave
partial data. An external tar extraction failure carries its own
`ARCHIVE_EXTRACTION_FAILED` code. A connection loss carries no errno evidence.
File downloads report filesystem open and stat failures with the same errno and
operation fields before streaming begins.

For resumable file uploads, chunk appends, status reads and commits share a lock
for the same staged part, including when paths reach its parent directory through
different aliases. Uploads with the same filename and upload ID in separate
directories can proceed independently. A status read waits for the active append
to that part and returns the bytes retained even after a short transfer. A retry
with a stale offset receives HTTP 409. Chunked HTTP uploads stream through a
bounded buffer even when one wire chunk is large.

A full tracked-command registry rejects a new start before spawn with HTTP 429,
`RESOURCE_EXHAUSTED / after_backoff / not_started` and the submitted command ID.

### Confirmed creation failures

An internal create status may include bounded adx-create-stage/adx-create-reason
provenance. adx-create-terminal=true is emitted only when the producer has confirmed
a Published terminal Failed result. It maps to retry=never/outcome=terminal; plain
transport Unavailable or DeadlineExceeded retains outcome=unknown. API diagnostics
export bounded labels rather than raw error messages. See the
[Sandbox metric contract](../../../docs/testing/sandbox-observability.md).

Golden snapshot preparation consumes explicit `adx-create-terminal=true` or
`adx-backend-failure=true` statuses at the seed creation boundary, before generic
dependency error conversion. The build enters Failed with the bounded original
error message; subsequent reconciliation cleans its seed without retrying creation
and preserves the family's latest successful capture. E2B build status exposes
this as `error` with `reason.message`. Unmarked NotFound, transport errors and
uncertain capture results retain the existing reconciliation behavior.

For native preparation, `pending` is an asynchronous receipt, not a ready
snapshot. `failed` represents a settled failure or an unavailable completed
artifact; it does not invalidate the associated Agent template. On network or
dependency ambiguity the Agent retries the same fixed preparation UUID and
does not publish a `prewarm_recipe` before confirming the catalog entry.

退役受 Agent 保护的 Golden 时，未经 Agent 退役流程的删除返回 409 `SNAPSHOT_IN_USE`，并明确指出 Agent 引用保护。若有运行实例或模板引用，响应中的 ID 只列实际引用。制备任务按同一 UUID 对账。自发布起 15 分钟后，Platform 停止接受该 UUID 的首次登记。已启动而结果未确认的任务继续对账，版本状态显示 `failed`。过期且尚未启动的 Agent 制备由 Coordinator 关闭启动并清理种子卷持有。若超时后才确认制品，Activator 收到退役确认后结束跟踪。

### 恢复并发与删除

同一次恢复的并发等待者共享已受理任务的结果；等待超时仍为 `same_operation / unknown`，不能据此启动另一份执行。显式删除意图发布失败时尚未受理并重新开放恢复准入；发布成功后，新到或尚未执行的恢复返回 `CONFLICT / never / not_started`。已经进入执行的恢复被删除中止时使用 `Unavailable`，保留 `same_operation / unknown`，不能将其误报为从未启动。清理或结果发布未确认时继续保留实际进度，调用方按同一 Environment ID 查询或重试删除；删除调用超时不撤销当前 Controller 已受理的删除屏障。该屏障不新增进程重启后的持久化保证。

### Volume 管理错误

Volume 管理沿用上述错误结构。ensure 与删除应答未知时用相同 tenant/Volume ID 或 owner ID 重试；不能从超时推断定义或关联未提交。删除有引用、关联或占用的卷返回 CONFLICT，数据目录始终保留。接口见 [Volume API](volumes.md)。

Pause 的节点排队计入 checkpoint 预算。没有在预算内取得节点名额时，节点返回 `Unavailable`，保留已运行的执行和路由。Checkpoint 已落盘而 Paused 提交暂不可用时，节点在同一操作内有界重试提交。即使本地已保存制品，公开调用仍需以同一操作身份重试或查询，直到权威状态确认 Paused。

恢复在节点明确返回容量不足或找不到本地执行时可换节点。自动跨节点恢复在后端 restore 之前的执行准入阶段对临时 `Unavailable`、`VolumeBusy`、`NoCapacity` 保留重试。相同错误若来自 checkpoint 读取或后端 restore/初始化/readiness/路由阶段，确认清理后进入 Failed。执行准入控制 RPC 的明确 `Unauthenticated`、`PermissionDenied` 保留认证/权限错误码及原因，清理确认后进入 Failed，不自动重试；`Internal` 保留诊断原因并沿用阶段重试策略。准入失败清理确认后保留 Paused、checkpoint 与待恢复计划；清理或结果发布未知时保留实际进度和必要占用。公开恢复请求等待超时仍使用原 `same_operation / unknown` 契约，不能从内部授权暂不可用推断 `never / not_started`，也不能换 Environment ID 重建。

### Host path 黑名单准入

创建请求的 Local 挂载源（包括 `create_if_missing` 触发的目录创建）在进入调度前按固定顺序判定：

1. canonical 校验失败返回 `INVALID_ARGUMENT`；
2. 命中 Coordinator 下发的 `denied_host_paths`（条目本身或组件级后代：`/mnt/w` 不匹配 `/mnt/workspace-x`）返回 403 `PERMISSION_DENIED / never / not_started`。普通条目 message 为 `host_path is denied by denied_host_paths`，不带 `error.denial`。条目带有调用方写入的 `denial: {code, message}` 时，ADX 原样保存并下发，创建拒绝的顶层 `message` 复制 `denial.message`，`error.denial` 返回同一对 `code` 和 `message`。ADX 不解析 `reason` 或 `denial.message`；两者只做通用非空、长度上限（`code` 256 个 UTF-8 字节、`message` 1024 个 UTF-8 字节）和控制字符校验。管理员通过管理接口写入非法 `denial` 时返回 400 `INVALID_ARGUMENT`；API Server 从策略帧读取显式 `denial` 时，如果该详情不合法，只忽略该详情，路径仍按黑名单拒绝并返回通用 `host_path is denied by denied_host_paths` 文案，不回退到旧配额提示。多个条目覆盖同一路径时使用最长路径前缀对应的 `denial`。为兼容旧 watchdog，精确等于 `workspace quota exceeded` 且没有显式 `denial` 的条目继续返回固定配额提示和 `error.denial.code=WorkspaceQuotaExceeded`，不解析括号或数字；
3. 不匹配 `allowed_host_paths` 返回 403 `PERMISSION_DENIED / never / not_started`。

黑名单优先于白名单，包括 `allowed_host_paths: ["*"]`；administrator 身份不豁免。判定作用于构建后的 `spec.execution.mounts`，因此覆盖 HTTP 原生创建、E2B `/v2/sandboxes`、Agent Activator 的共同创建路径，以及快照恢复继承和模板渲染产生的挂载。它只作用于创建准入：已运行沙箱不受影响，由运行中盘点与带原因终止处理。

父目录挂载不因任何子目录被拉黑而被拒绝：黑名单只拒绝等于条目或位于条目之下的挂载源，不会因为查询或白名单里存在更深的条目而扩大到父路径。反过来，`allowed_host_paths` 必须收敛到工作区叶子目录，不能以 `*` 或父目录作为黑名单场景的基线；否则同一父目录下未被拉黑的兄弟子目录仍可通过挂载，准入只能依赖运行中反查兜底。按挂载路径反查只承诺“挂载点等于查询目录或位于查询目录之下”，不承诺从子目录查询反查出父目录挂载。

黑名单的唯一权威是 Coordinator，API Server 只缓存其推送的完整帧并通过管理员接口转发写入（`/api/admin/v1/host-path-denylist`，见 [Environment OpenAPI](../openapi/environment.yaml)）：

- 首帧未到（Coordinator 刚启动或 watch 不可达）时 **fail-open**：视为空集合放行，`adx_apiserver_host_path_policy_revision` 为 0，创建拒绝日志携带判定所用帧 revision，运维据此识别该窗口。窗口内新增条目不生效，由监控服务的"盘点 + 带原因终止"兜底。
- 首帧到达后断流沿用最后已知帧；帧损坏或同 epoch 的 revision 回退时丢弃缓存，等待重连重发全量。
- 每次变更写入审计日志（动作、path、reason、操作者租户、revision），不含凭据。
- `denial` 是可选调用方文本，管理员 `comment` 仍只作为内部备注保存和列出，不出现在创建拒绝响应中。写入时如果 Coordinator 不识别该字段并丢弃它，API Server 返回确定性的 400 `INVALID_ARGUMENT`，调用方可回退到不带 `denial` 的最小请求。`DenialDetail` 的 `code` 和 `message` 分别按 256 和 1024 个 UTF-8 字节校验；OpenAPI 的 `maxLength` 按 Unicode 码点计数，仅能作为字符数近似约束，不能代替字节校验。`path`、`reason` 和 `comment` 继续保留历史字节语义：`path` 最多 4096 个 UTF-8 字节，`reason` 和 `comment` 各最多 256 个 UTF-8 字节；它们的 `maxLength` 同样不表达 UTF-8 字节上限。

### 配额终止与自动恢复

带原因删除（`DELETE` 携带 `reason: WorkspaceQuotaExceeded` 请求体，administrator 专属，能力串 `workspace-quota-termination-v1`）把 Environment 终止为 `Failed` 并保留 `failure`（含结构化 `quota` 证据）：记录与名字一并保留，同名 create 持续 409，`GET /api/instances` 的视图带 `recovery_blocked: true`。空体保持普通删除语义完全不变。

请求体校验失败（未知 `reason`、缺 `quota`、未知字段、`message` 超 256 字节、非法 `host_path`）返回 400 `INVALID_ARGUMENT / never / not_started`；非 administrator 携带 `reason` 返回 403 `PERMISSION_DENIED / never / not_started`。对已配额终止且清理已完成的记录重放同一请求返回 200 与当前记录（幂等成功，不重复停止）；若 `resources_held` 仍为 true 或仍保留 checkpoint，请求回到节点重试清理并可能返回 503，不能用 200 掩盖未释放的持有。对已 `Deleted` 的记录或 `NOT_FOUND` 沿删除幂等返回 200 空数据。

自动恢复闸门：该记录存在期间，节点重启策略（`schedule_restart`）、Coordinator 恢复规划与自动 GC 全部关闭——失败记录的保留期 = 从终止到显式普通删除，由监控按恢复窗口驱动。`EnsureRunning` / resume 命中该记录时返回 409 `CONFLICT / never / not_started`（gRPC `FailedPrecondition`，details 携带 `RuntimeFailure` JSON，`adx_protocol::quota_recovery_blocked` 可分类），message 指明 `WorkspaceQuotaExceeded`；Agent/Activator 把该 409 视为终态拒绝，不得换新身份重建。清除顺序为：解禁黑名单 → 空体普通 DELETE 清记录释放名字 → 显式重建。

同一 Environment 的普通 delete 与带原因终止并发时允许合并：普通 delete 先到会释放记录和名字，随后 terminate 不保证仍留下 `Failed` 留痕；调用方以记录/名字是否仍可观察为准，不能把 terminate 的 200 当作必然产生失败记录。

停止/退出确认超时或应答丢失时，与普通删除一致返回 `OUTCOME_UNKNOWN / same_operation / unknown`（503/504）；删除屏障不撤销。请求未确认时由监控按同一 Environment ID 和操作重试收敛，节点不保证在重启后自动补写 `Failed` 记录；调用方应以重试后的权威记录为准。

### E2B HTTP admission

The Ingress returns426 for plaintext E2B management/service requests by default.
The explicit `ADX_DATA_PLANE_INGRESS_E2B_ALLOW_HTTP=true` opt-in admits only E2B
routes; missing or invalid credentials still produce401, and tenant/service
policy violations retain403/404. Envd not-ready and unavailable routes retain
the existing error mapping. Native control and administrator paths continue to
require TLS. Noncanonical management paths cannot use the plaintext opt-in.


### Command output capture and downloads

`process.exec`, `process.get`, and `process.wait` return HTTP 500 with
`error_code=COMMAND_OUTPUT_CAPTURE_FAILED`, `error` and `error_message` when output
capture, file reads, spill writes or file retention fails. The original child exit
code is preserved and does not establish output integrity. Do not replay a command
in response to this error. An output capture deadline continues to use the explicit
incomplete-output metadata instead of this error.

Large results return a bounded inline preview and `stdout_file` / `stderr_file`
references (`path`, raw-byte `size`, `expires_at_ms`). They use existing authenticated
file downloads and are retained for 30 minutes after the process and both output
streams finish. File references are published with the terminal result. An expired or missing
file follows the normal file-not-found response. The SDK automatically downloads
references for `commands.run()` / command waits unless `download_output=False`;
transfer failures and length mismatches raise `COMMAND_OUTPUT_DOWNLOAD_FAILED`
without resubmitting the command.
