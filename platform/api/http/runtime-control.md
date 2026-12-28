# Adxlet ↔ EXECD HTTP 契约

EXECD 使用同一个 HTTP 监听端口提供用户操作与运行时协作。Adxlet 决定 Environment 生命周期并调用 sandboxd，EXECD 负责实例内的准备、观测和恢复后初始化。共享 JSON 类型定义在 `platform/crates/core/src/runtime.rs`；服务实现为 `runtime/control.rs`，调用端为 Adxlet `runtime_control.rs`。

配置 `adxlet.runtime_control` 时，运行时协作改走 [Execd 主动连接的双向 gRPC 控制流](../proto/runtime-control.md)，用户数据操作继续使用 HTTP。未配置时使用本文 HTTP 控制接口；两种传输复用同一组类型与状态机。Probe 状态观察在控制流尚无快照或断线时使用带凭据的 HTTP status 兜底；控制变更继续使用配置的传输。

## 身份与就绪

sandboxd Start 环境包含 `ADX_ENVIRONMENT_ID`、`ADX_RUNTIME_ID`、`ADX_OWNERSHIP_GENERATION`；Adxlet 注入的值覆盖普通启动配置中的同名值。三个字段必须同时存在且有效。没有身份配置的独立 HTTP 运行模式只提供数据操作，控制接口返回 503。

`GET /control/v1/status` 返回：

```json
{
  "identity": {"environment_id": "c", "runtime_id": "i-1", "ownership_generation": 1},
  "revision": 1,
  "phase": "running",
  "checkpoint": null,
  "requested_checkpoint": null,
  "active_requests": 0,
  "active_commands": 0,
  "activity_revision": 0
}
```

Adxlet 核对完整身份和 `running`，状态确认后再检查 sandboxd 实例仍在运行。`/healthz` 仅作浅层存活检查。运行时状态与操作版本仅在当前执行内有效；它们不替代 Coordinator 持久化的归属代次。

配置 `EXECD_HTTP_TOKEN` 时控制请求携带 `X-Auth`。这属于节点到实例的调用凭据，和用户 API Key、控制面组件间 mTLS 分开。控制 JSON 正文最多 64 KiB，需要 Content-Length，拒绝 chunked。

状态查询、health/metrics、命令观察连接不作为忙碌操作。状态返回 HTTP/隧道活动连接与活动命令计数；Adxlet 应结合 Relay 的观测判断空闲。采集失败表示未知，不能视作零。

## 工作负载 probes

Execd 执行用户 readiness / healthcheck，公开配置见
[Environment API](../../../gateway/apiserver/docs/environment-lifecycle-api.md#workload-probes-on-image-startup)。
Readiness 等待期间 `phase=initializing`，首次成功才进入 `running`。
初始化截止或 healthcheck 达到阈值时 `phase=failed`，增加 `failure`：

```json
{
  "kind": "healthcheck_failed",
  "message": "HTTP probe returned 503",
  "consecutive_failures": 3,
  "http_status": 503
}
```

最终失败保留在控制状态中，断线重连返回完整快照。Adxlet 直接等待 readiness
状态，成功后绑定路由和发布 Running；healthcheck 失败经现有 Environment
串行控制器处理，并由周期 Tick 补偿遗漏通知。Initializing 只属于运行时内存，
不写入 Redis。持久化仍使用现有 Environment 状态和最终 `failure` 元数据。
探测不增加用户活动计数。暂停/恢复取消在途检查，重新执行 readiness 并重置
healthcheck 连续失败计数；相同身份恢复也有内部阶段代次隔离迟到结果。

## Checkpoint 顺序

1. Adxlet 读取运行时身份和 revision。
2. `POST /control/v1/checkpoint/prepare`，正文为 `identity`、`operation_id`、`expected_revision`，以及可选 `idle_revision`。
3. EXECD 进入 Preparing，先成功打开后端 handoff 文件，随后返回 Prepared。接受后的任务独立于 HTTP 连接，断线不会取消它。Adxlet 必须同时验证返回的身份、operation_id、运行阶段和 checkpoint 阶段都是预期值，再允许调用 sandboxd Checkpoint。
4. sandboxd 负责实际 checkpoint。EXECD 根据 handoff 的 `resume`、`restore` 或 `error` 处理后续运行。Adxlet 负责等待后端结果、制品上传、元数据持久化以及路由更新。

自动暂停携带观测到的 `activity_revision` 作为 `idle_revision`。Execd 在同一准入锁下确认无活跃客户端操作且活动版本未变，再关闭新操作准入；不满足返回 Conflict，保持 Running。abort 或成功恢复后重新开放准入。后台命令不改变原有空闲判定语义。

Prepared 仅证明实例内的 handoff 准备完成，不代表 checkpoint 制品已生成或暂停成功，也不承诺应用事务静止。Preparing/Prepared/Restoring/Failed 期间拒绝新的数据操作和隧道连接；已有工作由后端冻结语义约束。

同一个 operation_id 和完全相同的准备参数可查询/重试当前操作；参数不同或身份过期返回 409。新操作要求当前 revision 和 Running 阶段。只保留当前操作：更旧的重试因版本不匹配被拒绝，不能越过后续操作重新执行。

若后端明确证明 checkpoint 未开始，可调用 `POST /control/v1/checkpoint/abort-unstarted`，正文仍为 `identity`、`operation_id`、`expected_revision`（采用 Prepared 响应版本）。EXECD 返回 Running/Aborted，保留已打开的 handoff reader，下一次准备复用它。后端超时或结果未知不能调用这个接口宣告恢复。

准备失败时返回的状态包含 checkpoint Failed；Adxlet 客户端不将它当作 Prepared。异常 handoff/恢复初始化失败进入 Failed，状态可查询，数据操作不可用。

## 恢复

`restore` handoff 后，EXECD 重新读取完整执行身份。同实例恢复允许归属代次增加，或在同归属代次下推进 execution runtime ID；跨 Environment 克隆另校验 checkpoint 源身份与受控的 `ADX_RESTORE_ORIGIN`。恢复端不能改变已继承监听 socket 的端口。身份校验通过后刷新子进程环境、可选 HTTP token，关闭继承的 HTTP/tunnel 会话，重新注册监听器，标记 Restored；配置 readiness 时进入 Initializing，探测成功后才进入 Running。源端 `resume` 保留原身份。

节点需使用目标执行记录查询状态，只有身份和阶段匹配后才能绑定目标路由。EXECD 不向 Coordinator 注册，不负责迁移归属，也不直接发布 Ingress 路由。

完整暂停/恢复、sandboxd checkpoint、本地/S3 和 Redis 提交已接入产品流程，并有 [本地 FC 验收](../../../docs/testing/control-plane-roadmap.md)。`control_http.rs` 的真实客户端/进程与 FIFO 通知测试仅证明协议行为。正式 K8s FC 后置，不能由基础 K8s 通过推导。

## Workload-local checkpoint

When Adxlet has checkpoint storage configured it supplies
`ADX_EXECD_CONTROL_SOCKET_PATH=/tmp/adx`, allowing non-root initial processes to
create the directory. The operator may override it through `execd_env`; AKernel
uses `/run/akernel`. An override must be writable by the initial process user.
EXECD binds `execd.sock` there. The socket belongs to the Environment filesystem
and is not mounted from the host.

```sh
curl --fail-with-body --unix-socket /tmp/adx/execd.sock \
  -H 'Content-Type: application/json' \
  -d '{"timeoutSeconds":120}' \
  http://localhost/checkpoint
```

`timeoutSeconds` 可选，取值为 1–3600 的整数；空正文或 `{}` 默认使用 600 秒。
预算从 EXECD 接受 Unix 请求时开始计算。EXECD 在
`requested_checkpoint_deadline_unix_millis` 中发布绝对截止时间；Adxlet 对准备、
制品存储、元数据提交及运行时确认使用同一份剩余预算。sandboxd 的
`CheckpointRequest.timeout_seconds` 接收剩余预算，gRPC deadline 不额外延长。
对于升级前缺少 deadline 的在途请求，Adxlet 使用同样的 600 秒兜底值。

This creates an anonymous **recovery point**, retaining the same running
runtime, allocation and route. It does not create a reusable snapshot catalog
entry. The point replaces the previous point, follows Environment cleanup, and is
consumed by reload or failover. Its local/configured/shared policy is inherited
from Environment lifecycle; shared points can recover a lost node through
Coordinator, while local points remain bound to the original node.

EXECD serializes local requests and exposes the pending operation ID in
`GET /control/v1/status` as `requested_checkpoint`. Adxlet reads it during
its lifecycle monitoring cycle, checks execution identity, prepares the handoff,
and calls sandboxd Checkpoint with `leave_running=true`.
The existing HTTP cooperation channel carries this exchange; it requires no
outbound control-plane credential in the guest.

After backend success and the matching `resumed` handoff, Adxlet retains
the artifact locally and commits the Running record. Only then does it send
`POST /control/v1/checkpoint/finish` with `identity`, `operation_id`, and nullable
`error`. EXECD requires the matching identity, pending ID and successful handoff
before returning `200 {"status":"completed"}` to the Unix caller. A repeated
identical finish is idempotent. Concurrent local requests return 409; unsupported
runtime or failed work returns 503 with an error body. Invalid timeout JSON returns
400. Exhausting the accepted deadline returns 504, while the accepted operation
ID remains visible for reconciliation and is never silently replayed. Other
paths/methods return 404/405. This operation is exposed only on the Unix listener.

With local checkpoint storage, successful completion confirms a readable local
artifact and committed recovery-point metadata. Adxlet validates the files but
does not force their writeback with `fsync`; success does not guarantee artifact
survival after host power loss or a host crash. S3 storage still requires complete
upload before acknowledging completion. Local recovery and restart reconciliation
reject missing artifacts, changed lengths, symlinks and special files.

A lost commit or finish response is retried without invoking Checkpoint again.
After handoff, a missing declaration prevents publication. When Execd reports
the same operation as resumed and the execution still holds that sealed input,
adxlet retries failure delivery without retiring the running execution.
A Journaled result leaves the caller pending until cluster publication succeeds.
A client disconnect does not cancel accepted work. A restored runtime discards
its inherited source request, refreshes identity and rearms the Unix listener.
Backend result uncertainty never authorizes success or a second capture.
With a declared, pre-reserved shared output, adxlet keeps the live writer and
the unsealed reservation until confirmed termination. New captures remain blocked.
Without this protection adxlet retires the uncertain execution. External pause/snapshot requests
cannot prepare a different operation while a local request is pending.

For captures with a declared input contract, a successful handoff can precede a missing or
invalid execution-input receipt. Adxlet reports failure to Execd and does
not publish a recovery point. It retains the new directory as a live input
alongside the existing holds. If it cannot protect the input, it retires
the writer before releasing the reservation. An unconfirmed stop keeps
the reservation for reconciliation.

On restart, a prepared workload request without a matching committed recovery
point is rejected during reconciliation before routes become ready. A running
execution with a protected shared reservation keeps its inputs. Other
unprotected requests follow the existing retirement path. A
committed point survives and its completion acknowledgement may be retried.
If Coordinator has already marked that execution Failed, reconciliation keeps
it Failed, confirms physical cleanup, and publishes the released inputs at a
new revision. It does not restart the workload or repeat a Failed-to-Failed
state transition. Cleanup failure keeps node admission closed for retry.
