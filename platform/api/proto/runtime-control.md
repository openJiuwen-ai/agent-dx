# Execd 主动控制流契约

启用 adxlet 的 `runtime_control` 配置后，Execd 完成监听、镜像入口初始化和控制状态安装，主动连接本节点 adxlet 的 `RuntimeControlService.OpenControl`。服务定义为 [`runtime_control.proto`](runtime_control.proto)，共享消息为 [`ControlOperation`](../../crates/protocol/src/runtime_stream.rs) 和 [`RuntimeStatus`](../../crates/core/src/runtime.rs)。用户命令、文件、PTY、端口与 reverse tunnel 继续使用原来的数据面接口。

## 建连与身份

每条连接的首帧必须是 Hello，包含完整 RuntimeStatus 和 Token 字段（来源 IP 模式为空）。adxlet 在 sandboxd Start/restore 前登记预期身份，故 Ready 可以早于 Start 的返回；重启对账仅为权威目录允许的执行重新登记。未登记执行不能因主动注册而获得归属或资源。

默认的 `token` 模式下，adxlet 在调用后端前为每次新执行生成 32 字节安全随机数，编码为 64 个小写十六进制字符。启动参数只向 Execd 传递本次 Token。控制流按 {environment_id, runtime_id, ownership_generation} 查找预先登记的执行，用恒定时间比较 Hello 中 Token 原文的 SHA-256 摘要和登记值。校验成功前不得替换已有会话。

Token 模式下，Runtime.control_token_hash 是 32 字节摘要，与 Running 结果一起持久化。同一执行重连使用原 Token，启动对账从权威执行记录恢复摘要，不需要节点密钥文件。缺少摘要的 Running 记录不能接管。恢复、克隆与冷重启使用新的执行身份和随机 Token。普通用户规格不能覆盖控制地址或凭证。

`source_ip` 模式不使用 Token 或摘要。adxlet 按相同的执行三元组查找槽位，核对 TCP 对端与本次后端 Start/Restore 返回的执行 IPv4。IP 未知时先接受流，解除未注册连接的 5 秒限制，单独保存每条流的最新状态。等待期间不发命令、不发布 Ready，也不替换活动会话。地址确定后只激活来源匹配的流。启动失败、超时和退役关闭等待连接。两种模式互不回退，重连和接管沿用执行记录中的模式。同一 runtime_id 不允许修改模式。

RuntimeStatus、Snapshot 和 RestorePoint 的 `supports_source_ip_control` 缺省为 false。新 Execd 上报 true。暂停和可复用快照保存 Prepare 成功回包中的能力位，随后断流不改变本次捕获的结果。恢复或克隆时由目标节点配置和该能力共同决定新执行的模式。缺少能力时使用新 Token。旧 Runtime 未写 `control_auth` 时按 Token 处理。

冷重启使用当前部署的 Execd 时按节点配置选择。若仍绑定历史 Execd，只有上一执行已用来源 IP 且目标配置仍为 `source_ip` 时才能免 Token，否则生成新的执行 Token。

Hello 验证成功后的 Running 状态就是 Ready 通知。adxlet 等待通知并确认 sandboxd 执行仍在运行，随后应用 Relay 绑定和提交创建结果。创建就绪直接等待状态通知；正常生命周期订阅最新流状态，断流使观测失效并进入重连流程。同一身份的新连接替代旧连接；旧连接的迟到状态、结果和断线清理不能修改新连接。删除、失效清理和暂停在释放执行地址前撤销预期身份，迟到重连被拒绝。恢复使用新 Runtime 身份登记，旧执行槽位不会跨恢复累积。

此端点独立于节点组件 RPC 的 mTLS 监听，当前使用节点私有网络内的 HTTP/2 和执行级认证，不读取组件证书。它不应暴露在公网；凭证不提供传输加密。部署需允许 Runtime 到本节点端点的网络访问。

## 双向消息

控制流的 `operation_json` 和 `status_json` 内嵌 JSON。Prepare、Abort、Finish 和探针失败信息允许附加字段，接收方只使用已知字段。内部消息读取时不追踪未知字段路径。新增操作类型、改变执行身份或修订号语义仍需单独处理兼容性。

- Execd → adxlet：完整控制状态变化，包括 Initializing、Ready、probe 最终 failure、checkpoint 请求/绝对截止时间、Prepared、Resumed、Restored、Failed、终止状态；重连始终发送完整快照。
- adxlet → Execd：Status、Quiesce、Prepare、Abort、Finish、BeginTermination。消息复用现有控制状态机，携带原有 identity、operation_id、expected_revision。
- Execd → adxlet：按 request_id 返回控制结果或稳定错误类别 INVALID / CONFLICT / UNAVAILABLE。

Execd 将活动变化合并后主动上报，合并窗口为 250 ms；普通 Status 查询仅用于明确操作所需的即时确认。消息上限 64KiB，每连接最多 16 个待应答请求与 16 个待发送消息；调用取消、超时、断线均释放待应答条目。连接断开本身不证明 runtime 退出，不授权冷启动或改变归属；断流后等待重连，超出窗口再按需确认后端并应用健康策略。

每个活跃 Runtime 维持一条到所属 adxlet 的 TCP/HTTP2 控制连接，两端各占一个连接 FD；不会向 Coordinator 增加逐 Runtime 的控制连接。该成本需要与数据面的 tunnel/长连接分开计量。

TCP 接入后须在 5 秒内完成有效 Hello 注册；该期限也覆盖尚未完成 HTTP/2 握手的连接，注册后不限制健康连接的存活时间。每条 TCP 连接只绑定一个执行身份。同身份在同一 TCP 上替换业务流时保留新流；换用新 TCP、主动断开或执行退休时关闭旧底层连接，以 RST 释放旧四元组，不等待已退出 Runtime 的网络端点完成 FIN。旧流结束不能关闭替换后的连接；不同执行身份不能复用同一 TCP。

终态 Hello 可以在响应头到达客户端前触发执行回收；客户端收到断流本身不证明该状态未应用。

## 工作负载 probes

Readiness 由 Execd 执行，Waiting 阶段报告 `initializing`，只在首次成功后报告
`running`。Adxlet 的创建流程直接等待执行槽位上的状态 watch，readiness
通知不经过正在执行 Create 的串行命令队列。最终失败携带共享 `ProbeFailure`
类型，通过 watch 唤醒创建并走原启动失败清理/发布路径。

Healthcheck 达到阈值后报告 `failed` 和结构化 `failure`；状态保留至执行退休，
重连携带完整快照。该报告更新当前执行的状态 watch，直接唤醒 Environment 控制器；控制器确认执行身份、清理并应用 restart/failover 策略。Execd 不自行重启，Initializing 不作为 Redis 生命周期状态。

## 实例内 checkpoint

```text
用户 POST Execd Unix Socket /checkpoint
    → Execd 保存 operation_id、绝对 deadline，通知 adxlet
    → adxlet 唤醒该 Environment 的串行控制器
    → Prepare → sandboxd Checkpoint(leave_running=true)
    → 等待 Resumed 通知 → 保存制品 → 提交恢复点元数据
    → Finish → Execd 唤醒 Unix Socket 调用方
```

后端继续运行、Prepared、Resumed 或消息发送成功均不等于 checkpoint 成功。成功 ACK 仍要求制品和恢复点元数据提交完成。断线后待请求和控制操作保存在 Execd 控制状态中，重连快照让 adxlet 对账；使用同一 operation_id 重试，不因连接改变再次生成 checkpoint。已失效执行按既有对账规则清理。

状态通过每个执行自己的 watch 交给 Controller；该 watch 保留最新状态和未完成的请求，不依赖共享提示队列或周期扫描。checkpoint 在 Controller 串行队列执行，gRPC 收包任务只更新状态。

Unix API 的空 body / `{}` 默认 600 秒，显式 timeoutSeconds 为 1–3600 秒。原绝对 deadline 继续约束 prepare、sandboxd、handoff、制品和元数据提交；Resumed 等待不另加一个更短的 RPC 截止时间。连接和普通控制请求仍有独立超时，单条长连接不设置整个会话的 RPC deadline。

Execd 控制请求及其嵌套结构从本版起容忍未知可选字段，保留已知字段语义、必填字段、身份与代次校验。adxlet 根据生命周期场景决定 `PrepareCheckpoint` 是否携带可选 lifecycle hooks 与固定绝对准备预算，Execd 仅执行收到的 hooks；旧版严格读取 Execd 不兼容带新字段的 Prepare，存量旧 Execd 实例和旧暂停点必须升级前排空、重建或用旧版本迁出。请求携带的 `pre_pause` 在 Prepared 前执行，撤销或原执行续跑时仅在 pre 已成功 spawn 且确认原执行继续运行后补偿一次 `post_resume`。本次恢复预算和选定的 `post_resume` 由 sandboxd 写入平台控制的恢复环境，Execd 校验后按 Hook 是否存在在 readiness 前执行 `post_resume`。

`RecoverEnvironmentRequest.restore_purpose` 由 Coordinator 按唤醒意图与暂停检查点来源填写；仅暂停唤醒与恢复该暂停检查点的转移恢复使用 Pause，快照克隆、Reload 和其他恢复保持非 Pause。Prepare 与重传共用原准备截止点。准备超时后的 Abort 使用独立的恢复截止点（`now + min(operation_timeout, 5s)`，最多 5 秒，是总上限而非原预算兜底），由 `AbortCheckpoint.abort_deadline_unix_millis` 传递，状态查询、Abort、撤销补偿和 readiness 确认共用该预算；Execd 第一次确认原执行继续时记录并封顶该截止点，重复 Abort/续跑通知不续期。已启动 `pre_pause` 的回滚或续跑在放流前使用该恢复预算执行一次 `post_resume`，即使原准备截止点已过期也保留可用的有限时间；补偿从恢复截止点固定预留 1 秒用于进程回收等待和 Abort 回包，启用 readiness 时先扣除探针 `initial_delay_seconds`，再把剩余可用时间在补偿钩子与一次探针尝试之间分配：探针尝试预留不超过剩余可用时间的一半且不超过探针 `timeout_seconds`，其余留给钩子（钩子超时仍是上限），预算不足记录 skipped；未执行不会标记完成。若探针在恢复截止点内仍未通过，Abort 确认失败并保持关流、进入失败处理。正常 Pause 恢复的 `post_resume` 使用恢复请求剩余预算，不使用失败补偿的 5 秒封顶。

`BeginTermination` 携带身份、操作 ID 和预期版本，快速返回 Signaled、Exited 或 NoProcesses。宽限期截止点由 adxlet 计算并持有，到期强制回收由 adxlet 执行。发送信号前校验身份、Running 和 revision；发出后确认同一身份与终止操作冲突，保留并发健康状态更新。Execd 向当前身份的所有受管业务进程组发送 SIGTERM，全部退出后更新状态；不给 Execd、envd、探针或临时命令发信号，也不由 Execd 强制超时回收。

## 配置与升级

参考 [主动控制流部署说明](../../../docs/deployment/runtime-control-stream.md)。adxlet 要求配置 `runtime_control`，普通生命周期观测依赖主动控制流。[HTTP 控制契约](../http/runtime-control.md) 用于显式操作和诊断。开启需要同时更新 adxlet 和镜像/rootfs 中的 Execd；只更新节点二进制不能使旧 Execd 主动注册。无需修改 sandboxd、SDK 或用户 checkpoint 请求格式。

测试及证据层级见 [控制流验证](../../../docs/testing/runtime-control-stream.md)。

## 活动与恢复

请求和命令开始、结束时推进 `activity_revision`，Execd 合并变化后主动发送完整状态，不要求生命周期 revision 同步变化。节点直接订阅当前执行的状态槽位，读取最新状态后处理；通知不会因共享唤醒队列满而丢失。旧会话和旧执行代际仍被拒绝。连接断开清除观测，重连 Hello 恢复完整状态，包括尚未完成的 checkpoint 请求。

代理活动通过 `RelayService.WatchActivity` 订阅：首次返回 `reset=true` 的完整视图，后续只包含变化条目及 `removed=true` 的退役条目。每条信息包含 Environment ID、runtime ID、活动 revision 和当前计数；短请求即使在合并窗口内结束，也会留下版本变化。接收方按执行分发，不广播唤醒所有实例。

自动删除前，节点先按代理活动版本关闭入站，再发送 Quiesce 校验 Execd 活动版本和当前计数并关闭运行时请求准入。版本已变或仍有请求时拒绝回收；确认应答丢失时通过幂等 ReopenIdle 恢复运行时准入，确认成功后才重开代理准入，断流后由实例重试截止时间继续恢复。节点重启接管运行中实例时，也在发布路由前确认运行时准入已恢复。自动暂停继续使用 Prepare 的空闲屏障。
