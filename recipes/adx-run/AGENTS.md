# adx-run recipe 开发约定

- 当前范围与进程组合见 `recipes/adx-run/README.md` 与 `recipes/adx-run/deploy/README.md`；控制入口为无状态多副本独立 `adx-activator` 进程，数据面入口为 `recipes/adx-run/gateway/`（`adx-run-ingress`），通过在进程内实现 `data_plane_gateway::ingress::IngressExtension` 复用共享数据面并直连 Worker `adx-relay`。
- `gateway/` 与 `gateway/apiserver/`（`adx-apiserver`）不得反向依赖 `recipes/adx-run/`；`adx-apiserver` 不再内嵌 Activator，`adx-activator` 通过公开 Environment HTTP API 访问平台。
- Agent 负责 Template、AgentBinding 元数据与按需激活。AgentBinding 对应稳定的业务身份，原 Environment 权威确认不存在后可按需绑定新 Environment ID，不保留 Session/Task 层级、实例池、自动弹性或选主。`adx-agent-gateway` 对 AgentBinding 使用 Rendezvous Hash 亲和路由；Activator 可通过独立 Redis 注册租约公布实例地址，路由亲和不构成生命周期所有权。
- Platform 负责 Environment 状态、健康、创建超时清理、pause/resume 和执行替换。Activator 不复制平台状态，不运行生命周期恢复或健康扫描。模板 lifecycle、初始化期限和一次性 readiness 只经 Environment 能力接口透传；周期 healthcheck 同样经模板透传并由 Platform 执行。Paused/Pausing/Resuming 可返回原绑定身份，实际恢复由鉴权后的共享 Gateway/Platform EnsureRunning 完成，Agent 不实现恢复控制器。显式 `pause`、`resume`、`status` 由请求触发并经 `Environment` 接口访问 Platform；运行状态每次向 Platform 查询，不写入 Agent 状态。
- `/agent/files` 与 `/agent/exec` 按 Binding 寻址 Execd：Gateway 只校验路径白名单、把 Binding 换算成 Environment ID，并以 `Direct` 访问类型交给共享 Ingress 转发和注入 Execd 令牌；不解析或改写请求体、响应体，不自动重试，不持有 Execd 令牌。
- 平台副作用前先提交 AgentBinding 身份；多个副本使用相同 Environment ID 与规格。未知结果不能换新身份重建。产品删除意图和 generation 隔离不等同于平台运行状态。
- `adx-agent-gateway` 装配 Agent `/api/agent/v2/*`、`/agent/*` 与 SSH 入口，通过 `ActivatorClient` 访问独立无状态 Activator；Template/AgentBinding 权威元数据仅由 Activator 访问，Gateway 只后台读取独立注册键，生命周期操作经 Environment HTTP 接口。按真实 Environment ID 转发；Gateway 缓存不可变 Template，不缓存 AgentBinding/Target。Activator 缓存 AgentBinding 成功绑定，采用有容量上限的 LRU 和请求续期的滑动 TTL；成功绑定的热命中不读取 Redis/Platform，过期检查及刷新均由请求触发。删除中的请求允许成功或失败，显式刷新先失效缓存再读取权威状态；resolve 的 bypasscache 透传到 Activator，HTTP/WS 目标重试强制 bypass 并固定 generation。
- Execd 管用户进程，用户 Harness 自行定义业务协议。Gateway 提供 HTTP/WS/SSH 透明访问，不限制业务并发；审计轨迹能力暂缓，不保留专用执行协议或日志接入。
- 重写时删除旧业务 UT 和夹具，不新增仅断言旧功能不存在的测试。保留有意义的并发、身份、授权、超时和故障用例，不恢复 Python/FaaS 依赖。
- `recipes/adx-run/` 拥有独立的 Cargo 工作区、Makefile、打包脚本与 E2E 套件（外层构建与 CI 对其零依赖）。使用 `make -C recipes/adx-run check` 与聚焦原生检查，长构建/测试按根目录要求委派并保留日志。真实 Redis 与 Platform 证据单列；不能在 ADX 中补一套生命周期控制器。
