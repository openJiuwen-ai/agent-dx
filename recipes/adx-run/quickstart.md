# adx-run 快速开始

「启动第一个 Agent」默认使用无 TLS、单租户部署。可以在安装前选择启用多租户鉴权或 TLS。业务网关案例默认使用单租户 HTTP，也提供租户 Key 和 HTTPS 配置。Agent Core 工具沙箱案例只适用于固定租户 HTTP 部署。[选择部署方式](deploy/quickstart.md#选择部署方式)

| 案例 | 内容 |
| --- | --- |
| [启动第一个 Agent](deploy/quickstart.md) | 在 Core 旁安装 `adx-run`，发布 HTTP 服务模板，通过首次请求启动 Agent，并查看对应的 AgentBinding。 |
| [业务网关实现示例](examples/business-gateway/README.md) | 用业务账号登录并关联 AgentBinding。首次 HTTP 或 WebSocket 请求经 `adx-run-ingress` 在沙箱内启动模拟 Agent。 |
| [Agent Core 工具沙箱](deploy/agent-core-probe.md) | 从 Template 启动 Agent，通过 `adx-environment` Provider 创建、复用和释放独立的工具 Environment。 |
