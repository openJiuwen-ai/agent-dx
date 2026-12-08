# AgentDX 侧 DigitalMate Gateway 迁移计划

目标基线为 `upstream/master` 的 `e85ae142`（已包含 !390）。Core 与 `adx-run` 已拆分部署。DigitalMate 业务由独立的 `cloud-gateway` 提供，AgentDX 提供 Agent v2 接入、按需激活和 Harness 转发。

## 接口契约

- `cloud-gateway` 通过 TLS 调用 `adx-run-ingress` 的 `/agent/http` 与 `/agent/ws`。Agent v2 管理面也使用同一个平台凭据头。
- 启用租户 Key 校验时，平台凭据通过 `X-ADX-AUTH` 提供，接受裸租户 Key 或 `Bearer <key>`。缺失、无效或过期返回 401，重复头或合并的多值返回 400。可信单租户部署可在 Run Ingress 和 Core API Server 配置相同的 `unauthenticated_tenant`，调用方可以省略租户 Key。
- `Authorization` 由 Harness 解释。HTTP 和 WS 握手将它作为业务 Header 透传。入口消费平台 Key、内部路由 Header、Binding ID 和初始化参数。
- `target` 选择模板版本、模板别名或显式 Environment，后者还要求 `port`。Ingress 以解码后的字段名识别 `target` 和 `port`，拒绝重复选择器。其余 query 原样转发，包括 `instance`、`token`、原百分号编码、空字段和重复键。
- 模板请求继续使用稳定的 `X-ADX-Binding-Id`。首次建绑可通过 `X-ADX-Parameters` 提供工作区参数。

示例请求 `/agent/ws/digitalmate/ws?target=urn:adx:template:digitalmate:production&port=18092&instance=desk&token=a%2fb&room=A%20B&room&flag` 到达 Harness 后，路径为 `/digitalmate/ws?instance=desk&token=a%2fb&room=A%20B&room&flag`。

## 实施与验证

1. 从目标基线创建独立工作分支。先写回归测试，覆盖选择器解码与去重、真实转发中的请求头和 query、WS 升级与双向数据、缺失与非法凭据、租户隔离、以及预发送重试。
2. 由 Agent 扩展验证平台 Key 并消费平台头，交给共享数据面转发。模板和显式 Environment 数据请求均使用该契约。更新 Agent v2 CLI、E2E 调用方和公开说明。
3. 校验两套 Cargo workspace 的格式、定向测试和 Clippy，运行 `make -C recipes/adx-run check`、文档门禁和 diff 检查。涉及架构 Markdown 时重新生成 HTML。
4. 发布候选 `adx-run-ingress`。从 `cloud-gateway` 的部署位置验证 `https://run-ingress:8443` 的 DNS、CA、证书 SAN 和租户 Key，再联调业务 HTTP 与 WS。
5. 用实际候选模板的 `18092 /health/ready` 验证首请求冷启动和暂停唤醒，同时检查旧 Binding 及 workspace 重连。就绪由 Platform 探针与路由发布流程负责。切换 `agentOrigin` 前记录旧地址、镜像和 Helm revision，保留旧入口到验收完成，回切时恢复旧地址及对应版本。

接口与部署配置见 [Agent Recipe](../../recipes/adx-run/README.md) 和 [部署说明](../../recipes/adx-run/deploy/README.md)。
