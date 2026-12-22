# adx-run：按需运行 Agent

**存量库升级** 首次切换到分片索引前，结束所有 Alias 灰度，停写并[运行索引重建 Job](deploy/helm/README.md#存量-binding-索引升级)。空库直接启动。

`adx-run` 是 Agent DX 的可选 Agent 能力。你可以用模板定义 Agent 的镜像、资源和服务端口，为用户分配稳定的绑定，并在首次访问时或通过显式激活启动运行环境。业务服务可以通过 HTTP、WebSocket 或 SSH 接入，调用方也可以读写运行环境内的文件、执行命令。

## 混合版本运行

Gateway 和 Activator 之间的内部消息、服务发现记录、Binding 及共享池策略允许附加字段。读取已发布模板的暂停保留策略和快照准备任务的资源配置时，也会忽略新增的可选字段。内部消息和持久化数据使用原生 Serde 读取，不追踪未知字段路径。旧读者重新写入时可以丢弃这些字段。发布模板、激活、暂停和创建 Environment 时忽略普通扩展字段，按类型和脱敏字段路径限频告警，不记录值。已知字段、访问控制、挂载边界、模板版本和预热归属仍有独立校验。需要新行为的请求应等所有接收方支持后再启用，例如等待就绪或指定共享池成员。

引入 Binding 按需重建的版本须执行[停机升级与回退](deploy/README.md#停机升级与回退)。

## 快速开始

以下步骤使用无 TLS、单租户模式。需要多租户鉴权或 TLS 时，请先选择相应的部署方式。[选择部署方式](deploy/quickstart.md#选择部署方式)

1. 部署执行平台，准备能调度工作负载的节点。[Core Helm 快速部署](../../docs/deployment/helm-quickstart.md)
2. 在同一命名空间安装 `adx-run`，并将入口转发到本机。[安装 adx-run](deploy/quickstart.md#安装-adx-run)
3. 构建一个 HTTP 服务镜像，发布模板，再向指定绑定发送第一条请求。[启动第一个 Agent](deploy/quickstart.md#构建一个-http-服务镜像)

可以用业务网关案例练习为账号分配绑定并按需启动 Agent，也可以用 Agent Core 案例按需创建独立的工具沙箱。[快速开始与案例](quickstart.md)

## 模板、绑定与运行环境

| 概念 | 用途 |
| --- | --- |
| 模板（`Template`） | 定义 Agent 的镜像、资源、服务端口和运行策略。发布后的模板版本不可变。 |
| 别名（`Alias`） | 给一组模板版本提供固定名称，按 [Binding ID 规则与权重](reference.md#别名目标态与灰度升级)灰度升级。 |
| 绑定（`AgentBinding`） | 保存业务实例的逻辑身份及其当前使用的模板版本和 Environment。业务网关可以为每个账号分配一个绑定。 |
| 运行环境（`Environment`） | 由 Agent DX 平台负责调度、执行、暂停和恢复。首次访问启动环境后，后续请求沿同一绑定访问。 |

## 首次请求如何启动 Agent

1. 请求向 `adx-run-ingress` 提供模板目标（`target`）和绑定 ID（`X-ADX-Binding-Id`）。模板目标可指定数字版本或别名。
2. `adx-activator` 解析实际模板版本和服务端口，为该身份创建或复用绑定，并通过 Environment API 申请运行环境。
3. 环境就绪后，入口把请求转发给镜像中的业务服务。再次访问时沿用同一模板目标和绑定 ID。

共享服务模板可通过别名启用实例池。Run Ingress 在显式配置的亲和键存储中为 HTTP、SSE 和 WebSocket 转发预留并结算名额。Activator 从 Redis 恢复池状态，按池汇集新亲和需求，隔离失效成员并补足可服务容量。Environment 生命周期由 Core 管理。共享亲和键由 `X-ADX-Affinity` 请求头指定。仅带业务查询参数 `sessionId` 的请求沿用普通 AgentBinding 路径。[共享别名的亲和键请求](reference.md#共享别名的亲和键请求)

需要先创建 Agent、再发送业务请求时，调用 `activate` 显式创建绑定并启动运行环境，用 `status` 查询运行情况，用 `pause` 和 `resume` 暂停或恢复。调用方还可以通过 `/agent/files` 和 `/agent/exec` 读写 Environment 内的文件、执行命令。接口见 [显式激活、状态、暂停与恢复](reference.md#显式激活状态暂停与恢复) 和 [文件与命令访问](reference.md#文件与命令访问)。

## 接入与部署资料

| 要了解的内容 | 文档 |
| --- | --- |
| 管理台登录、模板与别名配置、Binding 和环境状态查询 | [Agent 管理台](console/README.md) |
| 认证、模板和绑定管理、HTTP、WebSocket 与 SSH 接入 | [接口与配置参考](reference.md) |
| 显式激活、状态查询、暂停与恢复、能力声明 | [显式激活、状态、暂停与恢复](reference.md#显式激活状态暂停与恢复) |
| 按 Binding 读写文件和执行命令 | [文件与命令访问](reference.md#文件与命令访问) |
| 在创建 Agent 时传入模型密钥和 Agent 框架的配置 | [通过参数传递 API 密钥](reference.md#通过参数传递-api-密钥)、[Agent 框架的配置约定](reference.md#agent-框架的配置约定) |
| 镜像入口、Golden Snapshot、挂载、受管卷和自动暂停 | [模板与运行环境配置](reference.md#镜像启动与-environment-配置) |
| Helm 安装、多租户与 TLS | [部署说明](deploy/README.md#helm-部署)、[多租户部署](deploy/README.md#多租户部署)、[TLS 部署](deploy/README.md#tls-部署) |
| 使用 `adx` 发布模板、发送 HTTP 请求和打开 SSH 终端 | [命令行用法](cli/README.md) |
| 激活缓存、实例发现和别名收敛 | [Activator](activator/README.md)、[状态存储](crates/store/README.md) |
| 构建与验证 | [构建步骤](deploy/README.md#构建与打包)、[验证命令](reference.md#验证) |
