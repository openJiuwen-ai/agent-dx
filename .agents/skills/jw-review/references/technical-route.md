# agent-dx 技术定位与模块检视参考

依据本仓 `b771cd48`（feat/agents-infra 分支基线）的实际代码整理（2026-12-09）。
这是检视导航，不是全仓代码审计，也不替代项目维护的权威规约。待审版本发生变化时重新读取实际文件；不要硬编码本文未列出的能力值、默认值或状态数量。

## 仓库定位

agent-dx（Agent Distributed eXecutor）是 openJiuwen Agent Runtime 的分布式执行底座：
承载 agent 注册、调用、会话管理等开发者工具。Rust workspace + 独立 Python 包构建。
系统未正式发布：仅明确确认的兼容接口要求向后兼容，其余改动直接更新调用方与存储。

## 模块与依据导航

表中路径均为当前真实存在的入口。先读根 `AGENTS.md` 与模块 `AGENTS.md`，再向下读取实际影响的子目录。
集中 spec（`.agents/agent-docs/specs/<module>/`）正在建立；找不到相应规约时记录缺口，
使用真实导出、`docs/` 与行为测试，不虚构模块规范。

| 模块 | 技术职责与需审视的边界 | 入口与文档 |
|---|---|---|
| `recipes/adx-run/` | 官方可选 Agent 参考实现：Template/AgentBinding API 与无状态 Activator、`adx-run-ingress`；平台生命周期走 Environment capability 接口；用户 Harness 流量走共享 Gateway 转发。 | [recipes/adx-run/AGENTS.md](../../../../recipes/adx-run/AGENTS.md)；recipes/adx-run/{activator,api,cli,crates} |
| `platform/` | Environment 调度与执行、Environment SDK、Coordinator、adxlet、Execd；平台域模型/协议/调度/发现都在 `platform/crates/`。 | [platform](../../../../platform)；[error-contract](../../../../platform/api/http/error-contract.md) |
| `gateway/` | 核心 Environment API Server（`gateway/apiserver`）与共享数据面 Gateway（`data-plane-gateway`：`adx-ingress`、`adx-relay`）；**不拥有 Environment 生命周期，对 recipes/adx-run 零依赖**。 | [gateway](../../../../gateway)；gateway/{apiserver,src,tests} |
| `crates/`（根） | 产品级错误语义、可观测性、进程 bootstrap 支持与传输机制。 | [crates](../../../../crates) |
| `afs/` | AFS 独立构建域（ afs-* crate 族），有自己的 build/lint/identity/test 流程。 | [afs/AGENTS.md](../../../../afs/AGENTS.md)；Makefile afs-* 目标 |
| `build/`、`docs/` | 跟踪的构建脚本与开发文档（Python checks、Rust guidelines、架构渲染）。 | [docs/development](../../../../docs/development)；[build/docs](../../../../build/docs) |

进程名约定：`adx-coordinator`、`adxlet`、`adx-apiserver`、`adx-ingress`、`adx-relay`、`adx-execd`。

## 重点审视边界

- 状态机分离：Platform Environment（`adx_core::EnvironmentSpec`/`EnvironmentRecord`）拥有执行身份与生命周期；
  AgentBinding（`adx_agent_core::AgentBinding`）拥有产品元数据并绑定公共 Environment；不得合并两个状态机。
  `RuntimeProfile` 只配置 rootfs/bootstrap。
- API Server 保持小：不重新引入已移除的 runtime SDK、function/Job 包或 metadata watcher；
  Agent 业务逻辑与 `adx-run-ingress` 归 `recipes/adx-run/`。
- 队列过期诊断：只用 `adx_core::scheduling::SchedulingFailure`；分配前确认取消才可返回
  `never / not_started`；运行时/传输歧义保留 unknown。JSON / SSE / SDK 错误字段与
  `platform/api/http/error-contract.md` 对齐。
- gRPC 契约以 Environment 为中心；不设计旧 Frontend / POSIX protobuf 适配器。
  Execd 用户操作用 HTTP；运行时协作用 Execd 发起的双向 gRPC 流；两传输共享 adx-core runtime 类型与状态机。
- 命名：Environment SDK 用 adx-environment / adx_environment / ADX_；Agent 命名空间 adx；
  Gateway 命令 adx-；配置/headers ADX。外部运行时依赖需功能性替换，不做虚构 import 改名；
  `docs/migration/sources.json` 记录确切来源。
- 构建：根 Cargo workspace 含 API Server；Python 包独立构建；`build/` 只含跟踪脚本，
  产物去 `out/` 或显式配置的外部缓存。

## 验证和文档口径

- 测试入口见 `.agents/rules/testing.md`（make rust-check / rust-test / python-check / python-test）。
- 文档描述已提交的实现：行为/API/配置/组件/部署模式在实现与必需验证存在之前不写成可用；
  架构 Markdown 变更后重新生成 HTML 并跑 `build/docs/check.py`。
- 验证证据与重大缺口一起报告；本地单测不得单独冒充多 VM / Kubernetes / 端到端证明。
