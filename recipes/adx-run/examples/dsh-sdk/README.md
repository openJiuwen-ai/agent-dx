# 业务网关示例：通过 SDK 轻量接入沙箱里的 DSH Agent

这个例子是 `adx-run` 的业务网关示例：在 ADX 沙箱里通过 DeepSeek Harness（DSH）的 `sdk` profile 运行 Agent，并用带账号登录的代理网关提供自写的轻量聊天页面。

与直接运行 `dsh web` 不同，沙箱不再返回完整的 DSH 浏览器前端（无渲染 React 页面、无需下载约 10 MB 的插件组合 JS）。沙箱内的 bridge 通过 stdio JSON-RPC 驱动 `dsh --profile sdk`，只向网关暴露很小的 HTTP/SSE 聊天接口：

```text
浏览器（gateway.py 自带聊天页，几 KB 静态页面）
  │ 登录 / 会话 Cookie，POST /app/api/chat（SSE）
  ▼
业务网关 gateway.py（默认 127.0.0.1:18080）
  │ target + X-ADX-Binding-Id + X-ADX-Parameters
  ▼
adx-run-ingress
  │ 激活 Binding 对应的 Environment
  ▼
沙箱镜像（dsh_sdk_bridge.mjs）
  │ stdio JSON-RPC（initialize / session/prompt / session/wait）
  ▼
dsh --profile sdk
```

## 前置条件

先完成快速开始中的 Core 和 `adx-run` 部署，并保持入口端口转发 `127.0.0.1:18081` 运行。还需要：

- Docker 和一个 ADX 工作节点可拉取的镜像仓库；
- Python 3.10+ 和 `curl`；
- 一个可用的模型 API Key。默认适配 DeepSeek Messages 协议；默认基础地址为 `https://api.deepseek.com/anthropic`。

以下命令在 `recipes/adx-run/examples/dsh-sdk` 目录的同一 Bash 会话中执行。

## 构建并推送沙箱镜像

镜像使用 Node 24（DSH 要求 Node `^24.22.3 || >=26.13.1`），安装固定版本的 `@deepseek-ai/dsh`，并以非 root 用户 `10001` 预初始化 `sdk` profile。镜像构建时需要能访问 npm 仓库；如使用内部镜像，请先配置 npm registry。

```bash
image=registry.example.com/team/dsh-sdk-agent:v1
docker build --platform linux/amd64 -t "$image" .
docker push "$image"
```

`DSH_VERSION` 构建参数默认是 `0.3.0-rc.4`，需要固定其他版本时传入 `--build-arg DSH_VERSION=...`。

## 发布模板

模板声明 HTTP 服务端口、模型凭据占位符和 `/health` 就绪探针。`/health` 只在沙箱 bridge 完成 DSH SDK `initialize` 后返回 200。

```bash
ingress=http://127.0.0.1:18081
template=$(
  python3 - "$image" <<'PY'
import json
from pathlib import Path
import sys

draft = json.loads(Path('template.json').read_text())
draft['image'] = sys.argv[1]
print(json.dumps(draft))
PY
)
published=$(
  curl -fsS "$ingress/api/agent/v2/templates" \
    -H 'Content-Type: application/json' \
    --data-binary "$template"
)
version=$(python3 -c 'import json, sys; print(json.load(sys.stdin)["template"]["version"])' <<< "$published")
echo "Template version: $version"
```

## 启动代理网关

网关需要 `ADX_AGENT_TARGET` 和模型凭据。模型凭据会在首次创建 Binding 时通过 `X-ADX-Parameters` 渲染进模板 `env`。多租户部署时再设置 `ADX_TENANT_KEY`；使用 TLS 入口（例如 `https://localhost:18443`）时，再设置 `ADX_RUN_INGRESS_CA` 指向入口证书的 CA 文件。

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt

export ADX_RUN_INGRESS_URL="$ingress"
export ADX_AGENT_TARGET="urn:adx:template:dsh-sdk-agent:$version"
export DEEPSEEK_API_KEY="sk-your-key-here"
# export DEEPSEEK_BASE_URL="https://api.deepseek.com/anthropic"
# export ADX_MODEL_NAME="glm-5.2"
# export ADX_MODEL_PROTOCOL="openai-completions"
# export ADX_TENANT_KEY="..."
.venv/bin/python gateway.py --host 127.0.0.1 --port 18080 &
gateway_pid=$!
```

需要从局域网访问时，把 `--host` 改为 `0.0.0.0` 并放行本机防火墙端口；演示网关使用明文 HTTP，仅适合可信网络。

## 登录并对话

浏览器打开 `http://127.0.0.1:18080/`，注册新账号并登录。登录后的页面顶部显示用户名和该账号的 Binding ID，下方是网关自带的聊天界面。首次发送消息会触发 ADX 激活 Binding 对应的 Environment，可能需要等待镜像拉取、沙箱启动和 DSH SDK 初始化。

聊天接口是 `POST /app/api/chat`：

```json
{"sessionId": "session-可选", "message": "你好"}
```

响应是 `text/event-stream`，每帧为 `data: <JSON>`，事件类型包括：

- `session`：返回 `sessionId`，浏览器保存在当前 Binding 的 localStorage 中用于多轮；
- `text`：助手文本；
- `tool` / `subagent`：工具调用与子 Agent 活动摘要；
- `done`：本轮结束及 `finishReason`；
- `error`：请求或运行时错误。

页面上的“新对话”会清空本地 `sessionId`，开始新的 DSH 会话；同一个 `sessionId` 的下一轮对话复用原会话。会话进程内的 `sessionId` 与 DSH Home 持久化目录关联。

## 清理

页面顶部的 `Binding ID` 可用于查询或删除对应 Binding；删除 Binding 会删除对应的 Environment 和沙箱进程。最后停止网关进程。

```bash
binding_id=example-... # 替换为页面或 register 响应中的 Binding ID
binding_url="$ingress/api/agent/v2/templates/dsh-sdk-agent/versions/$version/bindings/$binding_id"
curl -fsS "$binding_url" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["binding"]["current"]["environment_id"])'
curl -fsS -X DELETE "$binding_url"
kill "$gateway_pid"
```

## 配置与限制

- **模型凭据**：这是演示实现。`DEEPSEEK_API_KEY` 通过模板参数保存为 Binding 元数据中的明文值；修改网关环境变量或 `X-ADX-Parameters` 不会更新已有 Binding。轮换凭据需要删除 Binding 后重新注册/登录（生成新 Binding）。生产环境应使用业务侧密钥存储或模型网关。
- **模型协议**：默认 `DEEPSEEK_BASE_URL` 是 DeepSeek Messages 兼容根地址；使用 OpenAI Chat Completions 兼容网关时设置 `ADX_MODEL_PROTOCOL=openai-completions`，并把 `DEEPSEEK_BASE_URL` 设为该网关的 `/v1` 根地址。沙箱 bridge 会生成 `--patch` 文件，用 `llm-pi-ai` 自定义 provider（或 `llm-deepseek` 模型目录）注入模型配置。
- **DSH profile**：默认 `sdk`（`DSH_PROFILE=sdk`，完整 SDK 工具与 skills，无浏览器 UI）；也可以在模板中设置 `DSH_PROFILE=sdk-preset` 使用 Web 应用的 Agent preset，或设置 `sdk-minimal` 使用最小工具集（`sdk-minimal` 仅内置 DeepSeek Messages 适配器，不适合 `openai-completions`）。
- **审批与提问**：bridge 默认 `DSH_APPROVAL_OUTCOME=allowed-once`，对沙箱内 DSH 工具审批自动放行一次；可改为 `rejected` / `cancelled` / `none`。`user-question/ask` 由 bridge 以取消回答；未启用 `approvalRequests` 时回退到进程内策略。ADX 环境本身以 `runsc` 隔离，但自动放行仍只适合受控演示环境。
- **取消语义**：DSH SDK 协议当前没有取消会话轮次的方法，客户端断开 SSE 只会停止接收输出，无法中止已在运行的模型/工具调用；同一 `sessionId` 在 bridge 处理期间重复请求返回 HTTP 409。需要真正取消时只能重启沙箱运行时（例如删除 Binding 或重启 sandbox）。
- **登录与会话**：网关账号和会话保存在内存中，重启网关后需要重新注册（会得到新 Binding）；网关默认只监听 loopback，演示使用明文 HTTP，不应当直接暴露到不可信网络。退出登录只清理网关会话，不会停止沙箱；需要停止时删除 Binding。
- **DSH 会话存储**：DSH 的 profile、会话记录和附件保存在镜像的 `/home/dsh/.dsh`（`DSH_HOME`）。删除 Binding 后这些数据随沙箱环境销毁；需要跨环境保留时，应按模板卷文档把 `/home/dsh/.dsh` 挂到持久卷。
- **冷启动与超时**：DSH SDK 初始化、沙箱启动和镜像拉取可能超过入口默认 60 秒激活期限；如果遇到超时，请调大 `ADX_AGENT_CONFIG` 的 `timeout_seconds` 或使用 Golden Snapshot 预热。模板 `resources.memory_mib` 预留 1024 MiB，可按实际工具使用情况调整。
- **没有 DSH Web UI**：本示例不包含会话列表、设置页、终端、文件浏览、模型选择器等 DSH 浏览器功能；聊天页面由网关的 `pages.py` 提供，仅覆盖输入、流式文本、工具活动和新对话。

## 本地测试

没有集群时可以先运行网关单元测试（使用模拟的 `adx-run-ingress`）和 SDK bridge 桩测试：

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest test_gateway.py -v
node --test test_bridge.mjs
```
