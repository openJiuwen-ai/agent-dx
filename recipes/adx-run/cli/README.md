# ADX 用户命令行

`adx` 使用 Rust，通过公开 Gateway 接口访问 Agent 资源。当前实现管理命令、Harness HTTP 流式调用和 SSH 交互终端。

```sh
cargo build --locked -p adx-cli --bin adx
cargo install --locked --path agent/cli
```

管理命令的租户 API Key 由平台管理员通过 `/api/admin/v1/keys` 签发，CLI 不签发密钥、不自行指定租户，也不连接 Redis、Coordinator 或 Activator。租户身份由 Gateway 验证凭据后确定。

```sh
export ADX_SERVER_ADDRESS=https://gateway.example.com:8443
# ADX_TOKEN 由运行环境注入，或使用 --token-file 指向管理员提供的租户密钥文件。
adx --token-file /run/secrets/adx-token template publish -f template.json
adx --token-file /run/secrets/adx-token template get assistant --version 1
adx --token-file /run/secrets/adx-token env list --template assistant --version 1 --page-size 50
adx --token-file /run/secrets/adx-token env get demo --template assistant --version 1
adx --token-file /run/secrets/adx-token env delete demo --template assistant --version 1
```

`template.json` 使用 [Agent Template](../README.md) 的 `name/image/isolation_runtime/env/resources/service` 配置。发布文件不填写 version，响应返回服务端分配的递增数字版本，发布的模板版本不可变；查询和列举 AgentBinding 不激活 Environment，删除会调用服务端删除流程。指定 ID 的 AgentBinding 创建由 HTTP/WS/SSH 访问流量或 resolve 请求触发，CLI 不提供显式创建命令。

`--version` 接受数字版本或非数字 Alias，HTTP/SSH 和管理查询采用相同解析规则；例如 `--version production`。

`env list` 每次仅请求一页，返回 `bindings` 和 `next_page_token`。后续页传 `--page-token`；默认页大小 50，上限 100。同一 token 只能用于同一租户、模板和版本。列表反映 ADX 元数据，不表示实时 Environment 健康状态；并发更新时不保证快照。

## HTTP 调用

```sh
adx http --template assistant --version 1 --path /chat --method POST \
  --header 'Content-Type: application/json' --data '{"message":"hello"}'
adx http --template assistant --version 1 --binding-id demo --port 8080 \
  --path '/chat?stream=true' --method POST --data-file request.json
# --data-file - 从 stdin 流式读取；也可直接 GET /health
adx http --template assistant --version 1 --binding-id demo --path /health
```

CLI 使用 `X-ADX-AUTH` 将租户 API Key 发送到 `/agent/http` 和 Agent v2 管理端点。target 始终为 template URN；`--binding-id` 经百分号编码后写入 `X-ADX-Binding-Id`，省略时由服务端生成 ID。`--path` 为 Harness 路径，可带业务 query。`target` 和 `port` 由 CLI 构造，在 `--path` 的 query 中填写这两个字段会报错。其余业务字段（如 `instance`、`token` 和 `tenant_id`）保留原有的百分号编码。`--header` 可重复，可用 `--header "Authorization: Bearer <业务凭据>"` 向 Harness 传递业务授权。CLI 保留 `X-ADX-AUTH`、`X-ADX-Binding-Id`、Host 和传输控制 Header；`--data` 与 `--data-file` 二选一。文件及 stdin 请求体流式读取，HTTP/SSE 响应逐块写入 stdout。

服务端返回有效的 `X-ADX-Binding-Id` 时，CLI 解码后先在 stdout 打印 `AgentBinding: ...`，随后输出原始响应体。响应头无法解码或 ID 无效时仅跳过身份提示，继续输出正文并按 HTTP 状态处理结果，不因此重试请求。该通知也可能出现在失败响应前，表示身份已确定，不表示创建成功。需要纯二进制内容时应直接使用 HTTP 客户端读取响应头和正文；CLI 的 stdout 包含身份提示。

`--timeout-seconds` 限制请求发送到收到响应头的等待时间，不截断已建立的响应流。Ctrl-C 关闭客户端连接，不能保证 Harness 业务已取消；CLI 不自动重试业务请求或跟随重定向。HTTP 非 2xx 的正文仍输出到 stdout，错误摘要输出到 stderr 并以非零状态退出。重试时使用服务端返回的 `--binding-id`，不要重新省略它。`--output` 只控制管理命令的 JSON 展示，HTTP 保持上述流式输出。

## 配置

参数优先于环境变量，环境变量优先于显式指定的 JSON 配置文件；没有配置时 endpoint 为 `https://localhost:8443`，管理请求超时为 60 秒。

| 参数 | 环境变量 | 配置文件字段 |
| --- | --- | --- |
| `--config` | `ADX_CONFIG` | — |
| `--endpoint` | `ADX_SERVER_ADDRESS` | `endpoint` |
| `--token-file` | `ADX_TOKEN`（密钥内容） | `token_file` |
| `--ca` | `ADX_CA_CERT` | `ca` |
| `--timeout-seconds` | `ADX_TIMEOUT_SECONDS` | `timeout_seconds` |
| `--allow-http` / `--allow-http=false` | `ADX_ALLOW_HTTP` | `allow_http` |

凭据优先级为显式 `--token-file`、`ADX_TOKEN`、配置文件 `token_file`。调用 Agent v2 时须提供租户 API Key，CLI 通过 `X-ADX-AUTH` 发送。配置不保存明文密钥；文件路径相对当前工作目录。地址必须是 origin，不包含业务 path、query 或用户信息。默认校验证书，测试明文服务须显式使用 `--allow-http`，不提供跳过证书验证选项。

```json
{
  "endpoint": "https://gateway.example.com:8443",
  "token_file": "/run/secrets/adx-token",
  "ca": "/etc/adx/public-ca.pem",
  "timeout_seconds": 60
}
```

管理命令的正常结果打印到 stdout，默认使用格式化 JSON；`--output json` 输出单行 JSON，不附加说明文字。诊断写入 stderr；成功退出码为 0，失败为 1，Ctrl-C 为 130。客户端不自动重放请求，也不跟随重定向；写请求发送后中断可能已经提交，应通过 get/list 回查原身份。模板发布可能已分配新版本，不能盲目重发；通过受控管理通路核对序列和模板记录。Ctrl-C 不保证取消已经提交的服务端操作。

## SSH 交互终端

SSH 使用系统 `ssh` 和用户公钥认证，不要求 `ADX_TOKEN`。Gateway 管理员将公钥映射到租户；客户端需提前通过可信渠道配置 Gateway 主机的 known_hosts 记录，CLI 强制校验主机身份。

```sh
export ADX_SSH_ADDRESS=gateway.example.com:2222
adx ssh --template assistant --version 1 -i ~/.ssh/id_ed25519
adx ssh --template assistant --version 1 --binding-id demo --port 22
```

可用 `--gateway` 覆盖 `ADX_SSH_ADDRESS` 或配置文件 `ssh_address`；身份文件优先级为 `-i/--identity`、`ADX_SSH_IDENTITY`、配置文件 `ssh_identity`。没有指定身份文件时由 OpenSSH 使用用户自身配置或 ssh-agent。地址为 host:port，端口省略时为 22；`--port` 是 Template 中的后端 SSH service 端口。

省略 `--binding-id` 时由 Gateway 生成 ID，在 shell 开始时打印 `AgentBinding ID` 和 template `Target`；正常终端内容和这两行提示都在 stdout，错误诊断走 stderr。CLI 将 ID 放入 SSH 路由的独立 `binding_id` 选项；该 ID 可用于后续 `--binding-id`、查询和删除；提示不代表 Environment 已就绪，失败后仍应回查同一身份。

当前冷启动可能先返回创建结果未知，或在平台报告 Running 后短暂遇到路由尚未发布。收到 ID 后连接失败时，使用 `adx binding get` 查询，并在再次连接时显式传入 `--binding-id <返回的ID>`；不要再次省略 `--binding-id`，否则会生成另一个 AgentBinding。CLI 不自动重试 SSH 连接。

仅提供交互式 shell，stdin 必须是终端；不接收远程命令，不提供 SFTP、inline 或 port-forward 命令。CLI 构造路由用户名后直接启动 OpenSSH，保留终端输入、窗口调整和后端退出码，不先发送 HTTP resolve，也不做连接复用或自动重连。`--output json` 只控制管理命令输出；HTTP 凭据和超时参数用于管理及 HTTP 请求，不改变 SSH 终端。

## 验证范围

`make -C recipes/adx-run test` 包含 CLI 测试。CLI 组件用例使用本地 HTTP 服务核对路由编码、分页参数、凭据、JSON 输出和错误处理；这些用例不代表真实 Platform 端到端验收。

SSH 参数用例覆盖显式/自动 AgentBinding、身份文件路径及 IPv6 地址。Gateway 组件另用原生 OpenSSH 验证终端 stdout 的 ID/URN 与退出码。

组件测试另覆盖 HTTP CLI 的自动 AgentBinding 通知、原 ID 重试、流式响应、文件/stdin 请求体和 Ctrl-C 退出。

首次冷启动仍可能遇到 Platform 就绪或路由发布延迟，需要按上文使用原 ID 重试。完整范围和限制见[Agent 验证说明](../README.md#验证)。
