# 业务网关快速上手

用户注册时分配一个 Binding ID，登录后用令牌发送 HTTP 请求或建立 WebSocket 连接。业务网关根据账号找到绑定并请求 `adx-run-ingress`。ADX 在首次访问时按模板启动沙箱，沙箱内的[模拟 Agent](mock_agent.py)提供 HTTP 响应和 WebSocket 回显。同一账号的两种请求复用同一个 Binding。

先完成 [ADX Core 和 adx-run 的 Helm 快速部署](../../deploy/quickstart.md#安装-adx-run)，保持 `run-ingress` 的端口转发。以下命令在 `recipes/adx-run/examples/business-gateway` 目录的同一 Bash 会话中执行，需要 Git、Docker、Python 3.10+ 和 `curl`。

## 连接 adx-run

默认使用固定租户 HTTP 部署。先初始化连接参数，再按部署方式执行下面的可选步骤。

```bash
ingress=http://127.0.0.1:18081
curl_args=()
tenant_key=''
gateway_env=()
config_dir="$(git rev-parse --show-toplevel)/out/helm-quickstart"
```

启用 [TLS](../../deploy/README.md#tls-部署) 时，使用转发到本机 18443 的 HTTPS 入口和已导出的 CA。Python 网关通过 `SSL_CERT_FILE` 信任同一 CA。

```bash
ingress=https://localhost:18443
gateway_env=("SSL_CERT_FILE=$config_dir/ca.pem")
curl_args+=(--cacert "$config_dir/ca.pem")
```

启用[多租户鉴权](../../deploy/README.md#签发租户-key) 时，读取已签发的示例租户 Key。同时启用 TLS 时依次执行两段。示例网关的所有业务账号共用该租户，浏览器或客户端只需持有业务登录令牌。

```bash
tenant_key=$(cat "$config_dir/team-a.key")
curl_args+=(-H "X-ADX-AUTH: $tenant_key")
```

## 构建模拟 Agent 镜像

将 `image` 换成你可以推送且 ADX 工作节点可以拉取的地址，按工作节点的架构设置 `--platform`。

```bash
image=registry.example.com/team/adx-mock-agent:v1
docker build --platform linux/amd64 -t "$image" -f - . <<'DOCKERFILE'
FROM python:3.12-slim-bookworm
WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY --chmod=0644 mock_agent.py ./
USER 10001:10001
ENTRYPOINT ["python", "-u", "mock_agent.py"]
DOCKERFILE
docker push "$image"
```

## 发布模板

模板声明模拟 Agent 的镜像、HTTP 和 WebSocket 服务端口。`adx-run` 在首次访问该模板的绑定时启动沙箱。

```bash
template=$(
  curl -fsS "${curl_args[@]}" "$ingress/api/agent/v2/templates" -H 'Content-Type: application/json' -d @- <<JSON
{
  "name": "mock-agent",
  "image": "$image",
  "isolation_runtime": "runsc",
  "resources": {"cpu_millis": 500, "memory_mib": 256},
  "service": [{"protocol": "http", "port": 8080}, {"protocol": "ws", "port": 8080}],
  "readiness_probe": {"tcp_socket": {"port": 8080}, "period_seconds": 2, "timeout_seconds": 1}
}
JSON
)
version=$(python3 -c 'import json, sys; print(json.load(sys.stdin)["template"]["version"])' <<< "$template")
```

## 启动业务网关

网关连接已部署的 `adx-run-ingress`，并使用刚发布的模板版本。示例将账号和会话保存在内存中。

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
env "${gateway_env[@]}" ADX_RUN_INGRESS_URL="$ingress" ADX_TENANT_KEY="$tenant_key" \
  ADX_AGENT_TARGET="urn:adx:template:mock-agent:$version" .venv/bin/python gateway.py &
gateway_pid=$!
```

## 登录并触发 Agent 启动

网关开始监听 `127.0.0.1:8080` 后，注册并登录。首次 HTTP 或 WebSocket 访问会触发启动，可能需要等待镜像拉取。

```bash
base=http://127.0.0.1:8080
account='{"username":"alice","password":"demo-password"}'
curl -fsS "$base/register" -H 'Content-Type: application/json' -d "$account"
login=$(curl -fsS "$base/login" -H 'Content-Type: application/json' -d "$account")
token=$(python3 -c 'import json, sys; print(json.load(sys.stdin)["token"])' <<< "$login")
binding=$(python3 -c 'import json, sys; print(json.load(sys.stdin)["binding_id"])' <<< "$login")
curl -fsS "$base/agent/http/hello" -H "Authorization: Bearer $token"
```

HTTP 返回 `hello from mock agent`。用同一令牌连接 WebSocket，请求会转发到同一个 Environment，并收到 `hello` 回显。

```bash
TOKEN="$token" .venv/bin/python - <<'PY'
import asyncio
import os

from aiohttp import ClientSession

async def run():
    headers = {"Authorization": "Bearer " + os.environ["TOKEN"]}
    async with ClientSession() as client:
        async with client.ws_connect("ws://127.0.0.1:8080/agent/ws/chat", headers=headers) as ws:
            await ws.send_str("hello")
            print(await ws.receive_str(timeout=5))

asyncio.run(run())
PY
```

## 查看并清理实例

通过绑定查询已启动的 Environment ID。用完后删除绑定和对应的 Environment，再停止业务网关。

```bash
binding_url="$ingress/api/agent/v2/templates/mock-agent/versions/$version/bindings/$binding"
curl -fsS "${curl_args[@]}" "$binding_url" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["binding"]["current"]["environment_id"])'
curl -fsS "${curl_args[@]}" -X DELETE "$binding_url"
kill "$gateway_pid"
```
