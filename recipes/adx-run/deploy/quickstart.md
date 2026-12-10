# 发布模板并启动第一个 Agent

先完成 [Core Helm 快速部署](../../../docs/deployment/helm-quickstart.md)，确认 `adx-node-0` 可调度。下面在同一个 `adx-demo` 命名空间安装 `adx-run`，为固定租户 `demo` 发布一个 HTTP 服务模板。首次访问一个 Binding 时，ADX 会启动模板指定的 Environment，等待应用就绪，再转发请求。

## 安装 adx-run

准备在 `/opt/adx/bin` 包含 `adx-activator` 和 `adx-run-ingress` 的镜像。二进制的构建与打包入口见 [Agent 部署说明](README.md#building-the-adx-run-recipe)。

在主仓根目录，将下面的配置保存为 `out/helm-quickstart/run-values.yaml`，替换镜像地址。两份 values 中的通信模式和租户名必须相同。按 Core 快速开始的默认配置，Agent release 复用同一命名空间的 `runtime-credentials`、镜像拉取 Secret、API Server 和 Redis。

```yaml
images:
  run: registry.example.com/team/adx-run:v1
core:
  internal_security: network
  unauthenticated_tenant: demo
```

```bash
helm lint --strict recipes/adx-run/deploy/helm -f out/helm-quickstart/run-values.yaml
helm upgrade --install adx-run recipes/adx-run/deploy/helm --namespace adx-demo \
  -f out/helm-quickstart/run-values.yaml --wait --timeout 10m
kubectl -n adx-demo get deployment activator run-ingress
```

在另一个终端开启端口转发，并保持运行：

```bash
kubectl -n adx-demo port-forward --address 127.0.0.1 service/run-ingress 18081:8080
```

## 构建一个 HTTP 服务镜像

需要 Docker 和一个可推送、可从 Node 拉取的镜像仓库。示例假设 Worker 为 Linux amd64，使用其他架构时修改 `--platform`。将 `demo_image` 的仓库路径换成自己的地址：

```bash
demo_image=registry.example.com/team/adx-hello-http:v1
mkdir -p out/helm-quickstart/hello-http
cat > out/helm-quickstart/hello-http/Dockerfile <<'DOCKERFILE'
FROM python:3.12-slim-bookworm
RUN mkdir -p /srv && printf 'hello from ADX\n' > /srv/hello.txt
USER 10001:10001
CMD ["python3", "-m", "http.server", "8080", "--bind", "0.0.0.0", "--directory", "/srv"]
DOCKERFILE
docker build --platform linux/amd64 --tag "$demo_image" out/helm-quickstart/hello-http
docker push "$demo_image"
```

## 发布模板并访问

模板记录镜像、资源、业务端口和就绪探针。运行时使用镜像里的启动命令。将 Docker 镜像和版本号沿用到下一步：

```bash
cat > out/helm-quickstart/template.json <<JSON
{
  "name": "hello-http",
  "image": "$demo_image",
  "isolation_runtime": "runsc",
  "resources": {"cpu_millis": 500, "memory_mib": 256},
  "service": [{"protocol": "http", "port": 8080}],
  "readiness_probe": {
    "tcp_socket": {"port": 8080},
    "period_seconds": 2,
    "timeout_seconds": 1
  }
}
JSON

template_version=$(
  curl --fail-with-body --silent --show-error \
    -H 'Content-Type: application/json' \
    --data-binary @out/helm-quickstart/template.json \
    http://127.0.0.1:18081/api/agent/v2/templates |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["template"]["version"])'
)
printf 'Template version: %s\n' "$template_version"
```

首次调用可能需要等待镜像拉取和沙箱启动。预期正文为 `hello from ADX`，响应头 `X-ADX-Binding-Id` 为 `first-demo`。再次发送同一个目标和 Binding ID 会复用该 Binding。模板只声明了一个 HTTP 端口，调用时可省略 `port`。

```bash
curl --fail-with-body --silent --show-error --max-time 130 \
  --get http://127.0.0.1:18081/agent/http/hello.txt \
  --data-urlencode "target=urn:adx:template:hello-http:$template_version" \
  -H 'X-ADX-Binding-Id: first-demo' \
  --dump-header out/helm-quickstart/response.headers
grep -i '^x-adx-binding-id:' out/helm-quickstart/response.headers
```

## 查询和清理

查询 Binding 对应的 Environment ID。在两次调用后分别查询，可对比返回的 `.current.environment_id`。

```bash
curl --fail-with-body --silent --show-error \
  "http://127.0.0.1:18081/api/agent/v2/templates/hello-http/versions/$template_version/bindings/first-demo"
```

练习结束后，删除这条 Binding 及对应的 Environment，再关闭端口转发。已发布的模板版本可继续使用。

```bash
curl --fail-with-body --silent --show-error -X DELETE \
  "http://127.0.0.1:18081/api/agent/v2/templates/hello-http/versions/$template_version/bindings/first-demo"
```

更多模板、别名和转发参数见 [Agent API 使用说明](../README.md)。

接下来可以运行 [Agent Core 探针案例](agent-core-probe.md)，验证 Agent 按需创建、复用和释放独立的工具 Environment。
