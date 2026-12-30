# 发布模板并启动第一个 Agent

本快速开始默认使用 **无 TLS、单租户**模式。Core 和 `adx-run` 使用 `network` 通信模式，客户端通过 HTTP 访问 `adx-run-ingress`，所有请求都使用固定租户 `demo`，无需租户 Key。此配置适合可信内网中的体验环境。

## 选择部署方式

在安装 Core 前选择部署方式。多租户鉴权和 TLS 可以分别启用，两份 Helm values 中的对应设置需要匹配。

| 部署方式 | 操作 |
| --- | --- |
| 无 TLS、单租户 | 按本页安装并访问。 |
| 无 TLS、多租户 | 保留 `network`，启用租户 Key 鉴权。[多租户部署](README.md#多租户部署) |
| TLS、单租户 | 保留固定租户 `demo`，使用 `mtls` 安装。[TLS 部署](README.md#tls-部署) |
| TLS、多租户 | 启用租户 Key 鉴权，使用 `mtls` 安装后再签发 Key。[多租户部署](README.md#多租户部署) · [TLS 部署](README.md#tls-部署) |

按所选方式安装并配置客户端连接后，从「构建一个 HTTP 服务镜像」开始发布模板。首次访问一个 Binding 时，ADX 会启动模板指定的 Environment，等待应用就绪，再转发请求。[构建一个 HTTP 服务镜像](#构建一个-http-服务镜像)

## 安装 adx-run

按本页部署无 TLS、单租户时，先在 `adx-demo` 命名空间部署 Core，确认 `adx-node-0` 可调度。[Core Helm 快速部署](../../../docs/deployment/helm-quickstart.md)

准备在 `/opt/adx/bin` 包含 `adx-activator` 和 `adx-run-ingress` 的镜像。已有镜像可直接使用；自行构建见[构建并推送 adx-run 镜像](#构建并推送-adx-run-镜像)。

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

在后续执行 `curl` 的 Bash 终端中设置连接参数。

```bash
run_url=http://127.0.0.1:18081
curl_args=()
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
  curl "${curl_args[@]}" --fail-with-body --silent --show-error \
    -H 'Content-Type: application/json' \
    --data-binary @out/helm-quickstart/template.json \
    "$run_url/api/agent/v2/templates" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["template"]["version"])'
)
printf 'Template version: %s\n' "$template_version"
```

首次调用可能需要等待镜像拉取和沙箱启动。预期正文为 `hello from ADX`，响应头 `X-ADX-Binding-Id` 为 `first-demo`。再次发送同一个目标和 Binding ID 会复用该 Binding。模板只声明了一个 HTTP 端口，调用时可省略 `port`。

```bash
curl "${curl_args[@]}" --fail-with-body --silent --show-error --max-time 130 \
  --get "$run_url/agent/http/hello.txt" \
  --data-urlencode "target=urn:adx:template:hello-http:$template_version" \
  -H 'X-ADX-Binding-Id: first-demo' \
  --dump-header out/helm-quickstart/response.headers
grep -i '^x-adx-binding-id:' out/helm-quickstart/response.headers
```

## 查询和清理

查询 Binding 对应的 Environment ID。在两次调用后分别查询，可对比返回的 `.binding.current.environment_id`。

```bash
curl "${curl_args[@]}" --fail-with-body --silent --show-error \
  "$run_url/api/agent/v2/templates/hello-http/versions/$template_version/bindings/first-demo" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["binding"]["current"]["environment_id"])'
```

练习结束后，删除这条 Binding 及对应的 Environment，再关闭端口转发。已发布的模板版本可继续使用。

```bash
curl "${curl_args[@]}" --fail-with-body --silent --show-error -X DELETE \
  "$run_url/api/agent/v2/templates/hello-http/versions/$template_version/bindings/first-demo"
```

更多模板、别名和转发参数见 [接口与配置参考](../reference.md)。

继续尝试业务网关或工具沙箱，见 [adx-run 快速开始](../quickstart.md)。

## 构建并推送 adx-run 镜像

在与 Worker 同架构的 Linux 构建机上，按[构建与打包](README.md#构建与打包)准备编译环境。以下命令从仓库根目录执行，使用独立发布目录和 Ubuntu 24.04 兼容的二进制。先登录镜像仓库并替换地址。

```bash
set -euo pipefail
run_image=registry.example.com/team/adx-run:$(git rev-parse --short HEAD)
mkdir -p out/helm-quickstart
run_package=$(mktemp -d "$PWD/out/helm-quickstart/run.XXXXXXXX")
ADX_RUN_RELEASE_OUTPUT="$run_package" make -C recipes/adx-run release JOBS=4
(cd "$run_package" && sha256sum -c SHA256SUMS)
docker build -t "$run_image" -f - "$run_package" <<'DOCKERFILE'
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 \
    && rm -rf /var/lib/apt/lists/*
COPY bin/adx-activator bin/adx-run-ingress /opt/adx/bin/
DOCKERFILE
docker push "$run_image"
printf 'images:\n  run: %s\n' "$run_image"
```

将输出的镜像地址填入 `run-values.yaml` 的 `images.run`，继续[安装 adx-run](#安装-adx-run)。
