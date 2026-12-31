# 在 Kubernetes 上快速部署 ADX Core

在可信内网的新命名空间中，用 [Core Chart](../../deploy/helm/README.md) 启动 Redis、Coordinator、API Server、通用 Ingress 和一个 ADX Node。示例使用固定租户 `demo`，客户端走 HTTP，集群内使用明文 gRPC、HTTP 和 Relay 链路。客户端无需 API Key。所有能访问入口的调用方都拥有同一租户身份，API Server 按管理员权限处理请求。请通过私有网络和集群访问策略限制组件端口，只允许可信调用方和工作负载访问。

## 准备 Worker 和镜像

- 操作端需要 Helm、kubectl、curl 和 Python 3。以下命令从主仓根目录执行，使用 kubectl 当前的集群 context。
- Kubernetes 必须允许 `adx-node` 以 privileged 和 root 运行。能调度 Node 的 Linux Worker 需支持 EROFS、bridge netfilter，以及独立的 mount 和 cgroup 命名空间。使用 cgroup v2 时，需提供 `cpu`、`memory`、`pids` 控制器。
- Control 和 Node 镜像要与 Worker 架构匹配，且都要包含同一发布包的 `/opt/adx/manifest.json`。已有镜像时，向提供方确认 Node 内的 RootFS 路径。自行构建时参考[从源码准备镜像](#从源码准备镜像)。

在 Worker 上加载 `br_netfilter`、`erofs` 模块，或确认对应功能已编入内核：

```bash
sudo modprobe br_netfilter
sudo modprobe erofs
sysctl net.bridge.bridge-nf-call-iptables
grep -w erofs /proc/filesystems
```

`net.bridge.bridge-nf-call-iptables` 在 Node **Pod 的网络命名空间**内须为 `1`。如果 Node 启动报 bridge netfilter 错误，由集群管理员检查运行时与 Pod sysctl 策略。

## 安装 Core

先核对目标集群，再创建示例命名空间和 Chart 引用的镜像拉取 Secret。将 JSON 文件路径替换为集群可用的 Docker Registry 凭据。使用私有业务镜像时，同一份凭据也要覆盖 Node 拉取的业务镜像仓库。

```bash
kubectl config current-context
kubectl create namespace adx-demo
kubectl -n adx-demo create secret generic adx-registry-credentials \
  --type=kubernetes.io/dockerconfigjson \
  --from-file=.dockerconfigjson=/secure/path/docker-config.json
```

使用公开镜像时可用 `--from-literal='.dockerconfigjson={"auths":{}}'` 替换 `--from-file`。Node 会将这个 Secret 挂载到 `/registry`。

运行 `mkdir -p out/helm-quickstart`，把下面的配置保存为 `out/helm-quickstart/core-values.yaml`。替换镜像和 **Node 镜像内**的实际 EROFS 路径，保留 `/opt/adx/runtime/<64 位小写十六进制摘要>.erofs` 格式。只有部分 Worker 满足前置条件时，在 `kubernetes_scheduling.node_names` 列出可用节点。

```yaml
images:
  control: registry.example.com/team/adx-control:v1
  node: registry.example.com/team/adx-node:v1
runtime_payload_path: /opt/adx/runtime/0000000000000000000000000000000000000000000000000000000000000000.erofs
internal_security: network
auth:
  unauthenticated_tenant: demo
node:
  sfs:
    enabled: false
```

```bash
helm lint --strict deploy/helm -f out/helm-quickstart/core-values.yaml
helm upgrade --install agent-dx deploy/helm --namespace adx-demo \
  -f out/helm-quickstart/core-values.yaml --wait --timeout 10m
kubectl -n adx-demo get pods,services
```

默认的 `ingress.mode: standalone` 创建独立的通用 Ingress。等待 `redis`、`coordinator`、`apiserver`、`ingress` 和 `adx-node-0` 就绪。该示例的 Redis 和 Node 使用 `emptyDir`，Pod 被替换时会丢失各自的本地状态。需要持久存储或 SFS 时，按 [Core Chart 配置](../../deploy/helm/README.md) 配置相应存储后再承载业务。

## 启动第一个 Environment

在另一个终端保持端口转发运行：

```bash
kubectl -n adx-demo port-forward --address 127.0.0.1 service/ingress 18080:8080
```

查询节点资源。返回的 `items` 应包含可调度的 `adx-node-0`，其 `status` 为 `0`：

```bash
curl --fail-with-body --silent --show-error \
  http://127.0.0.1:18080/api/environment/v1/resources
```

创建使用内置 EROFS 的 Environment，检查 Execd 就绪后删除本次创建的实例：

```bash
request_id="helm-quickstart-$(date +%s)-$$"
environment_id=$(
  curl --fail-with-body --silent --show-error \
    -H "X-Request-Id: $request_id" -H 'Content-Type: application/json' \
    --data '{"cpu":500,"memory":256,"storageMb":512}' \
    http://127.0.0.1:18080/api/environment/v1/environments |
    python3 -c '
import base64
import json
import sys

result = json.loads(base64.b64decode(json.load(sys.stdin)["data"]))
status = result["status"]
if status != "running":
    sys.exit(f"Unexpected Environment status: {status}")
print(result["environmentId"])
'
)
test -n "$environment_id" &&
  curl --fail-with-body --silent --show-error \
    "http://127.0.0.1:18080/direct/$environment_id/healthz"
test -n "$environment_id" &&
  curl --fail-with-body --silent --show-error -X DELETE \
    "http://127.0.0.1:18080/api/environment/v1/environments/$environment_id"
```

Execd 就绪时返回 `{"status":"ok"}`。创建响应丢失时，用同一个 `request_id` 和请求体重试。 [Environment 创建协议](../../platform/api/http/environment-create.md)

如果 Node 未就绪，先运行 `kubectl -n adx-demo describe pod adx-node-0` 检查调度、镜像拉取和 Secret 挂载，再运行 `kubectl -n adx-demo logs adx-node-0 -c runtime` 查看 sandboxd 和 adxlet 启动情况。

需要按需启动 HTTP 服务时，在同一命名空间继续安装可选的 `adx-run`。 [Agent 快速启动](../../recipes/adx-run/deploy/quickstart.md)

## 从源码准备镜像

在与 Worker 同架构的 Linux 构建机上，从仓库根目录用同一个 Bash 会话执行。下例使用 Ubuntu 24.04 运行镜像，构建机的 glibc 需与其兼容。准备 Docker、仓库指定的 Rust 工具链及对应架构的 musl target、musl-gcc、protoc、Python 构建环境、erofs-utils 和 Redis 7.2.5 的两个可执行文件。完整工具版本可参考 [CI 构建镜像](../../build/images/Dockerfile.ci)。构建时需要下载 [sandboxd](../../third_party/sandboxd/source.json)、runsc 和 RootFS 依赖。

将 `registry` 改为可推送的仓库路径，先用 `docker login` 登录。确认 `redis-server` 和 `redis-cli` 均在 PATH 中。打包器会拒绝软链接，因此先用 `realpath` 解析实际文件路径。每次构建使用新的发布目录，Cargo 缓存与日常开发隔离。

```bash
set -euo pipefail
registry=registry.example.com/team
tag=$(git rev-parse --short HEAD)
mkdir -p out/helm-quickstart
work=$(mktemp -d "$PWD/out/helm-quickstart/build.XXXXXXXX")
package="$work/package"
redis_server=$(realpath -e "$(command -v redis-server)")
redis_cli=$(realpath -e "$(command -v redis-cli)")
ADX_REDIS_SERVER="$redis_server" ADX_REDIS_CLI="$redis_cli" \
ADX_RELEASE_TARGET="$(rustc -vV | sed -n 's/^host: //p')" \
ADX_RELEASE_OUTPUT="$package" ADX_WITH_SANDBOXD=1 \
CARGO_TARGET_DIR="$PWD/out/helm-quickstart/cargo" make platform-release JOBS=4
python3 build/release/package.py verify "$package"
# API Server 以 UID 10001 运行，确保它能读取镜像中由 root 持有的发布清单。
chmod 0644 "$package/manifest.json"
```

Control 运行控制面和通用 Ingress。Node 使用发布包的安装工具按摘要安装 RootFS 和 Execd，保留配套的初始化程序和后端工具。[运行环境](runtime-environment.md) · [Chart 镜像要求](../../deploy/helm/README.md)

```bash
cat > "$work/Dockerfile" <<'DOCKERFILE'
FROM ubuntu:24.04 AS base
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 \
    && rm -rf /var/lib/apt/lists/*
COPY manifest.json /opt/adx/manifest.json

FROM base AS control
COPY bin/adxctl bin/adx-coordinator bin/adx-apiserver bin/adx-ingress /opt/adx/bin/

FROM base AS install
RUN apt-get update && apt-get install -y --no-install-recommends python3
COPY . /package/
RUN python3 /package/lib/package_manifest.py --host-architecture --install-prefix /opt/adx /package

FROM base AS node
RUN apt-get update && apt-get install -y --no-install-recommends \
    tini python3 util-linux mount iproute2 iptables ipset kmod procps e2fsprogs erofs-utils \
    libseccomp2 libapparmor1 && rm -rf /var/lib/apt/lists/* \
    && update-alternatives --set iptables /usr/sbin/iptables-legacy \
    && update-alternatives --set ip6tables /usr/sbin/ip6tables-legacy
COPY bin/adxctl bin/adxlet bin/adx-relay /opt/adx/bin/
COPY runtime/sandboxd/ /opt/adx/backend/
COPY --from=install /opt/adx/runtime/ /opt/adx/runtime/
DOCKERFILE

for role in control node; do
  image="$registry/adx-$role:$tag"
  docker build -f "$work/Dockerfile" --target "$role" -t "$image" "$package"
  docker push "$image"
done
digest=$(sha256sum "$package/runtime/adx-runtime-rootfs.img" | cut -d ' ' -f1)
printf 'images:\n  control: %s\n  node: %s\nruntime_payload_path: /opt/adx/runtime/%s.erofs\n' \
  "$registry/adx-control:$tag" "$registry/adx-node:$tag" "$digest"
```

用输出的 `images` 和 `runtime_payload_path` 替换[安装 Core](#安装-core) 中的对应字段，保留其余配置。
