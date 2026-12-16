# 在 Kubernetes 上快速部署 ADX Core

在可信内网的新命名空间中，用 [Core Chart](../../deploy/helm/README.md) 启动 Redis、Coordinator、API Server、通用 Ingress 和一个 ADX Node。示例使用固定租户 `demo`，客户端走 HTTP，集群内使用明文 gRPC、HTTP 和 Relay 链路。客户端无需 API Key。所有能访问入口的调用方都拥有同一租户身份，API Server 按管理员权限处理请求。请通过私有网络和集群访问策略限制组件端口，只允许可信调用方和工作负载访问。

## 准备 Worker 和镜像

- 操作端需要 Helm、kubectl、curl 和 Python 3。以下命令从主仓根目录执行，使用 kubectl 当前的集群 context。
- Kubernetes 必须允许 `adx-node` 以 privileged 和 root 运行。能调度 Node 的 Linux Worker 需支持 EROFS、bridge netfilter，以及独立的 mount 和 cgroup 命名空间。使用 cgroup v2 时，需提供 `cpu`、`memory`、`pids` 控制器。
- 准备与 Chart 和 Worker 架构匹配的 Control、Node 镜像。Control 需要在 `/opt/adx/bin` 提供 `adxctl`、`adx-coordinator`、`adx-apiserver` 和 `adx-ingress`。Node 需要在 `/opt/adx/bin` 提供 `adxctl` 和 `adxlet`，在 `/opt/adx/backend` 提供 `sandboxd` 和 `runsc`，并包含 `/usr/bin/tini`、Python 3、运行时系统工具及配套 Execd EROFS 文件。平台二进制和 EROFS 的构建入口为仓库根目录的 `make platform-release`。 [运行环境](runtime-environment.md) · [sandboxd 来源](../../third_party/sandboxd/source.json)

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

### 按需加载 runsc 快照内存

如果快照未压缩且内存页单独存放，可以让沙箱先恢复运行，访问尚未载入的内存时再读相应的页。运行期间需保留快照的内存文件。

仓库默认的运行时尚不支持此功能。已有兼容的 Node 镜像时可以直接使用。要测试 [test3 版 gVisor 和 sandboxd](https://gitcode.com/zhouyuhw/agent-dx/releases/tag/adx-demand-pr24-test3-sb134-amd64)，请在仓库根目录执行以下命令。将示例地址换成现有 Linux amd64 ADX Node 镜像和新的输出标签。构建机需要 Bash、curl、sha256sum、Python 3 和 Docker。

```bash
make node-demand-image \
  NODE_IMAGE=registry.example.com/team/adx-node:v1 \
  OUTPUT_IMAGE=registry.example.com/team/adx-node:v1-demand
```

该命令先校验接入包，再按包内清单校验两份制品，并将它们安装到镜像的 `/opt/adx/backend/`。可以通过 `NODE_KIT_URL`、`GVISOR_URL`、`SANDBOXD_URL` 分别指定相同文件的 HTTPS 镜像地址。构建只生成本地镜像，不会推送或更新集群。

将新镜像推送到节点可访问的仓库，先验证现有快照能用新镜像恢复，再把以下两项合并到原有 values。若已设置 `images.adx-node`，请更新这个优先级更高的值。若自定义了 `node.checkpoint_runtime_binaries.runsc`，请确认它指向镜像中的新版 runsc。

```yaml
images:
  node: registry.example.com/team/adx-node:v1-demand
node:
  demand_restore: true
```

省略该选项或设为 `false` 时，sandboxd 配置保持不变。开启后，按节点升级流程更新 Pod。检查新 Pod 的 `/work/sandboxd/config.toml`，确认 `[plugin.runtime.runsc]` 下出现 `lazy_demand_only = true` 和 `restore_map_unit = 65536`。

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
