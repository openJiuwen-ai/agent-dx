# adx-run Helm 部署配置

此 Chart 在现有 `agent-dx` Core release 旁部署 `adx-activator` 和 `adx-run-ingress`。[Core Chart](../../../../deploy/helm/Chart.yaml)

安装和首次访问模板服务的步骤见 [启动第一个 Agent](../quickstart.md)。使用 `helm show values recipes/adx-run/deploy/helm` 查看默认值，部署清单位于 `templates/`。

## 部署条件

- 在目标命名空间安装 Core。若数据面只使用 `adx-run-ingress`，可为 Core 设置 `ingress.mode=disabled`。两个入口也可以同时部署。
- 准备包含 `/opt/adx/bin/adx-activator` 和 `/opt/adx/bin/adx-run-ingress` 的镜像，或分别设置 `images.activator` 和 `images.run-ingress`。
- 配置 Core 的运行时 Secret（`secrets.core`）、API Server 地址（`core.apiserver_url`）、平台状态命名空间（`core.platform_namespace`）以及 Redis 主机和数据库（`core.redis_host`、`run.redis_db`）。Activator 使用 Core Secret 中的 `service-token` 作为 `ADX_ACTIVATOR_SERVICE_TOKEN`，用于租户委托调用和更新快照引用。若 `secrets.activator` 指向独立 Secret，其中的 `service-token` 须与 Core 一致。
- 可信单租户部署可将本 Chart 的 `core.unauthenticated_tenant` 设为与 Core 的 `auth.unauthenticated_tenant` 相同的租户 ID。此时可访问入口的客户端可以直接以该租户身份调用 Agent v2 管理、HTTP 和 WebSocket 接口。将 `adx-run-ingress` 和 Core API Server 的网络访问限制在可信客户端范围内。两个字段均为空时，请求须通过 `X-ADX-AUTH` 提供租户密钥。
- `core.internal_security` 须与 Core 的 `internal_security` 一致。默认 `mtls` 模式在 `service/run-ingress:8443` 使用 Core 的入口证书，并默认连接 `https://apiserver:8888`。`network` 模式在 `service/run-ingress:8080` 提供 HTTP，默认连接 `http://apiserver:8888`，并通过明文连接 Coordinator 和 Relay。
- 在 `mtls` 模式下，可设置 `secrets.ingress_cert_key` 和 `secrets.ingress_private_key`，以使用 `secrets.core` 中的独立证书和私钥。将 Core 的 `secrets.ingress_der_key` 设为对应的 DER 格式叶证书。确认证书覆盖 Service 主机名，并支持服务端和客户端认证。

## 沙箱出站规则

启用 `sandbox_network.enabled` 后，Activator 在创建 Environment 时合并平台与模板的出站规则。优先级越高，规则越先匹配。已有 Environment 的规则保持不变。

通过 `sandbox_network.priorities` 覆盖下表中的任意字段，取值为 1 到 4294967294 的整数。未指定的字段使用表中默认值。

| 字段 | 规则 | 默认值 |
| --- | --- | ---: |
| `platform_allow` | `egress_allow` 中的平台放行，例如 DNS | 400 |
| `sandbox_deny` | 拒绝访问 `sandbox_cidrs` | 300 |
| `internal_deny` | 拒绝访问 `internal_cidrs`，例如节点网段 | 300 |
| `template` | 模板的 `network.egress` 规则 | 200 |
| `reserved_deny` | 私网及保留地址的兜底拒绝 | 100 |
| `public_allow` | 开启 `public_egress` 后的 IPv4 兜底放行 | 50 |

下面的 `values.yaml` 片段使用与 [Activator 示例](../../activator/README.md#模板沙箱网络隔离)相同的沙箱、节点和 DNS 地址。请按实际网络替换这些地址。`priorities` 列出了全部默认值，可以整段省略。

```yaml
sandbox_network:
  enabled: true
  sandbox_cidrs: ["10.233.16.0/20"]
  internal_cidrs: ["192.168.0.0/16"]
  public_egress: false
  egress_allow:
    - {cidr: "10.233.16.1/32", protocol: udp, ports: {first: 53, last: 53}}
    - {cidr: "10.233.16.1/32", protocol: tcp, ports: {first: 53, last: 53}}
  priorities:
    platform_allow: 400
    sandbox_deny: 300
    internal_deny: 300
    template: 200
    reserved_deny: 100
    public_allow: 50
```

在这个示例中，DNS 放行规则优先于沙箱网段拒绝规则。模板可以放行 `10.247.149.23:4000/TCP`，因为模板优先级 200 高于 `10.0.0.0/8` 的兜底拒绝优先级 100。`public_egress` 为 `false`，因此不会生成优先级 50 的公网放行规则。

**升级提示**　从 0.1.2 起，默认模板规则优先于私网及保留地址的兜底拒绝。升级前请检查模板放行范围，将需要隔离的节点和沙箱网段分别列入 `internal_cidrs` 和 `sandbox_cidrs`。`internal_cidrs` 默认为空。当其中的网段与内置保留网段完全相同时，只生成一条拒绝规则，使用 `internal_deny`。

## 渲染与检查

```bash
helm lint --strict recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
helm template adx-run recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
```

最小配置使用同一命名空间内 Core 的默认 Service 名称和运行时 Secret。安装前替换镜像占位值。如果 Core 使用其他连接配置，通过 `core` 和 `secrets` 覆盖默认值。[最小 values 示例](examples/minimal/values.yaml)

## 共享别名

```yaml
run:
  shared_pool:
    route_probe_url: https://run-ingress.internal.example:8443
    prometheus_url: https://prometheus.internal.example
    prometheus_allow_plaintext: false
    prometheus_token: false
```

启用租户 API Key 时，Activator 复用现有服务凭据探测路由。配置 `core.unauthenticated_tenant` 时，Chart 生成无凭据探针配置，由 Ingress 按固定租户校验。共享池管理沿用模板发布的租户认证。启用 `prometheus_token` 时，在 `run.shared_pool.secret` 指定包含 `prometheus-token` 的 Secret。Prometheus URL 应使用 Activator 受信的 CA，探针 URL 使用 Core CA 签发且包含所用地址的证书。共享池生命周期操作与模板、别名管理共用 Run Ingress。共享请求和别名指定成员请求均由准入收据计数。Prometheus 为资源保护提供样本，容量计算直接读取等待组和在途创建。调整采样与回收窗口见[运维配置](../../reference.md#自动扩缩容及运维配置)。

可信内网的单租户无 TLS 部署使用 HTTP Run Ingress 时，将 `run.shared_pool.route_probe_url` 指向该入口的 HTTP origin，并显式设置 `run.shared_pool.route_probe_allow_plaintext: true`。使用明文 Prometheus 查询端时，将 `run.shared_pool.prometheus_url` 设为 HTTP origin，并显式设置 `run.shared_pool.prometheus_allow_plaintext: true`。两个允许明文的选项默认关闭。完整的无 TLS 部署同时需要把 Core、Run Ingress 和 Relay 按 [network 模式](../../../../docs/deployment/no-tls.md) 配置。

## 存量 Binding 索引升级

空库按正常方式部署。已有 Binding 的集群首次切换到 250 个查询分片和 1,000 个灰度桶时，先结束所有 Alias 灰度，确认每个 Alias 已收敛到单一版本。备份 Agent Store，冻结配置，停流并排空请求，暂停可能拉起旧进程的控制器，将全部旧 Activator 缩到 0。保留 Redis、已有 Environment 和旧索引。普通启动不会补建或校验索引。

在仓库根目录使用与新版部署一致的命名空间、镜像、Redis 连接和凭据。设置 `NAMESPACE` 与 `RUN_VALUES`，后者为正式 adx-run values 文件路径。以下命令单独创建重建 Job 及其 ConfigMap。请勿把 `index-rebuild` 作为现有服务 release 的升级参数。

```sh
helm template adx-run recipes/adx-run/deploy/helm -n "$NAMESPACE" -f "$RUN_VALUES" \
  --set deployment_component=index-rebuild | kubectl -n "$NAMESPACE" create -f -
kubectl -n "$NAMESPACE" wait --for=condition=complete --timeout=30m job/adx-run-index-rebuild
kubectl -n "$NAMESPACE" logs job/adx-run-index-rebuild
```

Job 与 Activator 共用 `kubernetes_scheduling.node_names` 节点限制。指定节点时，确认其中至少一个节点能拉取镜像并访问 Redis。Job 使用新版镜像中的 `adx-activator index rebuild`，从正文遍历并校验。确保目标索引为空且只有一个重建进程。离线校验在内存中对完整记录键去重，按实际键长度与数量预留内存。Job 默认请求 100m CPU 和 128Mi 内存，上限为 500m CPU 和 1Gi 内存。可在 values 中独立调整 `components.index-rebuild.resources`，并核对命名空间配额。默认内存上限不保证能容纳任意数量的 Binding。大库应先用代表性的键长和数据量测量重建峰值内存。

当前 Chart 使用 `redis://` 和密码。Core 的 mTLS 设置不会给 Redis 连接配置证书。需要 Redis 双向 TLS 时，需先为服务和 Job 配置 `rediss://`、证书卷及 `ADX_REDIS_TLS_CA`、`ADX_REDIS_TLS_CERT`、`ADX_REDIS_TLS_KEY`，当前 Chart 没有提供这套配置。确认 Job 成功、命名空间与计数正确后，再按正式 values 启动新版并验收。Alias 内部请求增加了规则字段，分开部署组件时要同步升级 adx-run-ingress 和 Activator，确认两端均为新版后再开放接口。检查列表、单条访问、创建删除及灰度再恢复流量。保留日志后可删除这个 Job 和同名 ConfigMap。

失败时保持停写。运维命令均使用相同的 `ADX_ACTIVATOR_CONFIG` 和 Redis 凭据。先排除正文、Alias 或凭据问题，确认 Job 已退出。执行 `adx-activator index verify` 可只读核查。重跑前确认范围，再用 `adx-activator index clear current` 清理两类新索引。只调整查询分片数时用 `index clear shards` 和 `index rebuild shards`。桶数变化须重建两类索引。

新版还未写入业务数据时，可确认旧索引完整后恢复旧版。新版已有写入后，回退需要先恢复旧版可读的正文及匹配的旧索引，并核对新增写入。验收完成且确认无需直接回退时，由运维使用独立的临时脚本核对并清理旧索引。Activator 的清理命令只处理当前查询分片和灰度桶。详见[升级与回退](../../../../docs/development/agent-binding-targeted-rollout-design.md#存量集群升级)。
