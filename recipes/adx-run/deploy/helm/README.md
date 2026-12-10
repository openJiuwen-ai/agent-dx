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

## 渲染与检查

```bash
helm lint --strict recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
helm template adx-run recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
```

最小配置使用同一命名空间内 Core 的默认 Service 名称和运行时 Secret。安装前替换镜像占位值。如果 Core 使用其他连接配置，通过 `core` 和 `secrets` 覆盖默认值。[最小 values 示例](examples/minimal/values.yaml)
