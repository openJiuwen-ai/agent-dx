# 在 Kubernetes 部署 Console

使用 [adx-run 发布产物](../deploy/README.md#构建与打包)中的 `adx-agent-console`。准备与二进制兼容的 Linux 运行镜像，将程序放在 `/opt/adx/bin/adx-agent-console`，允许 UID 65532 执行。前端已嵌入程序。Chart 的 Nginx 容器负责 TLS 和 WebSocket 代理，Console 只监听 Pod 内的 `127.0.0.1:8088`。会话保存在进程内，重启后需要重新登录。

## 准备私有配置

从仓库根目录运行，需有 Python 3、OpenSSL 和支持 `--set-literal` 的 Helm 3。将示例值改成实际租户和 HTTPS 地址，确保域名与上游证书匹配。放置受信 CA 到 `$CREDENTIALS_DIR/ca.pem`，将该租户的上游 Key 单独放到 `$CREDENTIALS_DIR/tenant-key`。不要把凭据、生成的配置或渲染结果放入仓库。

```sh
export WORK="$HOME/adx-console-cluster"
export CREDENTIALS_DIR="$WORK/source"
export TENANT_ID=example
export GATEWAY_URL=https://gateway.example.com
export PLATFORM_URL=https://platform.example.com
export PUBLIC_ORIGIN=https://localhost:28443
script=recipes/adx-run/console/deploy/deploy.sh
bash "$script" --prepare-only
```

脚本为平台管理员 `operator` 和该租户分别提示输入登录 token。请为每个身份单独生成高熵随机值，例如使用密码管理器生成 64 位十六进制字符串。首次初始化校验至少 32 个字符且含至少 12 种不同字符。已有配置和凭据会保留，轮换时直接更新 `$WORK/config/config.json` 和 `$WORK/credentials/`。字段要求见 [Console 配置](README.md#连接已有环境)。

默认生成有效期 7 天的 localhost 测试证书。其他域名必须同时提供 `TLS_CERT_FILE` 和 `TLS_KEY_FILE`，并配置与浏览器一致的 `PUBLIC_ORIGIN`。

文件浏览默认关闭。启用时提供 `MAPPINGS_FILE` 和 `SHARED_CLAIM`，确认目标 PVC 位于部署命名空间，映射的只读根为 `/srv/adx-shared`，挂载来源与实际一致。终端需要 `TERMINAL_PROFILES_FILE` 和环境内的匹配 helper。可选文件在准备或部署时复制到私有目录。撤销功能时同步清理配置字段和文件。

## 检查和部署

```sh
export IMAGE_REPOSITORY=registry.example.com/adx/console
export IMAGE_TAG=example-build
bash "$script" --check-only
```

该步骤验证本地文件、证书与私钥配对、Helm lint 和模板渲染。它不访问集群，也不会验证上游连通性或实际存储权限。可用 `PROXY_IMAGE`、`IMAGE_PULL_SECRET` 和 `VALUES_FILE` 覆盖代理镜像、拉取凭据和资源配置。`VALUES_FILE` 支持 Pod 的 `securityContext.supplementalGroups` 和 `securityContext.seccompProfile`。选择 `Localhost` 时需指定 `localhostProfile`。

部署还需 kubectl 及目标命名空间的权限。核对集群上下文、命名空间和 release 名后，将三者按顺序填入 `CONFIRM_TARGET`。按集群清单填写 `CONFIRM_SERVER`，脚本将与所选上下文实际的 Kubernetes API Server 地址比对。检查会指出配置中的未知字段，Chart 会拒绝未知的顶层参数。先更新 Gateway 和 Activator，再部署 Console。

```sh
export KUBECONFIG="$HOME/.kube/config"
export CONTEXT=example
export NAMESPACE=example
export RELEASE=adx-console
export CONFIRM_TARGET=example/example/adx-console
export CONFIRM_SERVER=https://cluster.example.com:6443
bash "$script"
kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" -n "$NAMESPACE" \
  port-forward service/adx-console 28443:8443 --address=127.0.0.1
```

每次部署创建一组带 release 名和随机后缀的独立 Secret，用于配置、上游凭据和 TLS。Helm 以 `--atomic --wait` 安装或升级。Pod 模板中引用的新名称会触发重建。升级失败时 Helm 可回退到旧版本引用的 Secret。部署不会自动删除历史凭据。

### HTTPS 代理

Chart 的 Nginx 按直接连接的来源 IP 限制登录 POST 请求，速率为每分钟 12 次，允许额外突发 6 次。超限返回 429 和 `Retry-After: 5`。同一代理或端口转发后的用户可能共享来源额度。会话查询和业务请求不占登录额度。

代理默认使用固定摘要的 Nginx 镜像，覆盖时请提供可信镜像。Console 的启动、就绪和存活探针通过 HTTPS 代理访问本地静态入口，不向业务上游发送请求。代理容器单独检测监听端口。

按默认配置访问 `https://localhost:28443/console/`，先确认浏览器信任证书，再按[登录与功能验证](LOGIN-VALIDATION.md)检查。
