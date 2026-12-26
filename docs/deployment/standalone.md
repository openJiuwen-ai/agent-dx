# 单机进程部署

本文使用统一发布包在一台 Linux 主机上部署 Coordinator、adxlet（默认内嵌 Relay）和 API Server（默认内嵌 Ingress）。入口是 HTTPS Ingress；API Server 的 HTTP 监听只绑定本机回环地址，内部 RPC 与 Ingress→Relay 默认使用 mTLS。需要全程 HTTP/WS 时，使用 [无 TLS 部署](no-tls.md)的 `internal_security: network` 和显式 HTTP 入口。`adxctl` 的命令语义、按角色拆分部署、内置／外置 Redis 配置见独立的 [`adxctl` 部署指南](adxctl.md)。

## 准备与安装

- 使用与 Linux 主机架构一致的 ADX release 包。下载 tar 包后安装：

  ```sh
  mkdir adx-release
  tar -xzf adx-release.tar.gz -C adx-release
  sudo ./adx-release/install.sh
  ```

  安装器校验 `manifest.json`、所有文件摘要和主机架构，将版本安装到 `/opt/adx/releases/<commit>`，再原子切换 `/opt/adx/current`。它创建并保留 `/opt/adx/config`、`/opt/adx/data`、`/opt/adx/run`，并默认创建 `/usr/local/bin/adxctl`；重新安装同一个版本时才需要 `--replace`。`adxctl config init` 创建 `/opt/adx/config/deployment.yaml`。自定义根目录可使用 `--prefix`，自定义命令目录可使用 `--bin-dir`，同时需要调整部署 YAML 中的包、状态和数据路径。不要混用不同包的二进制或 SDK。
- 按 `third_party/sandboxd/source.json` 准备外部 sandboxd。默认示例连接 `/run/sandboxd/sandboxd.sock`。sandboxd 的运行时、网络、镜像访问与主机权限由部署环境准备。
- 安装包提供独立的 RootFS、Execd 和 init。默认 runsc 使用只读目录挂载，`adxctl` 根据发布清单解析路径。用户镜像不需要预装 Execd。见[本地运行环境](runtime-environment.md)。
- `adxctl config init` 默认生成由 ADX 托管本机 Redis 的单机配置；外置 Redis 使用 `--profile standalone-external-redis`。两种方式都应启用 AOF 和持久化磁盘；具体命令见 [`adxctl` Redis 部署](adxctl.md#单机-standalone-部署)。

```sh
sudo adxctl config init
```

检查配置中的包目录、状态目录、监听地址、Redis 地址和 namespace。示例采用单机回环地址发布内部服务；分节点部署时必须改为对端能访问的地址，并调整防火墙与 CIDR。Ingress 的代码级默认 TLS 监听只绑定 `127.0.0.1:8443`；但内置 standalone/standalone-external-redis/ingress-api profile 模板显式设置 `ADX_DATA_PLANE_INGRESS_TLS_BIND=0.0.0.0:8443`，以兼容 AKernel 等容器默认 bridge 端口映射。使用内置模板即等同显式对外监听，需要按部署报告或 `up` 输出登记并评估防火墙与安全组；远程客户端还需配置 `ADX_DATA_PLANE_INGRESS_ALLOWED_CLIENT_CIDRS`，证书 SAN 需包含实际入口域名或 IP。

示例使用 `resource_source.kind=auto` 从实际主机或 cgroup 限制探测 CPU、内存和磁盘上限。`disk_path` 必须存在。需要 external collector 时，替换为 `kind=sandboxd` 与对应的资源 HTTP UDS；该 UDS 与 sandboxd 生命周期 gRPC socket 不同。不要同时配置 `capacity_file` 与 `resource_source`。资源观测过期后继续沿用最近有效容量，新鲜度用于诊断，详细字段见 [节点生命周期](../testing/node-lifecycle.md)。

将 Relay 的 `ADX_DATA_PLANE_ALLOWED_TARGET_CIDRS` 改为 sandboxd 实际实例网络；示例 `10.88.0.0/16` 是部署输入，不是后端网络探测结果。

### 使用随包的 sandboxd

构建时设置 `ADX_WITH_SANDBOXD=1`。x86_64 和 ARM64 都使用 Buildkite 的
`build/e2e/download_backend.py` 校验并下载同一锁定版本的 OBS 后端包。
部署时执行上面的 `install.sh`，它会一并验证和安装 `runtime/sandboxd/` 下的后端文件。

在采用 runc 或 gVisor 的节点上，使用随包的 systemd unit 和配置示例。以下命令适用于默认安装路径
`/opt/adx` 的新节点。主机需要 systemd、Python 3、iptables、iproute2、可写的 cgroup 和可用的
overlayfs，以及与后端二进制匹配的 libseccomp 和 AppArmor 运行库。x86_64 后端需要
glibc 2.34 或更高版本。即使只用 OCI 镜像，sandboxd 启动时也会加载随包的模板和空认证文件。
使用 Nydus 或 OSS 镜像时还需准备 distill_fs 并配置镜像源。

Buildkite 在启动 sandboxd 前检查 `net.bridge.bridge-nf-call-iptables=1`。需要准备的新节点上，
先加载模块并持久化该设置：

```sh
if [ ! -e /proc/sys/net/bridge/bridge-nf-call-iptables ]; then
    sudo modprobe br_netfilter
fi
printf '%s\n' br_netfilter | sudo tee /etc/modules-load.d/adx-br-netfilter.conf
printf '%s\n' 'net.bridge.bridge-nf-call-iptables = 1' | sudo tee /etc/sysctl.d/99-adx-bridge-netfilter.conf
sudo sysctl -p /etc/sysctl.d/99-adx-bridge-netfilter.conf
test "$(sysctl -n net.bridge.bridge-nf-call-iptables)" = 1
```

使用包内 EROFS 根文件系统时，在主机启用 EROFS 和 loop 设备支持后，执行挂载探测：

```sh
sudo python3 /opt/adx/current/lib/sandboxd_preflight.py --erofs-image /opt/adx/current/runtime/adx-runtime-rootfs.img
```

`sandboxd.service` 在启动前使用同一个脚本检查桥接网络。安装配置、启动服务并验证 socket：

```sh
sudo install -d -m 0700 /etc/adx/sandboxd
sudo install -m 0600 /opt/adx/current/etc/examples/sandboxd/sandboxd.toml /opt/adx/current/etc/examples/sandboxd/*.json /etc/adx/sandboxd/
sudoedit /etc/adx/sandboxd/sandboxd.toml
sudo install -m 0644 /opt/adx/current/etc/examples/sandboxd/sandboxd.service /etc/systemd/system/sandboxd.service
sudo systemctl daemon-reload
sudo systemctl enable --now sandboxd.service
sudo sbox list
```

在启动前为各节点分配不重叠的 IP 地址池，避开主机路由及其他运行时使用的网段。
sandboxd 要求地址池至少包含 1000 个地址，可使用示例的 `/22` 或更大的网段。
ADX Relay 的目标 CIDR 需要覆盖实际使用的地址池。私有 OCI 镜像的认证文件由部署方提供，配置中的默认位置是
`/etc/adx/sandboxd/registry_auths.json`。unit 以 root 运行，默认 socket 仅供本机 root
访问。已运行 sandboxd 的节点应沿用其原有配置和 socket，升级前先按现有流程排空节点。
随包 unit 使用 `UMask=0022`，使非 root 的 runsc 进程可以遍历新解包的 OCI 镜像层目录。
升级已安装的 unit 后，执行 `systemctl daemon-reload` 并重启 sandboxd 使设置生效。
如果旧 OCI 层目录以 `0700` 创建，排空节点后可将 `sandboxd.toml` 的 `[plugin.image].root`
指向新的缓存目录，让 sandboxd 在新 umask 下重新解包同一镜像。
自定义 ADX 安装路径时需相应调整 unit 和配置中的二进制路径。sandboxd 就绪后按下文启动
ADX，使用 `runtime="runc"` 或 `runtime="runsc"` 创建实例。随包 runsc 及配套 helper 采用 AKernel `release-20261012.0-akernel.4`，版本和摘要固定在 `third_party/sandboxd/artifacts.json` 的 `gvisor` 字段中。

### HostPath

在可信管理环境中，用 `service_overrides.apiserver.config.allowed_host_paths` 明确列出授权路径，例如 `["/mnt/workload-logs"]`。拒绝列表仍然优先。根据存储可见性选择节点，确保每个可调度节点都挂载相同的存储，或将请求限定到已准备的节点。

现有随包 sandboxd 只支持由 Adxlet 准备末级目录。需要递归创建时，先升级到报告 `supports_host_path_creation` 的 sandboxd 和支持该能力的 Adxlet，再为每个已挂载的根配置 sandboxd。以下示例假设独立的 XFS 文件系统。部署前在 sandboxd 挂载命名空间核对 `findmnt -M /mnt/workload-logs --nofsroot -no SOURCE,FSTYPE,FSROOT` 和预期值。

```toml
[[plugin.host_path_roots]]
path = "/mnt/workload-logs"
source = "/dev/mapper/workload"
fs_type = "xfs"
fs_root = "/"
```

启用前检查该根下已有的绑定挂载，包括未设置 `create_if_missing` 或将其设为 `false` 的挂载。sandboxd 对这些挂载也会校验存储根和路径，只允许目录绑定。请先迁移依赖普通文件、符号链接或嵌套挂载的用法。

新建和恢复时，可信调用方可以对 `/mnt/workload-logs/demo/run-001` 设置 `create_if_missing=true`。由 sandboxd 验证挂载、创建缺失目录并绑定请求的目录。未匹配根时仅允许创建末级目录。旧 Adxlet 会先尝试本地创建，混用期间应保持该路径未授权。回滚前收回授权，排空依赖此能力的环境并保留存储，再移除根配置和回退二进制。已有检查点和暂停的环境仍可能依赖原目录。

## Coordinator 内存观测与回收

Coordinator 配置中的 `memory` 与部署 YAML 的 Coordinator `services[].config.memory` 使用相同字段。省略时不启动周期回收或堆采样；默认仍使用系统 allocator。需要显式启用周期回收时，例如：

```yaml
memory:
  reclaim_interval_seconds: 60
```

间隔以秒计，`0` 关闭，非零上限为 86400。首次执行在一个完整间隔后；错过的周期不会补发。Linux GNU 构建调用 glibc `malloc_trim(0)`，jemalloc 构建调用所有 arena 的 purge。原生调用在阻塞线程执行，并与 allocator 观测串行；停止服务会等待已进入的调用完成。返回没有可释放页也算正常完成。回收只处理 allocator 已释放的页，不能释放仍由数据结构持有的对象。根据同负载下的 CPU、时延和 RSS 对照选择间隔。

可选构建使用 `cargo build --release --locked -p adx-coordinator --bin adx-coordinator --features coordinator-jemalloc`。该 feature 只为 Coordinator 安装 jemalloc，不改变其它组件的 allocator。后台回收与堆采样使用 allocator 自身的原生配置和诊断工具；ADX 不提供自动堆文件管理任务或相应配置字段。诊断文件应保存在私有目录，由使用者管理权限与清理。

Environment 目录的增量历史只在有活跃目录流时保留。订阅的全量快照、游标和流租约在同一 View 锁内建立，尚未 poll 的流也计为活跃。没有目录订阅者时，新发布的历史会被分离释放；最后一条流退出后的静默历史，由既有发布维护循环在重新确认无人订阅后清理。新连接始终读取当前全量 reset；活跃慢订阅仍受原有历史预算、gap 错误和 64 MiB 帧限制保护。`active_environment_subscribers` 指标仅计 Environment 流，不含 Node/Route。这个内存回收不修改 Environment 生命周期，也不修改 Redis 删除墓碑的 TTL。

普通 `/metrics` 还提供 State 中环境、请求集合、生命周期 deadline、spec、失败扫描集合和节点等持有数量；这些是表项数量，不是堆字节。固定分片锁繁忙时对应数量未知并省略，不访问 Redis 或复制对象内容。

普通 `/metrics` 增加 `adx_coordinator_memory_*` 指标，分别提供 allocator 类型、可用的 allocated/active/resident、进程 RSS、回收次数与耗时，以及当前发布对象数量和目录历史保留的编码字节/帧/更新数。目录编码字节不等于原生堆大小。系统 allocator 无法提供的统计、广播队列未知字节以及采集失败的值会省略，并提供可用性/失败计数，不填成零。指标不包含堆文件路径或对象内容。原有 `/metrics/environments` 不附加这些 allocator 操作。

## 证书与初始密钥

以下为默认 mTLS 模式的证书要求；network 模式只需要对外 HTTPS 证书与初始 API Key。证书由部署环境签发。内部证书需要合适的 serverAuth/clientAuth 用途，SAN 必须覆盖实际连接的目标地址：默认单机部署使用 `127.0.0.1`；跨机部署还需覆盖各节点 IP（或显式配置的 `server_name`）。模板中的 `server_name: auto` 会按目标 IP 校验对端证书的 IP SAN，不再依赖 `adx.internal` 这类服务名。每个组件使用独立的证书和私钥。

| 文件 | 使用方 |
| --- | --- |
| `tls/ca.pem` | 内部 RPC 及 Ingress→Relay 的 CA |
| `tls/coordinator.pem`、`coordinator.key`、`coordinator.der` | Coordinator 证书、私钥和供对端识别的叶证书 DER |
| `tls/node-1.pem`、`node-1.key`、`node-1.der` | adxlet 和本机 Relay |
| `tls/apiserver.pem`、`apiserver.key`、`apiserver.der` | API Server 内部 RPC 身份 |
| `tls/ingress.pem`、`ingress.key`、`ingress.der` | Ingress 内部 RPC 与代理客户端身份 |
| `tls/ingress-public.pem`、`ingress-public.key` | Ingress 对外 HTTPS；客户端信任其签发 CA |
| `tls/public-ca.pem` | SDK 及管理客户端信任的对外 HTTPS CA，可与内部 CA 不同 |
| `secrets/admin-key` | 初始管理员 API Key 明文文件，仅由 Coordinator 初始化读取 |

以上文件相对 `/opt/adx/config`。私钥和 API Key 权限设为 0600，目录设为 0700，并允许对应服务用户读取。部署环境可用 `openssl x509 -in component.pem -outform DER -out component.der` 从叶证书生成 DER；`peers` 映射检查叶证书字节，因此只更新 PEM 不足以完成内部身份轮换。`node:node-1` 必须与 adxlet 的 `node_id` 一致。

> 多节点部署时，`peers` 映射必须由 Manager/Platform 为每个节点生成全量 `node:<id>` → DER，并随证书轮换一起更新；ADX 只消费该映射，不会在运行时推断缺失节点。启动前应确认映射覆盖所有节点，否则跨节点调用会在 `Peers::authenticate` 返回 `permission_denied`。

**节点级身份与升级影响**：本期 mTLS 的 `peers` 只证明调用方持有某个节点证书，不区分节点内的组件；任一 `Node(_)` 身份都会通过组件角色检查，服务端随后按请求上下文授权。这是“节点级身份、不做按组件授权”的设计取舍；从按组件证书升级到共享节点证书时，信任边界会相应变化，需在升级评审中确认。节点失陷不在本期威胁模型内；若需要进程级隔离，必须为 Coordinator-only RPC 保留独立身份或给 session 加签名，不能把节点级证书当作组件授权。


用密码学随机数生成初始管理员 API Key 并写入受保护文件。配置只引用路径。Coordinator 保存摘要；用管理员接口创建租户密钥，见 [API Key 管理](../testing/api-key-management.md)。正常业务客户端使用租户密钥。

服务启动并就绪后，可通过以下管理请求生成后续 SDK 示例使用的租户密钥。此脚本只写受保护文件，不输出明文密钥：

```python
import json, os, ssl, urllib.request
from pathlib import Path

request = urllib.request.Request(
    'https://localhost:8443/api/admin/v1/keys',
    data=json.dumps({'tenantId': 'example'}).encode(), method='POST',
    headers={'Content-Type': 'application/json',
             'Authorization': 'Bearer ' + Path('/opt/adx/config/secrets/admin-key').read_text().strip()},
)
context = ssl.create_default_context(cafile='/opt/adx/config/tls/public-ca.pem')
with urllib.request.urlopen(request, context=context, timeout=30) as response:
    credential = json.load(response)
fd = os.open('/opt/adx/config/secrets/tenant-key', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, 'w') as output:
    output.write(credential['apiKey'])
```

## 校验、启动和业务就绪

```sh
sudo adxctl validate
sudo adxctl render --output /opt/adx/run/config-review
sudo adxctl run
# 另一个终端
sudo adxctl status
```

CLI 为 API Server 注入共享 Redis 地址和 namespace，发现轮询间隔 `config.discovery.poll_seconds` 默认 5 秒，可配置为 1–86400 秒。adxlet 的发现配置采用自身协议，由 CLI 分别生成。

`validate` 校验部署结构和 CLI 约束；TLS 文件内容、组件字段、sandboxd 和网络连通性由组件启动与真实请求检查。sandboxd 可以晚于 supervisor 启动：adxlet 会保持存活并重复等待后端就绪，在此期间不会向 Coordinator 注册或接收新实例；配置错误仍会使进程退出。`render` 的输出目录必须尚不存在；生成目录 0700、文件 0600，可能包含 Redis 连接凭证，不应上传为公开日志。`run`/`start` 都在前台运行 supervisor，systemd 或 Pod 可直接托管该进程。

状态输出中的 PID 不能代替业务就绪。通过公共 SDK 创建一个小实例、执行命令后显式删除，检查完整调用链：

```sh
python3 -m venv /opt/adx-client
/opt/adx-client/bin/python -m pip install /opt/adx/current/sdk/*.whl
# 使用 /opt/adx-client/bin/python 运行下面的SDK示例
```

```python
import os
from pathlib import Path
from adx_environment import ConnectionConfig, Environment

os.environ['SSL_CERT_FILE'] = '/opt/adx/config/tls/public-ca.pem'  # 对外证书的签发 CA
connection = ConnectionConfig(
    server_address='localhost:8443',
    token=Path('/opt/adx/config/secrets/tenant-key').read_text().strip(),
    use_tls=True, verify_tls=True,
)
environment = Environment(image='YOUR_EXECD_IMAGE', runtime='runc', cpu=250, memory=256,
                  idle_timeout=0, connection=connection, create_timeout=120)
try:
    result = environment.commands.run('printf ready')
    assert result.exit_code == 0 and result.stdout == 'ready'
finally:
    try:
        environment.kill()
    finally:
        environment.close()
```

先安装包内 `sdk/` 下的 wheel。暂停/恢复需使用支持 checkpoint 的后端并准备制品目录或对象存储，不能用 runc 的基础创建验收替代，见 [快照与存储](../testing/snapshot-storage.md)。每个 `adxlet` 默认同时处理 100 个生命周期 Checkpoint，可在节点配置中按快照大小和磁盘能力通过 `max_concurrent_checkpoints` 限制。组件日志位于部署的 `state_dir/logs/`；就绪失败优先检查证书、Redis、资源源、sandboxd、Execd 与 Relay 绑定。

SDK 中的 runtime 及资源数值应与已准备的 sandboxd 后端匹配。例如 Firecracker 验收使用 `runtime='firecracker', cpu=1000, memory=512`；部署配置的角色、身份和内部调用链无需因此更换。

## 更新与停止

配置和证书在进程启动时读取。更新证书时，同步更新引用它的 `peers` DER 文件和必要的 CA，再按部署维护流程重启相关组件。本期没有 `adxctl restart` 子命令，也不提供证书热重载或无中断轮换保证。`ADX_DATA_PLANE_INGRESS_PLAIN_BIND` 默认收敛到 `127.0.0.1:8080`；`ADX_DATA_PLANE_INGRESS_TLS_BIND` 的**代码级默认值**是 `127.0.0.1:8443`，未设置 `ADX_DATA_PLANE_INGRESS_LISTENERS` 时 Ingress 会在该回环地址启动 TLS 能力监听并强制加载证书。**内置 standalone/standalone-external-redis/ingress-api 模板**显式配置 `ADX_DATA_PLANE_INGRESS_TLS_BIND=0.0.0.0:8443`，以兼容 AKernel 等容器的 bridge 端口映射；使用这些模板时监听在所有网卡，属于需在部署报告或 `up` 输出登记并评估防火墙/安全组的显式选择。升级评审必须确认 AKernel 等下游是否依赖该模板的 `0.0.0.0:8443` 取值；如不需要对外监听，应在下游显式覆盖为回环。

`shutdown_mode` 默认为 `preserve`：无参数 `adxctl stop` 和 supervisor 的 SIGTERM/SIGINT 跳过 Env drain，正常停止受管进程。adxlet 收到停止信号后关闭新准入，在内嵌 Relay 排水期间继续心跳和运行时控制，排水完成后退出，不主动注销节点。需要删除本机实例时显式选择 `drain`，先清理本机资源并提交删除结果，再退出服务。资源已清理且提交返回 `NotFound` 时，按记录已不存在处理，继续清理其余实例；资源清理失败或其他提交错误仍会使 drain 失败。`stop --mode preserve|drain` 只覆盖单次停止；信号退出始终使用启动时加载的配置。仅重启 adxlet 的维护可使用 preserve，前提是后端执行仍存活、节点 ID 和 RPC/Relay 地址保持不变，并在心跳期限内经 Coordinator 的 GetSession 校验接续会话，随后等待权威对账和路由同步。证书变更仍须满足身份信任校验；preserve 不延长心跳期限，超时或后端停止后不能保证接续。Coordinator 不可用时，adxlet 重启只能观察实际实例，需等待 Coordinator 对账后恢复生命周期操作；preserve 本身不保证恢复结果。

Kubernetes 同样在 Pod 内运行进程，但部署与验收应使用独立的 [K8s 驱动](../../build/e2e/kubernetes/README.md)；其 namespace、镜像身份、用例结果与清理记录单独保存。

### 策略访问与存储 schema

控制目录的共享 `header` 使用 schema 1/2 围栏：不含托管访问状态时保持 schema 1，新旧 Coordinator 可读写普通环境；首次持久化策略发布或 policy-access 托管环境时在同一写入中升级到 schema 2，旧 Coordinator 会拒绝继续操作该目录。启用策略访问前必须升级全部 Coordinator 副本，混部期间旧副本不得处理带 `policyAccess` 的创建或策略发布。带托管数据后禁止回退旧版本；schema 2 不自动降级，需要回退时使用启用前的一致存储快照恢复。

## Failed 记录保留

Coordinator 服务配置 `failed_retention_seconds` 默认为 600 秒，必须大于零。终态 Failed 在保留期后自动清理。普通实例的路由和受管出站配置确认撤销后可提前归还预留，物理停止由既有对账继续确认。正在重启或恢复的实例沿用各自的生命周期。具体契约见 [Failed Environment GC](../testing/failed-environment-gc.md)。

Coordinator 的 `node_retention_seconds` 默认 1800 秒，控制已失联且无 Environment
引用的节点注册保留期，必须大于零。显式 drain 后的优雅停止通过会话校验的 `UnregisterNode` 主动下线，
排空节点无需等待该保留期。仍有执行/恢复引用时保留必要上下文，待对象退役后清理。
具体边界见 [离线节点退役与主动注销](../testing/recovery-discovery.md#离线节点退役与主动注销)。
