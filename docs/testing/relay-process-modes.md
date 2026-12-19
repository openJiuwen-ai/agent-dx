# adxlet 与 Relay 进程模式

当前发布包默认共进程部署：`adx-apiserver` 内嵌 Ingress，`adxlet` 内嵌 Relay；同时提供 `adx-ingress` 和 `adx-relay`，供显式分进程部署。调试用 `adx-data-plane-forward` 不随包发布。

`gateway::node::RelayService` 统一持有数据监听、健康监听、绑定控制服务和连接任务。`adx-relay` 直接托管该服务；adxlet 通过 `proxy_mode` 选择是否在本进程托管它。

## 共进程（默认）

adxlet 省略 `proxy_mode` 或设置 `"proxy_mode": "embedded"` 时，在本进程托管 Relay。统一部署配置只保留 `adxlet` 服务，Relay 的 `ADX_DATA_PLANE_*` 环境配置放入该服务的 `env`。

```yaml
services:
  - id: adxlet
    role: adxlet
    config:
      proxy_socket: /opt/adx/run/node/route.sock
    env:
      ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR: /opt/adx/run/node
      ADX_DATA_PLANE_RELAY_BIND: 0.0.0.0:8443
      ADX_DATA_PLANE_RELAY_HEALTH_BIND: 127.0.0.1:18443
      ADX_DATA_PLANE_ALLOWED_INGRESS_CIDRS: 10.0.0.0/8
      ADX_DATA_PLANE_ALLOWED_TARGET_CIDRS: 10.0.0.0/8
```

## 分进程（显式选择）

adxlet 必须设置 `"proxy_mode": "standalone"`，部署配置同时包含 `adxlet` 和 `relay` 两个服务。Proxy 的环境配置放在 `relay.env`；adxlet 的 `proxy_socket` 指向相应目录下的 `route.sock`。独立二进制仍复用同一个 `RelayService`，用于需要独立故障域或资源隔离的部署。

这是组合方式的配置片段。部署仍需补齐 Coordinator 发现、证书、sandboxd、Execd、资源源和实际网络范围。需要 mTLS 的环境继续配置 Relay 服务端证书、私钥和 Ingress 客户端 CA。

CLI 校验共进程的 `proxy_socket` 与控制目录一致，并拒绝同一部署中的多个服务拥有同一个 Proxy 控制 socket。

两种模式都使用同一套受保护 UDS 绑定协议和完整同步逻辑；当前共进程模式仍走 UDS，没有另外实现一套进程内状态副本。数据请求直接由 Proxy 服务处理，不进入 Environment 生命周期队列。共进程模式共享进程与 Tokio 执行器；需要独立资源隔离时使用分进程部署。

## Egress 数据面的托管

Relay 同时托管本节点的 Egress 数据面（`gateway/egress`，crate `adx-egress`）。adxlet 与数据面之间只有一条通道：节点本地的 `egress_control` 契约（`platform/api/proto/egress_control.proto`），经 UDS 上的控制 socket 通信。共进程模式下数据面就在 adxlet 所在进程内，同样只走这条契约，没有进程内函数调用。

数据面不连接 Coordinator，也不持有策略、凭据或审计状态。每个 Environment 的访问配置是创建请求体 `access` 字段里的静态规则（见 `adx_core::access_control`），随 Environment 记录持久化，在 Environment 整个生命周期内不变化，checkpoint/暂停后恢复时随记录一起恢复。adxlet 在运行时启动前经契约把该配置安装到数据面；未受管的 Environment（记录没有 `access`）只把来源登记为未受管。暂停时数据面条目随运行时清理，持久化记录保留并在恢复时重新安装为该节点的运行时绑定；删除、重启替换或运行时释放时经契约释放对应条目。从快照创建或 Fork 的 Environment 不自动继承源 Environment 的访问规则和头值，只有创建请求显式携带 `access` 才带入。

规则中的 `setRequestHeaders` 头值属于凭据。Coordinator 写入控制记录及 adxlet 写入本地日志前，头值以 AES-256-GCM 密封（`adx-enc:v1:`）；进程从 `access_encryption_key_file` 加载平台密钥（32 字节原始值或 64 位十六进制，去除首尾 ASCII 空白，不得全零），Coordinator 与所有可能承载访问受管 Environment 的 adxlet 必须配置同一密钥。配置了无法读取或无效的密钥文件时进程启动失败；未配置密钥时，创建带 `setRequestHeaders` 的规则被拒绝，读取含密封头值的持久化记录也会失败关闭。日志、错误、审计、快照和删除凭据摘要都不包含头值，仅保留头名或脱敏后的 JSON。

adxlet 配置的 `egress` 节决定本节点是否有数据面。没有 `egress` 节的节点没有数据面：访问受管（access-managed）的 Environment 不能在该节点启动或恢复，未受管的 Environment 不受影响。

| 键 | 共进程 | 分进程 | 含义 |
| --- | --- | --- | --- |
| `control_socket` | 可选 | 可选 | `egress_control` 控制 socket 路径。缺省为 `proxy_socket` 同目录下的 `egress-control.sock`；`adx-relay` 一侧的缺省值是其 `ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR` 下的同名文件，两个目录相同时两侧一致。 |
| `endpoint` | 必填 | 不允许（由 `adx-relay` 的 `ADX_EGRESS_ENDPOINT` 提供） | 数据面前门（front door）的监听地址，必须是通配地址（`0.0.0.0:<端口>`）：节点级引流把沙箱连接投递到沙箱网桥的主地址，不能是节点 Pod 的某一个地址。 |
| `sandbox_cidr` | 必填 | 不允许（由 `adx-relay` 的 `ADX_EGRESS_SANDBOX_CIDR` 提供） | 节点级引流的沙箱地址范围（IPv4 CIDR），即 sandboxd 为沙箱分配地址所用的范围。该范围内发出的全部 TCP 连接被重定向到数据面前门。 |
| `internal_endpoints` | 可选 | 不允许（由 `adx-relay` 的 `ADX_EGRESS_INTERNAL_ENDPOINTS` 提供） | 不经裁决、原样转发的节点内部端点列表。 |
| `maintenance_interval_seconds` | 可选，缺省 10 | 不允许（`ADX_EGRESS_MAINTENANCE_INTERVAL_SECONDS`） | 节点级引流维护周期。 |
| `head_read_timeout_seconds` | 可选，缺省 10 | 不允许（`ADX_EGRESS_HEAD_READ_TIMEOUT_SECONDS`） | 受管连接的请求头读取上限；复用连接上的每个后续请求同样受此上限约束。首个请求头超时返回 `408 FIRST_PACKET_TIMEOUT`；复用连接空闲且未收到部分请求头字节时超时直接关闭连接，不发送响应。 |
| `diversion_failure_threshold` / `diversion_failure_seconds` | 可选，缺省 3 / 30 | 不允许（同名 `ADX_EGRESS_*` 环境变量） | 关闭引流健康门槛的连续失败次数与持续时长。 |
| `verified_credential_upstreams` | 可选，缺省空 | 不允许（由 `ADX_EGRESS_VERIFIED_CREDENTIAL_UPSTREAMS` 提供，逗号分隔） | 允许接收配置请求头的上游列表，每项为精确域名加端口（`host:port`）。列表声明平台能验证上游身份、链路已加密且上游不回显凭据；不在列表中的上游收到带配置头的请求时在连接上游之前拒绝。 |

共进程模式的配置片段：

```yaml
services:
  - id: adxlet
    role: adxlet
    config:
      proxy_socket: /opt/adx/run/node/route.sock
      egress:
        endpoint: 0.0.0.0:19004
        sandbox_cidr: 10.233.16.0/20
        internal_endpoints:
          - 10.0.0.9:14317
    env:
      ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR: /opt/adx/run/node
```

分进程模式下，adxlet 的 `egress` 节只保留上表中节点进程自己的键，数据面配置写入 `relay` 服务的环境变量：

```yaml
services:
  - id: adxlet
    role: adxlet
    config:
      proxy_mode: standalone
      proxy_socket: /opt/adx/run/route.sock
      egress: {}
  - id: relay
    role: relay
    env:
      ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR: /opt/adx/run
      ADX_EGRESS_ENDPOINT: 0.0.0.0:19004
      ADX_EGRESS_SANDBOX_CIDR: 10.233.16.0/20
      ADX_EGRESS_INTERNAL_ENDPOINTS: 10.0.0.9:14317
```

以上只列出与 Egress 相关的键，其余配置与上文两种模式的片段相同。分进程模式下，承载数据面的 `adx-relay` 必须运行在沙箱所在的节点上，并持有修改该节点网络配置的权限；共进程模式下承载数据面的是 adxlet 自己。

### 内联访问规则与请求头

`access` 省略表示未受管；`access: {}`（`inlinePolicy` 为空）表示受管默认拒绝。显式 `inlinePolicy` 携带 1 到 100 条规则，每条规则按当前请求的 `scheme`（固定 `http`）、精确域名 `host`、端口（缺省 80）、可选 `method` 和可选 `pathExact`（不含查询串）匹配，头值可选的 `setRequestHeaders` 在命中后写入。规则必须互不重叠，或重叠但头设置完全相同；否则创建请求被拒绝。请求头的控制头（如 `Host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`Upgrade`）不得配置，头名按大小写不敏感去重，值必须为非空、非纯空白且不含换行的可见 ASCII。

数据面对受管连接的请求逐条裁决，网络层 ACL 仍先于数据面生效且规则不能放宽 ACL：

- 匹配前确认请求的 Host（大小写不敏感）和端口与连接的真实目的地址一致；`Host` 端口缺省为 80，必须等于目的端口。随后解析 Host，原始目的 IP 必须是解析结果之一。任一检查失败返回 `403 egress denied`。
- 命中规则且带有非空 `setRequestHeaders` 时，请求只转发到 `verified_credential_upstreams` 中列出的同一 `host:port`；否则返回 `403 egress denied` 且不连接上游。Host 匹配或目标位于内网不能替代该确认。
- 写头时删除请求中与配置头同名的所有项（大小写不敏感），追加单个配置值；同时移除请求中的 `Connection` 头，并在发往上游的独立连接上写入 `Connection: close`。未配置的其他业务头保持不变。写入后的头只在发往上游的请求中出现，不回显给 Guest。头合成或校验失败时返回 `403 egress denied`，不发送请求，也不使用 Guest 原始认证头兜底。
- 每条受管客户端连接可复用并依次处理多个 HTTP/1.1 请求（包括管线化到达的后续请求），但每个请求都独立重新解析、核对当前来源映射、按当前有效规则裁决，并重新检查 Host、端口、解析地址和已验证上游后合成请求头；不沿用前一请求的授权、头值或上游连接。请求体按 `Content-Length` 精确转发，属于下一请求的字节保留在连接缓冲中；每个请求使用独立上游连接。上游响应按 `Content-Length`、`chunked` 以及 HEAD/204/304 无响应体规则确定边界，转发时移除 `Connection`、`Keep-Alive`、`Proxy-Connection`、`Upgrade` 及 `Connection` 指定的 hop-by-hop 头；客户端请求 `Connection: close` 或无响应体边界（close-delimited）的响应在应答完成后关闭客户端连接，其余情况保持客户端连接供下一请求复用。拒绝请求后关闭连接。HTTP/1.0、非法方法、协议升级（`Upgrade`/`Connection: upgrade`）和 `Transfer-Encoding` 请求均失败关闭；CONNECT 方法返回 `501 HTTP_METHOD_UNSUPPORTED`，协议升级返回 `501 HTTP_UPGRADE_UNSUPPORTED`，`Transfer-Encoding` 返回 `501 HTTP_TRANSFER_ENCODING_UNSUPPORTED`，非法 Host 或 Content-Length 返回 `400`；上游响应带不支持的 `Transfer-Encoding`、同时带 `Transfer-Encoding` 与 `Content-Length`、101 升级或畸形 framing 时也失败关闭并关闭连接；TLS 握手返回 `502 HTTPS_UNSUPPORTED`（首版不解密 HTTPS，也不支持 UDP，UDP 与 IPv6 仍由网络层处理）。
- 允许请求记录 `egress_access_allowed`，包含 `environment_id`、`policy_revision`（当前为 1）、`rule_index`（从 0 开始的提交顺序）和配置头名列表 `header_names`；拒绝记录 `egress_access_denied`，包含同样的 Environment／版本字段及原因（`rule_denied`、`source_mapping_changed`、`host_port_mismatch`、`credential_upstream_unverified`、`host_unresolved`、`destination_mismatch`、`header_set_failed`）。两类日志都不包含头值。

内联访问只在公共监听和内部 RPC 均已加密时启用：Adxlet 仅在配置了 Egress 且 `tls.mode` 为 `mtls` 时向 Coordinator 注册保留标签 `ADX_INLINE_ACCESS=v1`，调度器只把访问受管 Environment 放到带该标签的节点，且不把 `access` 请求与其他环境聚合。Coordinator 的 `GetCapabilities` 与 API Server 的 `/api/environment/v1/capabilities` 仅在传输加密时报告 `inline-access-v1`；API Server 或 Coordinator 任一环节使用明文（`loopback_http`、`allow_http_credentials`、`internal_security: network` 或节点 `tls.mode: network`）时，携带 `access` 的创建请求失败关闭，不静默丢弃字段。只有具有内联授权权限的调用方（管理员凭据）可以配置内联访问。

### 节点级统一引流

沙箱的出站 TCP 流量只经数据面离开节点。数据面绑定时，用节点上的 `iptables` 程序（与 sandboxd 使用同一个程序）在节点的 `nat` 表写入一条规则：

```text
nat PREROUTING 首位：        -j ADX-EGRESS-DIVERSION
nat ADX-EGRESS-DIVERSION：   -s <sandbox_cidr> -p tcp -j REDIRECT --to-ports <前门端口>
```

这条规则属于节点状态，不属于某个沙箱：它对节点上的每个沙箱一视同仁，沙箱启动不安装任何规则，沙箱删除也不移除任何规则，sandboxd 不做任何修改。被引流的连接如何处理由数据面决定：

- 访问受管沙箱的连接按已安装的静态规则逐请求裁决，只支持明文 HTTP/1.x；受管客户端连接可复用，每个请求重新核对来源映射、裁决、检查目的地址并合成请求头，响应 framing 允许时保持客户端连接，客户端请求 `Connection: close`、close-delimited 响应、拒绝或失败时关闭连接。未命中规则或任一步校验失败返回 `403 egress denied`；来源映射在连接期间变更返回 `403 source_mapping_changed`。TLS 握手（ClientHello）一律失败关闭，返回 `502 HTTPS_UNSUPPORTED`，不支持 HTTPS；不是可解析 HTTP 请求的报文返回 `501 PROTOCOL_UNIDENTIFIED`，首个请求头等待超时返回 `408 FIRST_PACKET_TIMEOUT`，复用连接空闲超时直接关闭连接；上游不可达返回 `502 upstream unreachable`。
- 来源未登记的连接在读到任何字节之前拒绝（HTTP 451）；来源登记为未受管的连接按原始目的地双向透明转发——不解析内容、不注入凭据；来源随后被登记为受管时，该来源的活跃透明连接立即关闭，其他来源不受影响；
- 目的地址是节点内部端点的连接不经裁决，原样转发。内部端点按沙箱拨号时使用的地址填写：引流位于节点地址转换规则的首位，数据面看到的目的地址先于节点上其他地址转换的结果。

规则的维护方式：

- 规则在前门开始监听之后、控制 socket 接受第一个动作之前写入。adxlet 在向 Coordinator 注册之前经契约向数据面询问已写入的规则（`GetDiversionState`），得到答复后才注册，因此引流未确认的节点不会接收沙箱创建请求。
- 数据面服务期间，每个维护周期（`maintenance_interval_seconds` / `ADX_EGRESS_MAINTENANCE_INTERVAL_SECONDS`，缺省 10 秒）先重装规则，再确认规则在位：被其他方移除的规则恢复；被其他方插到跳转前面的规则，在跳转移回首位后退到跳转之后。确认结论为三态裁决（`InPlace`／`Missing`（规则不在）／`Unknown`（探测本身无应答）），连续失败达到 `ADX_EGRESS_DIVERSION_FAILURE_THRESHOLD`（缺省 3）次且持续 `ADX_EGRESS_DIVERSION_FAILURE_SECONDS`（缺省 30 秒）后关闭健康门槛；门槛状态随 `GetDiversionState` 上报，节点侧据此关闭新准入（见[节点生命周期](node-lifecycle.md)）。首个重新确认成功的周期即刻重开门槛。
- 规则不会被移除。数据面不在运行期间（例如承载它的进程正在重启），被引流的沙箱连接被拒绝，不会直接离开节点；数据面重新启动时沿用已有规则，地址范围或端口变化时替换。
- 只引流 TCP。沙箱的 UDP 流量（如 DNS 查询）不经过数据面。

访问受管沙箱的启动顺序：adxlet 在运行时进入就绪前经契约安装该 Environment 的静态访问配置（`InstallEgress`），数据面确认安装完成后运行时才进入就绪。数据面不可达时，访问受管 Environment 的启动和恢复失败，运行时不会被启动。暂停时释放数据面条目但保留持久化访问配置，恢复时重新安装并确认；删除时释放条目并停止注入。未受管 Environment 的启动同样经契约把来源登记为未受管（`NoteEgressUnmanaged`），但登记不依赖数据面可达：数据面不可达时启动照常完成，登记挂起，由后续重放补齐；它的出站连接被引流到数据面后按原始目的地透明转发。

数据面的状态由 adxlet 重建。数据面进程重启后不持有任何条目，条目里的静态配置来自持久化的 Environment 记录：adxlet 记录自己已安装且尚未释放的运行时绑定，周期性健康采样发现引流健康后，把这些绑定按记录里的 `spec.access` 重新经契约登记到数据面，数据面据此恢复裁决。

## 生命周期边界

- 监听绑定完成后，Proxy 的实例绑定准入仍保持关闭。adxlet 完成权威目录对账和全量绑定同步，才能开放已有实例流量。
- adxlet 共进程重启会同时重启 Proxy。既有 sandboxd 实例由部署环境托管，不随该进程退出；新 Proxy 在重新同步前拒绝旧缓存流量。
- Proxy 内部控制或健康服务异常退出会结束其服务，由 adxlet 报错退出并交给 supervisor 重启，避免控制服务已停而数据监听继续接收请求。
- 正常退出先关闭 adxlet 的新分配与本地创建准入，Relay 停止新流量并按配置等待活跃流排空。排水期间持续运行原有心跳与运行时控制服务，完成后停止服务；preserve 不主动注销节点。CLI 默认使用 `preserve`，以 SIGUSR1 向 adxlet 传递本次意图，不因退出删除 Environment 或注销节点；显式 `stop --mode drain` 先通过 adxlet 清理本机实例，之后停止服务。

## 验证

`gateway/tests/node_service.rs` 使用真实监听和 UDS，验证初始绑定未就绪、服务停止后 TCP 监听和已建立控制连接都关闭。`out/ci/stage-6/composition-tests.log` 中 adxlet、Gateway、CLI 共157项测试通过，Clippy 通过。CLI 的 socket 归属校验随后通过8项测试与 Clippy。

`out/ci/pause-resume/fc-r12/evidence/` 记录 package-v10 的真实共进程 Firecracker/S3 验收：公共 SDK 10项全部通过，计数从93恢复到215、PID保持16，覆盖 adxlet 重启、Coordinator 失联时本地记录与补写、资源采集失效和最终清理。`deployment-final.json` 从实际运行配置导出并只保留非敏感字段，确认进程角色只有 redis/coordinator/node1/api/ingress，node1 为 embedded；早期 `deployment-node1.json` 是配置变更前的副本，不作为最终部署证据。

这证明两种进程模式均已接通；密钥管理与完整部署示例已另行验收，见 [部署报告](2026-09-16-installed-example.md)；配置/证书更新通过重启组件应用，热重载后置。

2026-09-16更新：最新package-v11在Lima r14再次通过10项共进程FC/S3验收，并覆盖SDK指定节点；证据位于 `out/ci/pause-resume/fc-r14/evidence/`。

2026-09-20更新：`embedded` 已改为 adxlet 和统一部署的默认值。当前源码重新打包后，本地Docker双节点八组公开SDK验收全部通过；`deployment-node1.json` 和 `deployment-node2.json` 均显示每节点只有一个 `adxlet`、没有独立 `relay`。两节点 Proxy `/metrics` 均报告 ready=1，CONNECT错误为0；结果、JUnit和清理检查均通过，证据位于 `out/ci/local-e2e-embedded-default-20260920/`。

`platform/adxlet/tests/egress_assembly.rs` 验证 Egress 数据面的托管，共4项。测试装置只有一个进程：数据面按共进程方式从节点配置的 `egress` 节装配，经控制 socket 提供服务；节点控制平面通过 `egress_control` 客户端驱动它。覆盖的行为：服务中的数据面确认引流范围与端口并上报健康；静态配置经契约安装、替换、按 Environment／重启绑定／运行时释放，缺少沙箱地址时返回不可用；未受管登记与非法配置的错误类别保持不变；分进程配置只接受控制 socket 并拒绝数据面键。该装置不构成分进程部署、多机或 Kubernetes 环境下的验证。

`gateway/egress/src/egress_diversion.rs` 的单元测试用 `iptables` 替身验证节点级引流规则：全新节点上的安装、已有规则保持不动、端口变化后的替换、被清空后的恢复、`iptables` 无法运行或拒绝时的失败、维护期间的重新写入，以及跳转失去首位后被移回。另有一项默认忽略的测试用真实的 `iptables` 程序在独立的网络命名空间里验证同一组行为，运行它需要 root 和 `unshare`，由环境变量 `ADX_EGRESS_DIVERSION_TEST_IPTABLES` 指定程序。
