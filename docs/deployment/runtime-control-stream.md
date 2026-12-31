# 部署 Execd 主动控制流

在节点的 adxlet 服务配置中增加：

```yaml
runtime_control:
  auth_mode: token
  listen: 10.231.16.1:19003
  advertised_address: http://10.231.16.1:19003
```

上述地址是示例，应替换为**运行环境内可以访问的本节点 IPv4 地址**。当前固定 sandboxd 的网络策略使用 IPv4 CIDR，控制地址不接受域名或 IPv6，配置校验会直接拒绝。`127.0.0.1` 在独立网络命名空间的运行环境内指向运行环境本身，不能用作普通 Runtime 的回连地址。Kubernetes 可使用节点 Pod IP 或实际可达的宿主地址；网络策略、路由和防火墙需要允许 Runtime 到该节点的 TCP 19003。端口可改，但 advertised_address 必须与实际监听和转发一致。

## 执行认证

默认使用 `token`。adxlet 为每次新执行生成独立的随机 Token，在调用后端前登记摘要，允许 Execd 在 Start 返回前完成认证并上报 Ready。节点无需配置或保存控制流主密钥。控制流凭证独立于管理员 API Key、Execd HTTP Token 和组件 mTLS 证书。

adxlet 自动注入 `ADX_RUNTIME_CONTROL_ADDRESS` 和 `ADX_RUNTIME_CONTROL_TOKEN`，忽略普通请求中的同名值。恢复和冷重启使用新凭证。已发布的 Running 执行在 adxlet 重启时通过 Coordinator 权威记录中的 SHA-256 摘要接管。仅写入本地降级日志的执行仍按原有日志恢复流程处理。

Token 模式下，Coordinator 启动恢复时将缺少摘要的旧 Running 记录标为 Failed，不发布路由，保留原执行的资源占用直至清理确认。仅启动恢复允许处理这种记录，正常上报 Running 必须携带摘要。此处理不会删除旧 Environment 或创建同名环境。

发布包在 `manifest.json` 中通过 `runtime_control: execution_token` 声明执行级凭证。配套的 AgentOS 部署脚本据此清理托管的旧节点密钥。adxlet 接受并忽略旧配置中的 `runtime_control.key_file`，不读取或创建该文件。新部署可以省略该字段。

### 可选的来源 IP 认证

仅在平台确认每次执行独占一个可信 IPv4、其他沙箱无法使用该地址、执行停止前不会提前释放、控制连接直达本节点且源地址保持不变时，才可设置 `auth_mode: source_ip`。代理、SNAT、共享网络身份或需要进程级身份的部署应保持 Token。该模式信任整个沙箱，不能区分其中的进程，也不提供传输加密。Conch 使用宿主可见的 CNI 地址，Supervisor 使用隔离网络地址。

新执行只注入控制地址，不注入控制 Token。节点等待后端返回地址，再验证已建立连接的对端。失败不会改用其他方式认证。接管沿用执行记录的模式。冷重启通常按节点配置选择，若继续使用历史版本的 Execd，只有上一执行已用来源 IP 且节点仍启用该模式时才免 Token。恢复和克隆重新分配身份、地址与凭证。仅在目标为 `source_ip` 且快照或恢复点记录了 Execd 的 `supports_source_ip_control` 能力时才使用来源 IP。旧快照或经旧写端重写而丢失能力的快照继续使用 Token。切换时更新 Execd 生效环境，历史快照内容不会被擦除。

1. 先升级全部 Coordinator 和可能接管的备机，再更新 adxlet 和运行时镜像中的 Execd。保留 Token 配置完成第一轮部署。旧 Coordinator 会把没有摘要的来源 IP 执行当作异常记录。
2. 确认发布包的 `manifest.json` 中 `runtime_control_auth_modes` 包含 `source_ip`，并核对实际镜像。旧包、缺失声明和旧 Execd 不满足新建执行的启用条件。旧版配置读取端可能忽略新字段。
3. 逐节点启用，检查启动日志和指标 `adxlet_runtime_control_auth_mode{mode="source_ip"} 1`。创建一个新环境，确认 Running 记录有合法 IP、`control_auth=source_ip` 且无 `control_token_hash`，检查 Execd 环境中没有控制 Token，并通过 SDK 执行命令和删除。该指标仅描述节点对新执行的配置。
4. 回退时先改回 Token，核对指标，排空或重新创建仍用来源 IP 的执行，再降级节点和 Coordinator。切换配置不会改写已有执行。严格禁用 Token 的部署须先清理缺少能力位的旧快照和恢复点，并排空仍绑定历史 Execd 的 Token 执行。

使用 Local rootfs 的旧 checkpoint 可能没有恢复校验信息。sandboxd 恢复时若 runsc 明确报告 EROFS superblock 不匹配，ADX 返回快照不兼容，保留原环境供调用方处理。普通超时和传输失败仍按原有错误语义处理。

使用 profile 配置时，可按 [`deployment-node-control-stream.yaml`](../../build/config/examples/deployment-node-control-stream.yaml) 写本节点配置：

```sh
export ADX_NODE_ID=node-a
export ADX_NODE_ADDRESS=192.168.10.179
export ADX_RUNTIME_CONTROL_ADDRESS=http://192.168.10.179:19003
adxctl validate --config /opt/adx/config/deployment.yaml
```

配置文件需要先保存到指定路径；`validate` 命令只校验，不部署服务。进程启动方式仍见 [adxctl](adxctl.md)。

`runtime_control` 是 adxlet 的必需配置，示例部署和 E2E 配置均启用。升级时须同时把支持主动控制流的 Execd 装入运行时 rootfs 或 bootstrap。节点缺少配置会在启动时返回明确错误。`metrics_interval_seconds` 默认为 15 秒，独立于心跳与数据对账的 `report_interval_seconds`。

就绪、checkpoint 协作和请求应答走专用双向 gRPC 流；HTTP 控制接口仍可用于独立诊断。网络限制下不能主动回连时应先修复地址与网络配置，启用流模式不会在失败后自动退回 HTTP 轮询。

Execd 在阻塞线程池打开 checkpoint handoff 文件，通过本次 prepare 新建的私有 Unix socket 通知单线程 I/O 调度器；该 socket 在发布 Prepared 前已消费并关闭，不带入快照。后续跨快照的 handoff 读取继续使用阻塞任务的结果通路。客户端断开不会取消已经接纳的准备操作；只有成功打开 handoff 后才发布 Prepared，读取到恢复结果后仍须校验执行身份并重新开放监听器。

正常权威核对从 Coordinator 缓存取得目录，只比较记录归属和版本。运行时清单接管在节点启动或会话恢复时执行。活动、退出、健康失败和 checkpoint 请求由事件及实例截止时间推进，资源采样不推进生命周期。

用户配置 deny-by-default 网络策略时，adxlet 保留到此节点 IPv4／控制 TCP 端口的系统规则，优先级为平台保留的最大值。创建和运行期策略更新均使用同一转换；stateless 策略也允许该端点的应答。其他目标、其他端口和用户 DNS 策略保持原限制。该例外不能由 SDK env 改写，仍需通过本次执行的控制流认证。

SDK 所需的 Execd HTTP 端口（50090）及用户声明的公开 TCP 端口也保留系统规则。Execd HTTP 端口在 stateful 和 stateless 模式均按运行环境本地端口匹配双向流量，避免运行期策略更新切换连接状态的 generation 后丢弃既有控制连接的回包。用户声明的公开端口在 stateful 模式放行入站并由连接跟踪处理应答；stateless 模式匹配双向流量。系统规则不移除用户的全网段拒绝规则。全封禁模式仍允许这些平台必需通路，因此它的含义是限制普通网络流量，而非关闭所有管理访问。

当 adxlet 与 sandboxd 共享网络命名空间时，优先监听 sandboxd 网桥的网关 IPv4，例如上述 `10.231.16.1:19003`；所属运行环境在同一子网内直接回连。节点先等待 sandboxd 就绪，再绑定该地址，随后开放准入。如果两个进程在不同网络命名空间，必须改用 adxlet 自身拥有、且运行环境可路由到的地址，不能绑定另一个命名空间的网桥。一个 backend 网络的多个运行环境共用此控制端点，身份仍按执行分别校验。


## 反向隧道与网络策略替换

adxlet 根据类型化执行选项 `execution.tunnel_http_port` 推导 WS 监听端口
（默认 HTTP 8766／WS 8765），该选项随执行记录持久化并传递。API 保留
`EXECD_TUNNEL_*` 环境变量；节点清除用户、profile 和节点环境映射中的原始值，
再根据执行选项生成监听变量。HTTP 监听器仅绑定运行环境内的 loopback，
不增加公开访问的 ACL 例外。

stateful 策略保留 WS 端口最高优先级的 TCP 入站规则，不增加按源端口放行的
出站规则。创建和运行期策略替换均拒绝反向隧道与 stateless 流量策略的组合，
因为后端无法将其返回路径例外限制为已建立连接。

策略替换会重置后端连接跟踪，可能中断已有 WS 连接。策略更新确认成功后，
持有隧道的 SDK 客户端在自己的事件循环上主动退役旧传输连接。现有重连循环
保留同一个 session 和可恢复请求状态，跳过旧连接的关闭握手和首次重连前的退避。
重连失败、对端断开和心跳超时仍按原策略退避。策略更新完成时，隧道可能尚未恢复，
应用请求可能需要重试。

其他客户端或原始 HTTP 发起的更新仍由现有应用心跳兜底发现，默认心跳间隔为
20 秒、pong 超时为 10 秒。standalone 回归要求持有隧道的客户端在 10 秒内恢复，
短于默认心跳间隔。

## Node-local network peers and optional sandboxd ceiling

The adxlet JSON configuration accepts `network_peer_aliases`, a mapping from traffic-domain selectors to node-local IPv4 CIDRs, for example `{"ingress.node.invalid":"10.88.4.1/32"}`. This mapping works without `network_baseline`: the destination node resolves a stored logical peer when creating, restoring or updating a sandboxd environment. It preserves the requested ports, protocol, direction, priority and DNS policy, and does not grant traffic by itself. An alias cannot be combined with another address or CIDR selector. The original Environment policy retains its logical peer, so a restored execution uses the destination node's mapping.

For selective HTTP egress (`access`), the adxlet configuration separately accepts optional `access_peer_cidrs`, a mapping from exact domain names to non-empty lists of stable IPv4 CIDRs (excluding `0.0.0.0/0`), for example `{"api.internal.example":["192.0.2.10/32"]}`. It is independent of `network_peer_aliases`, compares host names case-insensitively with an optional trailing dot, and rejects conflicting equivalent keys at startup. Under default ALLOW, matching Access targets retain their domain `PROXY` selectors and also receive priority-1 CIDR `PROXY` selectors so mandatory proxying does not depend on active sandbox DNS observations or TTLs (explicit DENY rules continue to win ties and higher priorities). Under default DENY, adxlet only decorates existing exact egress TCP permits for configured CIDRs and never synthesizes new allowances. Any CIDR `PROXY` selector that covers the node's runtime-control IP and port is rejected before sending the policy to sandboxd. The stored Environment spec and policy remain unchanged, so restored or migrated executions use the destination node's mapping.

The adxlet JSON configuration accepts optional `network_baseline: {"policy": ...}` using the native `adx_core::execution::NetworkPolicy` representation (PascalCase action/direction/protocol values and nested `peer` fields). Traffic must be stateful with both defaults `Deny`. Creation and network updates retain baseline deny rules, require explicit allow rules to fit the node ceiling in destination, direction, protocol, ports and priority, and deny user traffic when the requested policy is absent. DNS requests are deny by default and constrained by the node DNS ceiling. The ceiling describes maximum permissions; it does not grant its allow rules automatically.

`network_baseline.peer_aliases` optionally maps traffic-domain selectors to node-local IPv4 CIDRs, for example `{"ingress.node.invalid":"10.88.4.1/32"}`. An explicit request can use that logical domain as its traffic peer while its application connects to a separately supplied node address. The node resolves the alias before checking the same permission ceiling; direction, protocol, ports and priority remain constrained. Stored requests retain the logical peer, so restore uses the target node's mapping. Both alias maps compare DNS names case-insensitively and ignore a trailing dot. Equivalent keys must select the same CIDR; conflicting mappings fail validation. Alias resolution grants no DNS permission and an omitted request still grants no user traffic.

`platform_ingress_sources` optionally restricts Execd, probe and workload-port ingress exceptions to IPv4 CIDRs. It requires stateful traffic. The Execd control port has a bidirectional exception bounded by the configured CIDRs, so in-flight control replies survive policy replacement and conntrack cleanup. Published workload ports retain ingress-only exceptions and use connection state for replies. Runtime-control keeps its exact destination exception and per-execution authentication. These settings apply to sandboxd only and leave generic defaults unchanged when absent. Sandboxd receives no host port publications. They do not install host firewall rules or establish an IPv6 or layer-2 isolation boundary.
