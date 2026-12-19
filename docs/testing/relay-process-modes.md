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

仅在 Linux runsc 节点开启。sandboxd 配置 `nat_backend = "bpfnat"`、
`enable_network_acl = true`、`selective_egress_port = 19004`。由 sandboxd 独占 TC、
nftables TPROXY 和策略路由，Relay 不安装 REDIRECT。先排空旧实验节点并清理旧引流规则。
Relay 需要能设置 IP_TRANSPARENT；监听端口只允许经 TPROXY 投递，禁止对外发布。

共进程示例（adxlet 配置节选）：

```yaml
egress:
  endpoint: 0.0.0.0:19004
network_peer_aliases:
  model.example.test: 192.0.2.2/32
runtime_control:
  listen: 0.0.0.0:19003
  advertised_address: http://10.88.0.1:19003
  key_file: /opt/adx/data/runtime-control-key
```

分进程的 adxlet 只配置 `egress: {}` 或指定 `control_socket`。Relay 配置
`ADX_EGRESS_ENDPOINT=0.0.0.0:19004`，`ADX_EGRESS_INTERNAL_ENDPOINTS=10.88.0.1:19003`；
`ADX_EGRESS_CONTROL_SOCKET` 默认是 Relay 控制目录下的 `egress-control.sock`。
控制地址必须与 Execd 看见的 advertised 地址一致。内部端点只登记节点专用地址和端口。

### 内联访问规则与请求头

- 省略 Access：完全沿用原网络策略，未配置网络时不创建策略，不登记普通来源。
- 指定 Access：限定 1～100 条 HTTP 规则，首版仅覆盖平台保证所有地址固定为单个 IPv4
  的服务，域名和地址必须与节点解析一致。该地址和端口只能承载 HTTP/1.1。
  不要为轮转域名、混合协议、存在未覆盖 IPv6 路径的服务配置此能力。
  别名是节点级配置，沿用原来的 ACL 别名解析；不得拿动态 DNS 记录充当静态授权。
- 无显式 ACL 且没有基线时，用双向默认 ALLOW 的有状态 V2 策略保留普通 IPv4 出口。
  显式策略及节点基线照常生效。默认 ALLOW 仅对精确目标加最低优先级 PROXY；
  同优先级 DENY 优先。默认 DENY 只标注原有精确 ALLOW，不自动授权。
  无法等价表示的组合（无状态、同端口动态域名规则、默认拒绝下的宽泛许可等）明确报错。
  创建、恢复、更新或清空 NetworkPolicy 用同一转换；派生规则不写回原始 spec。
- Execd 回连：节点单独生成精确 TCP 出站 PROXY 规则，Relay 根据原目的 IP 和端口先转发
  控制流，再由 Runtime Control 认证。入口、公开端口和隧道不按业务目标引流。
- 业务连接：用 TPROXY socket 本地地址取原目的，检查来源、Host 端口和节点解析结果，
  只拨原 IP:端口。共享地址上的其它合法 HTTP Host 不注入；命中目标但方法或路径
  不符则拒绝。Keep-Alive 逐请求裁决。HTTPS、CONNECT、协议升级不支持，不降级。
  Header 为普通配置，可能随环境记录持久化，禁止填写秘密。此功能不提供凭据托管。
- 原网络行为的边界：启用前对照验证宿主机服务、桥内通信、DNS、入站和非 IPv4 路径。
  sandboxd 仍执行其本机和桥内保护，不能假定所有地址等同于未装 ACL 时的路径。
  只在满足上述网络条件且使用配套 sandboxd 版本的节点配置本功能。
- `GetDiversionState` 报告监听实例和端口。adxlet 结合 runsc 能力上报调度标签，
  Relay 重启后重放仍在使用的受管绑定。未登记来源拒绝，普通环境不经此监听。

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

选择性引流验证：`egress_control`、`egress_assembly` 和 `egress_host` 覆盖控制契约。
真实验收另需配套 Linux sandboxd、runsc、管理 SDK 和能记录请求的独立 HTTP 上游。
不要以进程内测试代替实际 TC/TPROXY 的验证。按以下顺序验收（示例地址见上文）：

1. 在独立网络命名空间的 192.0.2.2:18080、18081 启动 HTTP 回显服务，记录 Host、
   请求路径及 X-ADX-Test。节点和沙箱的 model.example.test、docs.example.test 都解析到此地址。
2. 用 SDK 创建 runsc 环境，只给 model.example.test:18080 的 GET /ok 配置
   `X-ADX-Test: verified`。不传 NetworkPolicy。应能从 Execd 执行命令。
3. 同一 HTTP/1.1 连接依次发 model /ok、docs /again、model /rejected。
   预期为 200（带标记）、200（无标记）、403（未到上游）。18081 普通访问不带标记。
4. 在线添加优先级 1 的出站 TCP DENY 到 192.0.2.2/32:18080，确认上游无请求。
   改为默认 DENY 加 18080 精确许可后，/ok 恢复注入，18081 不通。清空 ACL 后，
   /ok 仍注入，18081 恢复。另建无 Access 的环境，对照同一端点均无标记。
