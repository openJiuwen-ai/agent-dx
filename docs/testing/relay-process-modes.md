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

在 Linux 上按请求的 runtime 检查 sandboxd 的 `selective_egress_v1`。sandboxd 配置 `nat_backend = "bpfnat"` 或 `"iptables"`、
`enable_network_acl = true`、`selective_egress_port = 19004`。由 sandboxd 管理相应后端的流量标记、
nftables TPROXY 和策略路由，Relay 不安装 REDIRECT。先排空旧实验节点并清理旧引流规则。
Relay 需要能设置 IP_TRANSPARENT；监听端口只允许经 TPROXY 投递，禁止对外发布。

共进程示例（adxlet 配置节选）：

```yaml
egress:
  endpoint: 0.0.0.0:19004
runtime_control:
  listen: 0.0.0.0:19003
  advertised_address: http://10.88.0.1:19003
  key_file: /opt/adx/data/runtime-control-key
```

也可以将 Relay 的 `endpoint` 和 adxlet 的 `runtime_control.listen` 分别设为本机网桥地址上的 `10.88.0.1:19004` 和 `10.88.0.1:19003`。使用实际网桥 IPv4，启动前确认地址已就绪，通告地址和可信端点同步使用该地址。此时 sandboxd 必须支持并配置向该 IPv4 和端口投递的 TPROXY 规则及直连防护。旧节点保留通配监听配置。

分进程的 adxlet 只配置 `egress: {}` 或指定 `control_socket`。Relay 配置
`ADX_EGRESS_ENDPOINT=0.0.0.0:19004`；
`ADX_EGRESS_CONTROL_SOCKET` 默认是 Relay 控制目录下的 `egress-control.sock`。
分进程 Relay 启用 Egress HTTPS 终止时从环境变量读取 TLS 配置：
`ADX_EGRESS_TLS_CA_CERT`、`ADX_EGRESS_TLS_CA_KEY`、`ADX_EGRESS_TLS_CA_DISTRIBUTION_DIR`
必填，`ADX_EGRESS_TLS_UPSTREAM_ROOTS`、`ADX_EGRESS_TLS_JAVA_TRUSTSTORE` 可选；
任一 TLS 变量出现时必须同时设置三个必填变量。
两种部署都在 sandboxd 的 `[plugin.network]` 配置
`trusted_local_endpoints = ["10.88.0.1:19003"]`，与 Execd 看到的节点 IPv4 和端口完全一致。
先排空节点，升级为支持该配置的 sandboxd，再更新 ADX；仅上报 `selective_egress_v1` 的旧实验版本不保证支持。
不要把控制地址加入 Relay 的内部转发列表，也不要让业务 PROXY 选择同一 IP 和端口。

### 内联访问规则与请求头

- 省略 Access：完全沿用原网络策略，未配置网络时不创建策略，不登记普通来源。
- 指定 Access：1～100 条 HTTP 规则。业务目标直接使用域名与 TCP 端口，不查询
  `network_peer_aliases`。这个配置仍只用于原有 ACL 的逻辑地址映射。
  如需在默认 ALLOW 下对具有固定 IP/VIP 的业务目标做不依赖 DNS 观测 TTL 的强制引流，
  可在 adxlet 节点配置独立的 `access_peer_cidrs`（精确域名到非空 IPv4 CIDR 列表，
  不含 `0.0.0.0/0`）：默认 ALLOW 下在保留域名 `PROXY` 选择器的同时补充优先级 1 的
  CIDR `PROXY` 选择器（同优先级仍由显式 DENY 优先），默认 DENY 下仅标注已有的精确
  CIDR 出站 TCP 许可，不自动授权。
  选中的地址和端口只能承载 HTTP/1.1，不覆盖 IPv6 或混合协议。
- 域名学习：沙箱通过 sandboxd DNS 查询，sandboxd 在返回应答前按沙箱记录匹配的
  IPv4 地址。多条 A 记录都参与引流，同一问题的新应答替换旧地址。无需 ADX 主动轮询。
  业务流量只在学习记录有效期间按地址和端口选路。**尚未学习、地址被替换或 TTL 到期时，
  新连接仍按原 ACL 处理，默认 ALLOW 下可能直连**。使用缓存的客户端应及时重新解析；
  这不是对所有可能地址的强制代理。选择性引流模式下，DNS 自然过期、续期和换 IP 均不改变
  已建立 TCP 的路径；新 SYN 按当前记录裁决。主动替换 ACL 时重新裁决，拒绝或路径改变
  会停止转发。已有 HTTP 连接上的下一次请求仍需通过 Egress 的 Host 和目标校验。
- 无显式 ACL 且没有基线时，用双向默认 ALLOW 的有状态 V2 策略保留普通 IPv4 出口。
  显式网络规则、DNS 限制和节点基线照常生效。默认 ALLOW 复用精确许可，缺少时才
  加最低优先级的域名 PROXY 规则，同优先级 DENY 优先。默认 DENY 只标注原有的
  精确出站 TCP 域名及单端口许可，不自动授权。只有宽泛许可、同端口 CIDR（含已转换
  的别名）等无法等价表示的组合时明确报错，不扩大授权或把整个网段送往代理。
  创建、恢复、更新或清空 NetworkPolicy 用同一转换；派生规则不写回原始 spec。
- Execd 回连：保留平台精确 TCP 出站许可，由 sandboxd 在 ACL 通过后直连节点，Runtime Control 负责认证。
  入口、公开端口和隧道不按业务目标引流。
- 业务连接：用 TPROXY socket 本地地址取原目的，检查来源、Host 端口和节点解析结果，
  只拨原 IP:端口。共享地址上的其它合法 HTTP Host 不注入；命中目标但方法或路径
  不符则拒绝。Keep-Alive 逐请求裁决。HTTPS、CONNECT、协议升级不支持，不降级。
  Header 为普通配置，可能随环境记录持久化，禁止填写秘密。此功能不提供凭据托管。
- 原网络行为的边界：启用前对照验证宿主机服务、桥内通信、DNS、入站和非 IPv4 路径。
  sandboxd 仍执行其本机和桥内保护，不能假定所有地址等同于未装 ACL 时的路径。
  只在满足上述网络条件且使用配套 sandboxd 版本的节点配置本功能。
- `GetDiversionState` 报告监听实例和端口。adxlet 结合各 runtime 的能力上报调度标签，
  Relay 重启后重放仍在使用的受管绑定。未登记来源拒绝，普通环境不经此监听。

### Egress 连接复用与限流

每次请求都重新检查来源、规则、Host、端口和原始目的 IP，并重新生成请求头。同一监听只合并
同时进行的同域名、同端口解析，完成后不缓存结果。每个进程最多同时执行 64 个系统解析。
DNS 和 TCP 建连各等 10 秒。解析失败或超时返回 403，建连失败返回 502，日志区分
`host_unresolved`、`dns_timeout` 和建连错误类型及系统错误码。

上游 HTTP/1.1 连接按环境、运行实例、Host 和目标 IP 及端口隔离，一次只承载一个请求。
仅完整上传并读完边界明确的响应后才允许复用。上游要求关闭、提前响应、残留数据或读写出错
都会淘汰连接。代理不会自动重发请求。每个绑定最多保留 256 条空闲连接，每个监听合计
最多 1024 条。空闲 15 秒后停止复用，每 15 秒清理一次。删除、解绑、替换绑定或 IP 换主
会取消在途请求并释放旧连接，重放相同绑定保留现有流。客户端 RST 可中断静默响应；
仅关闭写方向的客户端仍可读响应。转发时单次读写等待上限为 600 秒，持续传输没有总时长限制。

每个监听最多处理 2048 个客户端连接，满载时暂停 accept，由内核监听队列承接新连接。
每个绑定最多 512 个在途上游请求，等待名额超过 2 秒返回 503，记录 `capacity`。
调试日志 `egress_connections` 记录客户端任务数和空闲上游连接数，`egress_upstream`
记录本次是否复用。验证时对比上游唯一请求数、源端口数、进程持有的 socket FD 和
环境删除后的连接状态，单独统计内核的 TIME_WAIT。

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
真实验收使用 [egress_dns.py](../../build/e2e/egress_dns.py)。在隔离的 Linux 测试网络
启动上述组件，节点和 sandboxd 的上游 DNS 都指向 192.0.2.2，不写 hosts 或目标别名。
独立上游命名空间配置 192.0.2.2 和 192.0.2.3；两处共享一个本轮新建的空目录。
上游需 dnslib（验证版本 0.9.26），验证侧需本分支的 SDK、管理权限和可信测试 CA。测试镜像含
Execd、sh、printf、timeout、nc 和支持 `-type=a` 的 nslookup。

```bash
# 上游命名空间内，监听 UDP 53、TCP 18080/18081
python build/e2e/egress_dns.py serve "$CASE_DIR"
# 节点侧另一个终端
python build/e2e/egress_dns.py verify "$CASE_DIR" --endpoint 127.0.0.1:8443 \
  --token-file "$ADMIN_KEY_FILE" --rootfs "$ROOTFS"
```

- 默认用 runsc。验证 runc 时设置 `export ADX_TEST_RUNTIME=runc`，将 `--rootfs "$ROOTFS"` 换成 `--image "$ADX_TEST_IMAGE"` 使用可写 OCI 镜像。分别在两种后端执行。无 Access 的环境也验证动态加 ACL、切换为域名许可、清空后恢复直连。
- 单沙箱隔离节点上，给 verify 追加 `--control-bridge 10.88.0.1/16 --control-port 19003`（按实际配置替换）。
  在节点网络和进程命名空间以可查看 socket 所属进程的权限运行；在 ACL 更新前后检查
  adxlet 持有的唯一控制连接，对端必须是沙箱网段内非网关地址。
- 沙箱先查普通域名，再查 model.example.test，核对单地址、多 A、轮换、
  旧地址退出和重新学习。使用解析结果发请求，避免客户端自动续期干扰过期验证。
- 与 docs.example.test 共享地址和端口时，只有 model 的 GET /ok 带标记；错误路径
  返回 403。直连回显 HTTP/1.0，经过代理的客户端看到 HTTP/1.1。逐条比对上游记录。
- 验证优先级 1 的 CIDR DENY、默认 DENY 的精确域名许可、4 秒 TTL 到期后两种默认
  动作、清空 ACL 和无 Access 对照。每次执行沙箱命令也依赖 Execd 回连正常。
- 另可手工复核 Keep-Alive：在共享 IP 学习记录有效时，同一连接依次发 model /ok、
  docs /again、model /rejected，应分别得到 200（有标记）、200（无标记）、403（未到上游）。

### Access 流式验收

每个用例使用独立空目录，按下方 P0 流程启动 `egress_dns.py serve "$CASE_DIR" --reports`，准备相同的 SDK 环境变量和含 Python 3 的测试镜像。Egress 接受 Content-Length 或单一 chunked 请求编码，不支持请求分块扩展、尾部字段或混合长度。请求头的默认 10 秒限制不是 SSE 响应时限。

| 命令 | 验收条件 |
|---|---|
| `python build/e2e/egress_stream.py stream "$CASE_DIR"` | 仅允许目标域名，TTL 4 秒。Guest 在 15 秒内收到首个事件，静默 90 秒后收到第二个事件，300 秒后收到末事件。上游只有一笔请求，不能靠重试通过。 |
| `python build/e2e/egress_stream.py revoke "$CASE_DIR"` | TTL 600 秒。确认 Guest 已读首事件后替换为 block，确认上游写出下一事件而 Guest 未收到。撤销不会取消上游已执行的工作。 |
| `python build/e2e/egress_stream.py upload "$CASE_DIR"` | 20、50、100 MiB 二进制负载分别用定长和分块上传，核对 6 次到达顺序、单个替换头、字节数和 SHA-256。仅验传输，不代表真实模型或集群并发容量。 |

### Access P0

部署验收：需要提供 Access 的部署在 `build/e2e/sdk_smoke.py` 后加 `--require-access`。
也可单独执行下方的 `ready`，不创建沙箱。Relay 的 `/readyz` 先成功时，节点可能还未上报。
通过公开 SDK `resources()` 等待同一节点满足 `status == 0`（接收调度）和
`ADX_INLINE_ACCESS` 包含目标 runtime（例 `v1:runc,runsc`）。旧值 `v1` 仅适用于 runsc。每秒检查，等待注册 60 秒；查询错误直接失败。
不传该开关的普通部署验收不查 Access。就绪只证明调度能力，业务路径需另测。

测试使用上节隔离网络与已安装的 SDK，不从源码导入。客户端设置
`ADX_SERVER_ADDRESS`、`ADX_GATEWAY_ADDRESS`（如 `127.0.0.1:8443`）、
`SSL_CERT_FILE`（测试 CA），安全传入 `ADX_TOKEN`。
`ADX_TEST_IMAGE` 使用含 Execd、sh 和 Python 3 的 OCI 镜像，暂停用例需支持快照。
每个用例单独启动接收端，使用新的空目录；不要并发复用同一个接收端。

```bash
# 上游命名空间：另开 TCP 80，reports.example.test 解析到 192.0.2.2
python build/e2e/egress_dns.py serve "$CASE_DIR" --reports
# 客户端：等待共享目录出现 sink.ready；以 doc 为例
python build/e2e/egress_access.py ready
python build/e2e/egress_access.py doc "$CASE_DIR"
```

将 `doc` 替换为下表中的用例名。正向用例要求 Access 就绪；`off` 和 `old` 各使用
一个独立的单节点部署，保留 Egress 监听，要求可调度但没有 Access 标签，不执行正向 `ready`。

| 用例 | 操作与预期 |
| --- | --- |
| `doc` | 直接运行 [SDK 示例](../../platform/sdk/environment/python/examples/access_quickstart.py)，脚本设置测试域名与端口。HTTP 200，上游仅收到一次 POST、正文 `{}` 和单个 `X-Report-Source: build-agent`。 |
| `headers` | 分别发送无标记、已有标记和大小写混合的两个同名头，最终只有一个注入值。核对中文 JSON 的长度与 SHA-256、重复参数、编码和空值；同路径 GET 返回 403，未到上游。 |
| `pause` | 同一 Environment 暂停、恢复，校验 ID 不变，首笔 POST 注入成功，GET 仍拒绝。 |
| `restart` | 追加 `--restart-hook /absolute/path/to/test-hook`，仅在专用隔离环境执行。原 SDK 对象不重新绑定规则，节点重新就绪后直接验证首笔 POST 和拒绝的 GET。 |
| `off` / `old` | 分别使用关闭网络 ACL 的 iptables 后端、旧版 sandboxd。普通请求不注入，带 Access 的创建因节点不支持而返回 CONFLICT，原环境继续正常请求。 |

重启钩子由测试环境提供，唯一参数是用例目录，仅继承 PATH。钩子必须确认是本次隔离部署的
embedded adxlet，触发异常退出，验证由监督进程拉起的新 PID 和 Relay 就绪，保存前后 PID；
任一步失败返回非零，120 秒超时。不得对共享节点执行。各例按顺序核对
`arrivals.jsonl` 全部记录，禁止用预热或业务重试代替恢复后的首笔请求。
