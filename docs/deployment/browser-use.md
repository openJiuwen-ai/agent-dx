# ADX 浏览器沙箱（M0）

仅请求 `adxBrowser` 时仍使用独立的无界面镜像。需要网页和桌面共用 Chromium 时见 [Computer Use M1](computer-use.md)。客户端应原样传递返回的 headers，其中 `X-ADX-Private-WS: 1` 与 Accept 一起协商撤路后的结构化错误。

这个部署在每个新建的 Linux 沙箱中启动一个 Chromium。助手在沙箱外使用平台返回的 WebSocket 地址和请求头。接入需要私有 DNS、TLS Ingress、sandboxd 和具名卷。

## 部署

1. 按 E2B 兼容部署启用可信 envd、节点运行控制通道及 TLS。选择支持 ACL 的 Linux runtime，开启 sandboxd 网络 ACL。使用 runsc 时按部署包的 etc/examples/e2b-runc-oci-spec.json 配置 basic_spec，确保可信启动进程可以切换到 UID/GID 10001。给部署域配置通配 DNS 和证书，使助手可到达 HTTPS/WSS 的 443 端口。Ingress 配置受信客户端 CIDR；将实际 Relay 或其桥地址写入 e2b.envdIngressSources。
2. 以 `build/images/browser` 为上下文构建匹配节点架构的 OCI 镜像。API Server 的 `e2b.browser.image` 和 adxlet 的运行时标签均使用同一个完整 `name@sha256` 摘要引用。镜像由部署方固定，不能从用户的模板或环境变量选择。启用前升级所有 Gateway、平台组件及执行节点。
3. 管理员在目标租户下用 [Volume API](../../platform/api/http/volumes.md) 登记 `access_mode=environment_exclusive` 的专用目录卷。使用 UID/GID 10001 和权限 0700。卷所在存储域必须授权该租户，部署需隔离其他直接挂载路径。普通 `exclusive` 卷只保证执行期间的独占，无法用于此接口。
4. 保留节点和网关日志。浏览器启动器记录其实际进程的命令行与版本、监听端口和 profile 路径。Chromium 使用 basic password store，卷的读取权限及底层存储加密决定了落盘数据的保护程度。持久化测试应使用专用测试账号。

以下片段分别并入 API Server 已有的 `e2b` 对象和 adxlet 顶层配置。把示例地址和摘要替换为实际发布值。运行时下线会撤销对应标签。严格记账策略作用于该 worker 上的所有执行，建议用专用节点组。

```json
{"browser":{"image":"registry.example/adx/browser@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","readyTimeoutSeconds":180}}
```

```json
{
  "require_runtime_accounting":true,
  "runtime_labels":{"runsc":{"adx.runtime.strict.browser-image":"registry.example/adx/browser@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}
}
```

### 在较慢节点准备首次启动

先用目标 worker 检查镜像冷拉取、envd 监听与初始化、Chromium readiness 各阶段的耗时。若观测到 envd 在获得 CPU 后才监听或单次初始化响应超过默认两秒，可在部署方的 RuntimeProfile.env 设置 `ADX_ENVD_STARTUP_TIMEOUT_SECONDS`（1 至 300 秒）。首次监听、一次 `POST /init`、版本与鉴权核验共享这一段时间；正常运行中的探活与 checkpoint 使用原期限。启用时，adxlet 在工作负载原有的 readiness 时间之前另留出这段时间。API 的总体 create budget 仍需覆盖镜像准备、envd 和浏览器 readiness。保持部署方配置和实际节点一致。

Chromium 有独立的启动时限。API Server 可配置 `e2b.browser.readyTimeoutSeconds`（1 至 86,400 秒，与原生工作负载上限一致，默认 30），将同一个值写入原生创建字段 `initCallTimeoutSeconds` 并传给镜像启动器。启动器连接本机 DevTools 后，使用剩余的启动时间等候首个发现响应。Chrome 需要在这段时间内完成握手且 readiness 能从私有端口收到响应。调整时使用支持该参数的浏览器镜像，并给 API 的总创建时限预留两个阶段和镜像准备所需的时间。

### 检查每个 guest 的资源边界

浏览器规格请求 1,000m CPU 和 1,536 MiB 内存。worker 需要为 sandboxd 委派可写的 CPU、memory 和 pids 控制器。在 cgroup v2 上，让节点内的管理进程运行在单独的叶子组，使 sandboxd 能在节点总配额之下创建每个沙箱的子组。配置 sandboxd 的已有 `plugin.resource` 段，设置 `disable_cgroup = false`、`cpu_limit_mode = "quota"` 和有限、能容纳 Chromium 及 runtime 线程的 `pids_max`。按部署拓扑开启已有 `plugin.network.enable_network_acl`。

节点首次开放或重新开放浏览器端点之前，会查询该 runtime ID 的 sandboxd Stats。查询失败、内存限额为零、或超过浏览器申报值时拒绝开放。这个探测能识别禁用 cgroup 的调试模式；Stats 接口只返回用量及内存限额。上线验收还需在目标 worker 上将真实 runtime PID 与自己的叶子组关联，分别验证 CPU 限额、PID 限额及邻居行为。节点总容量只用于调度，不能证明单个沙箱受到了强制限制。

## 从助手连接

向 POST /sandboxes 发送管理凭据 X-API-Key 和以下 JSON。personal 是已登记的卷 ID。

```json
{
  "timeout": 3600,
  "autoPause": true,
  "adxBrowser": {"version": 1, "profile": "personal", "authMode": "Token"},
  "network": {"allowPublicTraffic": false}
}
```

成功响应的 adxBrowser 对象包括 version、cdpUrl、headers 和 endAt。把 cdpUrl 和 headers 原样传给客户端。创建、详情与显式连接的 Browser 响应均省略顶层流量令牌及 envd 令牌。私有令牌只允许精确的 GET /cdp WebSocket 握手，不能访问其他应用端口或文件服务。保留响应中的凭据于内存中。新建实例按当前执行身份派发凭据，恢复后应使用新响应。旧版单服务实例在删除前沿用已有凭据。请求头 `X-ADX-Private-WS: 1` 和 `Accept: application/json` 共同声明需要结构化的端点撤回错误，均不提供访问权限。

```js
const { cdpUrl, headers } = sandbox.adxBrowser;
const browser = await chromium.connectOverCDP(cdpUrl, { headers });
```

Puppeteer 使用以下调用。

```js
const browser = await puppeteer.connect({
  browserWSEndpoint: sandbox.adxBrowser.cdpUrl,
  headers: sandbox.adxBrowser.headers
});
```

同一个 profile 在已有沙箱可恢复期间仍由它独占。要并行操作，请分别登记具名卷。续期、暂停、显式恢复和删除沿用 E2B 生命周期接口。暂停或删除会断开旧连接，客户端重新调用 connect 后使用新响应。正常删除时平台先撤路，再通知镜像启动器。启动器经本地管道发送 `Browser.close`，等待应答及浏览器退出。客户端应使用框架的断开连接方法，不要主动结束远端 Chromium。直接删除已暂停实例时，节点需临时取得恢复容量来完成写盘，期间保持浏览器入口关闭。容量不足时保留实例与卷引用，可稍后重试。节点故障突然中止浏览器时，能够恢复的内容以卷上已提交数据为准。

M0 对外使用 CDP。出站允许/拒绝项沿用 E2B 网络配置，原生域名规则通过 DNS 派生 IPv4 权限，同一地址上的站点会共享 IP 级权限。认证后的 CDP 客户端有完整浏览器操作能力；浏览器访问的站点仍可要求人工登录或验证码。

## 宿主异常退出后的恢复

跨宿主恢复需要两台获准 worker 都能访问同一份持久数据，且部署方能从独立的虚拟化或存储控制面确认旧执行者确已断电或其写通路已被持续撤销。节点心跳过期时，已获得写权的浏览器卷进入 `awaiting_fence`。在基础设施完成隔离前，保留该状态。

Linux Directory Volume 还需要节点的目录遍历权限。以使用 root_squash 的 NFSv4.1 为例，浏览器 UID 10001 能写 0700 的 profile 时，节点管理进程可能仍以匿名 UID 65534 打开目录并收到 EACCES。在本次验证中，预置目录位于受限的浏览器专用 export，服务端只准入指定的两台受信 worker，并为这个 export 配置了与所有者相符的节点映射。上线时对实际 export、租户目录授权和来源范围单独验证。记录节点管理进程能打开目录、浏览器能写入、其他租户无法取得该卷的三项结果。

确定旧执行者已失去写权限后，管理员按 [Volume 的隔离确认流程](../../platform/api/http/volumes.md) 提交外部事件引用。以原失败环境的 ID 走正常清理或等待平台的失败记录回收，再为同一 profile 申请新浏览器。重建恢复的是持久卷中已写入的数据。接管前不要复制运行中 Chromium 的目录，不要删除 SQLite 的 WAL 文件。

## 复跑登录态回归

使用专为测试登记的独占卷。站点只需要能从沙箱访问，助手只需要能解析和验证平台返回的 TLS 域名。下面的站点提供两个固定测试身份和一小时有效期的 HttpOnly cookie。在受控测试网卡上运行它。

```sh
ADX_FIXTURE_HOST="$FIXTURE_INTERFACE_IP" node build/e2e/browser/profile-site.mjs
```

在装有 Node 22 及以上版本和 playwright-core 的外部 harness 上运行下列脚本。管理凭据读取自本地文件，测试脚本不输出凭据。如果平台使用私有 CA，设置 NODE_EXTRA_CA_CERTS。脚本执行创建、登录、立即暂停、直接删除和原卷重建，通过新沙箱访问站点检查实际身份，结束时删除测试沙箱。

```sh
export ADX_BROWSER_API_URL="https://api.${ADX_DEPLOYMENT_DOMAIN}"
export ADX_BROWSER_API_KEY_FILE="$TEST_API_KEY_FILE"
export ADX_BROWSER_TEST_PROFILE="$TEST_VOLUME_ID"
export ADX_BROWSER_TEST_ORIGIN="http://${FIXTURE_HOST}:18881"
node build/e2e/browser/profile-rebuild.mjs
```

部署依据见 [E2B 兼容配置](e2b-compatibility.md)、[Volume API](../../platform/api/http/volumes.md) 和 [M0 设计与实验](../development/browser-use-m0.md)。

### 暂停后的删除与故障

Browser 的受信适配器显式启用 `graceful_stop` 和 `restore_before_delete`。暂停删除需要临时计算容量，入口保持关闭。若原节点已失效，协调端保留暂停记录及 profile 引用，删除可能返回服务不可用。不要把请求失败解释为已释放，也不要强制解锁。按[受管进程的回收策略](runtime-environment.md#可选的暂停删除恢复)处理。新策略上线前排空旧试验版本的受管任务。
