# Browser Use 设计评审 · M0

**目标**　让外部助手操作 ADX 按请求创建的浏览器。助手只持有管理凭据、环境 ID 和平台签发的连接信息。调度位置、节点地址、运行时选择均留在 ADX 内部。

例如，助手要在工单系统查询进度。它申请使用具名 profile `personal`，用 Playwright 连接返回的 CDP 地址，读取网页后断开。暂停期间计算资源可回收，其他环境仍不能取得这份 profile。下一次显式连接可恢复原环境。删除后重新创建得到新的浏览器，只能复用站点仍认可、且已经写入卷的登录数据。

## 评审范围

本提交只增加 Browser 产品。它依赖共享平台分支 `review/managed-workloads-20261213`，基线为 `efa340de`。评审产品增量可执行下列命令。

```sh
git fetch upstream review/browser-use-20261213
git diff d6e2bf69..FETCH_HEAD
```

| 层次 | 复用或补充的职责 | 有意保留的边界 |
|---|---|---|
| 原有 ADX | 租户鉴权、Environment 调度、运行时、卷目录、暂停恢复、Ingress 和 Relay | 沿用 Linux guest 与 sandboxd。普通模板无须安装浏览器 |
| 通用核心，至 `b0f02436` | 资源准入、启动预算、环境级卷归属、压力调度、检查点回滚、正常关停 | 仅启用正常关停的应用，删除暂停环境不会再执行用户代码 |
| 可选扩展，至 `d6e2bf69` | 私有 WebSocket 授权、暂停删除前恢复、受托进程检查点通知 | Browser 只选择前两项。启用私有服务后，普通端口和 envd 不对该环境开放 |
| 本提交 | [API 适配器](../../gateway/apiserver/src/e2b/browser.rs)选择镜像、固定卷 UID、构造执行规格、投影连接信息。[启动器](../../build/images/browser/adx-browser)管理 Chromium 和代理 | 路径、镜像、profile 约定和浏览器退出协议归产品。平台不解析 CDP |

## 从创建到第一条 CDP 消息

```mermaid
sequenceDiagram
    participant H as 外部助手
    participant A as ADX API Server
    participant C as Coordinator
    participant N as adxlet 与 sandboxd
    participant B as 新 guest 内的 Chromium
    participant I as Ingress 与 Relay
    H->>A: POST /sandboxes + adxBrowser
    A->>C: 校验租户卷并提交受信规格
    C->>N: 分配执行并授权写入
    N->>B: 创建 guest、挂卷、启动浏览器和代理
    B-->>N: 私有就绪探针成功
    C-->>I: 发布当前执行的授权路由
    A-->>H: sandboxID、cdpUrl、headers、endAt
    H->>I: 带凭据的 WSS Upgrade
    I->>B: 校验后经私有代理连接回环 CDP
    B-->>H: 经原连接返回 CDP 消息
```

管理面沿用 E2B 兼容 HTTP 生命周期，`adxBrowser` 是 ADX 扩展。请求包含 `version=1`、本租户卷名和 `authMode=Token`。缺鉴权、请求公开访问、覆盖启动命令或使用不合规卷时拒绝创建。镜像由部署方按摘要固定。无匹配节点时不退回普通镜像。默认申请 1 CPU、1536 MiB 内存，冷创建不从登录快照克隆。

运行中返回 `adxBrowser.cdpUrl` 和整组 `headers`，省略环境流量令牌及 envd 令牌。Ingress 校验 TLS、允许来源、执行、端口、精确路径和令牌，剥离凭据后才转发。guest 的 9222 只接受受保护入口，原始 9223 仅监听回环。就绪路径不向客户端开放。详见[请求与客户端示例](../deployment/browser-use.md)和[握手错误](../../platform/api/http/error-contract.md)。

## 数据、并发与删除

| 场景 | 应当观察到的结果 |
|---|---|
| 同一卷并发创建 | 旧环境仍持有引用时返回 429。并行任务使用不同具名卷 |
| 断开、续期和暂停 | 断开不等于删除。一次运行最长 86400 秒，可显式续期。暂停撤销旧连接。流量不唤醒应用 |
| 显式恢复 | 调用 `POST /v2/sandboxes/{id}/connect`。同一环境获得新执行凭据，旧令牌不能重放 |
| 运行中删除 | 撤销路由并拒绝唤醒。启动器通过本机管道请求 Browser.close，确认退出后平台停止实例、释放卷归属 |
| 暂停后删除或到期 | 产品显式选用 `restore_before_delete`。私下恢复并正常关停。容量不足可返回 429，保留恢复点和归属，后台可继续重试。恢复可能产生出站副作用 |
| 暂停后原节点失效 | 无法确认关停时，直接删除返回 503。自动到期也保留恢复点引用，不能以回收为由释放 profile。已过期或关停中失联需要人工处置 |
| 获写权后节点失联 | 卷进入等待隔离确认状态。必须由基础设施确认旧写者已无法继续写入，再由管理员按完整写者身份确认。跨机接管还要求新节点能访问原数据 |

[卷契约](../../platform/api/http/volumes.md)区分环境归属与运行实例的写入占用。[运行时策略](../deployment/runtime-environment.md)定义正常关停及其失败语义。检查点保存暂停时的执行状态，profile 使用独立持久卷。迁移前先升级读取卷的 SDK，排空旧版受管环境，再升级全部协议读写方。

## 请重点审查

1. **授权能否绕过。** CDP 等价于控制整个浏览器。检查私有端口能否通过普通转发、非许可来源或错误路径进入。部署须隔离卷根目录和 inline 挂载。保护静态数据，不记录凭据。
2. **故障后谁能继续写。** 重点检查失联、暂停及恢复失败时的卷归属和清理条件。外部断写证明无法由心跳推导。
3. **平台边界是否足够。** 网络策略在平台实施，按 IPv4/CIDR 与 DNS 派生授权。共享 IP 的不同站点可能共享权限。CDP Fetch 和 Network 由客户端使用。

## 如何验证

首先用[创建契约测试](../../gateway/apiserver/tests/browser_create.rs)和[登录态重建脚本](../../build/e2e/browser/profile-rebuild.mjs)验证准入、登录、暂停删除和重建。再用普通 E2B 模板检查 envd、8080 与 9222，防止浏览器逻辑误伤普通服务。

2026-12-13 在 x86_64、Linux、runsc 与 sandboxd 的组合上，以包含后续桌面扩展的集成版本验证了 Playwright、Puppeteer、来源和令牌拒绝、租户隔离、短租约续期、暂停恢复与重建。发布包 SDK 成功读取三种卷模式的混合分页。停止已暂停环境的节点进程并等到原节点失效后，删除返回 503，恢复点记录摘要和卷归属保持不变。真实 Redis 测试还覆盖自动到期和普通环境的直接回收。

以上结果不覆盖 24 小时满载、整机掉电、跨宿主接管或最新主干集成。共享基线仍有 SQLite 重启回放和两项 HTTPS 创建幂等测试失败。合并前应按目标主干重新核验。
