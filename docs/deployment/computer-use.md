# ADX Linux Computer Use M1

目标是让外部助手在同一台按需创建的 Linux 沙箱里操作网页和桌面。例如用 CDP 下载一份附件，在 Mousepad 修改并保存，回到原网页选择和上传文件。只有一个 sandboxID、一个运行租期和一份浏览器 profile。应用能看到彼此的文件和窗口，需要跨信任域隔离时请使用不同环境和卷。

## 部署边界

按 [Browser Use 的前置条件](browser-use.md) 配好 Linux 节点、RuntimeProfile、节点运行控制、网络 ACL、TLS、私有域名和具名卷。首个验证组合为 x86_64、runsc、sandboxd 和软件显示。生产部署应核对镜像来源、锁定依赖、限制访问和保留审计。Chromium 使用 basic password store，持久目录要做存储侧保护。

1. 同步更新 Coordinator、Gateway、API Server、adxlet 和 guest 内的 Execd。保持 M1 配置关闭，先验证原平台与 M0。旧部署可能只理解一项授权或忽略新增的停止策略，不能混部开放 M1。回退前先停建并排空 M1，核对检查点与卷占用。
2. 用固定摘要的 Browser 镜像为父层，构建并发布至 worker 可以拉取的仓库。部署时固定**产物**摘要。基础镜像使用 Debian 的 Chromium 与 nginx，桌面层需要 Python 3.13、websockets 15、Pillow、python-xlib、Xvfb、Openbox、D-Bus、xclip 和 Mousepad。镜像构建使用发行版软件源，重新构建不保证字节一致。不要挂宿主显示、设备或 Docker 套接字。
3. 给 API Server 的 `e2b` 增加下方 `computer` 对象。仅在开启资源记账检查的目标节点配置匹配的镜像标签。保留原有 browser 配置及标签。每个 M1 申请 2000m CPU、3072 MiB 内存，实际隔离效果要以运行时测量为准。
4. 将实际转发源 IPv4 地址写入 `e2b.envdIngressSources`。申请时适配器按该列表生成三组服务保护规则，镜像还校验入站来源。配置通配域名证书、限定助手来源 CIDR，关闭任意来源。不得把 guest 或宿主端口直接暴露给外部。

```sh
docker build --platform linux/amd64 -f build/images/computer/Dockerfile \
  --build-arg BROWSER_IMAGE="$BROWSER_DIGEST_REF" -t "$COMPUTER_TAG" build/images
```

下列两段分别并入已有的 API Server `e2b` 和节点配置。替换示例镜像引用。

```json
{
  "computer": {
    "image": "registry.internal/adx/computer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "readyTimeoutSeconds": 180
  }
}
```

```json
{
  "require_runtime_accounting": true,
  "runtime_labels": {
    "runsc": {
      "adx.runtime.strict.computer-image": "registry.internal/adx/computer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
  }
}
```

## 管理契约

通过已有管理凭据调用 HTTPS `POST /sandboxes`。只传 adxBrowser 会创建无桌面的 M0。增加 adxComputer 选择 M1，不支持给已运行的 M0 热加桌面。两者均要求 version 和 Token，拒绝自选命令、镜像、端口、环境变量和公开流量。profile 指向本租户已登记的 environment_exclusive 卷 ID。

```json
{
  "timeout": 600,
  "adxBrowser": {"version": 1, "profile": "personal", "authMode": "Token"},
  "adxComputer": {"version": 1, "authMode": "Token"},
  "network": {"allowPublicTraffic": false}
}
```

成功响应的 templateID 为 `adx-computer-v1`。创建、运行中详情和显式 connect 返回下表连接信息，均带 version、headers 和 endAt。管理方按需分发各自的 WSS URL 和整组 headers，禁止在日志、URL 或网页中携带凭据。Ingress 在升级前做鉴权并剥离令牌，精确路径包含查询串时也会被拒绝。缺凭据和凭据不匹配返回 401，策略不允许返回 403。[握手错误格式](../../platform/api/http/error-contract.md)与应用消息错误分开处理。

| 字段 | 用法 | guest 内部目标 |
|---|---|---|
| adxBrowser.cdpUrl | 原生 CDP，沿用 Playwright 或 Puppeteer 接法 | 9222 /cdp，原始 9223 仅回环 |
| adxComputer.frames.url | 按需观察，一次一个请求 | 9225 /v1/frames |
| adxComputer.actions.url | 有序输入和回执查询 | 9224 /v1/actions |

缺少某个端点、证书错误或凭据失效时不得降级为普通转发。桌面仅允许每通道一条活动连接。只读工具可以只拿 frames。浏览器和键鼠拥有相互影响的高权限，不能把它们分配给互不信任的控制者。由同一助手协调 CDP 和桌面写操作，切换工具时先重新观察。平台 IPv4/CIDR 和 DNS 规则负责出站边界，同 IP 的站点仍可能共享权限。

## 画面、动作和回执 v1

客户端使用文本 JSON。每个请求含 `id`，使用 1 至 80 位字母、数字、下划线或短横线，同一操作保持同一 ID。单条消息不超过 32768 字节。图像流和输入流的等待独立。

* frames 发送 `{"id":"f1","type":"screenshot","maxSide":640}`。先收元数据，再收一条二进制 PNG。错误只有 JSON。单屏 1280×800，最长边最多 1280，按比例缩小且不放大。区域截图使用 `{"id":"f2","type":"zoom","region":[500,300,400,300],"maxSide":200}`，矩形依次为原屏左、上、宽、高。
* 元数据含 frameId、执行标识 execution、screen、size、region、focus、windows、expiresInMs、bytes、captureMs、encodeMs。动作使用返回图片的零基像素，平台先按源尺寸与实际图像尺寸换算取整，再加区域偏移。前例区域截图上的 (70,50) 命中屏幕 (640,400)。越界拒绝。最近 32 帧可用，最长保留 30 秒，暂停即失效。
* actions 发送 `{"id":"a1","frameId":"返回值","actions":[{"type":"move","x":320,"y":200},{"type":"click","x":320,"y":200}]}`。每批 1 至 16 项，先检查参数，执行时逐项检查焦点，整批最多 5 秒。在一条操作改变焦点后重新取帧。焦点或窗口改变不保证网页内容未变化。
* 操作类型见下表。Ctrl+Alt+E 打开编辑器，Alt+Tab 切窗，Alt+F4 请求关闭窗口。剪贴板用于 UTF-8 输入，会替换该会话的剪贴板内容。未持久化的正文、剪贴板和下载文件不得视为已保存。

| type | 参数 |
|---|---|
| move | x, y |
| click | x, y，button 可选 left、middle、right，count 为 1 或 2 |
| drag | x, y, toX, toY，ms 为 10 至 3000，默认 200 |
| scroll | x, y，delta 为非零整数，绝对值至多 20，正值向下 |
| key | key 为 X11 键名，可加 ctrl、shift、alt、super，如 ctrl+s 或 Return |
| type | text 为 1 至 4096 个字符，禁止 NUL |
| wait | ms 为 0 至 3000 |
| activate | ref 来自本帧 windows。语义观察降级为 window_only，只支持窗口切换。没有控件级 AT-SPI 树，网页语义沿用 CDP |

回执 status 为 completed、rejected、stopped 或 unknown，completed 数组列出已完成项和耗时。effect 为 injected 只确认输入已发送，observed 只确认指针、计时或窗口激活等局部结果。以网页事件、文件或服务端提交记录确认业务效果。遇到 stale_frame、focus_changed 或越界等错误，检查已完成项并重新观察。断线时用 `{"id":"a1","type":"receipt"}` 查询最近 256 项缓存。相同请求返回原回执，改写参数返回 id_conflict。超出缓存、异常退出或结果未知时不能假定未执行，禁止盲目重发提交。没有跨环境的恰好一次保证。

## 生命周期和验证

启动器先检查虚拟显示、窗口管理器、桌面取图和指针输入，再启动一个带窗口的 Chromium 和 CDP 代理。就绪探针检查 9222 的 /ready。M1 另用同一地址执行持续健康检查，每 2 秒一次，单次超时 2 秒，连续两次失败走 ADX 现有故障处理。启动器监视必需的子进程，任一退出即停止其他组件。节点按观测周期收敛状态，因此故障到撤销授权存在时间窗。探针无法证明一个仍在运行的桌面应用能正确响应所有输入。M0 保持原有探针策略。

平台统一管理租期（默认 300 秒，最长 86400 秒，可显式续期），无流量唤醒。暂停时通过 [受托进程协议](runtime-environment.md) 停止接单、取消在途操作、释放按键和鼠标、关闭输入和画面连接、作废帧。执行切换后调用 `POST /v2/sandboxes/{id}/connect` 获取三份新凭据。旧 URL 可能不变，旧授权不能复用。

运行中删除时先撤路，再停止输入并请求 Chromium 正常关闭。已暂停的 M1 与 M0 一样，节点在不发布入口的情况下恢复应用并等待它正常退出。容量不足时保留检查点和卷归属，容量恢复后重试删除。只有持久卷中已提交的数据可以跨实例复用，正常退出也不能替代用户保存文档。profile 按既有 UID、租户和卷占用协议交接，不从 Snapshot 克隆。宿主失联后必须完成外部停写确认，不能凭心跳超时重授卷。

在受控测试环境安装 Node 22+、playwright-core 和 ws，把专用沙箱的创建响应经管道传给 `node build/e2e/computer/paired.mjs`。脚本用同一会话的 CDP 创建输入框并验证桌面写入的随机文本。脚本不创建或删除环境。结束后由管理方删除测试环境，检查原连接失效和卷释放。独立协议测试使用 `python3 -B -m unittest discover -s build/images/computer`。

## 节点维护

需要原节点接管本地检查点时必须保持节点身份、工作目录与检查点存储，沿用平台保留执行权的维护流程（adxlet 使用 SIGUSR1）。SIGTERM 或 SIGINT 表示排空并注销节点。已失效的本地恢复点不能拿去另一节点 connect。不要据此重授原 profile。先核实旧执行、卷占用和回收结果，再由管理方决定是否重建。

桌面沿用 Browser 的[暂停删除与失联处理](browser-use.md#暂停后的删除与故障)。只有桌面适配器额外启用 `cooperative_checkpoint`，通过受托启动器收束输入、画面和连接。该选项不替代正常退出确认，也不保证任意桌面程序的未保存内容已落盘。
