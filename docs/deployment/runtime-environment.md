# 内置运行环境

统一部署配置的 `runtime_profile` 定义实例默认根文件系统和 bootstrap。运行环境可以来自本地 EROFS 文件，也可以来自同一个不可变 OCI image。Linux 发布包的默认本地 rootfs 基于 `openeuler/openeuler:24.03-lts`，保留发行版自带的 bash、GNU 工具、共享库、CA 证书及 Python，再加入静态 Execd。显式配置的 OCI 来源由部署者准备。

```json
{
  "runtime_profile": {
    "rootfs": {
      "runtime_class": "runsc",
      "type": "local",
      "path": "/opt/adx/current/runtime/adx-runtime-rootfs.img",
      "readonly": false
    },
    "bootstrap": {
      "type": "erofs",
      "root": "/opt/adx/current/runtime/adx-runtime-rootfs.img",
      "target": "/__adx",
      "entrypoint": ["/__adx/usr/local/bin/adx-execd"],
      "image_process_config": "/etc/adx-image-process.json"
    },
    "env": {"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"}
  }
}
```

OCI 配置使用同一个 digest 引用作为默认 rootfs 和自定义镜像的 bootstrap：

```json
{
  "runtime_profile": {
    "rootfs": {
      "runtime_class": "runc",
      "type": "image",
      "image": "registry.example/adx-runtime@sha256:...",
      "readonly": false
    },
    "bootstrap": {
      "type": "image",
      "image": "registry.example/adx-runtime@sha256:...",
      "target": "/__adx",
      "entrypoint": ["/__adx/usr/local/bin/adx-execd"],
      "image_process_config": "/etc/adx-image-process.json"
    },
    "env": {"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"}
  }
}
```

`adxctl` 校验配置结构并向 API Server 和 adxlet 下发同一配置。OCI 运行环境必须使用完整 `@sha256:` 摘要，避免不同节点或重启前后解析到不同内容。EROFS 模式下，adxlet 启动时检查文件存在且具有 EROFS 格式标识；OCI 模式由 sandboxd 按 image digest 拉取、校验并缓存。配置修改后重启组件生效。启动入口使用 argv 数组，不进行隐式 shell 拼接。

`bootstrap.image_process_config` 是 guest 内的 entrypoint 元数据路径，默认配置为 `/etc/adx-image-process.json`。启用 `inherit_entrypoint` 时，adxlet 将同一个配置值写入现有 sandboxd `StartRequest.inject_entrypoint` 字段和 Execd 的 `ADX_IMAGE_PROCESS_CONFIG`。该值必须是规范的绝对路径。

使用 sandboxd 启动时，`runtime_profile.env.PATH` 只应用于内置 rootfs。显式选择 OCI 镜像、S3 或已注册的 Local rootfs 时，ADX 保留请求的 `env.PATH`，包括显式空值。节点的 `execd_env.PATH` 优先于请求值。节点和请求均未设置时，sandboxd 使用 OCI 镜像的 `PATH` 或运行时模板的默认值，已注册的 Local 模板也可以提供自己的 `PATH`。其余 `runtime_profile.env` 项继续按原有顺序合并。该规则独立于 `inherit_entrypoint`。

| 请求 | 行为 |
|---|---|
| 不传 image | 选择的内置环境直接作为 rootfs；内置 `/__adx/usr -> /usr` 等软链接保证统一入口有效。 |
| 指定 image | 用户镜像作为根文件系统；同一个 EROFS 或 OCI 环境只读挂载到 `/__adx`。OCI 目录使用 `ro+rbind`，确保 runc 执行递归 bind 后保持只读；用户镜像不需要预装 Execd。 |
| 仅指定 runtime | 只覆盖 runsc/runc/firecracker 选择，保留内置环境，不添加 bootstrap 挂载。 |
| 仅指定 readonly | 只覆盖默认 rootfs 的只读属性，保留部署配置中的来源、runtime 和 bootstrap，不添加 bootstrap 挂载。 |
| 指定 image 或 S3 来源 | 原子替换默认 rootfs 来源；未指定的 runtime 和 readonly 继续继承部署默认值，并把内置环境只读挂载到 `/__adx` 提供 Execd。 |

EROFS 本身不会被修改；`rootfs.readonly=false` 表示实例获得自己的可写文件系统。执行后端支持范围仍由 sandboxd 决定。

Rootfs 按既有 `SandboxdExecutor` 的 overlay 契约解析：API Server 先复制部署配置，用户请求中的
`runtime` 和 `readonly` 分别覆盖对应字段；只有请求明确携带 image 或 S3 来源时才整体替换来源。
省略字段不会被反序列化默认值覆盖。公开 API 不接受节点本地路径，部署配置中的本地 EROFS 来源也不会
暴露为租户输入。

API Server 在发起内部 RPC 前校验 overlay：`runtime` 必须是非空字符串，`readonly` 必须是布尔值；
只要出现 `imageurl`、`storageInfo` 或 `path` 就必须显式声明 `type`；image、S3、local 三类来源字段不能
混用，选中的来源必须完整。顶层 `image` 与 `rootfs` 中的显式来源也不能同时指定。部署侧可以使用 local
来源，租户请求中的 local 来源始终拒绝。

API Server 把合并后的配置放入 `EnvironmentSpec.runtime_profile`（`RuntimeProfile`），由 Coordinator 与实例一起持久化。快照创建继承源实例配置；
公开请求的 `runtime` 会映射成 `EnvironmentSpec.runtime_class`。adxlet 允许该值和 `readonly` 覆盖，但要求来源、bootstrap 和部署环境变量与本机配置完全
一致，防止用户把可信部署配置替换成任意节点路径。部署包 manifest 记录制品摘要；不要原地替换正在
使用的制品，升级时应使用新的版本路径。

Execd 在 Linux PID 1 场景内置进程回收：单线程启动阶段 fork 实际服务进程，PID 1 转发信号并回收已退出的孤儿；HTTP/命令/PTY 服务子进程保留自身的子进程等待逻辑。主服务退出后返回对应退出码（信号退出为 `128+signal`）。非 PID 1 启动维持原行为，孤儿由所在环境的 init 管理。

Kata 的 PTY 同样由 guest 内的 Execd 分配。adxlet 在 Kata 创建请求中为 `/dev/pts` 添加独立的 `devpts` 挂载，由执行后端在创建容器时准备；无需在 guest 中授予 `CAP_SYS_ADMIN` 或自行执行 mount。若请求已有 `/dev/pts` 挂载，保留该配置，由配置者保证终端设备可用。其他 runtime 的终端准备保持各自后端行为。旧节点侧 `sbox exec -t` 的运行时终端路径与 Execd 原生 PTY 不同；对照及回归证据见 [Kata 定位记录](../testing/2026-10-09-h2-close-and-acl.md#kata-旧镜像对照)。

发布构建需要原生 musl Rust target、musl C 工具链、`curl`、`erofs-utils` 和 `readelf`。
`build/runtime/rootfs.py` 按目标架构读取 `third_party/runtime-rootfs/source.json`，在构建时下载固定的 openEuler 文件系统归档并校验大小与 SHA256；不依赖构建机 Docker。离线构建可设置 `ADX_RUNTIME_ROOTFS_ARCHIVE` 指向同一归档的本地副本，仍执行相同校验。部署与沙箱创建直接使用随包本地 EROFS，不拉取 openEuler 镜像。

发行版的目录权限、用户数据库、bash 与共享库保持原样；不会从构建宿主复制动态库。
Execd 和可选 envd 必须为静态可执行文件。可选 envd 使用发行版 `/bin/bash`，默认用户仍由 `--envd-default-user` 指定。发布包包含 `runtime/adx-runtime-rootfs.json`，记录基础 OCI manifest、归档摘要、Execd 和最终 EROFS 摘要；包校验同时检查这些字段与目标架构。构建示例与进程部署见 [standalone](standalone.md)。

使用 EROFS 配置的节点必须支持从普通文件创建只读 loop 设备并实际挂载 EROFS。`/proc/filesystems` 中出现 `erofs` 只表示驱动已登记，不足以证明该内核构建和设备路径可用；对应 preflight 会对发布包内制品执行一次真实挂载和卸载。OCI 配置不要求 EROFS，仍要求 sandboxd 能访问并解析配置的 digest 引用。Buildkite K8s 验收使用 OCI 模式；本地与 standalone 验证继续覆盖 EROFS 模式。

真实 runc 启动、双节点 SDK 和 PID 1 回收结果见 [本地验证记录](../testing/2026-09-17-runtime-environment.md)；OCI 三种模式及八组 Kubernetes 结果见 [Buildkite #30 正式验收](../testing/2026-09-18-runtime-environment-k8s.md)。

Jiuwenbox 的 Supervisor／Conch 节点盘点只读取后端清单和 cgroup 状态，不获取沙箱操作锁，
也不执行资源清理。Execd 身份、健康检查和已知执行的清理由各 Environment 的串行工作处理。
底层创建、删除任务在调用方超时或取消后仍保留执行记录和操作互斥，直到实际操作结束。
启动恢复先排空未完成执行；无法关联 Environment 的原生资源通过独立的权威恢复步骤清理。
未知归属、后端清单不可读或不完整时仍关闭节点准入，不能以空清单代替。后端部署约束见
[Jiuwenbox 配置](../testing/jiuwenbox-runtime.md#启动和配置)。


调用方可通过 `rootfs.type=local` 和绝对 `path` 选择已经准备的本地 rootfs；该来源独立于
默认 RuntimeProfile。制品转换、镜像环境和启动命令解析及跨节点分发由接入层负责。
创建参数见 [Environment create](../../platform/api/http/environment-create.md#caller-prepared-local-rootfs)。

## 受管主进程的正常停止

受信适配器可以为只有一个显式启动命令的工作负载配置 `graceful_stop`。普通创建请求不能自行启用。未设置时沿用原先的回收路径。节点在环境记录中发布 `draining`，按当前执行身份撤销路由。协调端在同一次状态提交中撤销普通唤醒请求，包括因容量不足而等待重试的请求。此后的普通唤醒返回冲突，不再排队或迁移。仅设置此选项时，删除已暂停环境不会重新执行应用，检查点随删除回收。

反向运行控制流的 `StopWorkload` 和内部 HTTP `POST /control/v1/workload/stop` 共用 Execd 实现。仅向受托主进程发送一次 TERM。进程应在完成应用提交后以 0 退出。控制操作以执行身份为幂等键，单次等待最多 10 秒。早于请求的退出、信号退出和非零状态都不能当作正常完成。节点发布 `stopped` 后才按原有流程移除运行时、确认停写及释放资源。超时或响应不明需核对实际执行状态。故障路径只能恢复持久存储中已提交的数据。

先升级所有读写这些策略的组件，再启用受管工作负载。降级前先停止新建、清空相关执行并核验仍待隔离的写者。旧组件可能忽略新协议字段。

### 受托进程的可选回收策略

挂载工作区时必须确认应用退出。故障后的数据恢复仅覆盖已写入持久存储的部分。

无挂载的工作负载可以由受信适配器设置 `stop_grace_seconds`（1 至 300 秒）限制关闭等待时间。超时会记录 `unconfirmed` 并继续原有运行时移除与停写确认。该状态不能证明应用已提交数据。

### 可选的暂停删除恢复

受信适配器显式设置 `restore_before_delete=true` 才允许平台在删除或到期时重新运行暂停应用。该策略要求 `graceful_stop=true` 且不得配置 `stop_grace_seconds`。恢复只用于正常退出，期间不开放入口。应用仍可能产生出站副作用，部署者必须确认重启安全。容量不足时保留检查点和卷归属，重试关闭。

若暂停环境的原节点已失效，协调端拒绝直接删除，并从自动到期回收中排除该环境。保留检查点引用和卷归属不保证底层介质可用。检查点未过期、未进入关闭阶段且满足迁移条件时，可显式恢复后再删除。已过期或关闭中失去节点时需人工保全数据和处理故障，不自动强删，也不允许仅凭心跳丢失解锁旧写者。此策略牺牲回收及时性以避免静默丢失尚未写入持久卷的数据。

从曾隐式恢复的试验版本升级前，先停止新建并在旧版本上完成受管环境的正常关闭。旧记录缺少新策略声明，不能在仍有暂停任务时混用版本。

### 可选的应用检查点协作

需要在检查点前收束应用活动的受托进程可另启用 `cooperative_checkpoint`。Execd 在 guest 内通过固定 Unix 套接字 `/tmp/adx-workload/checkpoint.sock` 发送单行 `prepare`、`continue`（回滚或源端继续）或 `restore`。应用须在私有目录创建套接字，每次完成对应操作后回复 `ok\n` 并关闭连接。通知限时 5 秒，拒绝、断连或超时都会阻止对应阶段报告成功。准备动作及恢复接单须幂等。普通进程默认不触发此协议。

该选项与正常停止独立。准备失败后，只有确认回滚成功才能恢复接单并对同一操作重放取消。回滚失败保留失败状态，不能对外报告为可用。
