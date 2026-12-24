# 内置运行环境

统一部署配置的 `runtime_profile` 定义实例默认根文件系统和 bootstrap。运行环境可以来自本地 EROFS 文件，也可以来自同一个不可变 OCI image。Linux 发布包的默认本地 rootfs 基于 `openeuler/openeuler:24.03-lts`，保留发行版自带的 bash、GNU 工具、共享库、CA 证书及 Python，Execd 随包独立安装。显式配置的 OCI 来源由部署者准备。

```json
{
  "runtime_profile": {
    "rootfs": {
      "runtime_class": "runsc",
      "type": "local",
      "path": "/opt/adx/current/runtime/adx-runtime-rootfs.img",
      "readonly": false
    },
    "env": {"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"}
  }
}
```

对于本地 RootFS，`adxctl` 的完整 YAML 和 profile 配置都可省略整个 `runtime_profile.bootstrap`。上例省略了该字段。若 `package_dir` 的最后一段为 `current`，安装前缀取其父目录，否则取 `package_dir` 本身。加载时不解析软链接。例如 runsc 和 runc 使用 `/srv/adx/current` 和 `/srv/adx` 时都默认使用 `/srv/adx/runtime/execd`。Kata 和 Firecracker 省略 `bootstrap` 时，`adxctl render` 从包内 `manifest.json` 读取摘要，将默认根镜像和启动盘分别固定到 `<prefix>/runtime/<根镜像摘要>.erofs` 和 `<prefix>/runtime/execd/bootstrap/<启动盘摘要>.erofs`。升级或回滚切换 `current` 时，已渲染的路径保持不变。使用新制品需重新渲染并重启对应服务。自定义根镜像路径和显式指定的独立 EROFS 启动盘保持不变。

升级到 `split-v1` 发布包后，`adxctl` 在加载配置时识别以下两种旧本地配置，保留原始 YAML 和环境文件。

- 完整配置或 profile 中，`bootstrap` 和 `rootfs` 指向包内同一份 `runtime/adx-runtime-rootfs.img`，EROFS 挂载到 `/__adx`，入口为 `/__adx/usr/local/bin/adx-execd`。runsc 使用独立 init 和 Execd，runc、Supervisor 和 Conch 直接启动挂载的 Execd，Kata 和 Firecracker 改挂独立启动盘。转换为 bind 时忽略指向同一镜像和入口的旧 `jiuwenbox.bootstrap`，包括旧根镜像的摘要。
- profile 只覆盖 `bootstrap.root`，且它和 `rootfs.path` 指向同一个 `.img` 文件。保留该根镜像路径，改用包内启动程序。多阶段镜像若单独提供 RootFS，需从 `install.sh` 的安装结果复制完整的 `bin/` 和 `manifest.json`。缺少 RootFS 元数据时，这种写法使用 `bin/runtime/` 下的只读挂载目录。

重新启动服务后，新建环境使用新入口。此转换不迁移既有实例或旧布局的快照。

其他显式配置优先。自定义目录可指定 `bootstrap: {type: bind, root: /data/runtime/execd, target: /__adx, entrypoint: [/__adx_init/adx-init]}`。无效的显式配置会报错。直接启动服务时仍需提供完整的运行环境配置。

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
| 不传 image | 部署的默认根作为 rootfs。本地根另外只读挂载 Execd。 |
| 指定 image | 用户镜像作为根文件系统。按配置将独立启动 EROFS、Execd 目录或 OCI 环境只读挂载到 `/__adx`。OCI 目录使用 `ro+rbind`，确保 runc 执行递归 bind 后保持只读；用户镜像不需要预装 Execd。 |
| 仅指定 runtime | 在配置允许的后端中选择，保留内置环境，沿用对应的启动挂载。 |
| 仅指定 readonly | 只覆盖默认 rootfs 的只读属性，保留部署配置中的来源、runtime 和 bootstrap，沿用对应的启动挂载。 |
| 指定 image 或 S3 来源 | 原子替换默认 rootfs 来源；未指定的 runtime 和 readonly 继续继承部署默认值，并把配置的 bootstrap 只读挂载到 `/__adx` 提供 Execd。 |

EROFS 本身不会被修改；`rootfs.readonly=false` 表示实例获得自己的可写文件系统。执行后端支持范围仍由 sandboxd 决定。

Rootfs 按既有 `SandboxdExecutor` 的 overlay 契约解析：API Server 先复制部署配置，用户请求中的
`runtime` 和 `readonly` 分别覆盖对应字段；只有请求明确携带 image 或 S3 来源时才整体替换来源。
省略字段不会被反序列化默认值覆盖。公开 API 不接受平台 bootstrap 路径，部署配置中的本地 EROFS 来源也不会
暴露为租户输入。

API Server 在发起内部 RPC 前校验 overlay：`runtime` 必须是非空字符串，`readonly` 必须是布尔值；
只要出现 `imageurl`、`storageInfo` 或 `path` 就必须显式声明 `type`；image、S3、local 三类来源字段不能
混用，选中的来源必须完整。顶层 `image` 与 `rootfs` 中的显式来源也不能同时指定。部署侧可以使用 local
来源，用户根的单独配置见 [Local rootfs](../../platform/api/http/environment-create.md#caller-prepared-local-rootfs)。

API Server 把合并后的配置放入 `EnvironmentSpec.runtime_profile`（`RuntimeProfile`），由 Coordinator 与实例一起持久化。快照创建继承源实例配置；
公开请求的 `runtime` 会映射成 `EnvironmentSpec.runtime_class`。adxlet 允许该值和 `readonly` 覆盖，并校验实际使用的根或 bootstrap 来源、入口和部署环境变量与本机配置一致，防止用户把可信部署配置替换成任意节点路径。部署包 manifest 记录制品摘要；不要原地替换正在
使用的制品，升级时应使用新的版本路径。

### 在同一套部署中选择 Kata 或 Firecracker

标准 Linux 安装包使用 runsc 或 runc 作为默认后端时，保留原 bind 配置。执行 `install.sh` 会同时将 `runtime/adx-bootstrap.img` 按自身 SHA-256 安装到 `<prefix>/runtime/execd/bootstrap/<启动盘摘要>.erofs`。当 bind 目录是 `<prefix>/runtime/execd` 时，`adxctl render` 把该绝对路径写入 API Server 和 adxlet 的 `runtime_profile.vm_bootstrap`。自定义 bind 目录或直接启动服务时，可在两端显式设置这一字段，指向同一份独立只读启动镜像。部署方负责提供不可变路径。

AKernel 等使用自有 RootFS 的镜像可以沿用现有的 `runtime/execd/` 目录复制规则。该目录下的 `<Execd 摘要>/` 只包含供 bind 挂载的 Execd，旁边的 `bootstrap/` 保存 VM 启动盘。控制面和节点需要使用同一版本的 ADX 发布包和配套运行时制品。

- 请求指定 `runtime: kata`、`firecracker` 或 `firecracker-pvm` 时，API Server 选择这份启动盘。实例只保存选中的 bootstrap。启动盘挂到 `/__adx`，直接运行 `/__adx/usr/local/bin/adx-execd`。用户挂载不能覆盖该目录、其父目录或子路径。
- 普通新建 VM 时，如果两端的部署默认根都是 local，adxlet 只在执行副本中使用本机配置的默认根路径，保留请求的只读设置。请求显式指定的镜像、S3 或本地根仍优先。Coordinator 保存原请求，滚动升级期间不同节点的默认根版本可以不同。启动盘、入口和部署环境变量仍须匹配。冷重启和快照恢复仍执行原有校验，默认根路径不一致时可能被拒绝。runsc 和 runc 的创建及恢复规则不变。
- 节点需要安装并启用相应的 sandboxd 后端。Kata 需要可用的 EROFS loop 挂载和 virtiofs，Firecracker 将启动盘作为只读块设备。标准摘要启动盘要求节点声明对应的 runtime，且 `ADX_RECOVERY_VM_BOOTSTRAP` 标签与请求路径完全一致。缺少标签的旧节点不能承接这类请求。对于非标准路径的历史独立 EROFS 配置，仍允许未上报启动盘标签且没有 Execd bind 标签的节点参与调度。adxlet 复核本机配置。此标签只用于选择启动盘，不代表跨节点快照恢复能力。
- 升级时先安装配套制品，更新 Coordinator 和节点，再切换 API Server。旧进程不能读取带新字段的配置，回滚时用原版本的 `adxctl` 重新渲染。已经显式配置独立 EROFS 或 OCI 的部署沿用原设置。仅部署 VM 时可以省略整个 `bootstrap`，不要把示例中的 runsc bind 配置原样用于 VM。

#### Checkpoint 兼容性

当前配套的 sandboxd 未为 Kata 声明 checkpoint/restore 能力。Firecracker 支持 checkpoint/restore，但本方案不支持跨版本恢复，也不保证跨节点恢复。恢复同版本实例时应保留原启动盘路径和内容，以及匹配的 RootFS、VMM、内核和 initrd。按摘要安装只用于区分启动盘版本，VM 不会自动下载历史启动盘。需要恢复旧快照时，应保留原版本的恢复环境。

### runsc 独立挂载 Execd 和 init

Linux 发布包只构建一份 `runtime/adx-runtime-rootfs.img`，其中不含 Execd。执行 `sudo ./install.sh --prefix /opt/adx` 即可准备节点。上面的配置用于 `adxctl`，渲染时从 `package_dir/manifest.json` 读取 `runtime/adx-execd` 的 SHA256，拼出 `/opt/adx/runtime/execd/<摘要>`。指向包内默认镜像的路径同时解析为 `/opt/adx/runtime/<RootFS摘要>.erofs`。直接用 JSON 启动 API Server 和 adxlet 时须提供已解析的绝对路径。控制面和节点使用相同的发布清单。

- runsc 对默认根和自定义根均只读挂载 `/__adx_init` 和 `/__adx`。静态 PID 1 将自身复制到 sealed memfd，启动 `/__adx/usr/local/bin/adx-execd`，转发信号并回收孤儿进程。Execd 从文件运行。
- runc 和 [Jiuwenbox](../testing/jiuwenbox-runtime.md#启动和配置) 直接启动 `/__adx/usr/local/bin/adx-execd`。用户挂载不得覆盖平台目录或其子路径。
- Kata、Firecracker（含 `firecracker-pvm`）和 `managedRuntimeProfile` 使用独立启动镜像。保留本地 RootFS，设置 `bootstrap.type` 为 `erofs`，`root` 为部署方提供的不可变路径（例如 `/srv/adx/images/v1/adx-bootstrap.img`），`target` 为 `/__adx`，`entrypoint` 为 `["/__adx/usr/local/bin/adx-execd"]`。托管后端的 BootstrapRoot 需与该路径一致。独立启动盘不在默认根摘要内，此模式不声明基于 runsc 的跨节点恢复能力，也不提供 Execd 历史版本下载。
- 构建启用 envd 时，默认根内的路径为 `/usr/local/bin/envd`，独立启动镜像挂载后的路径为 `/__adx/usr/local/bin/envd`。runsc 的默认根和自定义根均可按需[独立挂载 envd](e2b-compatibility.md#构建与配置)。手工部署时，`runtime/envd` 目录只放 `envd`，目录和文件均为 `root:root 0555`。

对于 runsc 的 bind 部署，安装器按摘要安装独立副本。节点注册时核对目录、权限、架构和摘要。运行中保持目录不可变，升级时排空旧节点，随新节点部署当前版本。新建使用节点自带版本。恢复和再次拍快照沿用原实例版本。普通实例跨版本恢复后，如果异常退出触发重启策略，新进程仍使用原实例绑定的 Execd，不重放快照。旧入口的快照需保留原恢复池。验证见 [E2E 说明](../../build/e2e/README.md)。

#### 历史归档与恢复

runsc 使用 bind 挂载 Execd 时，若快照后端为 `distributed_fs` 或配置了固定 `endpoint` 的 `s3`（含 OBS），adxlet 默认开启历史归档与下载。每个节点的历史版本缓存预算为 512 MiB，按需占用，与 Checkpoint 缓存分开计算。未配置快照存储、仅使用本地存储或 S3 未固定 endpoint 时，默认关闭。

在 adxlet 服务的 `config` 中显式设置 `execd_cache_bytes`（Helm 对应 `node.execd_cache_bytes`）可覆盖默认值。开启时预算至少为 `134217728` 字节（128 MiB），保证能容纳一份最大规格的 Execd。设为 `0` 则关闭归档、下载和历史恢复能力声明。升级时若要维持原先关闭的行为，使用以下配置。

```yaml
execd_cache_bytes: 0
```

启用后，adxlet 需要写入 `runtime/execd`，sandboxd 从同一绝对路径读取。目录由 root 管理，组和其他用户无写权限。每个节点仅允许一个管理进程写入。同一快照后端和存储前缀内的节点共享制品。需要隔离时使用不同的存储前缀或根目录。

- 发布和新建均不上传。Pause、工作负载 checkpoint、普通及黄金快照在 Prepare 前使用快照后端和 scope。Local 保留本地树。共享存储按 `_execd/v2/linux/<arch>/sha256/<ELF摘要>/artifact` 查找原始 ELF。命中只查长度，明确缺失才创建。S3 需要固定 endpoint 和条件创建，共享文件系统需要硬链接和目录同步。并发冲突时回读核验，失败终止本次捕获。远端制品长期保留。
- 平台记录实测的 `ADX_RECOVERY_EXECD_BIND` 和 `ADX_RECOVERY_EXECD_SHA256`。共享捕获确认归档后才在恢复信息中写入 `ADX_RECOVERY_EXECD_HISTORY`，值为运行目录。缺少这项记录时，跨节点恢复和克隆必须选择已部署原版本的节点。按可信快照摘要校验下载内容，可发现等长损坏。跨节点还要求 runsc 摘要和存储范围匹配。默认根核对 EROFS 路径和摘要，自定义根需要不可变 OCI 引用。计划迁移只支持默认本地根。
- 计划迁移 Running 实例时，Coordinator 按实例实际使用的 Execd、源节点归档能力和目标节点恢复能力预选。Pause 后按实际恢复点复核版本、运行时和存储范围，再提交归属。目标 Adxlet 在实际恢复时先核对 Execd，缺少时从快照后端下载并校验，再准备 Checkpoint 文件。迁移已暂停的实例时，第一次 Resume 才需要读取历史制品。
- 自动恢复时，Execd 准备阶段的临时存储错误可在目标节点重试。提交归属后不会自动切回源节点。摘要不符时拒绝启动，禁止改用节点当前版本。同一节点合并相同 scope、摘要和操作的在途请求。每节点最多两个并发归档或取件任务，单个 ELF 上限 128 MiB。
- 启用历史管理时，`runtime/execd` 由 ADX 独占。节点首次完成实例及本地快照盘点后，清理无引用的旧版本，不区分安装或下载来源。当前版本、在用版本、本地快照依赖及状态未确认的版本保留。单个历史缓存损坏不阻止节点启动，有归档的版本在恢复时按需重新下载。安装历史版本前，若剩余预算不足，则按最近最少使用顺序回收无引用的历史版本，空间够用即停止。其他实例暂时占用空间时允许自动恢复重试。
- 退池前在空缓存验证两代恢复。早期试验版的带签名头对象和路径含旧 `domain` 的归档不会自动迁移，旧快照需保留能提供原版本的节点。隔离 Linux 容器的冷恢复和再拍测试见 [execd_history.sh](../../build/release/tests/execd_history.sh)。

### 其他运行环境

Kata 的 PTY 同样由 guest 内的 Execd 分配。adxlet 在 Kata 创建请求中为 `/dev/pts` 添加独立的 `devpts` 挂载，由执行后端在创建容器时准备；无需在 guest 中授予 `CAP_SYS_ADMIN` 或自行执行 mount。若请求已有 `/dev/pts` 挂载，保留该配置，由配置者保证终端设备可用。其他 runtime 的终端准备保持各自后端行为。旧节点侧 `sbox exec -t` 的运行时终端路径与 Execd 原生 PTY 不同；对照及回归证据见 [Kata 定位记录](../testing/2026-10-09-h2-close-and-acl.md#kata-旧镜像对照)。

发布构建需要原生 musl Rust target、musl C 工具链、`curl`、`erofs-utils` 和 `readelf`。
`build/runtime/rootfs.py` 按目标架构读取 `third_party/runtime-rootfs/source.json`，在构建时下载固定的 openEuler 文件系统归档并校验大小与 SHA256；不依赖构建机 Docker。离线构建可设置 `ADX_RUNTIME_ROOTFS_ARCHIVE` 指向同一归档的本地副本，仍执行相同校验。部署与沙箱创建直接使用随包本地 EROFS，不拉取 openEuler 镜像。

发行版的目录权限、用户数据库、bash 与共享库保持原样；不会从构建宿主复制动态库。
Execd 和可选 envd 必须为静态可执行文件。可选 envd 使用发行版 `/bin/bash`，默认用户仍由 `--envd-default-user` 指定。发布包包含 `runtime/adx-runtime-rootfs.json`，记录基础 OCI manifest、归档摘要、布局和最终 EROFS 摘要；包校验同时检查这些字段与目标架构。构建示例与进程部署见 [standalone](standalone.md)。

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
