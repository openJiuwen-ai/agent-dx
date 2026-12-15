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
| 指定 image | 用户镜像作为根文件系统。按配置将完整 EROFS、最小 Execd 目录或 OCI 环境只读挂载到 `/__adx`。OCI 目录使用 `ro+rbind`，确保 runc 执行递归 bind 后保持只读；用户镜像不需要预装 Execd。 |
| 仅指定 runtime | 在配置允许的后端中选择，保留内置环境，不添加 bootstrap 挂载。 |
| 仅指定 readonly | 只覆盖默认 rootfs 的只读属性，保留部署配置中的来源、runtime 和 bootstrap，不添加 bootstrap 挂载。 |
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

### 普通 runsc 的最小 Execd 挂载

默认仍使用上述完整环境。只在运行普通 runsc 的隔离池启用下列选项。Linux 节点从已校验的发布包执行 `sudo ./install.sh --prefix /opt/adx --execd-bind`，记录输出的 `Execd bind root`。将所有 API Server 与匹配节点的 `runtime_profile.bootstrap` 改成以下配置，替换摘要占位符，保留现有 `image_process_config`、`env` 和默认本地 EROFS 根。摘要取自同一包的 `manifest.json` 中的 `files["runtime/adx-execd"]`。

```yaml
runtime_profile:
  rootfs:
    runtime_class: runsc
    type: local
    path: /opt/adx/current/runtime/adx-runtime-rootfs.img
    readonly: false
  bootstrap:
    type: bind
    root: /opt/adx/runtime/execd/<sha256>
    target: /__adx
    entrypoint: ["/__adx/usr/local/bin/adx-execd"]
    image_process_config: /etc/adx-image-process.json
```

安装器在包外准备独立副本，验证后按摘要发布。重复安装复用原目录，发现已有内容不符时退出。确保 adxlet 和 sandboxd 的挂载命名空间在相同绝对路径可见同一目录。只允许根目录、`usr/local/bin` 各级目录和静态 `adx-execd`，全部为 root:root、0555。节点在注册前检查树结构、文件类型、架构和摘要，拒绝缺件、软链、杂项或权限错误。会话期间保持制品不可变，常规创建只发路径。不要用 current 软链作为 bind 源。

默认沙箱仍从完整根执行原入口，保留 1777 的 /tmp。自定义根使用独立的只读 bind，用户根保持挂载在 /。禁止覆盖平台目录或其子路径。此配置仅支持 runsc。要求额外服务的自定义根、Jiuwenbox 和使用 `managedRuntimeProfile` 的请求应保留原部署池。入口、PID 1、镜像进程配置和控制身份保持现有语义。

恢复时，默认根核对实际根路径、根摘要、runsc 和执行环境，忽略未挂载的 bootstrap 来源差异。历史自定义 EROFS 仍需匹配旧池。新 bind 快照记录 `ADX_RECOVERY_EXECD_BIND` 和 `ADX_RECOVERY_EXECD_SHA256`，目标在加载前复测。原始挂载目标和类型由持久化的 RuntimeProfile 固定。跨节点还需要原始不可变 OCI 引用、匹配的 `checkpoint_runtime_binaries.runsc`、共享存储别名和 scope。缺少 bind 证据时不能使用旧证明补齐。只有默认本地根可做计划迁移。

先更新能识别该配置与快照证据的控制面和节点，再核对节点标签、隔离新建流量。回退时先停用新的 bind 创建，保留已有实例、摘要目录及兼容恢复池。未配置历史归档的节点只使用已部署的版本。按 [E2E 说明](../../build/e2e/README.md) 在目标环境验收。

Execd 在 Linux PID 1 场景内置进程回收：单线程启动阶段 fork 实际服务进程，PID 1 转发信号并回收已退出的孤儿；HTTP/命令/PTY 服务子进程保留自身的子进程等待逻辑。主服务退出后返回对应退出码（信号退出为 `128+signal`）。非 PID 1 启动维持原行为，孤儿由所在环境的 init 管理。

### 独立 init 和历史 Execd

在原生 Linux 发布机用 `ADX_SPLIT_EXECD=1` 运行 [build.sh](../../build/release/build.sh)。需安装 `musl-gcc`。发布包保留原 EROFS，并增加独立静态 `adx-init`、`adx-split-rootfs.img` 和配套 JSON。使用上文的 `--execd-bind` 安装。按包清单中的 `files["runtime/adx-split-rootfs.img"]` 填写根摘要。控制面与节点一起更新以下两项，其余沿用上文的 bind 配置。

- `runtime_profile.rootfs.path` 设为 `/opt/adx/runtime/<根摘要>.erofs`。
- `runtime_profile.bootstrap.entrypoint` 设为 `["/__adx_init/adx-init"]`。

两个只读挂载对默认根和自定义根都生效。PID 1 将自身复制到 sealed memfd，关闭原文件后启动 `/__adx/usr/local/bin/adx-execd`，转发信号并回收孤儿。Execd 始终从文件运行。恢复后沿用原版本，缺少所需能力时保留原恢复点并排查兼容性。旧入口继续使用旧布局。拆分默认根还要匹配实测根路径和摘要，不能只比较 Execd 版本。

#### 签名和启用

历史归档独立启用，适用于普通 runsc 的 bind 实例。发布侧准备 Ed25519 签名密钥。节点只接收公钥、签名头和已校验的包。示例策略中的 `release1` 对应 32 字节原始公钥的小写十六进制值。每个域使用固定的发布信任链。节点在启动时加载本地公钥、域、静态禁用列表和缓存预算。更改这些信任配置需建立新会话。动态执行限制由下文的 Coordinator 策略控制。

```json
{
  "domain": "pool1",
  "keys": {"release1": "<64 hex characters>"},
  "denied": [],
  "cache_bytes": 536870912
}
```

在与发布目标同架构的隔离签署机上，从已验证的 manifest 读取 `EXECD_SHA`。以下命令只生成 4096 字节的签名头。`SIGNING_KEY` 指向发布侧 Ed25519 PKCS#8 DER 文件，禁止打入节点镜像或发布包。

```sh
cargo build --locked -p adx-checkpoint-storage --example execd_archive
tool="${CARGO_TARGET_DIR:-target}/debug/examples/execd_archive"
"$tool" sign policy.json "$EXECD_SHA" "$PACKAGE/runtime/adx-execd" "$EXECD_SHA.header" release1 "$SIGNING_KEY"
```

在已安装包的节点上，以 root 部署相应头文件和策略。先安装头，再启用策略。确保 `runtime`、`execd` 和 `execd-headers` 是 root 管理的物理目录，组和其他用户无写权限。只允许一个管理进程在同一节点写这些目录。adxlet 需要写入临时树并原子发布，sandboxd 必须能读取同一绝对路径。不要将策略或头文件放进 guest 挂载树。

```sh
install -d -o root -g root -m 0755 /opt/adx/runtime/execd-headers
install -o root -g root -m 0444 "$EXECD_SHA.header" "/opt/adx/runtime/execd-headers/$EXECD_SHA"
install -o root -g root -m 0444 policy.json /opt/adx/runtime/execd-history.json
```

#### 调整执行策略

需要限制已部署的 bind 版本时，在 Coordinator 的 `services[].config` 中指定 `execd_policy_file`。使用仅运维可写的绝对路径，所有候选主节点分发同一文件。以下示例将一个版本限制为仅恢复。替换示例摘要、操作者和原因后再使用。

```json
{
  "revision": 1,
  "operator": "release-operator",
  "reason": "旧版本只保留已有恢复点",
  "restore_only": ["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
  "denied": []
}
```

- 首次启用前，升级全部 Coordinator 读者和 bind 节点。旧读者可能无法识别新控制字段，旧节点不执行动态限制。未配置且从未写入时，沿用部署配置。
- 在同一文件系统原子替换文件，每次提高 `revision`。Coordinator 在启动和维护周期读取，按现有主节点权限将当前策略写入 Redis，并通过注册心跳下发。同修订内容冲突、旧修订和无效配置均被拒绝。运行中加载失败继续使用上次已提交策略。切主后仍使用已持久化的限制。撤销限制也要提交更高修订，删除文件不会清空策略。
- `restore_only` 拒绝用指定摘要新建，允许恢复和克隆。`denied` 同时拒绝这两类执行，优先于仅恢复。节点本地静态禁止项仍生效。更新不会终止已运行实例。已收到策略的节点超过三个心跳间隔未刷新时，拒绝新的 bind 执行。冷准备在提交归属时核对策略修订、节点会话及回执期限，节点启动前再次判断。
- 紧急禁用时先暂停新请求，核对各节点心跳、策略加载记录和已运行实例。隔离未确认的节点并处理在途请求。当前没有全网确认屏障，单次写入成功不能证明所有节点均已执行限制。

#### 归档、恢复和回退

- 发布和普通创建均不上传。Pause、工作负载 checkpoint、普通和黄金快照使用实际配置的存储。Local 保留本地树。共享捕获在 Prepare 前按原 scope 查 `_execd/v1/<domain>/linux/<arch>/sha256/<ELF摘要>/artifact`。命中只检查长度，等长损坏在读取或回填核验时发现。仅明确缺失才尝试创建。S3 要求固定 endpoint 和条件创建，共享文件系统要求硬链接及目录同步。并发冲突回读验证。失败终止本次请求，禁止降为本地。Redis 继续记录原有快照、归属和恢复证据，未新增归档索引或上传租约。
- 优先选择已部署相同版本的节点。冷恢复要求原路径、scope、实测运行时、根及挂载布局均匹配。目标按本地策略验签并校验摘要，先准备、再提交归属，准备回执有效期 60 秒。加载前再次检查恢复证据。默认 B 的节点可以恢复并再拍 A，新建仍用 B。历史 ELF 限 128 MiB，每节点最多两个并发归档或取件任务。缓存高水位默认 512 MiB，按最近使用顺序尝试清至 80%。重启时计入现有非默认历史树的 ELF 大小。首次完整核对节点执行和快照之前，保留重启前的树。仅回收由本节点下载、文件身份与 `execd-headers/<摘要>.cached` 一致且空闲至少 60 秒的树。部署树、在用和状态未明的执行、本地快照依赖都保留。剩余空间不足时拒绝准备。
- 同一节点按存储范围、摘要和操作合并在途请求。一个调用者取消不影响其余等待者。准备回执绑定环境和代次，只在本次恢复复用校验结果。回执丢失或节点重启后重新验签、校验 ELF。部署目录由单个管理进程写入，切换部署前先排空并停止原节点，禁止在线覆盖已发布目录。
- 退池前对每个域、架构分别导出 StoredEnvironment 和 Snapshot，每行一个 JSON 对象。用 `python3 build/release/execd_inventory.py export.jsonl --domain pool1 --arch aarch64` 只读汇总。导出可能包含敏感配置，限制访问。逐组复核模板、备份、外部导出、部署回滚和在途引用。报告只覆盖输入记录，不授权物理删除。
- 对有完整证据的存量 A，使用原始发布 ELF 和签名头运行下面的预览。最后一个参数为包含 `store-id` 的已挂载共享前缀，或单独的 S3 StorageConfig JSON 文件。S3 使用运维环境的授权及独立的本地暂存目录。先核对原后端、scope 和挂载，再显式回填缺件。重复执行会核验已有制品。旧 EROFS、证据不足和本地快照继续保留原池。

```sh
"$tool" preview policy.json "$EXECD_SHA" "$ELF" "$EXECD_SHA.header" "$STORE"
"$tool" backfill policy.json "$EXECD_SHA" "$ELF" "$EXECD_SHA.header" "$STORE"
```

先部署读者并在空缓存验证两代恢复，再撤旧池。轮换公钥时保留仍有引用的验签材料。`denied` 使用完整小写 SHA-256，拒绝已禁用版本，包括缓存命中。回退前停接新恢复并排空在途任务，确认原池覆盖全部保留点后才能撤下策略。远端制品长期保留，快照删除不会触发制品删除。隔离 Linux 容器的签名、冷恢复和再拍测试见 [execd_history.sh](../../build/release/tests/execd_history.sh)。

### 其他运行环境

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
