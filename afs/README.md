# Agent FS（AFS）

Agent FS（AFS）是 Agent DX 的可选文件系统子系统，为工作负载提供
OwnerFs 与 DistributedFs（DFS）两种文件访问模式。`afs-meta` 管理命名空间、
租约、文件版本、布局与副本目录；`afs-node` 管理 FUSE 挂载、OwnerFs Home
访问、DFS 数据与节点间传输。文件系统权威状态与 Platform Environment 生命周期
保持独立，只复用 ADX 的构建、发布与进程管理入口。

AFS 默认不进入普通 ADX 构建和发布包；通过 `ADX_WITH_AFS=1` 显式启用。
跨节点部署支持三种模式：无证书 Plain、证书认证后 Plain、全程加密 mTLS。
三种模式都使用 `cluster_nodes` 和实际 TCP 对端 IP 绑定节点身份。
`auth_mode` 默认 `"mtls"`，Plain 必须显式设置为 `"plain"`。
`plain` 禁止证书字段并要求 `tls_encryption_enabled=false`；
`mtls` 要求完整证书，`tls_encryption_enabled` 省略时默认为 `true`；
认证后 Plain 必须显式设置 `tls_encryption_enabled=false`。
Plain 不提供密码学身份认证；任何能够以 `cluster_nodes` 中节点 IP 作为源地址
访问 AFS 的主体，包括同机 hostNetwork 工作负载，都会获得该节点的 AFS 权限。
Plain 只应用于节点内工作负载可信、网络源地址受控的环境。
DFS Peer 客户端允许接收 128 KiB HTTP/2 DATA 帧；业务消息、流控窗口、正文预算、
并发和校验合同保持不变，对端仍可发送更小的帧。

![AFS 架构总览](../assets/architecture/afs.svg)

详细路径见[AFS 架构与时序图](../docs/architecture/afs.md)。

## 组件范围

| 目录 | 角色 |
| --- | --- |
| `Cargo.toml`、`src/` | 主 crate `afs`：产品二进制 `afs-meta`、`afs-node`，包含 Meta、Node、OwnerFs、DFS、FUSE 适配和运行时装配 |
| `crates/` | AFS 域内的库 crate，被主 crate 与工具依赖；一句话职责同时写在各自 `Cargo.toml` 的 `description` |
| `crates/client/` | `afs-client`：本机 SDK（UDS 控制 + 共享内存 usrbio）；`examples/` 只放 SDK 用法示例 |
| `crates/error/` | `afs-error`：与协议无关的稳定错误合同（码表在 `error-codes.toml`） |
| `crates/logging/` | `afs-logging`：进程日志 |
| `crates/metrics/` | `afs-metrics`：Prometheus 注册表与 OpenMetrics 编码 |
| `crates/protocol/` | `afs-protocol`：proto 定义、生成的 gRPC 代码与集群线协议版本 |
| `crates/tracing/` | `afs-tracing`：分布式追踪上下文与进程运行时 |
| `crates/transport/` | `afs-transport`：gRPC/TLS、共享内存、ring 与可选 RDMA |
| `tools/` | `afs-tools`：度量工具与诊断探针，**不进发布包**，见 [tools/README.md](tools/README.md) |
| `tests/` | 只放测试：Cargo 集成与契约测试、e2e 运行器 `run.py`、fixtures、suites |
| `scripts/` | 开发期检查脚本（如依赖边计数） |
| `error-codes.toml` | 错误码表，由 `afs-error` 编译期引用 |

配置示例只有一份权威来源：[build/config/examples/afs/](../build/config/examples/afs/)（随 `ADX_WITH_AFS=1` 发布包分发，`tests/config_contract.rs` 直接解析它）。

来源、路径映射和许可证记录保存在 `docs/migration/`；它们不定义当前运行合同。
FUSE 依赖使用根工作区声明的官方固定 `fuser =0.18.0`。

## ADX checkpoint 存储导入

`afs-node` 可为 ADX 提供独立于 workspace 的快照存储登记和导入控制面。不配置
`[checkpoint_store]` 时不启动该服务。启用要求 OwnerFs Node、全程 mTLS 和 Meta；
`export_host` 必须是该 AFS Node 身份绑定的 IPv4 地址。`socket_path`、`data_root`、
`import_root` 是无链接的绝对路径，任意两者不得相同或相互包含；UDS 父目录与专用导入根
应预先创建为 AFS 服务用户拥有的 `0700` 目录。套接字为 `0600`，ADX 与 AFS 使用同一服务 UID。
`export_path` 是相对于源节点 NFSv4 伪根、以 `/` 为首的网络导出路径，不属于本机文件系统，
因此不参与上述重叠检查。导出需由部署方预先提供，AFS 不修改 NFS 导出表。目标服务的挂载
命名空间必须能看到 AFS 建立的导入。

- 待注册的本地数据根内由 ADX 写入普通文件 `.adx-checkpoint-instance`，JSON 为
  `{ "store_id": "…", "incarnation": "…" }`。换盘或重建数据根须换实例标识。
- 私有 HTTP `POST /v1/checkpoint-stores` 接受上述身份对象，成功响应包含本地数据根
  `path`。`GET /v1/checkpoint-stores/{store_id}?incarnation=…` 查询同一实例；未准备
  好的导入不返回 `path`，GET 不挂载。`POST /v1/checkpoint-stores/{store_id}/imports`
  对指定 `incarnation` 按需建立或复用只读导入，只在验证来源、挂载类型、只读属性
  和 marker 后返回目标本机路径。ADX 按制品 ID 读取文件，快照字节不经 AFS HTTP。
- 新导入在发布之前失败、超时或取消时，只回滚该次尝试的私有挂载目录；挂载助手退出后
  才清理。若无法确认助手退出或挂载安全归属，则不强行清理。
- 源 AFS 重启后用有效 marker 重新登记当前进程会话；重新登记前无法从 Meta 获取
  可用位置。v1 不提供卸载／删除接口，不覆盖或自动回收已发布的导入；运行进程可能仍需
  旧路径，维护时只能在确认没有使用者后清理。源存储不可达不提供副本接管。

## 模式选择与运行边界

- `fs = "ownerfs"`：小规模 Agent workspace，以 Home 节点真实目录为权威，
  远端 Node 经授权 peer 访问。
- `fs = "dfs"`：已提交数据以不可变 chunk/FileVersion 表示，适合一写多读。
- `fs = "all"`：同一进程启用两种模式，但挂载、状态机和验收结论仍相互独立。

本工作树 local-file 的操作日志格式、旧目录拒绝及尚未完成的回收限制见
[Meta 部署合同](../docs/deployment/afs.md#meta-操作日志与数据目录)。

历史结果／watch 有界不表示全部权威实体有界：旧 NodeSession 拒绝记录、未完成及失败
命令仍保留；安全回收范围和限制见上述部署合同。

Meta 默认把操作日志放在 etcd（需配置 `meta_etcd_endpoints`），也可显式选择 `local-file`、`redis`（`meta_store = "local-file"`／`"redis"`，Meta 仍单进程，
持久性与性能边界见[部署说明](../docs/deployment/afs.md#meta-操作日志的-redisetcd-后端)）。`memory` 仅适合一次性演示；
多 Meta/HA、完整 POSIX、跨节点文件锁、复杂故障矩阵和性能达标不在当前承诺内。
Operator 负责创建 namespace/root grant、配置挂载和回收引用；Environment 创建尚不会
自动 provision/mount/reclaim AFS。

## 构建入口

默认入口保持 Agent DX 原行为：

```sh
make rust-check
make rust-test
make platform-release
```

显式文件系统入口：

```sh
ADX_WITH_AFS=1 make afs-check
ADX_WITH_AFS=1 make platform-release
python3 build/ci/run.py afs
```

包流水线显式设置 `ADX_WITH_AFS=1` 时才运行 AFS 组件步骤；共享 source gate
同样读取该开关以纳入 AFS lint。仓内脚本不根据文件变化自行推断或打开该开关。
默认包始终排除 `afs-meta`、`afs-node` 和 AFS 示例配置。

SHM 的 memfd、sealing 与原子 CLOEXEC FD 传递实现及对应运行测试只在 Linux 编译。macOS 上返回 `ShmError::Unsupported`，仅检查该不支持契约；这不代表 AFS/FUSE 在 macOS 可运行。

HIXL 为 OwnerFs 提供可选的远端缓冲读写。只读快照按窗口渐进顺序读取。共享槽双窗口模式可在首窗返回前预取第二窗。首读和缓存命中都可向 FUSE 返回已校验窗口的共享切片，跨窗口回复按需拼接。

开启 `ownerfs_snapshot_reads` 后，非 FabricMem 模式下若每条 lane 的接收槽能容纳至少两个完整读组（默认 32 MiB 一组，至少 16 槽），Reader 自动共享接收槽。Reader 原地校验并共享单槽切片，跨槽回复按需拼接，保留额度不足时回退到复制。

`cargo build --locked -p afs --bins --features hixl` 在普通 Linux 构建环境中编译支持加载 HIXL 的进程。
所有 HIXL 模式均要求 CANN Runtime 和 HIXL 各自 ≥ 9.2.0，Linux 和 HDK [按模式配套](../docs/deployment/afs.md#hixl-版本与配套要求)。构建原生模块须使用匹配的 9.2.0 及以上版本 SDK 头文件。运行
`make afs-hixl-module ADX_CANN_PATH=/opt/ascend/cann AFS_HIXL_MODULE=/absolute/path/libafs_hixl.so`
可单独构建模块。也可用
`make afs-build ADX_WITH_AFS=1 AFS_WITH_HIXL=1 ADX_CANN_PATH=/opt/ascend/cann`
一起构建进程和模块。部署 HIXL 时，模块放在 `afs-node` 同目录，或用进程环境变量
`AFS_HIXL_MODULE` 指定 `libafs_hixl.so` 的绝对路径。启用 Fabric 时，运行时从该主模块的同目录加载 `libafs_hixl_fabric.so`。请成套更新 Node 和原生模块（ABI v1）。启动后从 `/health` 的 `checks.hixl.lanes[].capabilities` 核对版本和实际分配器，回退原因见[启动探测与诊断](../docs/deployment/afs.md#hixl-启动探测与诊断)。
`data_mode = "grpc" | "rdma" | "hixl" | "auto"` 选择节点间正文通道，控制面走 gRPC，默认使用 `"grpc"`。
`hixl` 要求 `fs = "ownerfs"`、`hixl` feature 和至少一个 `[[hixl.devices]]`。`auto` 与 `hixl` 只使用管理员列出的设备，不扫描或默认选卡。启用 HIXL 须配置加密 mTLS、`cluster_nodes` 和 `[hixl].trusted_peers`，节点 ID 必须由 `cluster_nodes` 的 IP 推导。`trusted_peers` 只授予共享窗口资格。对未列入本端名单的 Home，已获普通文件授权的请求直接走 gRPC；Home 仍逐次校验授权。

`auto` 在启动时为 OwnerFs 选择首选通道。设备清单为空，或明确缺少可选依赖、本机不支持、ACL 成功报告零张可见设备且整组已安全清理时，才继续选择 RDMA 或 gRPC。查询失败不等于零设备；配置、认证、其他初始化错误和清理不完整均导致启动失败。显式 `hixl` 必须启动成功。HIXL 就绪后，两种入口都固定首选 HIXL，OwnerFs 不再初始化 RDMA；配置仍显示原值，DFS 独立选择，永不使用 HIXL。

运行时降级：只有派发前才可改走一次 gRPC。已发 Prepare 不重放。读到缓存前缀但无法获取后续窗口时，未确认 EOF 就返回错误，不跨通道补尾。写回包丢失只查原回执；Home 仅在 Meta 确认持有方代次失效且写入全部结束后才可回收该会话的回执表。探测恢复只影响后续独立 I/O，不能消除未决写。详见[部署说明](../docs/deployment/afs.md#hixl-运行时降级与恢复)。

`ownerfs_snapshot_reads` 默认关闭，仅适用于数据不可变且打开期间授权稳定的部署。关闭时不跨请求缓存读数据。显式 `hixl` 或 `auto` 选中 HIXL 时，开启快照读的只读文件若不超过 4096 字节，可复用 OPEN 回复内联的正文；未命中时走单文件 HIXL。非快照、可写、截断、`O_DIRECT` 和 `O_PATH` 打开不使用该特例。只有大于 4 KiB 且能放入协商单槽（本地上限 4 MiB）的只读快照文件才参与目录批读。首次最多读取 16 个文件，后续按实际命中情况扩批；多次跳读时暂停预取，未命中的文件按已打开句柄读取。普通 gRPC 的 OPEN 预取规则不变。读预算能容纳两个完整读组时，每个打开最多两组在途；只能容纳一组时，最多一组。
显式 HIXL 支持远端创建普通文件：创建走 gRPC 控制面，缓冲读写走 HIXL。写端推送至 Home 槽位后提交原文件句柄，Home 返回实际写入长度。
OwnerFs 的 HIXL 传输默认在设备工作线程调用 `TransferSync`。直传可通过 `[hixl].reader_async_depth` 显式启用 `TransferAsync` READ；WRITE 仍同步。应用写以 Home 返回的实际写入长度为准。

RoCE 和 HCCS 中转池仅支持同步传输。无论是否开启共享，所有中转接收槽和导出槽均使用普通页，不向 HIXL 注册。RoCE 和 UB CTP 直传的共享接收槽使用普通页，其余槽使用 ACL Host，均向 HIXL 注册。上述普通页按 2 MiB 虚拟地址对齐，无需配置大页。UB CTP 分别在接收池和导出池内合并注册，每组最多八槽，单槽容量、使用状态和内存预算不变。
DFS 读写使用各自装配的 RDMA 或 gRPC 路径。
`[hixl].transport` 选择 `"roce"`（默认）、`"hccs"` 或 `"ub-ctp"`；`buffer_pool` 默认 `false`。RoCE 可直传或启用中转池；同一 super-pod 内受支持的 A3 设备可使用 HCCS Buffer Pool 中转或 HCCS FabricMem 直传。A5 使用 UB CTP 直传时，所有设备须位于同一超节点，两端均须显式设置 `transport = "ub-ctp"`（`data_mode` 为 `hixl` 或 `auto`），并关闭中转池和 FabricMem。两端的链路、内存模式、池开关和启用时的池参数须一致；切换前排空并停止双方 Node，更新配置后再重启。RoCE 启用中转池时，两个 Node 进程都要显式设置 `HCCL_INTRA_ROCE_ENABLE=1`、`HCCL_INTRA_PCIE_ENABLE=0` 和 `HCCL_INTER_HCCS_DISABLE=TRUE`。
每张卡对每个 Home 复用一条控制会话。Reader 的空闲会话复用期限为 20 秒。读和缓冲写共用该会话，各自持有独立票据。`[hixl].ownerfs_sessions_per_home` 限制本节点到同一 Home 跨所有 lane 的在途读写窗口总数，默认 `8`，范围 `1..=128`，启用 HIXL 时不得小于本地设备数。后台每个 Home 最多并发预热两条 lane；前台能复用已就绪的 lane，不必等待整组建链。本地命中预热缓存不会延长 Home 会话的有效期。
每条 lane 的导出槽数仍为 `export_slots_per_session × ownerfs_sessions_per_home`（默认 `32 × 8 = 256`），接收槽独立配置。一个 32 MiB 满读组使用八个 4 MiB 槽，窗口预算不等于实际可并发的满读组数。
每张卡都使用一个 `[[hixl.devices]]` 条目，最多 16 项，每项只需填写 `device_id`。引擎端口默认为 `[hixl].engine_base_port`（默认 `20000`）加 `device_id`，超出端口范围时拒绝配置。引擎 IP 可用 `[hixl].engine_ip` 指定；省略时使用 `advertise_endpoint` 中的字面 IP，仅在未配置 `advertise_endpoint` 时使用 `grpc_listen` 的 IP。启用 HIXL 时，通配监听地址不能作为引擎 IP；关闭时无需为未使用的卡配置可达 IP。每项可用 `engine_id` 覆盖完整引擎地址。Fabric 和 UB CTP 仅使用引擎地址，不支持独立的 SDK 监听端口。其他模式下单卡与多卡使用同一规则：SDK 监听端口默认在引擎端口上加 `10000`，若结果超过 `65535` 则改为减 `10000`；也可逐卡设置 `device_listen_port`。端口冲突会被拒绝。共用参数放在 `[hixl]` 下、首个设备条目之前。
所有 HIXL 模式的本地接收槽和导出槽均固定为每槽 4 MiB。每条 lane 默认使用 256 个接收槽和 `32 × 8` 个导出槽，合计 2 GiB；启用中转池时另计默认 64 MiB HBM/lane。节点启动前检查全部 lane 的 Host 窗口总量，默认上限为 16 GiB。仅 A3 FabricMem 将每条 lane 的接收池和导出池容量分别向上取整到 1 GiB 的整数倍，按取整后的大小分配、注册并计入 Host 预算，填充空间不增加可用槽数。每条 lane 分配普通 Host 接收槽和导出槽时，优先选择 NPU 的 PCI NUMA 节点。无法确定 PCI 节点时，才用 `sched_getaffinity` 读取实际分配槽的 owner 线程允许使用的 CPU；只有非空掩码中的每个 CPU 都能确认属于同一个 NUMA 节点时，才用该节点。没有可信节点、已有非默认内存策略或无法设置优先策略时，沿用原策略。

`AFS_HIXL_NUMA` 启动日志报告 `source=pci|worker_cpu|unknown` 和 `policy=preferred|inherited`。节点偏好不保证物理页落点，不需要新增 TOML 配置，也不会自动绑核。

配置键与并发建议见
[部署文档](../docs/deployment/afs.md#ownerfs-hixl-预读窗口与目录批量)，协议与失败语义见
[架构说明](../docs/architecture/afs.md)。A2 RoCE、多设备吞吐、并发 reader 与故障恢复尚未验收。

### HCCS FabricMem 直传

两端设置 `transport = "hccs"`、`buffer_pool = false`、`fabric_mem = true` 才启用 Fabric。普通 Host 和 Host Fabric 共用唯一的 OwnerFs HIXL 线协议 v1。两种模式都必须在协商请求和应答中显式携带有类型的 `memory_kind`；缺省或 `unspecified`（`0`）会被拒绝。Fabric 内存优先由 ADXL 分配，AFS 在分配和注册两块 ADXL slab 期间，临时将 lane 的 owner 线程限制在本卡 PCI NUMA 节点与该线程原允许 CPU 的交集，随后恢复；无法确定或设置时沿用原亲和。此举不指定物理页节点，页落点和页型仍由 SDK 管理。通过 Node 健康状态核对实际内存模式，回退时按部署文档恢复双方原配置。

## 当前能力边界

- OwnerFs workspace bind mount 默认 OFF；当前实际试用场景需要显式配置 ON。
- 首选 HIXL 与 gRPC 使用相同的远端 `O_DIRECT` 规则：Home 默认清除只读句柄的 `O_DIRECT`，设置 `ownerfs_peer_forward_o_direct = true` 可保留；可写句柄始终保留。偏移和长度须满足底层文件系统要求。
- HIXL 在远端 `O_DIRECT` 打开或创建前检查 Home 的 `direct_io_supported` 能力；不能重复创建或截断文件。直接读取不使用 OPEN 内联、快照缓存、预取或目录批读。
- OwnerFs 远端 FUSE 访问和 DFS 一写多读代码路径保留，目标仓二进制需要按受影响范围补 Linux 运行证据。
- 中心 Meta `local-file` 是当前可重启恢复基线；`memory` 只适合一次性演示。
- 多 Meta、高可用、完整 POSIX、复杂可靠性和大规模长时间测试后置；etcd／Redis 只作操作日志后端。
- 跨节点 `fcntl/flock`、阻塞锁取消、bind/native 与远端 FUSE 锁域协同后置，不能把本机 ext4 锁或单挂载内核回退宣传为分布式锁。
- DFS 的支持矩阵与已知限制（local-file Meta 目录须在本机独占盘、打开着反复 fsync 的文件使 Meta 内存增长等）见 [支持边界](../docs/architecture/afs-support-boundary.md)；POSIX 逐项行为（文件锁仅本机、`statfs` 为本机盘等）见 [AFS DFS 的 POSIX 支持边界](../docs/architecture/afs-posix-boundary.md)。
- DFS 不能保存 1970-01-01 之前的时间戳（Meta 时间是无符号毫秒）：`utime`/`utimensat` 设这类时间返回 EINVAL，不静默存成 1970。不支持的 rename flags（`RENAME_EXCHANGE`、`RENAME_WHITEOUT`）返回 EINVAL。

必要正确性边界仍需保留：读写新鲜度、close-to-open、权限和 suid/sgid 清除、错误传播、持久化屏障、direct-I/O mmap 能力协商、正常卸载和受管引用排空。

OwnerFs 的关闭语义与上一条边界的关系需要单独说明，因为默认行为已改变：

- 独占本地 root（本节点持有 local grant 且没有任何 peer 校验过该 root）上的普通 `close`/`flush`
  不再对文件执行 `fdatasync`。`close` 成功只表示数据已交给本机内核页缓存，掉电或内核崩溃可能丢失
  最近写入；这不是"已落盘"的保证。
- 需要"close 即持久"时设置 `AFS_OWNERFS_CLOSE_SYNC=1`，逐 handle 恢复同步；peer 共享的 root
  始终保留 close 同步，不受该开关影响。
- 显式 `fsync`/`fdatasync` 与 `O_SYNC`/`O_DSYNC` 句柄的持久保证不因该开关改变。
- 跨节点可见性仍由 Meta 提交序列与 `validate_peer` 决定，不依赖 close 同步。

通过 OwnerFs 的同一 FUSE 挂载复制文件时，如果应用调用 `copy_file_range`，两个文件又在同一个
远端 Home 上，Home 可以直接复制，文件内容无需经访问节点中转。普通 `cp` 无需额外选项，
是否命中取决于它实际使用的系统调用。跨 Home 或底层文件系统不支持时保留普通读写回退。
应用自行循环读写时，文件内容仍经访问节点传输。

复制中断时，目标文件可能只写入了一部分，已经写入的区间不会自动回滚。即使调用方超时，
Home 也可能完成正在执行的区间。源文件在复制期间被修改时，目标文件可能包含不同时刻的数据。

OwnerFs 向 Home 提交正文写入或区间复制后，如果结果无法确认，当前远端目标句柄返回
`NODE_OWNER_WRITE_UNKNOWN`（FUSE 返回 `EIO`）。在该句柄上的后续写入、`flush` 和
`fsync` 延续该错误，`release` 仍清理远端句柄。客户端不会自动重放未知结果的写入。
Home 无法排除部分写入，或写入后未能确认权限位更新或所要求的同步时，也返回该错误。
Home 在复制前无法分配源文件描述符时，本次调用返回 `EIO`。释放描述符后可沿用原目标句柄写入或同步。
授权、参数或已确认未进入文件修改阶段的失败保留明确错误。文件写入遇到
`ENOSPC`、`EDQUOT`、`EFBIG`、`EINVAL`、`EBADF`、`EFAULT` 时保留对应 errno，
这些失败不会围栏句柄。调用方释放空间后可在同一 fd 上重试。Home 授权超时和不可达
分别保持 `ETIMEDOUT` 与 `EHOSTUNREACH`。

RDMA 端点关闭时先停止 QP，等待各已投递 WR 的完成或 flush，再销毁 QP、注销 MR。
排空在 100 ms 内无法确认时，本进程隔离仍持有的资源及许可。后台每 5 秒在阻塞线程
重试最多 8 个可排空端点。成功后归还许可。CQ 证据不可信或原生销毁失败时，保留剩余资源和许可至进程退出。
`/metrics` 分别报告累计退役失败和当前隔离端点及注册字节。OwnerFs 仍逐次 I/O 建链。
DFS 在支持服务端代际校验时复用会话。兼容旧节点时，发起端只用空代际会话执行一次操作，
旧式会话缺少服务端重启围栏。升级完成后可设置 `dfs_rdma_require_server_generation = true`，
在发起端和接收端都拒绝缺少代际的 DFS RDMA 协商。

原生DFS新open取得fresh状态并固定该版本直到close；读取授权快照最多复用5秒、命中不续期，
跨过复用期的读只要Node/session授权未中断即正常交付，已知失效（停止、epoch变化）停止交付。A当前最多驻留2个已验证对象（每个至多4MiB），与在途
正文共用16MiB容量；B可显式启用可丢弃的磁盘读缓存，不新增常驻正文RAM缓存。具体期限、断链、失效与资源范围见
[读取上下文边界](../docs/architecture/afs.md#dfs-原生节点读取上下文)及
[验收与指标](../docs/testing/afs.md)。这不改变成功fsync的持久要求。

## 文档入口

- 支持矩阵、已知限制与已知变化：[docs/architecture/afs-support-boundary.md](../docs/architecture/afs-support-boundary.md)
- 历史规划草案（2026-10-27，已标历史）：[docs/development/afs-roadmap.md](../docs/development/afs-roadmap.md)
- 架构边界：[docs/architecture/afs.md](../docs/architecture/afs.md)
- 部署与配置：[docs/deployment/afs.md](../docs/deployment/afs.md)
- 测试与验收：[docs/testing/afs.md](../docs/testing/afs.md)
- 快照来源和路径映射：[docs/migration/2026-10-09-afs-snapshot.md](../docs/migration/2026-10-09-afs-snapshot.md)
- 来源索引和校验身份：[docs/migration/sources.json](../docs/migration/sources.json)
- 验收工具入口：[build/e2e/afs/acceptance/README.md](../build/e2e/afs/acceptance/README.md)
- 发布配置示例：[build/config/examples/afs/](../build/config/examples/afs/)

历史来源不自动构成当前候选版本的运行结论。所有功能、性能和交付状态必须以
当前 Agent DX 源码、二进制和对应 Linux 证据登记。

## 原生DFS CRC写入与GC保护

原生DFS Node默认采用独立ID＋32KiB分段CRC32C及写入代次GC保护，保留capability本地化，省略逐chunk Meta登记。多副本写、跨节点范围读和正常副本修复保持原复制/授权/持久化合同；FullSync在相关代次有效时原子发布，无关GC变化不导致失败。CRC用于意外损坏检测，不提供Bao密码学证明或内容去重。外部S3后端固定写BLAKE3对象，不提供旧版本兼容/迁移。

限定Linux验收覆盖1GiB、两份同步副本、正常修复至三份，以及空节点远端完整读回；不等于物理故障域、RDMA硬件或HA验证。配置和复现命令见[部署说明](../docs/deployment/afs.md#原生dfs分段crc32c与写入代次保护)与[验收合同](../docs/testing/afs.md#1gib多副本跨节点读与正常修复)。下述可选BLAKE3磁盘缓存不用于CRC对象。

## 原生 DFS 可选磁盘读缓存

未配置外部存储时，Node 可通过 `[dfs_peer_cache]` 指定专用目录和 `capacity_bytes`；
省略即 OFF。容量由部署选择，256MiB只是一种配置示例。缓存按不可变 chunk 身份隔离，
近似 LRU 淘汰；不登记持久副本，不替代 A 的权威数据，不允许据此删除唯一持久副本。
B 命中仍取得有效 Meta grant；首次获取／身份改变完整验证可信Meta根，稳定命中完整校验本次覆盖的32KiB覆盖组后交付授权范围。
只有 grant 覆盖整个当前对象时才整块回填，不预读下一对象；partial／旧协议缺少范围提示
沿用范围读取。符合runtime／窗口／原预算条件的gRPC回填复用两个256KiB私有载荷块，
按块交接同对象接收、完整校验和私有文件写入；wire正文帧仍为64KiB，块归还后才能复用。
实际EOF及任务排空后，最终授权通过才提交Ready与交付。缓存I/O失败继续同次RPC验证读取，
不增加持久副本或正文RAM缓存；其他适配器保留原缓冲路径。磁盘或填充失败不伪造fsync成功，权限拒绝与远端读取错误仍传播。
配置、资源和验收出口见[部署说明](../docs/deployment/afs.md#原生-peer-可丢弃磁盘读缓存)。

## DFS 外部 S3 后端

在 Meta 和所有 DFS Node 的 TOML 中显式配置相同的
`[dfs_external_backend]`，即可选择外部对象持久化路径。该策略只允许
新文件系统初始化；已有 Node 复制文件系统不能通过改配置原地切换。store_id
和 generation 持久写入 Meta，重启不能改变。未配置时沿用原 Node 复制路径。
支持矩阵与已验证范围见[支持边界](../docs/architecture/afs-support-boundary.md)。

外部模式固定单副本配置，禁用 Node 复制及复制修复。写入与原生副本模式走同一条原生写流水线
（`dfs_write_queue_bytes`、`dfs_dirty_budget_bytes`、`dfs_unpublished_descriptors` 同样适用，
上传并发不超过 `dfs_external_backend.upload_concurrency`，默认 8）：满 4MiB 块提前上传，S3 回执不是本机持久副本，正文保留到版本发布；
fsync/fdatasync、可写 flush 与同步写等待所需 PUT 成功并由 Meta 事务发布 FileVersion、布局和对象引用。
上传失败不能发布新版本；Meta 确认未知时保留原请求做幂等恢复。本节点读自己尚未提交的写入在本地完成，
不触发提交；其他节点只见 Meta 已提交版本。本地 chunk/catalog 不作为该模式的耐久副本，数据可靠性取决于
管理员提供的 S3 持久性合同；AFS Meta 的持久性仍需独立保证。
S3 适配层复用一个自有 worker、runtime 和客户端，最多四路活动 PUT、32 个活动命令。

每个不超过 4MiB 的不可变 chunk 对应一个原始字节对象，key 为
`afs/v2/<store_id>/<generation>/chunks/<摘要前两位>/<ChunkId>`，ChunkId 为
`blake3-v2-<写代>-<根>-<长度>`：每次写入是独立对象，相同内容不跨写入去重（COW 克隆仍共享）。
读 Node 先取得 Meta 的独立外部读授权，再完整 GET 并验证长度和 BLAKE3，
最后返回授权范围；不依赖写 Node 在线，不回退到 Peer。普通路径不增加
HEAD、条件 PUT/GET 或版本 ID。内容 cache 默认 OFF，writeback OFF；
Node 可配置有界异步磁盘 cache，pending 与磁盘内容分别限额，完整校验后
填充。S3／磁盘读取完成一次完整校验后，以只读、绑定完整 chunk 身份的缓冲区
交给读引擎，不重复计算同一缓冲区摘要。开启 cache 时，Node 共享一个最多4MiB的
已验证对象槽，相邻读取按完整身份复用不可变内容；新磁盘加载仍检查文件安全性并
完整校验。Ready 重载在同一对象分配内按至多四个1MiB段连续读／校验，
当前段hash与下一段read重叠，复用同一个Hasher并在每轮结束等待已接纳工作；
全部长度、EOF及完整BLAKE3比较成功后才交付，不预取下一对象。
驻留、Ready未验证分配、pending／worker及被读者持有的已接纳对象计入原
pending额度，共享分配只计一次；Ready分配前取得预留，验证后原子转移计费。
切换Ready对象时可回收没有其他持有者且容量足够的旧resident Vec；原capacity
持续计费，旧Verified身份退出，新对象完整读取／EOF及BLAKE3成功才可交付。
只读committed external路径将通过最终授权检查的私有owned结果直接交给FUSE；
DFS外部批量读取的借用接口仍保证失败不改输出，dirty／remote／非外部后端保留原路径。
Ready预算不足返回容量错误，保留缓存文件，不绕到未计费的回源；其他填充或
驻留准入不足仍放弃对应缓存。此额度不是全部前台读缓冲
或进程RSS上限。RAM命中不探测磁盘副本后来的变化，下次加载仍检测损坏并回源。
外部只读 open 在线获取最新版本，已打开句柄在一致视图上读取；重新 open 看见
已发布更新，旧 FD 不保证立即跟随远端修改，也不是永久快照。对象合法范围通过
`AuthorizeExternalVersionRead` 按需准入，最多复用5秒且受 grant／session 限制；
每次 read 仍检查身份、范围、期限和已知失效，完整校验不变。缓存命中和心跳
不续期；Meta 断链只允许尚有效的上下文，新 open／新对象／到期续期须在线成功。
已知失效停止受影响输出，Node 重启丢弃上下文；拒绝和超时直接传播，不重新
签发洗白。授权元数据最多128项／1MiB，含被在途读者持有的保守预留，不增加
原载荷预算。缓存不能替代 S3 持久化回执，不将上传成功等同于
本地 cache 完成。小块写默认填充，全块写需显式 cache_large_write=true；
队满或运行中写盘失败跳过填充，损坏缓存回源。缓存空间不足时，从两个可淘汰
Ready候选中比较1秒单调访问时间桶，淘汰较旧桶；同桶保留第一个随机候选，
不按精确访问顺序打破平局。实际命中刷新桶，首次Ready及恢复索引按当前进程时钟
初始化；时间桶不持久化。Pending／临时文件不作为受害者，不增加缓存水位或预算。
先检查任务和真实pending分配准入，再淘汰磁盘文件；调用者仍持有的载荷继续计费。
删除失败保留容量计费和后续淘汰资格，不能把缓存拒绝当成后端持久失败。
外部后端运行指标区分GET排队、SDK响应头合计、正文等待／复制／EOF和完整校验；
普通性能轮可采集，不需要全量TRACE。慢GET摘要受固定阈值和速率上限限制，
不记录凭据或完整S3对象路径；SDK内部连接／重试细分仍不可由这些指标推断。
配置及验证范围见下述链接。
S3 容量查询暂不支持，statfs 明确返回不支持，不能用 Node 空间冒充后端容量。
删除、覆盖后不再引用的对象由 GC 异步回收：一代由一个存活 Node 删除，上传失败或崩溃留下的未登记对象
由同一 Node 列举桶发现后经同一规划回收，见[架构文档](../docs/architecture/afs.md#dfs-历史与数据块回收)。

SeaweedFS 等 S3 服务是外部运行依赖，其部署脚本、数据库和测试凭据不进入
产品仓。连接方式见[部署配置](../docs/deployment/afs.md#dfs-外部-s3-连接)，
验证边界见[验收说明](../docs/testing/afs.md#dfs-外部-s3-闭环)。

## 原生 DFS 写 buffer

本地 inode owner 的普通 FUSE 写在原有顺序门禁内直接填最终可写 buffer，原提交入口消费冻结并共享
只读正文，不新增满4MiB提交入口。`dfs_write_buffer_idle_bytes` 默认128MiB，仅限制空闲复用容量，
不限制 live 正文；最后引用释放才归还，停止清空。Linux Node 默认使用官方 jemalloc，Meta 和其他
ADX 进程不强制替换。S3 模式走同一写流水线，不新增正文 RAM 内容缓存。
具体一致性、未知提交、一次复制范围、ENOMEM/OOM和验证边界见
[架构](../docs/architecture/afs.md#dfs-原生写正文所有权)、[配置](../docs/deployment/afs.md#原生写-buffer-与-node-allocator)
与[测试](../docs/testing/afs.md#原生写-buffer-验证)。减少复制不自动等于性能达标。

## POSIX fd 接入本机 USRBIO

主示例是 [usrbio_round_trip](crates/client/examples/usrbio_round_trip.rs)：普通 POSIX create/open
取得 fd，SDK `register_fd(file.as_fd())` 导入原打开对象，数据走持久 IOV/SQ/CQ；
读写完成后对原对象 fsync、`unregister_fd`，再用 POSIX 读回/关闭。路径参数是完整挂载路径。

```sh
cargo run -p afs-client --example usrbio_round_trip -- /run/afs/node.sock /mnt/afs/data.bin
```

同机 owner-only、DFS 普通文件、顺序交接是首版边界；SDK 数据阶段不能同时使用 POSIX
数据 IO/mmap 或修改 fd 状态标志，注销失败不能当作已经交回缓存。原 fd 关闭后可用注册对象的 `sync_all`
同步保留副本。O_APPEND/O_PATH、其他文件系统或错误 Node fd 明确失败。
[usrbio_path_round_trip](crates/client/examples/usrbio_path_round_trip.rs) 保留 SDK `open(path)`
便利方式，它会单独打开路径；不等同于导入原 fd。更多生命周期与缓存边界见
[架构](../docs/architecture/afs.md#本机-sdk-usrbio-数据面)。

本轮 Linux 功能、门禁和五轮保护结果见[fd 接入验收记录](../docs/testing/2026-10-26-usrbio-posix-fd.md)。


## 原生gRPC远端读调度

原生gRPC读统一异步，等待Meta/网络时释放AFS工作线程；应用接口不变，不提供同步/异步选择开关。执行线程、已接纳任务、在途RPC、回复缓冲和A端读盘深度分别有界。固定版本/授权、同fh顺序和真实工作退役规则继续保留，本地磁盘及同步后端保留必要适配。

[配置及最小编程范式](../docs/performance/afs-remote-read-20261024/read-concurrency.md)和[冻结候选/主线集成的验证边界](../docs/performance/afs-remote-read-20261024/unified-read-20261026.md)分别说明实现与证据。性能例外、缓存准备及既有兼容性遗留继续跟踪，不因代码合入自动准入。


### Internal transport authentication and encryption

`auth_mode` defaults to `"mtls"`. Plain must explicitly select
`auth_mode = "plain"` and forbids certificate paths while requiring
`tls_encryption_enabled = false`.
With plain, Node identity comes from `cluster_nodes` and the actual peer IP.
Plain provides no cryptographic identity: any workload able to connect from a
cluster node IP, including host-network workloads on that node, receives that
node's AFS authority. Use Plain only where node-local workloads and source
addresses are trusted.
With mTLS, all three certificate paths are required and encryption defaults on
when `tls_encryption_enabled` is omitted. Explicit `false` performs mutual
certificate authentication before plaintext, while `true` keeps full TLS. See
[transport contract](../docs/testing/afs.md#unified-internal-transport-encryption).

### 普通 DFS 写入的回复点

本地 owner、原生 DFS 的普通显式偏移写，在挂载接住整笔正文后回复；使用共享的
有界输入队列，`dfs_write_queue_bytes`默认2GiB，所有文件合计，另自动留出至多32MiB等待空间。
有额度时接住正文后直接写reply；没有额度时保留正文并暂不回复，接收回调先返回，
待额度恢复后回复。不额外经过独立回复队列或线程。队列满时背压，后台保留原 CRC、副本和 Meta 业务。
写成功只代表内存接纳；`fsync`、`flush` 和关闭仍等待原同步语义，失败必须检查返回值。
本节范围是 DFS 与远端 owner：OwnerFS 独占本地 root 的关闭语义不同，默认不再 `fdatasync`，
见上文「OwnerFs 关闭语义」，需要旧保证时设 `AFS_OWNERFS_CLOSE_SYNC=1`。
同步写、追加、远端 owner、内核 writeback 保留原返回点。
按文件收窄等待；正文保留共享FIFO和单消费者。fsync/flush/release登记恢复任务，不占正文额度。
后台失败按文件保留并报告，不关闭整个挂载；USRBIO交接前等待此前正文处理。
完整内存、顺序、错误及历史性能口径见[写入接纳合同](../docs/performance/afs-write-owned-admission.md)。

## 可选第三方接入

Nydus HTTP 接入、Registry Provider、通用 DFS 懒填充及使用边界见 [Connectors](CONNECTORS.md)。该能力默认关闭，按需注册到 Node 现有 REST 服务。
