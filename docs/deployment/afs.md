# Agent FS（AFS） 部署与配置

Agent FS（AFS） 是 Agent DX 的可选文件系统组件。默认部署配置、默认发布包和默认 supervisor 服务都不包含 AFS 二进制、配置示例或 FUSE 依赖；只有显式设置 `ADX_WITH_AFS=1` 的文件系统包和部署入口才包含这些内容。

## 发布包合同

默认包不得包含：

- `bin/afs-meta`
- `bin/afs-node`
- `etc/examples/afs/`
- Agent FS（AFS） 专用端口、数据目录、挂载点或探针程序

显式文件系统包必须在 `manifest.json` 中记录 `with_afs: true`，并包含 `afs-meta`、`afs-node` 和 `etc/examples/afs/*` 的摘要。测试辅助程序只由验收流程按需构建和放入测试环境，不加入普通试用包。
组包完成后的校验与安装前／暂存后的校验共用随包
`lib/package_manifest.py` 合同；AFS ON、默认 OFF、旧 `with_dfs`、文件清单、摘要和
主机架构不会由两份独立规则分别解释。

## 配置示例

发布包配置示例来自 [build/config/examples/afs/](../../build/config/examples/afs/)，这也是唯一的权威示例（`afs/tests/config_contract.rs` 直接解析它）。部署层只负责把 AFS TOML 交给 `afs-meta` 和 `afs-node`，以及进程启动、健康查询、正常停止和卸载；它不改写 AFS 自有配置 schema。

### Trace 配置

AFS 使用自有 TOML 的 `trace_enabled`、`trace_endpoint`、`trace_sample_ratio`，默认关闭；开启后经 OTLP/gRPC 导出（代码默认 4317）。AFS 不读取 ADX 的 `ADX_TRACE_*` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`，也不受部署级 `tracing` 策略控制。ADX Collector 默认只接收 OTLP/HTTP 4318，启用 AFS trace 时需为 Collector 增加 gRPC 接收端或调整 AFS endpoint。

Meta 后端（`meta_store`）：

1. `memory`：测试专用，重启不保留状态；
2. `local-file`：可靠性基线，需显式选择，中心节点可正常重启恢复；
3. `redis`／`etcd`：只把操作日志与 checkpoint 存在外部服务里，Meta 仍是单进程，不提供高可用或多 Meta；
   持久性与性能边界见[Meta 操作日志的 Redis／etcd 后端](#meta-操作日志的-redisetcd-后端)。

当前默认使用 `etcd`，必须配置 `meta_etcd_endpoints`。需要 `local-file` 时显式设置 `meta_store = "local-file"`，此时 Meta 状态放在 `/opt/adx/data/afs/meta`，固定可恢复路径身份。发布包内 `etc/examples/afs/meta.toml` 的单机示例显式使用 `meta_store = "local-file"`，etcd endpoint 以注释形式给出。使用 `memory` 时，验收报告必须明确“Meta 重启后不保留状态”。

### Meta 操作日志与数据目录

本工作树显式选择 `local-file` 时，Meta 在 `data_dir/meta-store/` 使用
`IDENTITY`、恢复清单 `CURRENT` 及操作日志 `wal-<首记录序号>.log`；
首段为 `wal-00000000000000000001.log`，安全回收后不要求首段仍存在。`memory` 使用同一记录合同，
但仅驻内存，重启丢失。每笔记录保存已决定的变化和原结果，持久批次确认后才发布可见状态。
恢复、身份／完整性检查以及恢复屏障完成前，不绑定 gRPC／REST 端口。

首次初始化先持久化空 `INITIALIZING` 标记，再依次安装身份、空 WAL 和初始 CURRENT，
最后移除标记并同步目录，完成前不接纳业务。仅可识别的未完成初始化前缀允许继续。
已初始化目录缺 CURRENT，或目录中有清单及退休集未列出的非空 WAL，均拒绝启动；
单个空预备段须核对身份、头校验和与恢复 tip。整目录被一致回滚且无外部见证不在检测能力内。

**此格式不导入旧 JSON `snapshot`／`wal`。** 非空旧目录会明确拒绝，原文件保留；
不得删除旧文件试图启动，也不得原地把旧格式当成新格式。试用本工作树需指定独立的新数据目录。

三个有限上限可由同名 TOML 字段或 `--meta-…-bytes` CLI 配置（CLI 优先）：

| TOML 字段 | 默认字节 | 边界 |
| --- | ---: | --- |
| `meta_record_max_bytes` | 67108864 | 含信封、结果、hash／CRC 的单帧上限，至少256、不超过u32范围 |
| `meta_batch_max_bytes` | 134217728 | 同批完整帧总字节，不小于单帧上限 |
| `meta_wal_max_bytes` | 1073741824（etcd 后端 536870912） | 含4096字节头的日志总量，剩余容量须能容纳最大批次 |

单记录还受独立的共享向量容量限制：实体池、变更、原结果及epoch向量共用原合计
262144槽与按类型宽度计算的结构字节上限。写入与恢复采用同一容量规则，不能把
可用编码字节等同于可接纳的条目数，也不能把结构额度当作进程RSS保证。
超限整笔在追加／发布前拒绝，不拆成多个可见提交。
已知WAL额度不足时最多等待5s并唤醒快照；
等待期间准备结果不对外可见，超时返回不可用且不追加。真正追加后的错误仍失败关闭，
由重启确认原结果，不能按错误码猜测是否已写入。5s不包含前方请求的队列等待。
本工作树已有内部显式 checkpoint 安装和重启恢复：`CURRENT` 记录当前／上一恢复点、
所需连续日志段及已退休对象。快照绑定原 store／cluster／incarnation、位置和完整摘要；
恢复只应用后续记录。段按64MiB软目标轮转，完整批次不跨段拆开，合法大批次可超过软目标。
WAL硬上限同时计入保留、待删除和已准备的孤立日志文件，文件数内部上限64。
只有两个保留恢复点都不再需要的封口段，才可在CURRENT持久切换后删除；活跃段不删。
删除中断可按退休清单接续；损坏或外来退休文件保留并继续占额度，不盲删。

当前CURRENT内部格式为v3，最大64KiB；WAL记录信封为v2，记录决策（`RecordDecision`）为schema2，状态image为schema3（`afs/src/format.rs` 的 `version` 模块）。
v3 在 v2 基础上增加写者 term（`AFSM\0\x03`），帧布局、WAL段、checkpoint与实体编码不变。
**格式变化：v2 CURRENT 直接拒绝启动**（`STORAGE_FORMAT_INCOMPATIBLE`，`0x04040001`，消息含
格式名、文件、发现版本 2、支持版本 3 与“rebuild the data directory”），原文件保留。此前创建的 local-file Meta 数据目录（OwnerFs 与 DFS
共用同一 Meta WAL，OwnerFs-only 部署同样受影响）需停服后改用新的空数据目录重建，不提供迁移。
不提供早期实验v1清单／记录或schema1 image的自动导入；格式不匹配时拒绝恢复，
保留原目录及证据，不能手改格式或拼接目录。Meta 的 IDENTITY、WAL 段头、帧信封、记录 schema、CURRENT、
checkpoint 文件头与状态 image，以及 Node 的 `catalog.snapshot`、CRC32C 段描述，版本不符都在完整性校验之前
识别并统一返回 `STORAGE_FORMAT_INCOMPATIBLE`，与 CRC／hash／身份不符（`CONFIG_INVALID` 或 Node 存储错误码）
区分；处置是换用匹配的二进制或重建数据目录。规则见架构文档“持久格式与协议版本规则”。

打开或恢复 Meta 日志时若拒绝启动，错误消息末尾会追加一段 `Recovery:` 指引（`CONFIG_INVALID`）：
启动在绑定端口前已拒绝且未写入任何字节；应保留原目录及 `incomplete-tail-*` 证据，先核对 `data_dir`
与挂载卷是否指向本节点数据，若改过 `meta_record_max_bytes` 等限制则先恢复原值。不要单独回滚 Meta：
DFS 场景下 Meta 必须与业务数据恢复到同一时间点。段头（含尾槽）或帧的 CRC／hash 损坏同样给出文件、
偏移和该指引；段头身份/基址不匹配也追加该指引，用于提醒核对 `data_dir` 与挂载。
只有启动恢复阶段校验既有日志时追加该指引；初始化失败、`STORAGE_FORMAT_INCOMPATIBLE` 与系统 I/O
错误不追加，运行期复用同一段头/记录校验时也不追加。

如果没有任何可用备份，且这个 Meta 只服务 OwnerFs（`fs = "ownerfs"`，未启用 DFS），最后手段是
整目录备份 `data_dir/meta-store` 后清空 Meta，再让 Node 重新纳管。`ownerfs_adopt_on_startup = true`
只能配置在 **Node** 上；配置在 Meta 上会被当作未知配置拒绝启动。操作顺序：先停 Node 和 Meta →
备份并清空 Meta 目录 → 以空 Meta 启动 → 在 Node 配置中设置 `ownerfs_adopt_on_startup = true` 并启动
Node → 核对 `ownerfs_data_dir` 下各 workspace 是否纳管、`lost+found` 内容、workspace 列表和配额 →
确认后删除该开关并重启 Node。该操作会丢失 Meta 侧的 tombstone、配额和 workspace ID，已删除的
workspace 可能被重新纳管；`lost+found`、隐藏项、非 UTF-8 名和超长名不会纳管。启用 DFS 时禁止使用
该手段，DFS 数据无法通过纳管恢复。它不会由启动流程自动执行。

每次以写者身份打开 Meta 日志都会把 term 加一，并在 CURRENT 与目录同步落盘后才开始恢复后的服务；
新库从 term 1 开始，每帧记录写入它的 term。恢复时帧 term 必须不递减且不超过 CURRENT 的
term，否则拒绝启动（`CONFIG_INVALID`）。持有旧 term 的句柄（已被更新的写者接管）任何追加、
准入及其它日志操作都返回 `META_LOG_FENCED`（`0x03020002`，消息含 found／current term），
不写入任何字节，Store 随即按现有规则失效；在途请求同样返回 `META_LOG_FENCED`，之后的请求返回不可用。

**local-file 的写者互斥合同**：目录锁 `LOCK`（`flock`，句柄存活期间一直持有）是互斥手段，term 只是兜底。
每次日志操作都会重读 CURRENT 比较 term，但这次比较与随后的写入在进程之间不是一个原子操作。
因此 `data_dir/meta-store/` 必须放在本机独占的存储上，`flock` 在其上有效：不放在 NFS 等网络文件系统，
不让两台主机挂载同一块盘或同一目录，Meta 运行期间不删除 `LOCK`。锁失效时，如果新写者的打开与一次追加
恰好落在旧写者“已比较 term、尚未写入”的窗口内，旧写者会覆盖新写者已确认的一组记录；新写者在下一次操作
时发现并失效（`CONFIG_INVALID`），但那组已确认记录不可恢复（单测 `lost_lock_window_between_term_check_and_write`）。
CURRENT 与一个 `CURRENT.tmp` 在 checkpoint 磁盘／文件额度里有固定预留（2 个文件、2×64KiB），
每次打开写 CURRENT 不受快照镜像额度影响：保留的损坏镜像或隔离的临时文件占满镜像额度时，
新的快照安装会被拒绝，但 Meta 仍能打开。`memory` 后端同样按 term 检查，但重启不保留。管理记录可推进日志位置而不改变业务revision。
canonical路径已接入历史计账和运行时清理。请求结果及事件历史可通过
[操作日志策略参数](#meta-操作日志有限策略)配置；下表列默认值，待处理输入与准备身份仍为内部边界：

| 对象 | 内部边界 | 达界行为 |
| --- | --- | --- |
| 原请求结果 | 100万条、256MiB owned逻辑计账、24h | 时间／容量任一先到即确定淘汰，持久后发布；原完成时间不延长 |
| 事件历史 | 100万条、64MiB owned逻辑计账、1h | 按完整revision前缀推进持久水位，旧游标返回Compacted |
| 待处理Meta输入 | 1024排队槽及128MiB owned逻辑额度，后台提交（GC批）另受其中一半的子额度限制 | 满时背压：写入在追加前最多等3秒（短于Node默认5秒Meta RPC期限）；仍满回`META_STORE_BUSY`（`0x03020003`，EAGAIN，可重试），单次计费超过额度才回`IO_CAPACITY`（ENOSPC）；调用者取消不提前退写者持有额度 |
| 在途／准备／退休身份保护集 | 1088身份及4MiB逻辑额度 | 从入队保护至处理终态，取消不提前退账；退休冲突在入队前拒绝，不豁免历史总额 |

历史树根另计固定64KiB结构预留；每次清理最多4096个请求身份／完整revision组。
定时轮询默认1s，持续请求不会重置到期时间；前方持久I/O仍可能延迟实际执行，
不承诺严格墙钟可见时限。历史字节含完整owned载荷、引用及结构预留，是逻辑上界计账，
不是allocator统计或RSS保证，也不是Node写正文／S3预算。已淘汰身份在窗口外重试
可能重新执行，仍受原业务条件和权限约束，不承诺永久exactly-once。未知持久结果
触发失败关闭并禁止后续管理追加，由重启核对原记录。

canonical读视图当前还有以下内部上限，尚未暴露为部署配置：

| 项目 | 内部默认 | 计账／失效边界 |
| --- | ---: | --- |
| 同时持有视图 | 128 | 每个视图占一个槽，达界拒绝新视图，不阻塞权威提交 |
| 固定状态持有字节 | 8GiB | 包含主实体与历史的owned容量及结构预留，按4KiB向上计费；同一State共享，跨代际保守全额计费 |
| 视图期限／回收轮询 | 30s／100ms | 空闲过期视图主动解引用；执行中引用未结束不提前退账，过期结果报错 |

8GiB是逻辑准入上限，不是预分配、RSS保证或Node正文额度。另有由视图数限制的
有限登记元数据；不能用上述字节数代表整个Meta进程内存。过期或已知权威失败后须
重新取视图。旧Snapshot后端已移除，不保留绕过此准入的旧读取路径。
已返回的独立结果对象不在读视图计账内。watch取数和Meta自有响应队列还有独立内部上限：

| 项目 | 内部默认 | 边界 |
| --- | ---: | --- |
| 单次watch响应 | 16384事件／16MiB owned计账 | 含64KiB基础预留；请求limit=0仍受限；完整revision不可拆开 |
| Meta响应构建／流式队列 | 16槽／512MiB逻辑预留 | 每响应先预留32MiB，覆盖域批次与wire转换期间的共同持有；固定登记元数据的保守上界另为64KiB |
| 响应期限／回收轮询 | 30s／100ms | 取数前准入；无人读取的已安装队列到期主动清空；仍在构建者退出前不退账 |

响应超限时返回此前完整revision；首组本身超限返回容量错误，需恢复扫描或重新配置，
不把容量不足伪造成Compacted。历史确实已压缩时仍按原游标重扫。过期流明确报错，
调用者只能从最后完整处理的批次续接，不能因部分命令已收到就确认整组。
wire计账核对实际Vec／String capacity，不采用protobuf编码长度。新建Meta不依赖运行时；
首次异步准入才启动一个弱引用回收任务，不每响应创建计时任务。
该额度约束Meta自有的构建和流式队列；一元poll返回值单批有界，返回后由调用方／
公共RPC编码与流控持有。tonic/h2／socket缓冲及整个进程RSS不在此额度内。
上表响应额度仍为内部默认；历史策略配置与固定指标已接线，最终资源及完整运行验收
仍待完成，不能据这些软件回归宣称有界历史部署验收通过。
LocalLog锁绑定创建进程，不能把fork继承的对象当成新写者；最后真实持有者释放锁，
同进程clone或尚在执行的后台I/O仍保留锁。正常释放重开不改变持久化身份。

内部checkpoint上限为单份编码1GiB、捕获逻辑计账2GiB、相关文件合计4GiB／8份；
临时文件预留实际磁盘块，隔离证据至多2份。这些不是RSS保证，内部控制项尚未暴露为部署配置。
后台初始软阈值为128MiB日志估计量、100万条记录或60s，轮询1s；段字节估计包含
横跨快照位置的整个段，不是精确增量。观察期限30s，超过期限仍由原任务持有单飞及资源，
不启动第二份。阈值／等待暂为内部策略，未提供管理RPC／CLI。

**后台快照、有界等待、六点进程故障、运行时历史回收、canonical读视图和watch响应／队列约束已有有限回归；配置／指标已接线。正式资源及完整运行验收仍未完成，不能作为持续增长部署的完成版本。**
安全回收删除两个保留恢复点均不再需要的封口段／退休镜像，并可在恢复链验证后回收
未引用、身份及完整校验均有效的本库 checkpoint 镜像。损坏、未知和外来对象保留计账；
不能通过无上限调大参数或手动删除日志解除压力。
旧快照后端（整份快照单 key 的 etcd／Redis 适配）已移除；当前 redis／etcd 后端是操作日志后端，格式不同，不导入旧数据；不保留双写、旧格式导入或兼容feature。
这些改动不表示已有 FUSE、物理掉电或性能验收自动适用于新格式。

单机试用前先准备配置、数据、运行时、挂载目录和本机临时证书。发布包提供
`meta.toml`/`node.toml` 加密 mTLS 示例和 `meta-plain.toml`/`node-plain.toml`
无证书 Plain 示例，部署时必须选择其中一种：

```sh
sudo install -d -m 0755 /opt/adx/config/afs /opt/adx/run/afs /mnt/adx/ownerfs /mnt/adx/dfs
sudo install -d -m 0700 /opt/adx/data/afs/meta /opt/adx/data/afs/node-a
sudo cp /opt/adx/current/etc/examples/afs/meta.toml /opt/adx/config/afs/meta.toml
sudo cp /opt/adx/current/etc/examples/afs/node.toml /opt/adx/config/afs/node.toml
sudo cp /opt/adx/current/etc/examples/afs/deployment-ownerfs-local.yaml \
  /opt/adx/config/deployment.yaml
sudo adxctl validate
```

AFS 不签发、解密或分发证书。跨节点部署必须在 Meta 与 Node 配置中提供完整
`cluster_nodes`，节点 ID 必须等于本机 IP 按 `node-<ip>` 规则生成的值。
`auth_mode` 默认 `mtls`。没有证书且未显式设置 `auth_mode="plain"` 时启动失败。
Plain 必须显式选择。
证书准备、解密、开机恢复和续签属于 enterprise 部署证书生命周期；AFS 只消费
部署侧在启动前放到配置路径的材料。
配置完整证书时，证书必须包含实际节点 IP 的 IP SAN。OwnerFs 或 DFS 权威的 Meta
可以运行无证书 Plain、证书认证后 Plain 或加密 mTLS 三种模式。无认证模式依据
实际 TCP 对端 IP 和 `cluster_nodes` 绑定 Node ID，不提供密码学身份认证、
机密性或完整性保护。任何能够以 `cluster_nodes` 中节点 IP 作为源地址访问 AFS
的主体，包括同机 hostNetwork 工作负载，都会获得该节点的 AFS 权限；Plain 只应
用于节点内工作负载可信、网络源地址受控的环境。

**Meta 读授权模型（M0，单一信任域）**：一个 AFS 集群就是一个信任域，任何
`cluster_nodes` 中的 Node 都可以读全部 DFS 元数据。证书模式还要求实际 TCP 对端 IP
同时出现在证书 IP SAN 中。
Meta 的每个 gRPC 都要求已认证的 Node 身份：写类与授权类 RPC 还校验请求中声明的
caller／holder／owner 等于连接上下文中的 Node；DFS 读 RPC（`Lookup`、`ReadDir`、`ReadLink`、
`GetInode`、`GetFileVersion`、`GetXattr`、`ListXattr`）以及 `Ping`、`LookupNode` 只校验
Node 身份，不绑定请求里的调用者或会话，也不按 namespace 授权。证书模式中同一 CA 签发但不在
`cluster_nodes` 中的节点会收到 permission denied（单测 `meta_read_authz`）。`GetXattr`／`ListXattr`
按请求中的 uid／gid 做 POSIX 权限判断，这些值由调用 Node 自报，Meta 不能验证，节点内用户身份
由 Node 负责。多租户（按 Node／会话或 namespace 授权）不在当前范围，引入前必须另行设计。

Meta 与 Node 的 REST 端口（`rest_listen`，默认 `127.0.0.1:7401`／`127.0.0.1:7501`）是本机运维面：
明文 HTTP、无鉴权，暴露健康、指标、Store 统计、root 位置与 chunk 副本状态等只读信息。
**只应监听回环地址**；确需从其他主机访问时，须在前面放置有鉴权的代理，不能直接监听公网或集群网段。

组件间 TCP/gRPC 支持三种模式。`auth_mode="plain"` 禁止证书字段并要求
`tls_encryption_enabled=false`，连接为 Plain，Node ID 来自实际 TCP 对端 IP。
`auth_mode="mtls"` 要求完整证书；省略 `tls_encryption_enabled` 时默认持续加密，
显式 `false` 时才选择 mTLS 认证后 Plain。客户端在三种模式下都拒绝
`cluster_nodes` 之外的目标地址。

| `auth_mode` | `tls_encryption_enabled` | 证书配置 | 最终传输 |
| --- | --- | --- | --- |
| `"mtls"` 或省略 | 省略 | 三项完整 | 全程加密 mTLS，安全默认 |
| `"mtls"` | `true` | 三项完整 | 全程加密 mTLS |
| `"mtls"` | `false` | 三项完整 | mTLS 认证后 Plain，必须显式选择 |
| `"mtls"` | 任意 | 缺失或不完整 | 启动失败 |
| `"plain"` | 省略或 `false` | 必须为空 | 无证书 Plain |
| `"plain"` | `true` | 任意 | 启动失败 |

读、写、副本、Meta、控制和内部诊断使用同一公共策略；UDS、RDMA及原REST入口
不因该开关新增TLS。

证书模式关闭加密后，后续正文、请求头和Meta／控制消息不受链路保密及密码学防篡改保护。
初始证书认证和CRC不能替代持续保护。受控且无主动攻击者的网络可使用默认模式，
其他网络应统一开启加密。模式不兼容明确失败，不自动降级，修改配置后重启生效。

AFS 不支持新旧版本混跑，也不支持滚动切换认证模型。升级或更换证书模式时，必须
停止全部 Node 和 Meta，使用同一版本的二进制、完整 `cluster_nodes` 和匹配证书后
再启动。外部标准 TLS 客户端只连接显式开启加密的新节点。

示例 Node 配置使用 mTLS `https://` endpoint、`/opt/adx/data/afs/node-a` 和
`/opt/adx/run/afs/node-a.sock`。前台运行 `sudo adxctl run` 后，在另一终端用
`sudo adxctl status` 检查 Meta 与 Node 都返回 `status=ready`，并用
`sudo adxctl stop` 正常停止。Supervisor 按 Meta→Node 排序启动；Node 在尚未挂载或
暴露本地 API 前对首次 Meta 注册做有界、可取消重试。预算耗尽、证书/身份拒绝或运行后
心跳/排空失败仍然失败关闭，不会无限重试或盲目重启。

如果启用 FUSE 挂载，先确认 `/mnt/adx/ownerfs` 与 `/mnt/adx/dfs` 为空目录，再在
`node.toml` 中启用对应 `ownerfs_mount` 或 `dfs_mount`。挂载所有者捕获的 canonical
path、mount ID 和 source 同时作为 readiness 身份；挂载被替换时健康检查继续失败关闭。

### Meta 操作日志的 Redis／etcd 后端

`meta_store = "redis"` 或 `"etcd"` 时，Meta 把操作日志与 checkpoint 存在外部服务的 `meta_store_prefix`
（默认 `afs/meta`）下，状态机与提交路径与 `local-file` 相同；Meta 仍是**单进程**，不提供高可用、多 Meta 或无状态 Meta。
两个后端与 `local-file`、`memory` 通过同一组日志合同测试（比较追加、成组上限、恢复与序号、checkpoint 锚点、
只读准入、写失败闩锁、term fencing、status 上界）。

- **key 布局**：`<prefix>/layout`（`AFSK` + 版本 + store 身份，版本不符以 `STORAGE_FORMAT_INCOMPATIBLE` 拒绝）、
  `<prefix>/term`、`<prefix>/tip`、每条记录一个 `<prefix>/wal/<序号>`（与本地 WAL 帧字节相同）、
  `<prefix>/checkpoint` 指针与 `<prefix>/chunk/<term>-<序号>/<分块>`。前缀下已有其他 key 而没有 layout 时拒绝启动，不接管数据。
- **写者互斥**：每次打开原子地取下一个 term；每次追加在同一服务端原子单元（Redis Lua 脚本、etcd 事务）里比较 term
  与 tip 后再写。第二个 Meta 打开同一前缀后，旧 Meta 的下一次写返回 `META_LOG_FENCED`，当时在途的请求在应用侧是 `EBUSY`；
  旧 Meta 随即失效（进程不退出，之后的请求是 `IO_UNAVAILABLE`，应用侧 `EHOSTUNREACH`，`/health` 返回 503），
  它服务的 Node 心跳失败后约 15 秒退出，需要按正常流程重启，见[运维要点](#运维要点)。
- **checkpoint**：镜像分块写入（Redis 8MiB、etcd 不超过 1MiB 与请求上限；超过一个分块的记录同样分段写入，见下），最后一步比较 term 与旧指针后切换指针；
  之后删除被覆盖的记录与旧镜像分块。崩溃留下的残留在下次打开时删除；只删除更早 term 写的未选中分块，
  不会删掉更新写者正在写的分块。
- **写失败**：一次追加或指针切换结果未知（连接断开、超时 30 秒）时，该 Meta 失败关闭，与本地盘写失败相同，需要重启 Meta。

**Redis 的持久性**：只有单实例 `appendonly yes` 且 `appendfsync always` 时，确认过的写才在 Redis 崩溃后仍在。
Meta 启动时用 `CONFIG GET` 检查 `appendonly=yes`、`appendfsync=always`、`no-appendfsync-on-rewrite=no`、
`maxmemory-policy=noeviction`，并要求 layout／term／tip 没有 TTL，任一不满足或 `CONFIG` 被禁用都拒绝启动（`CONFIG_INVALID`）。
Redis 主从复制是异步的，不提供额外保证，也不承诺故障切换后不丢已确认写。实测（adx-runtime，单 Node，
Redis 7.2.5 在本机 ext4 上）：持续 `fsync` 写小文件时 `kill -9` Redis，重启 Redis 与 Meta 后 580 个已确认文件全部完好。

**etcd 的持久性**：事务被 Raft 多数派提交并写入各成员 WAL 后才确认；单成员 etcd 等同一次本地 fsync。同样的实测下
516 个已确认文件全部完好（etcd 3.7.3 单成员）。

**etcd 的请求上限与大记录**：`meta_etcd_max_request_bytes` 须与服务端 `--max-request-bytes` 一致（etcd 默认 1.5MiB），
它限制一次原子追加与一个 checkpoint 分块。Meta 的一条提交记录随文件的 extent 数线性增长（数 GiB 的大文件或碎片很多的文件
可达数 MiB），放不进一次请求的记录先分段写到 `<prefix>/part/<term>/<序号>/<段>`（不可见），再由比较 term 与 tip 的原子追加
写入一个固定大小的引用；恢复时拼回原记录并校验长度与 hash，缺段或不符时拒绝启动并报出记录序号与段号。崩溃或被 fence
留下的未提交分段、被 checkpoint 覆盖的分段，在下次打开 Meta 和每次 checkpoint 选中后删除（只删更早 term 的未引用分段，
不会删掉当前写者正在写的）。记录大小因此只受 `meta_record_max_bytes` 限制；大记录每段多一次请求。

部署要求：

- etcd 后端默认把 checkpoint 镜像上限与 `meta_wal_max_bytes` 各定为 512MiB（local-file 为 1GiB）；
- `--quota-backend-bytes` 留足新旧两份镜像、未 checkpoint 的日志与 MVCC 历史，**建议 8GiB**，并开启 `--auto-compaction-*`。
  Meta 启动时读取 etcd 的配额，低于“两份镜像 + 日志上限 + 1GiB”时打 WARN `meta.log.etcd_quota_low`（不拒绝启动）。
  后端不自行 compact，因为 compact 作用于整个 etcd，会影响共用它的其他应用；
- 建议独占的 etcd；共用时用不同的 `meta_store_prefix`。
- 生产部署中 AFS Meta 使用本机 mTLS 身份连接共享 etcd，因此 etcd 必须已开启 TLS 和客户端证书认证，双方 CA 可互信。已有明文 etcd 需由平台侧先完成 TLS 迁移并保留原 `data-dir` 和 `meta_store_prefix`，再把 `meta_etcd_endpoints` 配为 `https://`。AFS 不提供明文回退。
- `meta_store_prefix` 只是 key 命名空间，不是权限边界；etcd 必须为 AFS Meta 的客户端身份仅授予该 prefix 的读写权限（不含管理员权限），共享 CA 不替代 etcd RBAC。
- Meta 启动时会探测配置的 etcd endpoint，只使用可达地址；启动后新恢复的地址需要重启 Meta 才会重新参与。
- `meta_etcd_endpoints` 目前使用 IPv4 地址或 DNS 名称；带方括号的 IPv6 字面量尚未支持。

**性能边界**（adx-runtime 单 Node、native、4 线程，Redis／etcd 与 Meta 同机、同一块 ext4 盘、回环连接，3 轮中位数）：
Redis 与 `local-file` 持平（create、rename、unlink、小文件写、txn fsync 为其 1.02–1.04 倍）；etcd 为其 0.84–0.88 倍
（stat、readdir 持平）。每次追加是一次服务端请求（Redis 脚本或 etcd 事务）加服务端 fsync；跨机部署还要加一次网络往返，
写延迟随之增加。这些数字只表示支持边界，不是性能承诺。

Redis 使用明文连接、不带认证配置（URL 可带口令，打印配置时隐去），只应部署在受信网络中。etcd 在 Meta 配置了 mTLS 身份时以同一身份连接，endpoint 必须为 `https://`；没有配置身份时为明文 `http://`。

## 配置分类

Meta 和 Node 共用一套键：合并顺序是默认值 < TOML < 显式 CLI，CLI 把下划线写成连字符。TOML 顶层和嵌套对象均忽略普通扩展键，按脱敏字段路径限频告警。已知参数继续校验。当前二进制不支持的 connector 可以省略或设置 `enabled = false`，显式设置 `enabled = true` 会报错。CLI 仍拒绝未知参数。详见[读取规则](../development/rust-coding-guidelines.md#afs-readers)。下表列出配置键，其中 `config` 和 `print_config` 仅支持 CLI。除标注"仅 TOML"的键和这两个 CLI 项外，其余键两边都能设置。

- **产品差异**：不同部署按需选择的功能或拓扑。
- **调优**：资源与性能预算，默认值可以直接用于部署。
- **测试专用**：测试或实验环境使用，生产部署不启用。
- **诊断**：限定诊断时按需打开，平时不启用。

"角色"列是实际读取该键的进程。默认值以 `--print-config` 输出为准。

<!-- afs-config-table:begin -->
| 键 | 类别 | 角色 | 默认值 | 说明 |
|---|---|---|---|---|
| `config` | 产品差异 | 两者 | 无 | TOML 配置文件路径；不传则全部用默认值。仅 CLI |
| `id` | 产品差异 | 两者 | Meta `meta`；Node `node` | 进程身份；1..128 个字母、数字、`_`、`-` |
| `grpc_listen` | 产品差异 | 两者 | Meta `127.0.0.1:7400`；Node `127.0.0.1:7500` | gRPC 监听地址；Meta 使用具体地址时必须等于 `AFS_NODE_ID` 对应的节点身份 IP，Node 监听通配地址时必须配置 `advertise_endpoint` |
| `rest_listen` | 产品差异 | 两者 | Meta `127.0.0.1:7401`；Node `127.0.0.1:7501` | REST 监听地址（健康、指标、诊断） |
| `meta_endpoint` | 产品差异 | Node | 无 | Meta 的 gRPC URI；Node 启用文件系统时需要 |
| `meta_store` | 产品差异 | Meta | `etcd` | Meta 权威存储：`local-file`、`redis`、`etcd` 或 `memory`；`memory` 属测试专用取值，见表后说明 |
| `meta_redis_url` | 产品差异 | Meta | 无 | `redis` 后端的 Redis URL，仅且必须与 `meta_store = "redis"` 同用；打印配置时隐去 URL 中的口令 |
| `meta_etcd_endpoints` | 产品差异 | Meta | 无 | `etcd` 后端的 endpoint 列表（CLI 逗号分隔），仅且必须与 `meta_store = "etcd"` 同用 |
| `meta_etcd_max_request_bytes` | 产品差异 | Meta | `1572864` | 与 etcd 服务端 `--max-request-bytes` 一致；限制单次原子追加、checkpoint 分块与大记录分段，256KiB..=1GiB |
| `meta_store_prefix` | 产品差异 | Meta | `afs/meta` | `redis`／`etcd` 后端的 key 前缀，1..=128 个可打印 ASCII，不含空格、`*?[]\\`，不以 `/` 结尾 |
| `advertise_endpoint` | 产品差异 | Node | 无 | 对外发布的本 Node gRPC URI；未配置时从具体 `grpc_listen` 推导并在 `--print-config` 与注册前校验。无证书 Plain 使用 `http://`，加密 mTLS 使用 `https://` |
| `auth_mode` | 产品差异 | 两者 | `mtls` | `plain` 必须显式选择并禁止证书字段；`mtls` 要求完整证书 |
| `tls_encryption_enabled` | 产品差异 | 两者 | 条件默认：mTLS `true`，Plain `false` | 证书认证之后是否持续加密内部流量；mTLS 省略时为 `true`，认证后 Plain 必须显式 `false` |
| `tls_ca_certificate` | 产品差异 | 两者 | 无 | 证书模式下统一 Root CA 路径；无证书 Plain 不配置 |
| `tls_identity_certificate` | 产品差异 | 两者 | 无 | 证书模式下的本进程证书链路径；无证书 Plain 不配置 |
| `tls_identity_private_key` | 产品差异 | 两者 | 无 | 证书模式下的本进程私钥路径；无证书 Plain 不配置 |
| `cluster_nodes` | 产品差异 | 两者 | 无 | 运行时必须非空的非回环节点 IPv4 列表；三种模式均按实际 TCP 对端 IP 绑定 Node ID |
| `fs` | 产品差异 | 两者 | 全部已编译后端 | `ownerfs`、`dfs` 或 `all`；`--print-config` 把它展开成 `ownerfs`、`dfs` 两个布尔值 |
| `data_mode` | 产品差异 | Node | `grpc` | Node 间正文通道，取值 `grpc`、`rdma`、`hixl`、`auto`。显式设备模式要求对应的编译 feature |
| `rdma_device` | 产品差异 | Node | 无 | RDMA 设备名；OwnerFs 的 `rdma` 模式必填 |
| `dfs_rdma_require_server_generation` | 产品差异 | Node | `false` | DFS RDMA 强围栏。开启后拒绝旧客户端请求和旧服务端返回的空代际会话。滚动升级期间允许兼容会话时，留意服务端重启后的旧会话 ID 复用风险及 `afs_dfs_rdma_unbound_sessions`、`afs_dfs_rdma_unbound_server_replies_total` |
| `data_dir` | 产品差异 | 两者 | `/tmp/afs-<id>/data` | 数据目录，必须是绝对路径；默认值只适合临时运行 |
| `ownerfs_data_dir` | 产品差异 | Node | `<data_dir>/ownerfs` | OwnerFs 存储根：workspace 数据目录、catalog 与 trash 都在这一层。必须是绝对路径；纳管既有数据时指向这些目录的父目录；非 Node 或未启用 OwnerFs 时写在配置里会启动失败 |
| `ownerfs_quota_enforced` | 产品差异 | Node | `false` | OwnerFs workspace 磁盘硬配额（ext4 project quota）fail-closed 开关。默认关闭：数据卷必须先用 `mkfs.ext4 -O quota,project` 制备并以 `prjquota` 挂载才能启用，这属于显式部署决策，不能靠默认值替运维担保。开启时先探测卷能否执行硬配额：不满足前提（缺 `prjquota` 挂载、默认额度超过卷容量派生上限）则启动失败；create/纳管/调额在打标之前做同一检查，失败一律 503（`quota_not_supported`），workspace 绝不进入可写路径；Meta 还对新建与提额做容量准入（Σ 活跃根限额 ≤ 节点会话启动时 statvfs `f_bavail` 快照，超出返回 503；降额/持平不受容量线约束），存量目录纳管激活豁免该准入并只记 `ownerfs.quota.adopt_overcommitted` 观测日志；调额按方向选择顺序：提额先经 Meta `UpdateRootQuota` 容量准入/落账再改内核，降额/持平先改内核再落 Meta；内核失败时回滚，回滚不完整时保留“内核不高于 Meta”的欠配状态，不封闭 workspace，由重启 reconcile 收敛。关闭后不再为新 create/纳管设置配额；已有 workspace 的内核硬限额仍生效，删除只回收有 Meta 记录（或本次刚打标）的代次，记录已注销的 tombstone 不再清账（残留由运维清零）已有 workspace 的 PUT 调额返回 503（`IO_QUOTA_NOT_SUPPORTED`），启动 reconcile 跳过。`FS_IOC_FSGETXATTR` 不受支持时删除按“未打标”处理，不阻塞删除 |
| `ownerfs_quota_default_limit_bytes` | 产品差异 | Node | `21474836480` | create 请求未带 `quota_limit_bytes` 时回落到的默认硬配额（字节，默认 20 GiB）；启用配额时必须为正。请求上限还受卷容量约束：节点启动时按卷容量推导一次（statvfs 总量 − 5% 保留），运行期卷扩缩容不刷新；越界返回 400。默认额度超过推导上限时节点启动失败（`CONFIG_INVALID`），因此默认配置下数据卷总容量需大于约 21.05 GiB；较小卷请显式下调本值 |
| `uds_path` | 产品差异 | Node | `/tmp/afs-<id>/local.sock` | Local SDK 的 Unix socket 路径 |
| `ownerfs_peer_connections` | 调优 | Node | `5` | 取值范围 `1..=16`。每个远端 Home 的 OwnerFiles 连接数上限，按需建连。同一 Home 的 workspace 共享连接，只有普通 gRPC 读请求轮询，写入和同步走主连接。CLI 参数为 `--ownerfs-peer-connections` |
| `ownerfs_mount` | 产品差异 | Node | 无 | OwnerFs FUSE 挂载点；不设则不挂载 |
| `ownerfs_peer_forward_o_direct` | 产品差异 | Home Node | `false` | 在 Home 节点的 `node.toml` 设置。默认只读远端句柄在 Home 以缓冲方式打开；设为 `true`（或启动时传 `--ownerfs-peer-forward-o-direct true`）恢复透传。可写句柄不受影响 |
| `ownerfs_mkdir_load_balance` | 产品差异 | Meta | `false` | 新 OwnerFs workspace 由 Meta 按 HRW 放置；写在 Node 配置里会启动失败 |
| `[ownerfs_workspace_init]` | 产品差异 | Node | 默认关闭 | 在 Home 本机为新 workspace 初始化九问用户配置和工作区资源，见下文 |
| `ownerfs_adopt_on_startup` | 产品差异 | Node | `false` | 启动时把 OwnerFs 数据根下已存在的一级目录纳管为 workspace；隐藏项、`lost+found`、非 ASCII/非 UTF-8 名、挂载点与超长名跳过并告警；Meta tombstone 记录为已删除的 workspace 不纳管，其目录移入 trash 回收；非 Node 或未启用 OwnerFs 时写在配置里会启动失败 |
| `dfs_mount` | 产品差异 | Node | 无 | DFS FUSE 挂载点；不设则不挂载 |
| `dfs_external_backend` | 产品差异 | 两者 | 无 | 外部 S3 持久化；不设则用原生副本，子键见[DFS 外部 S3 连接](#dfs-外部-s3-连接)。仅 TOML |
| `dfs_peer_cache` | 产品差异 | Node | 无 | 原生 Peer 可丢弃磁盘读缓存；不设则关闭，与 `dfs_external_backend` 互斥。仅 TOML |
| `dfs_desired_copies` | 产品差异 | Meta | `1` | 文件系统级副本目标数，Meta 初始化时固定 |
| `dfs_sync_required_copies` | 产品差异 | Meta | `1` | 提交前必须确认的副本数 |
| `dfs_min_distinct_nodes` | 产品差异 | Meta | `1` | 副本至少分布的 Node 数 |
| `dfs_min_distinct_failure_domains` | 产品差异 | Meta | `1` | 副本至少分布的故障域数 |
| `dfs_local_copy` | 产品差异 | Meta | `required` | 写入 Node 是否必须持有副本：`required`、`preferred` 或 `none` |
| `dfs_replica_failure_policy` | 产品差异 | Meta | `degrade` | 同步副本写不成时：`degrade` 用已持有的副本提交并登记欠副本待补齐，`strict` 让写入失败；Meta 初始化时固定 |
| `dfs_min_degraded_copies` | 产品差异 | Meta | `1` | 降级写至少保留的可靠副本数，`1..=dfs_sync_required_copies`；Meta 初始化时固定 |
| `dfs_read_crc_mode` | 产品差异 | Node | `receiver` | 原生 DFS gRPC 远端读的正文校验：`receiver`（默认，坏副本不交给应用）或 `off`（显式关闭，可能交付静默损坏）；其他后端和通道固定走内部策略，`--print-config` 显示 `both`，且不接受显式设置 |
| `log_level` | 产品差异 | 两者 | `info` | 日志级别 |
| `trace_enabled` | 产品差异 | 两者 | `false` | 是否导出 Trace |
| `trace_endpoint` | 产品差异 | 两者 | `http://127.0.0.1:4317` | OTLP 导出地址 |
| `timeout_ms` | 调优 | Node | `5000` | 1..=300000；同时用作 Meta RPC、Peer、RDMA 和 S3 的请求超时 |
| `trace_sample_ratio` | 调优 | 两者 | `0.01` | Trace 采样比例，0..=1 |
| `meta_record_max_bytes` | 调优 | Meta | `67108864` | 单条操作日志记录上限 |
| `meta_batch_max_bytes` | 调优 | Meta | `134217728` | 单个持久批次上限 |
| `meta_wal_max_bytes` | 调优 | Meta | `1073741824`（`etcd` 后端 `536870912`） | WAL 总量上限；空间用尽时写入失败关闭 |
| `meta_wal_segment_bytes` | 调优 | Meta | `67108864` | 软分段大小，不超过 WAL 上限 |
| `meta_checkpoint_wal_bytes` | 调优 | Meta | `134217728` | 后台检查点的 WAL 字节阈值 |
| `meta_checkpoint_wal_records` | 调优 | Meta | `1000000` | 后台检查点的记录数阈值 |
| `meta_checkpoint_interval_ms` | 调优 | Meta | `60000` | 后台检查点间隔 |
| `meta_request_retention_ms` | 调优 | Meta | `86400000` | 幂等结果保留时长 |
| `meta_request_outcomes_max` | 调优 | Meta | `1000000` | 幂等结果保留条数上限 |
| `meta_request_bytes_max` | 调优 | Meta | `268435456` | 幂等结果保留字节上限 |
| `meta_watch_events_max` | 调优 | Meta | `1000000` | Watch 事件保留条数上限 |
| `meta_watch_bytes_max` | 调优 | Meta | `67108864` | Watch 事件保留字节上限 |
| `meta_watch_retention_ms` | 调优 | Meta | `3600000` | Watch 事件保留时长 |
| `fuse_threads` | 调优 | Node | `4` | FUSE 接收线程数，1..=64 |
| `fuse_clone_fd` | 调优 | Node | `true` | 多接收线程时克隆 FUSE 描述符 |
| `fuse_workers` | 调优 | Node | `32` | 回调执行器线程数，1..=1024 |
| `fuse_max_tasks` | 调优 | Node | `256` | 接纳的 FUSE 任务上限，1..=65536；默认是 `fuse_workers` 的 8 倍 |
| `fuse_max_readahead_bytes` | 调优 | Node | `16777216` | 内核预读上限，不超过 16 MiB |
| `dfs_read_pipeline` | 调优 | Node | `{"max_rpcs":4,"max_reply_bytes":268435456,"max_disk_reads":2,"max_batch_ops":4,"max_pending":256,"task_timeout_ms":30000}` | FUSE 读流水线的并发与回复内存上限。仅 TOML |
| `dfs_version_cache_entries` | 调优 | Node | `4096` | 不可变版本缓存条目数，1..=65536 |
| `dfs_version_cache_bytes` | 调优 | Node | `33554432` | 版本缓存的元数据字节估算上限，不超过 1 GiB |
| `dfs_outboard_work_wait_ms` | 调优 | Node | `2` | 校验工作准入等待，0..=50 |
| `dfs_catalog_commit_queue` | 调优 | Node | `256` | catalog 提交排队与执行中的请求数，1..=256 |
| `dfs_write_queue_bytes` | 调优 | Node | `2147483648` | FUSE 前端写队列跨文件持有的载荷，8 MiB..=1 TiB |
| `dfs_dirty_budget_bytes` | 调优 | Node | `67108864` | 写流水线活跃正文容量，4..=64 MiB |
| `dfs_write_timeout_ms` | 调优 | Node | `30000` | DFS 写入准入和 fsync 发布前等待的上限，1..=600000 ms |
| `dfs_gc_grace_ms` | 调优 | Meta | `1000` | 引用退役后继续保护数据的时长，0..=600000 |
| `dfs_unpublished_descriptors` | 调优 | Node | `1024` | 已上传未发布的对象数，1..=1024 |
| `dfs_upload_inflight_chunks` | 调优 | Node | `8` | 上传并发，1..=8；S3 模式下再取与 `dfs_external_backend.upload_concurrency`（默认 8）的较小值 |
| `dfs_background_commit_ms` | 调优 | Node | `5000` | 后台提交调度周期，1..=60000；不是发布期限 |
| `dfs_sidecar_install_queue` | 调优 | Node | `64` | 可选 sidecar 安装的排队与执行数，1..=64 |
| `dfs_external_gc_list_pages_per_pass` | 调优 | Node | `1` | S3 回收每轮（5 秒）列举的桶页数（每页 1000 个对象），1..=100；只有 Meta 指定的一个 Node 列举 |
| `dfs_write_buffer_idle_bytes` | 调优 | Node | `134217728` | 写 buffer 池的空闲保留容量，不是活跃正文额度。仅 TOML |
| `dfs_fetch_max_inflight_objects` | 调优 | Node | `8` | 缓存填充 flight 记录数，1..=8；只在配置了 `dfs_peer_cache` 时生效 |
| `dfs_readahead_max_bytes` | 调优 | Node | `0` | 对象预读距离，0..=32 MiB；0 表示关闭 |
| `dfs_peer_serve_resident_objects` | 调优 | Node | `2` | Peer 服务端常驻校验对象数，1..=16 |
| `dfs_peer_serve_payload_bytes` | 调优 | Node | `16777216` | Peer 服务端常驻与在途载荷共享上限，4..=64 MiB |
| `dfs_peer_serve_wait_ms` | 调优 | Node | `20` | Peer 服务准入等待，0..=50；0 表示不等待 |
| `dfs_scrub_bytes_per_second` | 调优 | Node | `33554432` | 后台巡检限速（字节/秒），0 关闭，否则 1MiB..=1GiB；见[后台巡检](#dfs-后台巡检) |
| `dfs_scrub_start_delay_seconds` | 调优 | Node | `300` | Node 启动后首轮巡检的延迟，0..=86400 |
| `dfs_scrub_round_interval_seconds` | 调优 | Node | `86400` | 两轮巡检开始时间的最短间隔，1..=2592000；一轮更长时下一轮紧接开始 |
| `dfs_kernel_cache_ttl_ms` | 调优 | Node | `1000` | DFS 挂载的内核目录项与目录属性缓存时长（毫秒），0..=60000；0 表示不缓存（每次路径解析都问 Node）。普通文件、符号链接与特殊文件的属性始终不缓存。他节点的改名、删除、改目录权限在本机最多晚这么久可见（`open`／`opendir` 经名字校验不会打开到已被替换的旧文件，按路径 setattr 不校验，见[已知限制](../architecture/afs-support-boundary.md#已知限制)第 19 项）；负查找从不缓存 |
| `dfs_read_max_ops_per_batch` | 调优 | Node | `128` | native 单批读操作数上限。S3 读仍受读取字节和 RPC 消息大小约束，缺失的版本授权通过一次请求取得 |
| `dfs_read_max_inflight_bytes` | 调优 | Node | `8388608` | 读在途字节上限；也决定 Peer 缓存走流式填充还是整块填充 |
| `dfs_source_cache_max_ms` | 调优 | Node | `5000` | 副本来源缓存时长，不超过 60000；0 表示不保留 |
| `dfs_read_cache_queue_bytes` | 调优 | Node | `268435456` | 仅开启 `dfs_read_cache_bytes` 时生效：等待安装的读缓存正文字节上限，`4194304..=1073741824`；计入读者内存（见下方内存说明）。FUSE 读从不等待，满了丢弃并计 `dropped_queue_full` |
| `dfs_read_cache_partial_bytes` | 调优 | Node | `33554432` | 仅开启 `dfs_read_cache_bytes` 时生效：由多次读拼装中的部分 chunk 正文字节上限，`0` 或 `4194304..=1073741824`；0 不拼装；计入读者内存，满了先挤出最旧的部分块 |
| `dfs_source_single_ttl_ms` | 调优 | Node | `500` | 仅在本 Node 开启 `dfs_read_cache_bytes` 时生效：某 chunk 的候选只有一个远端 Node 时，来源缓存时长取此值与 `dfs_source_cache_max_ms` 的较小者，不超过 60000；0 表示沿用 `dfs_source_cache_max_ms` |
| `dfs_read_share_concurrent` | 调优 | Node | `false` | 原生 DFS 本 Node 开启 `dfs_read_cache_bytes` 后生效。只读打开登记为共享读者，同一版本的读者可从选出的持有者读取已安装的副本或有可信 CRC 表且覆盖所请求范围的部分体 |
| `dfs_holder_ttl_ms` | 调优 | Node | `250` | 开启 `dfs_read_share_concurrent` 时，读者缓存某版本持有者名单的时长，50..=5000 |
| `dfs_holder_wait_ms` | 调优 | Node | `30` | `0..=500` 毫秒。单块读可等排名高于自己的指定持有者补齐正在取的范围。0 仅使用当时已经可供的范围 |
| `dfs_source_lookahead_chunks` | 调优 | Node | `64` | 来源元数据前瞻 chunk 数，不超过 128 |
| `dfs_source_cache_bytes` | 调优 | Node | `4194304` | 来源元数据缓存字节上限，不超过 4 MiB |
| `allow_volatile_meta` | 测试专用 | Node | `false` | 允许 Node 在 Meta 为 `memory` 时报告就绪；不在 `--help` 中显示，启用时打 WARN |
| `experimental_ownerfs_workspace_bind` | 测试专用 | Node | `false` | 实验性 OwnerFs workspace bind，见 [OwnerFs workspace bind ON](#ownerfs-workspace-bind-on) |
| `ownerfs_workspace_egress_root` | 测试专用 | Node | 无 | workspace bind 目标的原生根目录；开启 bind 时必填 |
| `ownerfs_workspace_bind` | 测试专用 | Node | 无 | workspace 名，只校验不读取。仅 TOML |
| `peer_endpoint` | 诊断 | Node | 无 | REST `diagnose` 探测的对端，数据面不读；不在 `--help` 中显示，设置时打 WARN |
| `dfs_read_diagnostics_enabled` | 诊断 | Node | `false` | [原生读粗粒度诊断](#原生读粗粒度诊断)开关；不在 `--help` 中显示，启用时打 WARN |
| `print_config` | 诊断 | 两者 | `false` | 打印合并后的配置并退出，不创建监听或挂载。mTLS 模式还会执行与启动相同的证书链、EKU、私钥匹配和本机 IP SAN 校验。CLI 写作 `--print-config`，仅 CLI |
<!-- afs-config-table:end -->

**启动时的 WARN**。下列选项启用时，进程在日志初始化后为每个选项打一条 `config.test_only_option_enabled`，字段 `option` 是选项名，`category` 是 `test-only` 或 `diagnostic`；`--print-config` 不打：

- `allow_volatile_meta = true`
- `peer_endpoint` 已设置
- `dfs_read_diagnostics_enabled = true`
- `dfs_external_backend.allow_http = true`：这是嵌套子键，没有 CLI 选项，只用于隔离测试端点

`meta_store = "memory"` 是测试专用取值，只用于可丢弃状态；Meta 打开这个存储时打 WARN `meta.store.memory_volatile`。

OwnerFs workspace bind 的 3 个键目前没有启动 WARN。

**Meta 专用键写在 Node 配置里**。`meta_*` 13 个调优键、`dfs_desired_copies`、`dfs_sync_required_copies`、`dfs_min_distinct_nodes`、`dfs_min_distinct_failure_domains`、`dfs_local_copy`、`dfs_replica_failure_policy`、`dfs_min_degraded_copies`、`dfs_gc_grace_ms` 写在 Node 配置里不会报错：Node 只解析和校验，不使用这些值，修改它们不会改变 Meta 的行为，副本策略以 Meta 配置为准。配置了 `dfs_external_backend` 时，Node 还会校验那 4 个副本计数都是 `1`、`dfs_local_copy` 是 `required`，否则启动失败。`meta_store` 写成 `local-file` 或 `memory` 时在 Node 配置里同样不生效，Node 通过注册结果判断 Meta 的持久能力；写成 `redis` 或 `etcd` 时 Node 一定启动失败（这两个取值要求的 `meta_redis_url`／`meta_etcd_endpoints` 在 Node 上被拒绝）。例外共 5 个键，写在 Node 配置里（TOML 或 CLI）会启动失败（`CONFIG_INVALID`）：`ownerfs_mkdir_load_balance`、`meta_redis_url`、`meta_etcd_endpoints`、`meta_etcd_max_request_bytes`、`meta_store_prefix`（`afs/src/config/common.rs`）。Node 专用键写在 Meta 配置里也只解析和校验，例外是 `experimental_ownerfs_workspace_bind = true` 与 `dfs_peer_cache`，在 Meta 上会启动失败（`afs/src/config/dfs.rs`）。

## OwnerFs 新建 workspace 初始化

升级所有候选 Home 的 `afs-node` 后，在各节点的 `node.toml` 中添加以下配置段。省略配置段或 `enabled` 默认为关闭。回退旧版本前先移除整个配置段。

```toml
[ownerfs_workspace_init]
enabled = true
```

首次通过 Workspace API 或 FUSE 一级 `mkdir` 创建 workspace 时，Home 在设置配额后从本机 `/root/.jiuwenswarm/` 读取以下内容，写入新 workspace 的 `.jiuwenswarm/`。已有目录、重复请求、纳管和重启恢复不重复复制。

| 本机来源 | 新工作区 |
| --- | --- |
| `config/agentos-user-template.yaml` | `config/config.yaml` |
| `config/agentos-user-template.env` | `config/.env` |
| `agent/workspace/` | 递归复制到 `agent/workspace/`，含隐藏文件 |

- 仅创建空目录 `agent/sessions/`、`agent/.checkpoint/`、`agent/.logs/`、`.agent_teams/agent_groups/built_in/` 和 `.agent_teams/agent_groups/local/`。源目录的其他内容不复制。
- 初始化的文件和目录归 workspace 的 UID/GID 所有。两份配置权限为 `0600`，新建的目录为 `0700`，递归复制的文件和目录仅保留普通权限位。
- OwnerFs 数据目录和挂载点不得与 `/root/.jiuwenswarm/` 重叠。确保复制范围内的内容适合分发给所有用户。创建时才读取源文件，缺少所需文件或目录、复制范围内含符号链接或特殊文件、复制失败时中止创建。
- 复制在数据卷的私有目录 `.ownerfs-init/` 中完成，成功后才原子改名并激活。不要向此目录写入业务数据。

## OwnerFs workspace bind ON

普通发行默认关闭 workspace bind。当前实际试用场景需要显式开启，示例字段以 `build/config/examples/afs/node.toml` 为准。

开启条件：

- 先通过 OwnerFs 正常创建并授权 workspace，再开启 bind；不要在 Home/root/epoch 尚未固定时直接打开开关；
- workspace 必须是已授权的本地 Home workspace；
- bind 源必须是 Home 上的底层真实目录；
- bind 目标必须是 OwnerFs FUSE 根下对应的一级目录；
- 同一 Node 只启用管理员控制的 host bind entry；
- 停机、root/epoch 变化或授权失效前，先停止受管用户并排空引用。

## 运维要点

| 场景 | 现象 | 处置 | 依据 |
| --- | --- | --- | --- |
| Node 的 Meta 会话过期（Node 暂停或断网超过 30 秒会话期限） | 续约被拒（`expired node session cannot be renewed; start a new session_id`，不可重试），Node 停止读授权并退出，日志 `node.shutdown_failed` 的 `error` 字段带这句话；没有单独的事件名 | **重启 Node**：session_id 在进程启动时生成，运行中不会换新会话。由进程守护自动拉起即可 | `afs/src/node/registration.rs`；`afs/src/meta/store/state/apply.rs` |
| Meta 心跳持续失败（Meta 不可达、被 fence 或日志失效） | Node 每 10 秒心跳，失败后每秒重试；距最后一次成功心跳 25 秒（即第一次失败后约 15 秒）停止读授权并退出，之后还有至多 15 秒的进程关停预算。workspace-bind 的 RootCommand 轮询共用同一 25 秒窗口：窗口内的传输／可用性错误（如 Meta 重启时的连接拒绝，或在途请求被断开）按每秒重试并打 `ownerfs.workspace_bind_root_command_control_retry`，不退出 Node；协议或解码错误仍按不可信控制结果立即退出 | Meta 恢复后重启 Node | `HEARTBEAT_INTERVAL`、`META_FAIL_CLOSED_AFTER`、`META_RETRY_INTERVAL`（`afs/src/node/registration.rs`）；`ownerfs.workspace_bind_root_command_control_retry`（`afs/src/node/assembly/ownerfs.rs`） |
| Meta 被 fence（另一个 Meta 打开了同一份日志）或日志写结果未知 | Meta 失败关闭但进程不退出：在途请求得到 `META_LOG_FENCED`（应用 `EBUSY`），之后的请求得到 `IO_UNAVAILABLE`（应用 `EHOSTUNREACH`），`/health` 返回 503；追加失败时 `afs_meta_wal_failures_total` 加一。没有单独的日志事件 | 确认只有一个 Meta 应该运行，**重启它**；它服务的 Node 按上一行退出后重启 | `afs/src/meta/store/engine.rs`（`ensure_available`、`group_failure`）；`afs/src/error.rs` |
| `local-file` Meta 目录 | 文件锁（`flock`）是写者互斥手段，term 只是兜底 | **目录必须在本机独占盘上**：不放 NFS 等网络文件系统，不让两台主机挂同一块盘或同一目录，运行中不删 `LOCK`。锁失效会丢失已确认的写，见上文"local-file 的写者互斥合同" | `afs/src/meta/store/local_log.rs` |
| `redis` 后端 | Meta 启动时检查 `appendonly yes`、`appendfsync always`、`no-appendfsync-on-rewrite no`、`maxmemory-policy noeviction`，不满足拒绝启动 | 单实例 Redis 按上述配置；连接无 TLS 与认证，只部署在受信网络 | 见上文"Meta 操作日志的 Redis／etcd 后端" |
| `etcd` 后端 | 配额低于"两份镜像 + 日志上限 + 1GiB"时 WARN `meta.log.etcd_quota_low`（读不到配额时 `meta.log.etcd_quota_unknown`），不拒绝启动；后端不自行 compact | `--quota-backend-bytes` 建议 8GiB，开启 `--auto-compaction-*`；`meta_etcd_max_request_bytes` 与服务端 `--max-request-bytes` 一致；配置了 mTLS 身份时 Meta 以同一身份连接 etcd，endpoint 必须为 `https://`；未配置身份时 endpoint 必须为 `http://`，只部署在受信网络 | 同上 |
| GC 停滞 | 删除后空间不回收 | 告警 `afs_meta_dfs_gc_generation_age_seconds` 持续增长（一代一直不结束）与 `afs_meta_dfs_gc_stalled_seconds`（有死 key 却没有进展，越过 60 秒打 `dfs.gc_stalled`）；见[架构文档的观测一节](../architecture/afs.md#观测) | `afs/src/meta/dfs/gc/metrics.rs` |

### 协议与格式不兼容时的停机替换

AFS 不支持滚动升级或新旧版本混跑。以下任一变化都要整集群停机替换。纯 OwnerFs 部署、纯 DFS 部署和同时开两者的混合 Node 都一样：所有 Node 都经同一个 Meta 注册、受同一个注册协议版本约束，所以同一 Meta 下的全部 Node 与 Meta 必须全停后配套换成同一版本：

- **集群线协议**：Node 注册带 `protocol_version`（当前 14，`afs_protocol::CLUSTER_PROTOCOL_VERSION`），Meta 严格比较，不符（含旧 Node 缺省的 0）返回 `META_NODE_PROTOCOL_VERSION`，Node 直接启动失败；Node 之间的通道不握手，依赖经 Meta 准入的同版本部署。
- **持久格式**：Meta 数据目录（`CURRENT`、WAL 信封、记录决策、状态 image 等）、Redis／etcd key 布局、Node catalog、外部对象 key 前缀，版本不符一律 `STORAGE_FORMAT_INCOMPATIBLE`，不迁移、不自动删除（[规则](../architecture/afs.md#持久格式与协议版本规则)）。

从默认值为 `local-file` 的旧版本升级时，如果部署没有显式写 `meta_store`，新版本会按默认选择 `etcd`，并在缺少 `meta_etcd_endpoints` 时拒绝启动。继续使用本地文件的部署必须在升级前显式设置 `meta_store = "local-file"`；改用 etcd 的部署需要提供 endpoint，并按下面的步骤新建元数据，旧的本地日志不会自动迁移。

步骤：

1. 停止应用写入，确认各文件 `fsync` 成功；卸载全部 FUSE 挂载，停止 SDK 客户端。
2. 停止全部 `afs-node`，再停止 `afs-meta`。
3. 备份旧数据，然后新建：local-file 用新的空 `data_dir`；Redis／etcd 用新的 `meta_store_prefix` 或清空旧前缀（前缀下已有数据而没有 layout 时 Meta 拒绝启动）；DFS 外部 S3 模式用新桶；各 Node 的 chunk 存储目录随新集群新建。
4. 用 `--print-config` 检查新二进制下的 Meta 与 Node 配置（新增键、Node 上不能写的 Meta 存储键）。
5. 用**同一版本**的二进制先启动 Meta，再启动全部 Node。

回滚只能用旧二进制配旧的完整数据目录与旧桶，不得让旧二进制打开新目录。

#### 协议 13→14（OwnerFs 同一 Home 内复制）

协议 14 新增 `OwnerFiles.CopyFileRange`，只改线协议。升级或回滚时，按上文第 1、2 步卸载并停机，
备份后**沿用原数据目录、前缀及存储根**，跳过第 3 步的新建操作。按第 4、5 步检查配置并配套替换
Meta 和全部 Node，包括纯 DFS 节点。无需新增配置。

验证时，在 Access 的同一 OwnerFs 挂载内复制同一远端 Home 上的普通文件。查看 Access 的
`afs_fuse_copy_file_range_results_total{filesystem="ownerfs"}`，`outcome` 区分成功（`success`）、
跨设备（`cross_device`）、不支持（`unsupported`）和其他错误（`error`）。
`afs_fuse_copy_file_range_bytes_total{filesystem="ownerfs"}` 只累计后端实际复制的字节数。
对照 Home 的 `afs_ownerfiles_rpc_duration_seconds_count{side="server",method="OwnerFiles.CopyFileRange"}`
和 `afs_ownerfiles_payload_bytes_total` 的读写增量，区分 Home 直接复制与内核回退。
仅凭 `strace` 看到 `copy_file_range` 成功无法区分两条路径。

#### 协议 12→13（OwnerFs workspace 磁盘配额）

协议 13 同时改线协议和 Meta 持久格式：Node 间新增 `OwnerControl.WorkspaceQuota`（workspace 配额查询）与 `OwnerControl.WorkspaceQuotaUpdate`（动态调额转发），Meta 新增 `OwnerRoots.UpdateRootQuota`（调额落账）；`RootRecord` 增加 `quota_limit_bytes`，状态 image 升到 6、记录决策升到 5。旧 WAL／checkpoint 以 `STORAGE_FORMAT_INCOMPATIBLE` 拒绝，第 3 步必须新建 Meta 数据目录（Redis／etcd 用新前缀；系统未上线，不做迁移）。Node 的 OwnerFs 存储根与 catalog 格式不变。纯 OwnerFs 部署也要换版：它的 Node 同样带注册协议版本，协议 12 的 Node 会被协议 13 的 Meta 拒绝（`META_NODE_PROTOCOL_VERSION`），反之亦然。

12→13 与 11→12 是两次独立的升级：11→12 只改线协议、沿用数据目录；12→13 改了 Meta 持久格式，要新建 Meta 数据目录。从 11 升到 13 时，先按下一节升到 12，确认协议 12 集群正常后，再按本节升到 13；不要把两次的第 3 步合并。

#### 协议 11→12（DFS 版本持有者）

协议 12 只改线协议：共享读者登记带共享标志、Meta 新增 `GetVersionHolders`／`ValidateHolderGrant`、`ReadRanges`
带持有者形态。Meta 与 Node 的持久格式不变。纯 OwnerFs 部署也要换版：它的 Node 同样带注册协议版本，协议 11 的 Node 会被协议 12 的 Meta 拒绝（`META_NODE_PROTOCOL_VERSION`），反之亦然。

升级（11→12）：

1. 按上文第 1、2 步卸载挂载、停应用，先停全部 Node，再停 Meta。
2. 备份 Meta 数据目录（Redis／etcd 前缀）和各 Node 存储根（建议做，不是必需）。
3. 换成协议 12 的二进制。**沿用原数据**，不要新建：local-file 用原 `data_dir`，Redis／etcd 用原 `meta_store_prefix`，各 Node 用原存储根（OwnerFs 存储根、DFS chunk 目录与 catalog），DFS 外部 S3 用原桶。这里与上文第 3 步不同。
4. 用 `--print-config` 检查配置，先启动 Meta，再启动全部 Node。共享默认关闭（`dfs_read_share_concurrent = false`）；要开时再在 Node 配置里加入共享相关的键。

回滚（12→11）：

1. 同样先停全部 Node，再停 Meta。
2. 换回协议 11 的二进制，数据目录、前缀、存储根和桶都沿用（协议 12 没有写入新格式）。
3. **恢复协议 11 的配置**：从 Node 配置中删掉 `dfs_read_share_concurrent`、`dfs_holder_ttl_ms`、`dfs_holder_wait_ms`。协议 11 的二进制不认识这些键，配置解析拒绝未知键，Node 会启动失败；即使值是默认值也要删掉。
4. 先启动 Meta，再启动全部 Node。

11→12 与 10→11 是两次独立的升级：10→11 改了持久格式，要新建 Meta 数据目录；11→12 沿用目录。从 10 升到 12 时，先按下一节完成 10→11，确认协议 11 集群正常后，再按本节升到 12；不要把两次的第 3 步合并。

#### 协议 10→11（workspace 删除 tombstone）

协议 11 同时改了线协议和 Meta 持久格式：Meta 新增 workspace 删除 tombstone，状态 image 升到 5、
记录决策升到 4。按上文步骤整集群停机替换，第 3 步**必须新建** Meta 数据目录（Redis／etcd 用新前缀）；
新 Meta 以 `STORAGE_FORMAT_INCOMPATIBLE` 拒绝旧目录。Node 的 OwnerFs 存储根与 catalog 格式不变。

写入过 tombstone 的数据目录只能由协议 11 的 Meta 打开。回滚到协议 10 时，用旧二进制配升级前备份的
Meta 数据目录；新目录中的删除记录随之丢弃，Home 不会再回收这些删除遗留的目录，需要人工核对存储根。

#### 协议 7→8（第 2 轮元数据协议）

协议 8 只改线协议，本身不改 Meta 数据目录、WAL、checkpoint、Node catalog 的格式。能否保留数据目录取决于升级起点：
- **起点已经是协议 8 时的持久格式**（Meta WAL 信封 3、状态 image 4、记录决策 3）：第 3 步**保留**原数据目录与 chunk 目录，不新建；备份仍建议做。
- **起点更早**（例如还没有 OwnerFs NFS 出口的版本，状态 image 3）：持久格式已变，第 3 步照上文新建，新 Meta 会以 `STORAGE_FORMAT_INCOMPATIBLE` 拒绝旧目录。

两种情况的其余步骤都同上，**必须先停全部 Node，再停 Meta**。

新 Meta 启动后，先处在 GC 的"读者重启闸门"里：不删任何 inode 与版本，只回收孤儿块。各 Node 注册后，在首个回收周期（≤5 s）或第一次打开文件时，向新 Meta 上报自己打开着的读者；全部上报后闸门打开。核对方法：
- Meta 的 `afs_meta_dfs_gc_reader_gate_closed` 回到 0；
- Node 的 `afs_dfs_reader_references_total{kind="soft"}` 开始增长；
- 旧 Node 二进制若被误启动，会在注册时报 `META_NODE_PROTOCOL_VERSION` 并退出。

**误操作：没停旧 Node 就换了 Meta。** 旧 Node 的心跳重注册会被拒（`META_NODE_PROTOCOL_VERSION`）。旧 Node 把这个错误当可重试处理，最多 25 s 后才失败关闭；协议 8 的 Node 收到它会立即停止。这 25 s 里，旧 Node 的其他请求仍可能打到新 Meta，最坏结果是请求被拒，不会按错误语义执行：
- 读打开仍用持久的 `UpdateGcReference`，新 Meta 照常接纳；旧 Node 不会向新 Meta 上报读者，闸门会一直关到它的会话过期，GC 只会更保守。
- Create 不带调用者身份，新 Meta 以 `InvalidArgument` 拒绝，应用看到建文件失败。
- setattr 带客户端 revision，新 Meta 按比较并交换执行，和旧语义相同。如果某次 setattr 先由旧 Meta 执行、回复丢失，再向新 Meta 重发，新 Meta 找不到请求摘要，会以 `META_CATALOG_INVALID_REQUEST` 拒绝。这次 setattr 其实已经生效，应用却会看到报错。
- 元数据同步：新 Meta 要求 inode revision 完全一致。旧 Node 在 revision 不符时直接报错，应用会在 fsync/close 时看到 `EBUSY`。

所以误操作时，建文件会失败，另可能有少量 setattr、fsync、close 报错，不会写坏数据。

### 运维边界

启动前一次性检查二进制身份、配置 SHA、端口、TLS、数据目录、运行目录、日志目录、挂载目录、FUSE 设备、`fusermount3`/`umount`、旧 PID、旧 UDS、旧挂载和磁盘余量。遇到环境阻塞时保存证据并停止受影响项，不把环境修补混入产品结论。

正常停止应记录进程退出状态，确认 FUSE mount 和 bind mount 已卸载，UDS/PID/临时 claim 无遗留。`local-file` Meta 的恢复检查至少要覆盖写入、sync/close、正常停止、重启、重新打开和内容校验；这不等于 crash recovery、HA、多 Meta 或复杂可靠性通过。

## Nydus 接入

Nydus 路由默认只接受回环连接。需要从其他节点访问时，单独配置 Nydus 路由令牌并保护传输链路。Registry 使用受信来源，默认要求 HTTPS。配置和客户端部署方式见 [AFS Connectors](../../afs/CONNECTORS.md)。

ADX + sandboxd 的镜像代理参数、启动范围采样、预热和双机验证见 [Nydus 沙箱启动教程](afs-nydus-startup.md)。

## DFS 外部 S3 连接

外部 S3 后端在支持矩阵内，已验证的范围（故障场景、性能矩阵；e2e 套件不覆盖）见[支持边界](../architecture/afs-support-boundary.md#支持矩阵)。对象存储服务本身的持久性由其部署保证。
在新 Meta 和参与的 Node 中添加相同的身份与后端连接配置；Node 另需凭据。
保留默认 DFS 单副本计数，任何外部后端与多 Node 副本的组合均在启动前拒绝。

```toml
[dfs_external_backend]
store_id = "filesystem-a"
generation = "generation-1"
endpoint = "https://s3.example.com"
bucket = "afs-chunks"
region = "us-east-1"
allow_http = false
# Optional upload settings; the values shown are the defaults for an https endpoint.
# unsigned_payload = true
# payload_checksum = "crc64nvme"
# upload_concurrency = 8
# worker_threads = 4
# Node-only; omit on Meta. Must be absolute, owned by the Node process UID,
# regular file without symlink, and mode 0600 or stricter.
credentials_file = "/opt/adx/config/afs/s3-credentials.json"
```

凭据 JSON 包含 `access_key_id`、`secret_access_key` 和可选 `session_token`。
不在示例中提供真实凭据，不把秘密直接放 TOML 或命令行。未指定文件的 Node
显式读取 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` 和可选
`AWS_SESSION_TOKEN`；缺失凭据启动失败。`--print-config` 只显示文件路径。
上传的正文校验方式由 `unsigned_payload` 与 `payload_checksum` 决定，两项都可省略：

| 端点 | `unsigned_payload` 默认 | `payload_checksum` 默认 | 含义 |
| --- | --- | --- | --- |
| `https://` | `true` | `"crc64nvme"` | 正文不参与 SigV4 签名（`UNSIGNED-PAYLOAD`），每个 PUT 带请求头 `x-amz-checksum-crc64nvme`，该头在签名范围内；对象存储校验不符即拒绝 |
| `http://`（仅 `allow_http=true` 的隔离测试端点） | `false` | `"none"` | 正文 SHA-256 参与签名 |

- 两种方式都保留 SigV4 请求认证，都不替代 AFS 读时的 BLAKE3／长度检查，也不改变成功 fsync 等待对象回执和 Meta 持久确认的要求。
- 桶策略要求签名正文（条件键 `s3:x-amz-content-sha256`）时，显式设置 `unsigned_payload = false`。
- CRC64NVME 请求头只在 MinIO 上实测过。对象存储不认这个头时，PUT 会被拒绝，写与 fsync 返回不可用错误（`IO_UNAVAILABLE`），Node 日志记 `external S3 operation failed`；这时设置 `payload_checksum = "none"`（正文在传输中的损坏改由 TLS 发现），或设置 `unsigned_payload = false` 回到签名正文。
- 不签正文省的是 Node 侧的 CPU（实测 S3 工作线程 CPU 约减半）。对象存储侧校验 CRC64NVME 的 CPU 并不比校验 SHA-256 低（MinIO，arm64 实测）。
- `upload_concurrency`（1–8，默认 8）是并发 PUT 数；`worker_threads`（1–8，默认取 `upload_concurrency` 与 4 的较小值）是 S3 请求线程数，签名与校验和在这些线程上计算。上传占用的正文内存计入 `dfs_dirty_budget_bytes`，不另设上限。

长度不小于 256 KiB 的数据块在对象旁多存一个 BLAKE3 outboard 旁对象（键为数据对象键加 `.bao`，4 MiB 数据块约 8 KiB）。读取时只按范围取回读到的 32 KiB 分组，并用旁对象验证到数据块的内容根；没有旁对象或旁对象无效的数据块整对象读取并整块校验，结果相同。旁对象随数据对象一起回收。对按请求计费的对象存储：

- PUT 次数最多为原来的 2 倍，对象数最多为 2 倍（只对不小于 256 KiB 的数据块）。
- 未配置 `cache` 时，顺序读的 GET 次数约为原来的 1.25 倍，传输字节约为四分之一：原来每次内核读（约 1 MiB）都取回整个 4 MiB 对象，一个数据块 4 次整对象 GET；现在是 4 次范围 GET 加 1 次旁对象 GET。

默认 HTTPS；`allow_http=true` 仅供隔离测试端点。外部服务的认证、bucket
权限、数据同步落盘及数据库持久配置由管理员在服务端保证；HTTP 成功本身
不能证明物理持久性。产品包不部署或打包 SeaweedFS、PostgreSQL 或 JuiceFS。

Meta 的 `meta_store` 是独立配置：默认 `etcd`，需要 `meta_etcd_endpoints`；也可显式选择 `local-file`、`redis` 或易失的 `memory`。
本接入不增加 PostgreSQL Meta。旧的 `etcd_endpoint`／`redis_endpoint` 字段已退役，不再接受；旧数据需保留原二进制与原目录。
对象 key 身份不允许变更后重新使用同一 Meta 数据目录；配置错误及 GET/PUT
错误向调用方传播。正常停机仍需先排空工作负载和 FUSE 引用。

S3 适配层共用一个运行时（`worker_threads` 个线程）和客户端，最多 `upload_concurrency` 个实际 PUT、
最多32个活动命令（`afs/src/node/external_chunk.rs`）；共享客户端保留的空闲连接数为 `upload_concurrency` 加 8，
空闲连接池大小本身不是并发限制。

S3 模式的写入与原生副本模式走**同一条原生写流水线**（`afs/src/node/assembly/dfs.rs`）：
受同样的 `dfs_write_queue_bytes`、`dfs_dirty_budget_bytes`、`dfs_unpublished_descriptors`
约束，`dfs_upload_inflight_chunks` 被压到 4（实际 PUT 许可数）。满 4MiB 块提前上传；
S3 回执不是本机持久副本，所以正文保留到版本发布。普通 write 返回表示已接纳；fsync、fdatasync、
可写 flush、同步写和必要排空等待有效对象回执及 Meta 持久确认，不能仅凭 PUT 成功返回。
本节点读自己尚未提交的写入在本地完成，不触发提交（与原生模式相同）；其他节点只读已发布版本。
Meta ACK 未知时保留原请求身份并阻挡后续修改；PUT 失败保留脏数据并在下一次屏障重传同一对象。
失败或超时可能留下未引用的不可变对象，由 S3 回收的列举发现并回收；不要手工删除桶内对象。
S3 对象 key 前缀为 `afs/v2/`，旧桶需重建。

外部模式的当前恢复范围是读取已经发布的版本；写节点重启后重新取得写权
另行验收。旧写租约有效时，新会话立即复写原文件可能返回 EBUSY，不能将
“退出后可回源读取”理解为“新会话立即恢复写入”。

### 可选的异步内容缓存

仅在 Node 配置中增加以下子表，省略时保持 cache OFF；Meta 不使用此缓存配置。
缓存目录必须专用、绝对路径、由 Node 进程用户持有且权限为0700；父目录须已存在。
不要与 Node 耐久 chunk 目录、源码共享目录或其它服务数据目录混用。

```toml
[dfs_external_backend.cache]
directory = "/opt/adx/data/afs/s3-cache"
capacity_bytes = 268435456
pending_bytes = 37748736
cache_large_write = false
```

`capacity_bytes` 约束当前 store/generation 的 ready 文件及临时文件预留的内容字节，
非零且不超过1TiB；`pending_bytes` 约束被缓存接纳的排队、正在落盘、单个已验证
驻留槽及读者仍持有的分配容量，共享分配只计一次，非零且不大于
capacity。它们不是文件系统配额或进程RSS上限，索引、文件系统块分配、读写工作缓冲
及其它历史目录需另计环境预算。普通填充资源不足时跳过缓存，不阻塞后端确认。

完整GET校验成功后可异步填充，读取优先复用Node共享的单个已验证对象（最多4MiB），
再查pending或加载完整缓存文件。驻留不足时回退原路径，不扩充额度。
外部只读每次 open 在线获取最新版本，版本对象授权可复用最长5秒，同时受
session／grant 截止限制；每次 read 仍检查合法范围、期限和已知失效。Node
停止／epoch 变化关闭复用；Meta 断链时新 open、新对象及到期续期正常失败，
已授权范围只可继续到原截止。未知 Meta 重启不保证瞬时撤销，恢复后重新在线
准入。此固定上限不是新增配置开关；授权元数据最多128项／1MiB，与载荷分账。
来自磁盘的新内容仍安全检查并完整BLAKE3校验。RAM命中
不检查磁盘副本后来发生的变化，下次磁盘加载负责发现损坏并回源。小于4MiB的写入块默认允许填充，完整块
仅在`cache_large_write=true`时填充；后台写盘可与上传重叠，但不产生持久回执。
缓存损坏或读取失败回源S3；S3请求、授权和持久提交错误仍向调用者传播。
正常退出排空并join后台缓存工作，不要求cache fsync。

cache ON 必须按[验收说明](../testing/afs.md#dfs-外部-s3-闭环)登记对应版本的实际 Linux 结果；
不能由配置可解析或工具就绪推导功能／性能通过。SeaweedFS部署继续归外部测试方案。

## FUSE 接收与 DFS 页缓存配置

以下是Node顶层TOML键，也可通过同名连字符CLI选项覆盖；Meta不使用这些挂载参数。

| 参数 | 默认 | 范围与作用 |
| --- | --- | --- |
| `fuse_threads` | `4` | `1..=64`，OwnerFs／DFS接收线程 |
| `fuse_clone_fd` | `true` | 仅多接收线程时生效 |
| `fuse_workers` | `32` | `1..=1024`，dispatch执行线程数 |
| `fuse_max_tasks` | 省略时`fuse_workers×8` | `1..=65536`，执行、排队、异步等待及待回复任务的已接纳总数，完成后才退账 |
| `fuse_max_readahead_bytes` | `16777216` | `0..=16777216`，仅DFS的内核read-ahead请求上限，实际值受协商限制 |
| `dfs_version_cache_entries` | `4096` | `1..=65536`，不可变版本／布局的resident元数据条目数 |
| `dfs_version_cache_bytes` | `33554432`（32MiB） | 标量范围`1..=1073741824`；具备DFS能力的Node还校验与entries相关的最低结构预算 |
| `dfs_outboard_work_wait_ms` | `2` | `0..=50`，共享 proof 工作额度不足时的最长准入等待；0 表示不等待，仍保留完整校验和原全扫回退 |
| `dfs_peer_serve_resident_objects` | `2` | `1..=16`，A端已验证完整对象的LRU条目上限，每对象至多4MiB |
| `dfs_peer_serve_payload_bytes` | `16777216`（16MiB） | `4194304..=67108864`，A端驻留、填充、退役pin及packed/RDMA共用的实际正文capacity上限 |
| `dfs_peer_serve_wait_ms` | `20` | `0..=50`，native gRPC 单入口准入等待期限；0不等待，不增正文或窗口额度 |
| `dfs_source_cache_max_ms` | `5000` | `0..=60000`，源元数据缓存的最长保留时间，另受grant安全截止约束；0不保留且不前瞻 |
| `dfs_read_cache_queue_bytes` | `268435456`（256MiB） | `4194304..=1073741824`；读缓存等待安装的正文上限，FUSE读路径只尝试占用、不等待，满则丢弃计数；管理面预取在后台按自身期限等待。开启`dfs_read_cache_bytes`的读者最坏多占约 256MiB（队列）+32MiB（部分块）+16MiB（在途段）=304MiB；盘后端实测队列峰值192MiB。未开启读缓存时为0 |
| `dfs_read_cache_partial_bytes` | `33554432`（32MiB） | `0`或`4194304..=1073741824`；拼装中的部分chunk正文上限，0不拼装；FUSE交给后台拼装的在途段另以其一半为上限；2 s未拼完的部分chunk被释放 |
| `dfs_source_single_ttl_ms` | `500` | `0..=60000`；仅开启`dfs_read_cache_bytes`的Node生效：候选只含一个远端Node的chunk（含前瞻chunk）按此时长缓存，使他人新发布的读缓存副本在此时限内可见；0沿用`dfs_source_cache_max_ms` |
| `dfs_read_share_concurrent` | `false` | 需要原生 DFS 和 `dfs_read_cache_bytes`。Meta 向共享读者提供同版本持有者和授权。读者从名单与自身中为每块选一个取源者，先尝试已发布的读缓存副本，再尝试被选中的远端持有者，最后回退持久副本。持有者在认证、Meta 授权和版本布局范围校验后，可供已安装的块，也可供已覆盖且通过 CRC 核验的部分范围 |
| `dfs_holder_ttl_ms` | `250` | `50..=5000`；持有者名单的缓存时长；同一版本同一时刻只查一次，查询期间其他读沿用上一张名单（最多再用一个时长）或本次不带持有者 |
| `dfs_holder_wait_ms` | `30` | `0..=500` 毫秒。仅单块读可向排名高于自己的取源者请求等待，且请求范围有在途数据。0 不请求等待 |
| `dfs_source_lookahead_chunks` | `64` | `0..=128`，仅后续源元数据；与mandatory合并请求至多128项；0仅关闭前瞻 |
| `dfs_source_cache_bytes` | `4194304`（4MiB） | `0..=4194304`，最多1024条源元数据的保留估算上限；0不保留且不前瞻 |
| `dfs_readahead_max_bytes` | `0` | `0..=33554432`；0不创建后台fetch任务；product可显式设8388608。这是对象调度距离，未新增正文、proof、连接或磁盘额度 |
| `dfs_read_crc_mode` | `"receiver"` | 仅原生DFS且`data_mode = "grpc"`可设置，取值`"receiver"`或`"off"`。`receiver`（默认）：读取方按Meta可信CRC表校验完整32KiB分段，非对齐片段由服务方校验，校验失败换下一个副本并复核上报，同时关闭原生预取；`off`：远端读正文不做CRC校验（损坏字节原样交付），仅在明确接受该风险时显式设置。只影响本Node发起的远端读；服务方按请求方声明的模式执行，各Node可以不同。原`both`在S1a-7删除 |

共享读的请求在途范围已消失、部分体被回收或指定持有者还未开始取该块时，
读者收到 `NODE_TRANSFER_NOT_READY` 并继续用其余副本。一次读跨多个块时
仍可使用已可供的持有者范围，等待预算为 0。没有配置变更或协议升级。
CRC 片段由发送方核验覆盖段，只发送请求授权的字节。节点选取持有者时排除已降级的候选，再从其余候选和自己中选排名最高者。

读者的 `afs_dfs_read_cache_events_total` 中，`designated_self` 和 `designated_remote` 按每次选源所处理的块计数。同一块分多段读或重新选源可计多次。
持有者从拼装中或等待安装的内存体成功发送一个授权范围后，`holder_served_partial` 事件加一，`afs_dfs_holder_served_partial_bytes_total` 累加该范围的字节数。已安装副本走磁盘供数路径，两项部分体计数都保持原值。

持有者取得读槽后先为整组请求准备已验证的授权范围，再发送首帧。每个请求最多保留 8 个范围，超过上限、部分体已回收或 payload 额度不足时，读者可直接回退副本。磁盘数据和部分体数据共用既有 payload 额度。持有者在发布快照前核验本地 CRC；请求方的 CRC 模式继续决定线上校验标记。

若发送首段后响应中断，持有者将 `holder_abandoned_after_send` 事件加一，并把该请求已成功放入 gRPC 响应队列的正文计入 `afs_dfs_holder_abandoned_after_send_bytes_total`。首帧前拒绝和完整响应的增量均为零。对账时还应核对持久副本发送量和读者实收量。

Linux DFS挂载完成后仅设置自身FUSE设备的BDI `read_ahead_kb`，默认16384KiB；显式0禁用。
INIT协商值与BDI有效值分别记录在`dfs.fuse_cache_init`和`dfs.fuse_readahead`。
后者成功记录`applied=true`及读回值；权限不足或sysfs不可用记录`applied=false`和原因，
继续使用内核原有限制，不承诺16MiB已经生效。不得修改源磁盘或全局BDI。
DFS读句柄open时钉住版本直到close；同一版本重开时总是保留页缓存（不保证页实际驻留），entry/attr TTL固定为0（原`dfs_fuse_keep_cache`、`dfs_fuse_entry_ttl_ms`、`dfs_fuse_attr_ttl_ms`在S1a-7删除）。

回复缓冲默认总额度为256MiB，按需分配，用户可在`[dfs_read_pipeline]`中调整
`max_reply_bytes`（8MiB..1GiB），例如512MiB为536870912；这不是进程RSS总上限。
内核预读、单流B预取窗口及回复总额度分别控制。B预取默认关闭，
显式开启仍受CRC off、原生gRPC、固定只读O_DIRECT等条件限制。
256MiB回复额度下，节点投机额度按现有公式最多64MiB，单句柄最多16MiB；
该资源组合不能沿用历史16MiB回复/8MiB投机额度的性能成绩。

原生gRPC远端读统一异步，没有同步/异步算法开关。`[dfs_read_pipeline]`分别限制RPC、回复缓冲、A磁盘深度、聚合范围数、待发送队列和超时；默认值、合法范围及示例见[远端读资源配置](../performance/afs-remote-read-20261024/read-concurrency.md#configuration)。历史实验的`--dfs-read-async`及`enabled`键应删除，应用不新增必填参数。

TTL均保持0才属于严格路径新鲜度配置；正值是显式宽松模式，rename替换等路径
可能在TTL内继续解析为旧inode，不能宣传严格close-to-open。OwnerFs原Home缓存、TTL、
direct-I/O与mmap策略不由上述DFS参数覆盖。read-ahead不等于对象预取；测试必须
记录有效`read_ahead_kb`和应用open flags，不能用配置请求值冒充协商结果。

DFS复用以完整提交版本ID及长度为准；新open仍在线检查权限和Meta。dirty、provider、
可写或外部S3句柄不取得此复用资格，身份表超限时保守不保留。已经交给内核的页面
不再次经过用户态授权，不能解释成可立即撤回的远端载荷。

提高worker数会增加可同时存活的私有读取结果。原读配置是每操作上限，不是Node全局
RSS配额；A共享正文、B填充、帧、元数据、allocator和内核页缓存须分别核算。
默认线程数也不构成吞吐或时延达标保证。

A端serve正文默认从8MiB调整为16MiB，不能将旧资源上限的结果直接标为新配置证据。
最多8个对象key同时填充，同对象完整结果可共享，partial仍走原范围路径；容量不足
立即返回结构化容量错误，不增加等待队列。控制元数据固定不超过64KiB，独立于正文和
原proof账本。停止后不接受新对象或packed准入，正常排空等待最后引用，首次关闭起
10秒仍未完成则报错。此配置不改变B端磁盘缓存、S3预算或每RPC的独立授权。
健康标准对象的完整proof请求自动选择32KiB覆盖组校验发送，单stream两块合计64KiB
实际载荷仍计入上述A端额度，控制元数据仍受64KiB控制包络约束；没有新增配置或总预算。
帧仍被下游引用时不归池／退账。legacy、partial、缺proof和Header前可选准入不足保留原路径，
Header后出错中止流。该路径不改变RDMA或B端整对象核根要求，不保证单靠此项达到吞吐目标。


源缓存的1秒grant安全余量固定，期限由请求发送前的单调时钟与墙钟锚定，Meta处理／传输
时间不会在回复或安装时被补回。显式配置max超过5000ms不代表授权也获得同样延长；
原grant、Node/session和每个读取上下文的原截止仍分别生效。native与external路径的源元数据
共用这份账本；external授权的原1MiB和S3正文／descriptor预算独立保持。
4MiB不包括当前RPC reply／读取clone或正文。低字节限可能缩小有效条目容量；超大单项
当前仍可依法使用，但不进入缓存，不提供保底例外项。仅可选ID跳过512B以上的值，
最多128项的每份新增advisory字符串正文≤64KiB，String槽与请求／集合副本须另计。

请使用 `dfs_source_cache_max_ms`。TOML 中的旧键 `dfs_read_source_cache_ttl_ms` 会被忽略，旧 CLI 参数 `--dfs-read-source-cache-ttl-ms` 仍会报错。新名按默认值＜TOML＜CLI解析，最终组合再校验。


版本缓存不保存权限或正文，不代替新open的在线检查。entries与bytes双上限均在启动时
生效；bytes按版本、布局、索引的容器capacity、各ID字符串capacity和缓存容器包装
保守估算，不只统计extent数量。超大布局仍能被当前操作使用，但不被缓存保留；淘汰后
在途读者仍可持有其Arc。此上限不等于所有活跃引用、加载临时分配或整个Node RSS上限，
不能据命中率推断新鲜度或授权有效。

超大版本未被保留时，后续需要该布局的每次用户态读取可能重新执行Meta
`get_file_version`、传输完整布局并重建索引，存在比原单项缓存更高的控制成本；
内核页缓存命中不进入该路径。缓存还预扣与entries相关的保守容器开销T，只有
`T + 单项保留估算 <= dfs_version_cache_bytes`时才可能接纳该项。当前64位构建中
T约为`2048 + 384 × dfs_version_cache_entries`字节：默认4096项约1.50MiB，65536项
约24.00MiB；这是实现估算，非实测RSS，也不是固定文件大小阈值。具备DFS能力的Node
按CLI／文件最终合并值校验`bytes >= T + sizeof(ReadOnlyVersion) + 2*sizeof(usize)`，
不足时拒绝启动，并报告该entries配置的minimum。表开销与运行缓存复用同一公式；
这里只是固定字段与Arc头的结构下界，不假定ID字符串长度，也不保证任何真实布局都能缓存。
真实字符串、extent和索引capacity仍逐项计费；超大／碎片化布局超过上限时不新增例外槽，
每次需要该布局的用户态读可能重新加载Meta。可同时减小entries或增大bytes，
并按实际布局估算单项成本；Meta进程及未编译DFS的OwnerFs-only进程不分配该DFS缓存。

## 原生 Peer 可丢弃磁盘读缓存

仅供未配置外部后端的 DFS Node；配置在读者 B 上即可，普通缺省 OFF。
目录必须是独立绝对路径，与 `data_dir`、FUSE挂载点互不嵌套，不含 `..`，由Node进程
独占使用；初始化遇到不明文件或不安全身份应报错，不清理其它目录。

```toml
[dfs_peer_cache]
directory = "/opt/adx/cache/afs/peer"
capacity_bytes = 268435456
```

容量可配置，非零且不超过1TiB；256MiB只是示例。缓存保存不可变对象的临时副本，
近似LRU自动淘汰，条目最多4096；v2文件为4096B固定header、正文和至多8192B的
Bao outboard trailer。ready与pending实际分配受磁盘容量限制，目录及marker开销另计。
旧v1专属缓存条目可退休重建；这不是持久数据格式迁移，不得删除A的唯一持久副本。
回滚到只识别v1的旧Node时，不能直接复用包含v2 ready文件的缓存目录；应先正常停止
Node，再按专属缓存目录的清理合同退休可丢弃条目，或配置新的空缓存目录／禁用可选缓存。
此操作仅针对B的可再生缓存，不得清理A的持久副本、catalog或Meta数据。

`dfs_fetch_max_inflight_objects`默认8，范围1..=8，可由CLI覆盖TOML；限制原生Peer
磁盘缓存的metadata flights，不适用于S3，也不代表8路正文。当前最多两个流式fill
共享原4MiB逻辑transport包络；legacy完整对象fill保持独占，不与流式fill并存。
Node总共只有两个256KiB载荷块、256KiB控制额度；两个流固定复用同一Channel，
两个流共享不超过2MiB的connection窗口，每流窗口也不超过2MiB，解码消息仍限128KiB。
不同连接身份等旧会话
真实排空，不能每流再申请两块缓冲或另开一个连接窗口。私有结果按原每操作读取预算
另计，4MiB不是Node总RSS上限；proof沿用原账本，不新增额度。

每次回填有独立代际pending路径、文件身份、元数据和磁盘预留；ready、retired与pending
实际分配共同受`capacity_bytes`约束。失败删除或外来替换继续收费，不触碰其他活动文件。
最后一个生产者、块或请求释放后才销毁共享缓冲、退还观测reservation；空闲会话不常驻
512KiB正文。外部S3的`pending_bytes = 37748736`仍只属于外部缓存，不可转用。
原生只读句柄在成功交付后检测固定版本上的顺序访问，允许距上次结尾至多1MiB，窗口按
1、2、4逐步增长；随机跳转清零，版本改变重新开始。对象数按每对象4MiB保守折算到
上述距离并封顶8。后台只消费已缓存且未过期的完整对象grant，不查询Meta，不等待
正文、proof、任务或连接额度，前台等待者优先；未命中可用额度直接放弃。外部S3、
dirty和owner代理读取沿用原路径。可丢弃cache须启用，transport还须满足原小窗口限制。

后台只写磁盘sink，以空输出绑定进行完整校验，不申请假4MiB输出；固定控制结构、任务
上下文、字符串capacity与flight继续从原proof账本收费。前台跨对象任务复用原复杂batch
的请求总长scratch，全部join并核权后才复制到私有最终结果；回退前先释放分片scratch。
停止先取消再真实join producer及fetch任务，不以丢弃JoinHandle冒充排空。提交前重查
grant、来源generation、句柄已知拒绝和Node停止；最后检查与rename之间沿用既有极窄
窗口，未引入全局撤销锁；任何后续公开读取仍独立授权，不从Ready继承读取权限。

当前原生读的资源边界如下。重叠包络不能简单相加，配置上限不是实测RSS；实际分配、
在途引用和最后引用退账还须在独立资源诊断中核对。

| 资源 | 当前额度／范围 | 归属与释放 |
| --- | --- | --- |
| A正文 | 默认16MiB，4..64MiB；默认2个resident | 填充、resident、退役pin及packed共用；末正文引用释放 |
| A控制元数据 | 固定64KiB | 有界服务状态与ID，不挪用proof或S3额度 |
| B共享流式包络 | 逻辑4MiB，最多2流、1个实际Channel | 两个256KiB块、256KiB控制额度及原transport积压共享；实际最后owner结束后退账 |
| B前台私有输出／分片 | 原单批最多8MiB，非Node总上限 | 分片合计复用原请求scratch，失败先join和销毁再回退 |
| B后台预读正文 | 不保留完整正文或伪输出 | 仅原共享块到磁盘sink，正常EOF／完整核根后才可安装Ready |
| proof及任务元数据 | 原总账1MiB，resident子限512KiB | A／写pool／B索引、proof、fetch固定状态及任务capacity共用；不是新增两池 |
| fetch任务／对象flight | 默认8，配置1..8 | 唯一FillFlight对象表，任务只有控制和结果；任务数不等于正文并发数 |
| B磁盘 | `capacity_bytes`，示例256MiB | ready、pending、retired及deleting实际分配共同计费，真实删除前不退账 |
| 源／版本元数据缓存 | 默认4MiB／32MiB | 与上述正文分账；当前reply、在途clone及allocator另计 |

要在product测量中启用对象预读，应在Node顶层显式配置
`dfs_readahead_max_bytes = 8388608`，先启用上述专属磁盘cache并用实际二进制
`--config /absolute/node.toml --print-config`确认A/B有效值与配置SHA。contract固定0。
不添加字段时保持默认OFF，不能将旧配置的“AFS prefetch=0”收据作为ON证据。具体
测试启停、参数冻结和结果归档见[验收说明](../testing/afs.md#原生对象调度与磁盘预读回归)。

表内indexed、retired与删除中条目合计最多4096，实际文件删除前磁盘占用不退还；被pin的退休条目
也占容量，同key不能在旧文件仍被使用时重建。容量或控制元数据不足保留安全回退。

索引、entry及proof使用同一原proof ledger的resident子限；每个operation的8KiB
快照控制包络与有界flight使用该ledger的瞬时额度，128个operation是结构上限，
不保证都同时取得快路。该包络按有界容器和字符串容量保守计量，不等于allocator或RSS。
无控制额度的命中可pin并完整核根；不能将安全回退写成命中失败或损坏。
正常停止保留健康ready供恢复；失败pending删除仍可能留到下次独占恢复处理，
不得手动删除身份不明的文件或把它们当作已经释放的空间。

原1MiB proof ledger由同一Node的A store、原生写pool和B cache共用；计入proof实际
capacity、Arc／包装、构建／encode／decode临时分配及证明索引（当前64位构建为32KiB），
在途引用直到最后owner释放才退账。总额的一半（默认512KiB）作为常驻保留子限，
A pinned／Peer正文proof和B proof／索引包装共同受限；不是额外额度或另一池。条目淘汰但
引用仍活跃时不能提前退账。临时验证／写入builder共享剩余总账，超过可用额度允许安全
回退，不保证默认32 workers都取得快路径。容量不足不能当作健康proof损坏并触发反复
重建或写盘；对应准入失败、原生写无proof和范围全扫回退需要分别观察。不挪用正文额度。它不代表进程总RAM；codec、TLS、HTTP/2及内核pagecache
仍按原独立预算核算。这里没有新增正文RAM驻留缓存；可选正文预取仅写入上述磁盘缓存，
须显式开启且继续使用原额度。

本机读、A端Peer范围服务及B磁盘命中统一使用标准BLAKE3根与32KiB覆盖组outboard。
proof包含64B格式／长度／根header和parent CV，4MiB对象最多8192B；命中仍读取、
校验覆盖组；连续对齐范围直读私有输出后用官方range validator验证，仍有32KiB
scratch复制；至多128个无别名范围且有完整中部时，非对齐／多范围直读私有结果并补齐覆盖组边界。其它情况保留原codec，不承诺零复制。本机规范ChunkId的根／长度
须与Meta布局及catalog一致，无需新增Meta RPC；legacy ID或持久副本缺失、旧／坏sidecar
走原完整根扫描。sidecar是可选优化：正文、chunks目录和catalog必需屏障完成后，
安装工作进入有界后台队列，不等待sidecar文件／目录sync再返回ACK。
`dfs_sidecar_install_queue`默认64、范围1..=64，限制queued＋active；每批最多32项。
proof引用和控制容器／ID／路径容量都计入原1MiB ledger，控制容量空闲时仍计费，
最后引用及真实释放后才退账；不新增正文缓存或Node全局写额度。
队满、瞬时元数据不足、停止或安装失败只放弃可选项并计数；安装前的读可全根校验并
按需修复。健康proof逐字节匹配后不重写／rename／file sync，后台批末独立目录sync。
可选proof失败不改变正文、catalog、receipt及成功fsync屏障。该队列不是文件版本提交入口。
停止时关闭入队且固定10秒截止；超时不启动新的可选目录sync，不取消已开始I/O或提前
释放引用；真实join若卡住仍由既有15秒watchdog以124结束，不能当正常排空。
`afs_dfs_sidecar_install_items{state="queued|active|limit"}`与
`afs_dfs_sidecar_install_control_bytes`分别报告项数和有界idle控制容量；
`afs_dfs_outboard_events_total{event="sidecar_install_dropped|sidecar_install_failed"}`
报告可选工作处置事件，不表示写入持久化失败或精确对象完成数。
读侧也可同步修复缺失／损坏的sidecar，安装可能产生文件与目录sync。健康sidecar仅
在固定共享修复锁内比较而不write／rename／sync，避免同对象重复安装；已验证Peer正文
LRU命中不再访问sidecar。修复不持
Peer正文表锁；这条读修复仍同步执行，与写ACK后的可选installer区分。缺容量时走完整根安全读取，不能借修复改变
原正文、catalog或成功fsync合同。

并发范围验证的快路径受原proof总账约束：对齐单范围工作票据36KiB（32KiB scratch
加4KiB元数据余量），非对齐／多范围仍为76KiB。resident接近512KiB且没有其他临时
占用时，剩余约512KiB分别容纳14张／6张票据，实际取决于占用及调度重叠。
准入使用入口固定的截止时间，退账可唤醒等待者，伪唤醒不延长等待。停止时唤醒
等待者，不提前退还仍被引用的分配；builder和常驻proof准入仍不等待。
超过截止时间仍拿不到票据时保留安全全根扫描，例如128KiB范围读4MiB对象可产生
32倍正文读取／hash放大；默认32worker不等于32路均走范围快路径。此退化不重建或
落盘sidecar。性能／容量规划须同时采集全账、resident和全扫事件，不能只看缓存命中率。

符合multi-thread runtime、有界HTTP/2窗口及原读预算条件时，gRPC使用单producer／
consumer与两个256KiB固定载荷块，wire帧仍至多64KiB，块归还后才能复用。
首正文前固定唯一核根者：有预算支持的完整Tree（远端proof或本机构建）时由consumer
计算标准根，并与Meta锚及Completion核对；旧Peer无proof不要求重复计算正文根。
Tree不可用时移除root-only builder，由producer（同步入口为原checksum路径）独占完整
核根。模式在Header固定，不在正文中途切换；实际EOF、join、私有输出绑定和最终授权保持。
`afs_dfs_peer_read_events_total{event="root_fallback"}`统计回退选主次数，
`afs_dfs_read_hash_bytes_total{stage="root_fallback"}`仍是另一条回退扫描的字节，不能混用。
合法缓存覆盖组校验是单独工作，不能从正文唯一核根推断总hash等于应用长度。
有完整中部且无别名的至多128个范围可直接读入私有结果，再补齐覆盖组边界校验；
源／输出别名或小范围保持codec。原77,824B非对齐票据与完整校验不变，
这不新增可配置正文RAM缓存；正式收益需要同条件E2E测量。
两块仍按原预算交接，是否重叠以实际阶段观测为准。原4MiB填充额度与本次私有输出不能超过原单批预算；
不满足条件沿用完整对象缓冲回退，不增加队列、连接数、窗口或线程池。

整个当前chunk获授权时才请求整对象proof；partial保持精确授权正文与range checksum，
由A核对本地可信根覆盖组，不宣称B取得独立整对象证明。
旧Peer缺少可选字段时完整根安全回退；格式、长度或对象绑定错误拒绝。
实际EOF、成功join、完整根／CV、身份和最终授权都通过前，不产生Ready或公开输出。
缓存创建／配额／写盘失败仍以同次RPC完成强校验和合法区间交付；Meta／Peer真实错误仍传播。
文件身份变化使证明失效，未请求覆盖组的静默损坏在读取该组时检测。

正常退出等待活动operation结束，停止后不接纳fill；可丢弃缓存不要求fsync，成功应用
fsync依赖原持久副本与Meta屏障。S3 写入与原生共用写流水线的预算，但外部写不生成
这份原生写proof；外部S3与Peer缓存协同仍后置，不同时配置两种后端缓存。
这些是实现及部署边界，不表示本候选已完成运行、回归或性能验收。

## 原生写 buffer 与 Node allocator

`dfs_write_buffer_idle_bytes` 为 Node 顶层配置，默认134217728（128MiB），允许0..=1TiB；
0禁用空闲保留。它只限制池中可复用的空闲实际容量，不预分配，也不是 live、RSS 或进程内存硬上限。
未命中池时按需申请，最后引用释放才归还，超基线分配释放给 allocator；停止清空池。
空闲池不提供额外的接纳额度。原生写入另用下表的 Node live／描述符／上传三账，
原16MiB累计接纳发布阈值退出原生路径；4MiB满块只冻结并排队上传。
原生区间索引仅保留最终可见范围，不保留每次覆盖的历史记录（S3 模式相同）。
明确分配拒绝尽力返回 ENOMEM 或合法短写，Linux OOM 杀进程仍按崩溃合同处理，
不能保证始终正常返回错误。

| 原生 DFS 参数（CLI 将下划线改为连字符） | 默认 | 合法范围／含义 |
| --- | ---: | --- |
| `dfs_write_queue_bytes` | `2147483648` | 每DFS挂载前台普通写正常正文总额，8MiB..1TiB且须能装入usize；所有文件合计，按需使用；不是Node总内存。自动额外等待空间=min(额度/8,32MiB) |
| `dfs_dirty_budget_bytes` | `67108864` | 4..64MiB，Node实际live正文capacity，含仍被持有的已上传正文 |
| `dfs_write_timeout_ms` | `30000` | DFS 写入准入和 fsync 发布前等待的上限，1..=600000 ms |
| `dfs_unpublished_descriptors` | `1024` | 1..1024，且受固定4MiB元数据总额限制，不能靠增大计数绕过字节上限 |
| `dfs_upload_inflight_chunks` | `8` | 1..8，整个Node的真实任务上限，共享live正文 |
| `dfs_background_commit_ms` | `5000` | 1..60000ms，后台发布调度周期，非严格可见时间 |

优先级 CLI＞TOML＞默认，非法值启动报错；外部 S3 后端同样经此流水线写入，`dfs_upload_inflight_chunks` 在 S3 下被压到 4。
固定4MiB元数据内预留64KiB给FIFO和进展，其余在接纳前覆盖描述符和新增发布工作区；
每项实际保留与保守预留分列，字节满可能早于1024项。压力发布只用于描述符额度满，
或本机没有持久副本、必须保留正文而使live满；不得借压力跳过未知提交精确重放。
只有Required策略与实际本机持久ACK核验成功才能退休未发布正文并从本地store按回执根读；
否则保留正文至发布且最后持有者释放。普通write接纳成功不等同已发布，成功fsync、
同步写、可写close/flush和排空仍等待所需对象与Meta持久屏障。

后台写入错误由所属inode保存，各打开handle按自己的错误cursor观察。上传重试或发布已恢复后，
同一handle仍可能收到此前未消费的错误；错误返回不等于本次又发生一次上传故障，
不能据此承诺固定重试次数后必然成功。不同inode不应继承该业务错误。

正常停止的dirty drain是best-effort：按inode推进，首个inode提交失败时返回错误，
后续inode可能尚未发布；调用方不能将该停止报告为排空成功。成功fsync的持久性保证不变，
未同步的dirty写入不承诺在失败停止或强杀／OOM后全部保留。需保证全部写入已同步时，
应先停止应用写入并确认各文件同步成功，再正常停止Node；这不是持FD dirty排空已验收的声明。

`afs_dfs_native_write_resources{resource="..."}`分别报告live／峰值／等待、descriptor实际／
预留、publication scratch预留、control、upload和压力事件；不带inode标签。
这些项存在包含或预留关系，不直接相加；4MiB限新增W2结构，不含P1M既有完整文件布局、
标准RPC、空闲池、allocator或RSS，不因此拒绝原可提交的大文件。已有完整布局并存份数
保持或减少，旧成本及transport临时分配另测；不能把旧布局排除解释成允许增加未计账副本。
RSS另测，不因gauge存在而判资源通过。

Linux Node 默认 feature `node-jemalloc` 安装固定官方 allocator，作用于同一 Node 进程内的 OwnerFs 和 DFS；
AFS Meta 和 ADX 其他进程不受强制替换。依赖许可随 ON 包中的 `third_party/afs-source/NOTICE` 提供。
后台线程在初始化后开启，dirty decay1000ms、muzzy decay0，配置失败启动报错。
`/metrics` 提供写 buffer 与 allocator 的独立统计，allocator每1秒采样；采样失败只使观测无效，
不改变业务行为。GNU Linux 与 musl 的后台线程支持不同，未验证目标不能继承回收结论。

同机制 system allocator 对照仅用于显式 Linux 验证：

```sh
cargo build --locked -p afs --release --bin afs-node
cargo build --locked -p afs --release --no-default-features --features ownerfs,dfs --bin afs-node
```

必须分开保存并核对两个 ELF，不能用后一次构建覆盖前者身份。统一发行仍沿用 ADX 构建入口。
空闲容量基线不能直接当作 RSS 验收值；回收窗口、触页峰值和允许偏差需在测前固定。

## 原生读粗粒度诊断

Node 顶层 `dfs_read_diagnostics_enabled` 默认为 `false`。仅在限定诊断轮显式开启：

```toml
dfs_read_diagnostics_enabled = true
```

使用节点现有 `rest_listen` 地址读取 `GET /v1/diagnostics/dfs-read-timing`；例如 `build/config/examples/afs/node.toml` 示例的
`http://127.0.0.1:7501/v1/diagnostics/dfs-read-timing`。未开启时路由返回404。
该入口复用现有管理HTTP监听，不新增鉴权层；监听地址应限于原受控管理网络。

诊断只保留当前进程前256条记录，不轮转、不存正文、路径、inode、用户身份或授权token。
检查 `schema_version`、`overflow`、`clock_failures` 及每项完成／成功状态后再解释数据；
溢出或缺失记录不能用于完整归因。根／outboard工作区间及临时元数据有固定上限，不增加正文缓存或载荷预算。
关闭时不分配诊断journal、不采诊断时钟，仍有轻量状态判断及原有指标，不承诺零指令开销。
正式性能轮关闭该选项，诊断轮单独保存；父子阶段、重叠区间和累计hash耗时不能从E2E直接扣减。
详细边界见[测试说明](../testing/afs.md#原生读粗粒度诊断)。

## Meta 快照升级与回滚边界

OwnerFs 与 DFS 共享 canonical Meta 操作日志，业务记录分开。local-file 持久确认后才发布应答；
后台检查点和历史退休沿用本文件的有限策略。旧 JSON/AFSD 快照与旧的整份快照式 etcd、Redis 适配不再接入（当前 `redis`／`etcd` 是操作日志后端，格式不同），
升级／回滚必须使用匹配的二进制和完整数据目录，参见 [Meta 操作日志有限策略](#meta-操作日志有限策略)。

本版本新增 DFS durability policy、外部对象回执等持久化表示。旧二进制可能无法解析新快照；
不能把替换为旧二进制直接当成可用的回滚。升级前应正常停止相关写入、保留并核验原 Meta 和
数据后端的匹配恢复点及版本身份。回滚只能使用与旧版本匹配的完整恢复点，并明确恢复点之后
写入的处理；不得把旧 Meta 快照与另一代对象数据混用。本版本不提供快照降级转换。

原生Node的`catalog.wal`另有有限尾恢复：只截断物理EOF处无换行的JSON不完整尾部，
保留并同步已核验前缀；完整损坏、非法UTF-8字节、checksum或revision错误仍拒绝启动。
完整无换行事务不在恢复时改写，后续追加补分隔符；不清理目录中的正文孤儿。截断／sync
失败继续报错，不能手工删WAL绕过。原生本地持久请求可合并为一条原格式多记录事务，
校验和磁盘I/O在catalog锁外完成；所有正文、chunks目录、WAL和catalog父目录的必需
屏障成功后才返回各自ACK。同ChunkId的安装／重放／隔离互斥，替换使用新inode。

`dfs_catalog_commit_queue = 256`（CLI `--dfs-catalog-commit-queue`）允许1..=256个
排队加活跃请求。新增committer控制元数据上限1MiB，包含活跃组与未释放flight，不含
正文、既有持久catalog、调用者原有批次或大批独占fallback的原临时元数据；超大原请求
等待排空后整批串行处理，不拆事务、不改变回执。此上限不是全部Node内存或RSS承诺。
`afs_dfs_catalog_commit_resources{resource="requests|reserved_bytes|peak_reserved_bytes|actual_peak_bytes|control_limit_bytes|groups|max_group|failed|exclusive"}`
分别报告请求、控制预留／观测峰值、成功组及失败／独占状态；各指标存在包含关系，不求和。
正式名字已变化、必需屏障未确认后的失败，以及WAL／父目录持久化失败，都会锁存
首个错误到store重开；后续请求不能假成功或继续追加。重开先完成chunks目录屏障，
并在严格恢复后同步已有WAL文件及其父目录；这些屏障失败就拒绝打开store。防止同一
系统内重开后用健康重放跳过未同步的rename或完整但尚未确认同步的WAL。
停止时先完成DFS dirty drain，再关闭committer并等待真实I/O／持有者结束；原进程watchdog
边界保持。成功fsync、未知Meta精确重放及后续修改不能越过的要求不变。

## Node 注册租约期限

Meta 注册回复提供实际已持久化租约的相对剩余期限 `lease_remaining_ms`；Node 从请求开始的
单调时刻计算本地截止时间，保守计入建连和应答等待，最长不超过请求的30秒。
绝对到期时间仍供诊断，不用 Node 与 Meta 的墙钟相减决定读授权。启动与心跳使用同一规则。
缺失／耗尽期限、已过期的读授权或 epoch 变化不能恢复旧授权；真实 session 失效仍按原策略
关停 Node，混合模式的 OwnerFs 也会正常排空。本次不引入 DFS 局部故障隔离。

需配套升级 Meta 与 Node。旧 Meta 未返回相对期限时，新 Node 明确拒绝注册授权，
不回退到跨机墙钟或任意30秒授权。Meta persistence readiness 的判定保持独立。

注册请求携带集群线协议代际 `protocol_version`（当前为 14，`afs_protocol::CLUSTER_PROTOCOL_VERSION`，涵盖 Node↔Meta 注册与 Node↔Node service
布局）。Meta 在登记会话前校验，
不符或缺省（0，旧 Node）返回 `META_NODE_PROTOCOL_VERSION`（`0x03050001`，FailedPrecondition），
不写入任何状态；该错误不属于首次注册的可重试类别，Node 直接启动失败。DFS 与 OwnerFs Node
同受此约束，Meta 与 Node 必须使用同一版本发布，不支持混合版本集群。

### Native Peer 准入等待

`dfs_peer_serve_wait_ms`在同一native gRPC请求入口确定一次截止，覆盖RPC槽、
对象flight、控制与正文额度；不是额外传输超时。0不排队，临时压力到期仍返回
resource_exhausted，停止后不允许等待结果生成新的响应。RPC许可等待在原配置期限
内复查stop，预算／flight等待由通知唤醒。该参数不增加容量，不延长授权，不改变
已发送Header后的错误传播和末引用退账。同一截止不因重试、Header前回退或伪唤醒
重置，也不作为已开始I/O、同flight结果或双帧背压的完成时限；原授权／stop／传输期限
继续约束这些工作。大窗口／多连接后置，没有因此启用或扩大共享2MiB窗口。

## Meta 操作日志有限策略

`meta_store` 默认 `etcd`，未配置 `meta_etcd_endpoints` 时 Meta 启动失败；`local-file` 需显式选择；`memory` 仅用于可丢弃状态；`redis`／`etcd` 见上文专节。
旧字段 `etcd_endpoint`、`redis_endpoint` 不再接受，不静默回退。新二进制只打开新格式的
`data_dir/meta-store`；旧快照目录不自动导入。回滚使用原二进制和匹配的原目录，
不得让旧二进制打开新操作日志目录，也不得覆盖旧数据。

以下参数均遵循 CLI＞TOML＞默认，CLI 将下划线改为连字符；值须大于零。

| TOML 字段 | 默认值 | 含义与范围 |
| --- | --- | --- |
| `meta_wal_segment_bytes` | 67108864 | 软分段目标，至少4352字节且不大于`meta_wal_max_bytes`；原子批次不拆段 |
| `meta_checkpoint_wal_bytes` | 134217728 | 后台checkpoint字节阈值，非额外硬配额 |
| `meta_checkpoint_wal_records` | 1000000 | 后台checkpoint记录阈值 |
| `meta_checkpoint_interval_ms` | 60000 | 时间阈值；不承诺严格完成时刻，必须可表示为有限定时器 |
| `meta_request_retention_ms` | 86400000 | 幂等结果最长保留时间；条数／字节压力可提前清理 |
| `meta_request_outcomes_max` | 1000000 | 幂等结果条数上限 |
| `meta_request_bytes_max` | 268435456 | 幂等结果持有容量的逻辑字节上限 |
| `meta_watch_events_max` | 1000000 | watch历史事件条数上限 |
| `meta_watch_bytes_max` | 67108864 | watch历史事件持有容量的逻辑字节上限 |
| `meta_watch_retention_ms` | 3600000 | watch历史最长保留时间；清理仍以完整revision为单位 |

单记录／批次／总WAL上限仍分别使用 `meta_record_max_bytes`、`meta_batch_max_bytes`、
`meta_wal_max_bytes`。调整总WAL时须同时核对分段目标和原子批次所需空间。
保留策略控制历史结果与事件，不删除当前inode、版本、会话等权威状态。
策略收紧时，恢复阶段先持久化必要清理再接纳服务；放宽策略不复活已清理历史。
以上是逻辑预算和后台阈值，不是RSS或物理掉电验收声明。

### OwnerFs 授权记录维护

Meta 为新 Root 生命周期按前一水位加一持久分配不复用的 epoch，
expected 只作约束，不能抬高分配值；水位与 reservation/原结果原子保存。
无水位的旧状态先从尚存事实引导并持久保存水位，再退休旧结果或授权；这不恢复旧版本已删历史。
正常恢复必须保留原数据目录中的完整身份、checkpoint 和日志链，不能单独删除或编辑水位。
`memory` 整体重启仍按原合同丢状态，不提供跨新 store 身份的旧授权延续保证。
此工作树新增内部水位实体；旧 Meta 不识别的新日志不能用旧程序覆盖启动。回滚沿用
完整目录备份和配套版本规则，不提供自动降级转换。

停用确认不再等待所有历史 grant 实体被删完。后台沿游标每次最多扫描128份、删除32份，
并受原单记录、历史和持久化预算约束；除首次旧水位引导外，未产生删除就不追加管理事务。
当前 Home grant 即使 session 到期仍保留以支持恢复；后继身份切换完成后旧记录可回收。
普通 holder 已过期或被后继 session 替代时可回收，沿用过期 session ID 不允许续回的既有合同。
清理批次会在原单记录字节额度内缩小，不扩大配置上限。
清理暂缓会记录 `meta.authority_cleanup_deferred`，不会重新启用已停用 Root；
清理 I/O 的未知结果仍按原失败关闭合同处理。
旧授权实体清理后，旧日志的实际磁盘回收仍等待原 checkpoint/日志退休条件。
已完成命令与成功匹配 ACK 在 watch／原结果引用退休、无 reservation 且不影响活动 Root
屏障后由同一写者成对持久删除；每轮最多扫描128条、删除16对，另受64KiB键目标与
原事务／历史额度约束。仍被引用、待确认、失败或不匹配的记录保留，不手动删除。
现有 bind 消费者不会自动 ACK，不承诺此类命令均会被回收。
NodeSession 的旧记录承担过期 session ID 不得重用的持久拒绝语义，本轮保留；
NodeSession 与未完成命令的长期增长是剩余生命周期欠账，不把有界历史宣传成全部实体有界。
已有 bind、native FD/mmap 的撤权与排空限制保持。

### Meta操作日志指标

产品Meta和测试用RootCommand启动器把同一个Store的固定指标注册到进程已有的`/metrics`。
Registry不持有Store、State或磁盘句柄；采集不扫描全库、不读盘，不建立新的后台观测任务。

| 指标组 | 计量边界 |
| --- | --- |
| `afs_meta_requests_retained`、`afs_meta_request_bytes`、`afs_meta_events_retained`、`afs_meta_event_bytes`、`afs_meta_history_index_bytes` | 已发布history条数和逻辑owned容量；不等于RSS或实际磁盘占用 |
| `afs_meta_revision`、`afs_meta_log_sequence`、`afs_meta_compacted_revision` | 已发布业务revision、canonical记录sequence及watch水位 |
| `afs_meta_request_evictions_total`、`afs_meta_watch_events_evicted_total` | 本进程启动后由成功持久ACK确认的精确历史删除量，含降额启动清理；不回填重放前历史总数 |
| `afs_meta_wal_batches_total`、`afs_meta_wal_records_total`、`afs_meta_wal_framed_bytes_total` | 成功ACK的追加批次、记录和framed字节；不是保留的WAL磁盘字节 |
| `afs_meta_wal_failures_total`、`afs_meta_wal_capacity_rejections_total` | 追加ACK失败（结果可能未知），以及追加前容量等待到期；不混淆二者 |
| `afs_meta_checkpoints_total`、`afs_meta_checkpoint_failures_total`、`afs_meta_checkpoint_inflight`、`afs_meta_checkpoint_duration_seconds` | 实际owned任务成功、失败、在途及耗时；调用方或observer超时不提前结束计量 |
| `afs_meta_checkpoint_bytes`、`afs_meta_checkpoint_sequence` | 最近成功安装或重开恢复的checkpoint载荷字节和覆盖sequence；不代表目录总占用 |

counter以进程生命周期计，重启归零；恢复的当前状态会初始化gauge。指标是观测副本，
不是canonical权威或线性化读取接口。重复注册返回错误，产品在打开监听前报告该错误。
物理WAL／checkpoint容量仍由日志自身的有限准入和安全回收合同约束，不由counter充当配额。

## DFS 后台巡检

本机副本模式（非外部 S3）的 Node 默认开启后台巡检：按 chunk id 顺序遍历本机目录里的持久副本，
逐个完整校验正文（与本机读、修复源读同一校验）。校验失败（损坏或文件缺失）的副本被隔离，
由现有的上报 → 修复链路从其他副本补齐，日志 `dfs.scrub_corrupt_found`。它补上了“只有远端读才会校验”
的缺口：例如两副本下写入节点总在本机读，另一份副本从不被读，坏了也没人发现，直到它成为唯一的修复源。

- 一次只校验一个副本；下一个副本要等已校验字节按 `dfs_scrub_bytes_per_second` 折算的时间过去才开始，
  空闲时间不累积成突发。默认 32MiB/s：约占 270MiB/s 云盘读带宽的 12%，按 S4b 实测（每 GiB 1.86–2.01 CPU 秒）
  约 0.06 个 CPU 核；1TiB 本机数据约 9.1 小时一轮。
- Node 启动 `dfs_scrub_start_delay_seconds`（默认 300）秒后开始首轮；两轮开始时间至少相隔
  `dfs_scrub_round_interval_seconds`（默认 86400）秒，一轮比这更长时下一轮紧接开始。
- 巡检只读，不改协议与持久格式；与 GC、修复不互斥：选中后被回收或替换的副本直接跳过，
  隔离前会在目录屏障下重新校验当前文件，不会把刚装好的新副本误隔离。
- 校验经过页缓存：刚被读过、仍在页缓存里的 chunk 按缓存内容校验。
- 指标 `afs_dfs_scrub_total{event}`：`chunks_verified`、`bytes_verified`、`corrupt_found`、`skipped`、
  `errors`、`rounds_completed`；每轮结束记一条 `dfs.scrub_round_completed`（含副本数、字节、损坏数与耗时）。

## 原生 DFS 回收

NodeReplicated DFS 默认启动每 5 秒一次的安全回收；引用退休后数据再保护 `dfs_gc_grace_ms`（Meta 配置，默认 1 秒），退休记录作为防重放墓碑至少保留 120 秒（准入期限 60 秒加时钟差 60 秒，`afs/src/meta/dfs/gc.rs`），grace 更长时随 grace。
运行中／COW／未完成上传引用仍保护数据。打开中的文件只保留 head、读者打开时固定的版本和在途写的基线版本，
其余旧版本照常回收，所以长时间打开并反复提交的文件不会让 Meta 内存随提交数增长（R81）。
失联 Node 不会被当作已删除数据；它恢复后继续确认删除批次。应答成功前本机 catalog 检查点与
删除代次必须已同步落盘。不要在离线 Node 未完成磁盘处置时强行清空 Meta 删除屏障。
外部对象持久化（S3）的 DFS 不执行这条本机物理回收协议，对象由一个删除者删除、列举对账找回孤儿，见[架构文档](../architecture/afs.md#dfs-历史与数据块回收)。
原生异步上传在接受新写入代次时取得引用，上传前登记块，直至版本发布及异步使用结束后才释放。
本机回收先排空 catalog 安装，再独占执行检查点与 WAL 截断，避免覆盖尚未确认的写入。

引用创建 RPC 使用固定期限；过期返回 `META_DFS_REFERENCE_ADMISSION_EXPIRED`。
未知引用的释放也持久化墓碑（同上，至少 120 秒），阻止乱序的迟到创建。该期限不限制运行中文件／上传的寿命。

## DFS 删除并发与诊断

`unlink`／`rmdir` 的元数据 CAS 冲突会在 Meta 内重新读取并校验，最多尝试 64 次。
每次仍校验调用者权限、目录项和 inode，`rmdir` 重新检查目录是否为空；同一次操作
不会追随已被替换的名字删除另一个 inode。持续竞争或目标替换返回
`META_DFS_NAMESPACE_RETRY`（POSIX `EAGAIN`），权限、非空目录等错误保持原语义。
操作 ID 和请求摘要在内部重试中不变，已提交的删除可重放其原始结果。

定位并发时可用开启 `diagnostics` feature 的 Meta（`cargo build -p afs --features diagnostics`，发行包默认不含）临时设置 `AFS_META_NAMESPACE_TRACE=1`；默认构建忽略该变量。日志记录操作 ID、
调用节点、候选事务版本，以及修改或发生冲突的 inode 版本、head、链接数和属性；
不记录文件内容、xattr 或凭据。`meta_namespace_applied` 只表示候选批次已应用，
不能当成持久化成功回执。默认关闭该诊断，开启后应限制日志访问并在定位后关闭。


## 原生DFS分段CRC32C与写入代次保护

原生DFS存储固定写分段CRC32C对象并使用写入代次保护（首次写入登记一次代次，省略逐chunk登记；FullSync只原子核对相关代次及session），外部S3后端固定写BLAKE3对象；没有配置开关（原`dfs_crc32c_writes`、`dfs_optimistic_gc_commit`在S1a-7删除）。支持既有desired/sync-required、副本分布及local-copy策略。按持久化算法标记的CRC读取不受影响。不要把CRC对象的描述摘要当作正文hash。

新对象ID为`crc32c-v2-<32hex出生代次>-<32hex对象号>`，32KiB分段CRC表与长度、格式一起进入原catalog WAL持久化链。`Crc32cSegmentsV1`承载描述表的小BLAKE3绑定摘要，**不是正文BLAKE3根**；不生成正文Bao/proof，也不按相同正文自动去重。复制接收端重新核验CRC描述后，完成正文、目录及catalog屏障再返回durable ACK。FullSync等待原策略要求的同步收据和Meta持久事务。

首次写入通过已有retain RPC登记一次代次，库存中的同代次chunk在任意副本上均被保护，无需逐chunk登记。FullSync原子核对相关代次引用与owner session，在同一事务内发布版本并退休引用。无关GC状态变化不作废写入；确切代次退休、缺失或session失效仍返回错误。准入有固定时间窗口，退休墓碑覆盖迟到窗口，延迟请求不能复活旧代次；已提交但回复丢失按原operation重放。正常GC、读引用、修复claim和删除代次屏障保持启用。

跨节点读取绑定可信Meta对象及CRC表。服务端验证覆盖到的存储段，只发送获准范围；客户端检查范围CRC，对完整段额外核对Meta绑定的CRC表。非对齐边界依赖可信认证服务端的存储段验证，不扩大发给客户端的grant，也不提供针对恶意服务端的密码学内容证明。缺表、错表、坏正文、截断、错身份、缺Completion均拒绝。复制和修复保持原对象ID及描述，沿用原claim、epoch、收据和幂等重试。

可选BLAKE3 Peer驻留/proof及磁盘缓存不适用于CRC对象；CRC直接走分段验证的范围传输。gRPC与RDMA协议均携带CRC描述，RDMA硬件运行单独验收，不能用全feature编译替代。S3及其缓存策略不在本次变更范围。

`security.capability`在原inode映射检查后本地返回既有不支持错误，其余xattr保留Meta权限与错误语义。Meta的`afs_requests_total`提供`ping`、`register_node`、`dfs_gc_capture/retain/release/collect`、`dfs_commit_file_version`和`dfs_get_xattr`标签，用于核对真实访问次数；不增加逐chunk正文扫描或详细调度采集。

## OwnerFs 启动纳管

`ownerfs_adopt_on_startup = true` 时，`afs-node` 在挂载前扫描 `ownerfs_data_dir` 的
直接子项，把符合条件的目录原地纳管为 workspace：不 `rename`、不 `copy`、不改
uid/gid/mode。

开启前必须完成以下核对，缺一不可：

1. **存储根指向数据的父目录**。`ownerfs_data_dir` 默认是 `<data_dir>/ownerfs`；纳管
   既有数据时必须显式指到父目录，例如：

   ```toml
   data_dir = "/var/lib/afs/node-a"
   ownerfs_data_dir = "/home/agentos/.users"
   ownerfs_adopt_on_startup = true
   ```

   扫描只处理该目录的直接子项，不要给每个业务目录各配一个存储根。
2. **停掉 autofs 的 map**。否则 automounter 会在纳管后重新挂载，使目录变成挂载点，
   后续隔离删除会 `EBUSY`。
3. **确认同一文件系统**。隔离删除依赖 `rename(2)`，跨设备会 `EXDEV`：

   ```bash
   stat -c '%d %n' /home/agentos/.users /home/agentos/.users/test001
   ```

4. **核对保留名与长度**。以 `.` 开头的目录、`lost+found`、非 ASCII 名、非 UTF-8 名、
   挂载点和超过 114 字节的名字都会被跳过（后两类超过 trash 命名空间上限）：

   ```bash
   ls -A /home/agentos/.users | grep -E '^\.'
   ls -A /home/agentos/.users | grep -E '^lost\+found$'
   ls -A /home/agentos/.users | awk '{ if (length($0) > 114) print }'
   ```

5. **人工核对清单**。`ls -1 /home/agentos/.users` 确认里面只有要纳管的业务目录。系统
   **不会**自动阻断误配的存储根；误纳管后再误删是唯一能造成批量数据位置变更的路径，
   建议先在单节点开启并检查摘要日志 `ownerfs.adopt.summary`，再推到其它节点。
6. **注意名称约束**。本期不支持非 UTF-8 名字；非 ASCII 名字默认跳过，且删除 API 仍
   拒绝它们。纳管后 workspace 的 live 目录就是原名，删除时目录会被 `rename` 进
   `.ownerfs-trash/root-<hex>-e<epoch>` 后回收。
7. **保持 Home 身份与存储根不变**。删除 workspace 时，Meta 为数据尚未回收的那一代写
   tombstone（按 Home 的 `id`、root id 与 epoch 记录）；Home 不可达时的
   `DELETE /v1/workspaces/<owner>?force=true` 同样写入。Home 启动对账先按 tombstone 把
   遗留目录移入 trash，之后才执行纳管扫描，因此强制删除的 workspace 不会在 Home 重启后
   复活；trash 回收完成后 Home 清除 tombstone。这要求同一块数据盘始终以同一个 `id`、
   同一个 `ownerfs_data_dir` 启动：换 `id` 后旧 tombstone 无人认领，换存储根后旧目录
   不再被回收。修改任一项前先清理或迁移旧目录。Home 只在本地 catalog 记录能证明活目录
   属于被删除的那一代时才移动它；catalog 记录丢失，或活目录旁已有同代
   `.ownerfs-trash/root-<hex>-e<epoch>` 时，保留目录并告警 `root.reconcile.tombstone_pending`，
   该名字既不纳管也不能同名创建，对应 trash 条目也不回收；人工核对并移走活目录后由后台维护
   循环完成回收。移入 trash 失败时同样只告警、不阻止启动。
8. **配额与纳管**。`ownerfs_quota_enforced` 默认**关闭**：开箱不带硬配额，workspace
   只受卷容量约束。要启用，先把数据卷制备成 ext4 + `prjquota` 挂载（见下），再显式设
   `ownerfs_quota_enforced=true`；此时纳管会递归给存量文件打 project id
   （socket/FIFO/设备条目跳过）并按默认额度设置硬限。存量用量超过默认额度时纳管本身
   会成功，但后续写入立即 `EDQUOT`，`GET /v1/workspaces/<owner>/quota` 显示
   `over_quota=true`；需要先用 `PUT /v1/workspaces/<owner>/quota` 提额（受卷上限和
   容量线约束）或显式下调默认额度。

   数据卷的前置改造（必须在开启开关前完成，否则 afsd 启动即失败）：

   ```bash
   # 1) 新建卷：project 特性 + quota 元数据文件同时开启。
   #    漏掉 `quota` 会让 Q_QUOTAON 因缺 aquota.project 失败，prjquota 挂载随后
   #    在 quotactl 上返回 ENODEV/ESRCH —— 两者都会被判成"卷不支持配额"。
   mkfs.ext4 -O quota,project /dev/<data-device>

   # 2) 用于已有卷时补特性（必须先卸载或做只读检查）。
   umount /dev/<data-device>
   tune2fs -O quota,project /dev/<data-device>
   e2fsck -f /dev/<data-device>

   # 3) 以 prjquota 挂载。写入 /etc/fstab 让重启后保持。
   #    prjquota 是挂载选项，不是 mkfs 选项，两者缺一不可。
   echo '/dev/<data-device> /data ext4 defaults,prjquota 0 2' >> /etc/fstab
   mount /data
   findmnt -no OPTIONS /data | grep -q prjquota && echo "prjquota ok"

   # 4) 自检：用一块**隔离的测试卷**证明“写入真的被限住”。
   #    不要在生产数据卷上借用 project id：AFS 的 projid 是
   #    `100000 + epoch - 1`（epoch 全局单调发放），100000 正是首个代次，
   #    而落在号段里的外部号与 AFS 自己的号无法凭数值区分。
   #    测试卷容量要明显大于下面的限额，否则物理盘满的 ENOSPC 会掩盖 EDQUOT。
   truncate -s 64M /tmp/quota-check.img
   mkfs.ext4 -q -O quota,project /tmp/quota-check.img
   mkdir -p /mnt/quota-check
   mount -o loop,prjquota /tmp/quota-check.img /mnt/quota-check

   PROJ=197431                                       # 只在这块测试卷上使用
   mkdir -p /mnt/quota-check/ws
   chattr -p "$PROJ" /mnt/quota-check/ws
   chattr +P /mnt/quota-check/ws                     # 继承位：漏了它子文件不计账
   setquota -P "$PROJ" 4096 4096 0 0 /mnt/quota-check  # 4 MiB 硬限
   repquota -P /mnt/quota-check | grep -E "^#?${PROJ}" # 应看到该行

   # 判据必须是“实际受限身份写超限额失败”。root 带 CAP_SYS_RESOURCE，不会被
   # project quota 挡住，用 root 验证等于什么都没验证。
   chown -R nobody:nogroup /mnt/quota-check/ws
   su -s /bin/sh nobody -c 'dd if=/dev/zero of=/mnt/quota-check/ws/ok bs=1M count=2 status=none'
   su -s /bin/sh nobody -c 'dd if=/dev/zero of=/mnt/quota-check/ws/overflow bs=1M count=8 status=none'
   # 期望：dd: error writing '/mnt/quota-check/ws/overflow': Disk quota exceeded
   #       du -m /mnt/quota-check/ws/overflow ≈ 4，而不是 8

   # 清理：先清账目再删目录，最后卸载并删除镜像。漏掉 setquota -P 0 会在卷上
   # 留下一条无归属的限额记录。
   setquota -P "$PROJ" 0 0 0 0 /mnt/quota-check
   rm -rf /mnt/quota-check/ws
   umount /mnt/quota-check && rm -f /tmp/quota-check.img
   ```

   `ownerfs_data_dir` 必须是该卷上的目录。卷制备完成、第 4 步自检通过后再开启
   `ownerfs_quota_enforced=true`。运行中要退回无硬限状态，把它设回 `false` 并重启：
   已有 workspace 的内核限额仍然生效（不会自动解除），只是不再为新 create 打标。

   **只读回账面不足以证明配额在生效。** 卷有 `quota,project` 特性但挂载没带
   `prjquota` 时，`chattr -p` 会成功、`setquota` 会成功、`repquota` 也能显示出
   那一行，而内核根本不记账——写 32 MiB 进一个 8 MiB 限额的目录会全部落盘。
   afsd 只认挂载选项这一个判据：缺少 `prjquota` 时 create/纳管一律 503
   （`quota_not_supported`），删除按“未打标”处理。所以第 4 步的通过条件只能是
   “超限写入真的失败”，`repquota` 有行不算通过。

   **显式开启配额却不满足前提时，afsd 启动失败**（诊断里给出数据目录、缺失
   条件、受影响操作和补救办法）：默认额度超过卷容量派生的上限时同样如此。
   配额是运维显式打开的，环境不满足就应该关掉开关、修好挂载或扩容，不能让
   节点带着“限额存进去了但不生效”的状态提供服务。运行中把卷重挂成不带
   `prjquota` 后，已运行的进程对 create/纳管做前置检查并一律 503
   （`quota_not_supported`）；重启会因为开关仍然打开而启动失败，诊断里写明
   数据目录与缺失条件。先把挂载改回来再启动。删掉 `prjquota` 之前应先把
   `ownerfs_quota_enforced` 设回 `false`，这样重启后是“无硬限的普通部署”。

9. **纳管大目录的耗时**。整树打标是同步递归 ioctl，且重复准备（中断后重试）会
   再做一次；已经全部归属当前代际时走只读快速判定、不再重扫。纳管 10 万级条目
   的目录按每个 ioctl 约 10–50 µs 估算需要数秒到数十秒，期间该节点的启动纳管按
   目录串行推进，日志 `ownerfs.quota.adopt_slow` 在单目录超过 10 秒时告警。

10. **卷缩容后已超额度的 workspace 会保留原额度**。Meta 是 limit 的唯一权威来源，
    重启 reconcile 只在日志里记 `root.reconcile.quota_limit_exceeds_volume`，不会
    把内核限额改成卷上限（那会造成 `GET` 报大额度、写入按小额度被拒的长期矛盾）。
    需要收敛时用 `PUT /v1/workspaces/<owner>/quota` 显式下调。

回退：命名与旧实现不兼容，只能回退二进制并重置 AFS 环境；不要期望新二进制读取
旧的 `root-*` 数据目录。

## OwnerFs Workspace 挂载路径反查

在已有 Workspace API 上调用 `POST /v1/workspace-locations/resolve`。
请求体示例为 `{"paths":["/etc/ssl","/run/afs/imports/node-a/users/alice"]}`。
路径按各节点配置的 `outlet_public_root` 和 `outlet_import_root` 识别，部署时保持各节点
出口布局一致。公共路径、原生 import 路径、历史布局出口及其子目录均可匹配。
两个根目录嵌套时，以更深的根目录为准。反查日志保留 ADX 传入的非空
`X-Request-ID`（最长 256 字节），便于关联两端的超时和冲突记录。

启用 ADX Workspace 亲和时，请将 `outlet_import_root` 放在
`workspace_affinity.root` 之外。ADX 优先按公共路径识别 owner。
例如将导入目录设为 `<公共根>/imports` 时，ADX 会把 `imports` 当作 owner，
跳过 AFS 反查。

| HTTP | 结果 |
| --- | --- |
| 200 | 唯一归属，例如 `{"owner":"alice","node_id":"node-a","state":"ready"}`。仅表示查到归属 |
| 400 | `invalid_request`，路径列表为空、缺失或路径非法。使用不含控制字符、`.` 或 `..` 分量的绝对路径，每条不超过 4096 字节 |
| 404 | `not_found`，没有匹配路径、未配置出口或 owner 未注册 |
| 409 | `owner_conflict`，多个 owner 或路径中的 Home 与归属不一致 |
| 503 | `meta_unavailable`，无法确认 Meta 会话、查询归属或反查超时 |

普通挂载与 Workspace 混合提交时忽略普通挂载。旧版 AFS 缺少该路由时，
ADX 保留原调度策略。反查不要求修改 `workspace_affinity.root`。

## OwnerFs workspace 磁盘配额管理

- **创建**：`POST /v1/workspaces` 可带 `quota_limit_bytes`。0 → 400；缺省取
  `ownerfs_quota_default_limit_bytes`；超过卷容量推导上限 → 400；卷不支持 project quota →
  503 `quota_not_supported`；容量准入拒绝 → 503 `quota_capacity_exceeded`（不带
  `Retry-After`，确定性拒绝）。
- **查询**：`GET /v1/workspaces/<owner>/quota`。`limit` 以 Meta 为准，`used` 来自 Home
  内核 project quota 账目；未启用配额的 workspace → 404。
- **调额**：`PUT /v1/workspaces/<owner>/quota`，body `{"limit_bytes": <u64>}`。0、缺字段、
  指定不支持的条件写入参数 `epoch` 均返回 400。普通扩展字段可忽略。workspace 不存在或未纳管返回 404。
  **提额**先由 Meta 做容量准入并持久化，再由 Home 本地 set+verify；**降额/持平**先由
  Home 本地 set+verify，再落 Meta，且不受容量线约束。内核步骤失败时 Home 回滚，
  回滚不完整时保留“内核不高于 Meta”的欠配状态，
  不封闭 workspace，由重启 reconcile 按 Meta 权威值收敛；调额成功后 `used` 读账失败
  不改变 200，只把 `used` 报 0 并记
  `ownerfs.quota.updated_used_unavailable`。
- **内嵌**：`GET /v1/workspaces/<owner>` 与 `GET /v1/workspaces` 的每项都带 `quota`
  状态块；list 读账失败时该项 `quota` 为空且 `complete=false`。
- **容量线**：节点会话启动时取一次 `f_bavail` 作为静态线，只增不减；删除 workspace 或
  trash 回收释放空间后重新读取并抬高，避免满盘重启后删除仍无法新建。

## OwnerFs HIXL 预读窗口与目录批量

### HIXL 版本与配套要求

`[hixl]` 的五种实际正文路径均要求两端的 **CANN Runtime 和 HIXL 各自 ≥ 9.2.0**。构建原生模块须使用与运行环境匹配的 CANN 和 HIXL SDK 头文件（均 ≥ 9.2.0），不支持旧版头文件。宿主机 Linux、HDK 和通信库按下表配套。

| 正文路径 | `transport` | `buffer_pool` | `fabric_mem` | 额外的 SDK 与通信库要求 | HDK 驱动与其他依赖 | 宿主机 Linux 内核 |
| --- | --- | --- | --- | --- | --- | --- |
| RoCE 直传（默认） | `"roce"` | `false` | `false` | 配套 HIXL、Hcomm，支持 `roce:device` 和普通 Host 窗口注册 | 按 HDK ≥ 25.5.0 部署，核对设备端 HixlCS 组件 | 按 HDK 配套 |
| RoCE 中转 | `"roce"` | `true` | `false` | HIXL Buffer Pool、HCCL 通信域 | 按机型和 CANN 发行包配套，未单独确认中转模式的最低 HDK 版本 | 按 HDK 配套 |
| HCCS 中转 | `"hccs"` | `true` | `false` | HIXL Buffer Pool、HCCL 通信域 | 同上；限同一 super-pod 内受支持的 A3 | 按 HDK 配套 |
| HCCS FabricMem 直传 | `"hccs"` | `false` | `true` | 需支持 Host FabricMem | HDK ≥ 25.5.0、灵衢计算网络 ≥ 1.5.0；限同一 super-pod 内受支持的 A3 | **≥ 5.10.0**（物理 A3 的 Host P2P 大页路径），且须与 HDK 配套 |
| A5 UB CTP 直传 | `"ub-ctp"` | `false` | `false` | 支持 `ub_ctp:device` 和普通 Host 窗口注册的配套 HIXL | 限同一超节点内的 `Ascend950` 系列设备 | 按 HDK 配套 |

- **宿主机内核**：容器共用宿主机内核。两端都要按设备型号、发行版和完整内核版本核对 HDK 支持范围，并确认 OwnerFs 能使用 `/dev/fuse` 完成挂载。FUSE 挂载通过不能证明 FabricMem 可用。
- **FabricMem 的内核下限**：[HIXL v9.2.0 的 ADXL 分配器](https://gitcode.com/cann/hixl/blob/60dbe9d1d7d9a7eef04bc3dbf84edbad2188230a/src/hixl/fabric_mem/fabric_mem_allocator.cc#L158)和 [AFS 外部 VMM 分配器](../../afs/crates/transport/native/hixl_fabric.cc)都通过 `aclrtMallocPhysical` 申请 Host P2P 大页。所核对的 [驱动内核适配层](https://gitcode.com/cann/driver/blob/ef377e950a32b1641c108c59481e39e9643b7d63/src/sdk_driver/kernel_adapt/include/ka_memory_pub.h#L792)仅在编译目标内核 ≥ 5.10.0 时支持 OBMM。[物理 A3 的 HCCS 分配路径](https://gitcode.com/cann/driver/blob/ef377e950a32b1641c108c59481e39e9643b7d63/src/sdk_driver/svm/v2/master/comm/svm_master_phy_allocator.c#L32)申请 1 GiB 和 2 MiB 连续页都依赖 OBMM 初始化，回退到 2 MiB 不能绕过此限制。这是该驱动实现的必要条件，不代表所有 5.10.0 及以上内核都已通过实测。
- **RoCE 直传**：HDK 25.5.0 是 AFS 沿用的部署基线。上游[接口文档](https://gitcode.com/cann/hixl/blob/cb1fa44a67dbb15526bcb5a3ed2a267e2b65d15a/docs/zh/api/cpp/HIXL-interface.md#L615)明确要求该版本的是 `LocalCommRes` 1.3。[AFS](../../afs/crates/transport/native/hixl.cc) 指定 `protocol_desc = ["roce:device"]`，由 [HIXL 选择引擎](https://gitcode.com/cann/hixl/blob/cb1fa44a67dbb15526bcb5a3ed2a267e2b65d15a/src/hixl/engine/engine_factory.cc#L90)，未显式设置 `LocalCommRes`。更早驱动须单独验收，不能仅凭 CS 组件已打包判定可用。
- **FabricMem**：按[上游安装与运行依赖](https://gitcode.com/cann/hixl/blob/cb1fa44a67dbb15526bcb5a3ed2a267e2b65d15a/docs/zh/FabricMem.md#L61)，HDK 25.5.x 不支持 `aclrtMemRetainAllocationHandle`，必须用 ADXL `MallocMem` / `FreeMem` 管理 Host 内存。HDK ≥ 26.0.0 才可使用外部 ACL VMM 注册。AFS 仍优先用 ADXL，仅在缺少分配接口时探测 VMM 能力；升级驱动不会自动切换分配器。

**两端分别核对版本**：在宿主机用 `uname -r` 记录完整内核版本，用 `/etc/os-release` 确认发行版，用 `npu-smi info` 和驱动安装目录的 `version.info` 核对设备与 HDK。在 Node 运行环境核对 CANN Toolkit 安装清单和进程 `/proc/<pid>/maps` 中实际加载的库路径，按对应安装树的 `share/info/hixl/version.info` 核对 HIXL 包版本。构建时的 `ADX_CANN_PATH`、镜像标签和 `latest` 软链接都不能证明运行时加载了哪个版本。

### HIXL 启动探测与诊断

`afs-node` 和 `libafs_hixl.so` 必须来自同一次构建（原生模块 ABI v1）。升级或回退时一起替换，FabricMem 还要同步替换 `libafs_hixl_fabric.so`。模块 ABI 与节点间的 OwnerFs HIXL 线协议 v1 相互独立。

Node 取得 ACL 进程租约后、首次绑定设备前调用 `aclrtGetDeviceCount`。多条 lane 共享可见性检查；数量不用于挑卡或改写指定 ID。每条 lane 的 ACL 上下文就绪后、初始化 HIXL 引擎前再检查本机能力。`grpc`、`rdma` 和未配置设备的 `auto` 不加载模块，也不触发探测。

AFS 分别检查 `runtime` 和 `hixl`。任一已知版本低于 9.2.0 正式版时返回 `Unsupported`，不调用引擎 `Initialize`。`9.2.0-beta.2` 不达标，`9.2.0.P257` 和 `9.3.0-beta.1` 达标。版本缺失或无法解析时，探测阶段即输出带设备号和包名的 `AFS_HIXL_VERSION` 告警，仍检查另一包的版本。

Linux 内核版本、HDK 版本和 `GetCapability` 结果仅用于诊断。通过上述检查后，即使 `client_server_comm` 为 `false` 或 `null`，RoCE 直传仍按配置调用 `Initialize`。是否可用以实际初始化、分配、注册及建链结果为准。

`auto` 根据失败步骤区分未编入功能、缺少模块或依赖、成功查询但无可见设备、版本过低、机型不支持，以及 HIXL 引擎初始化明确返回 `UNSUPPORTED`。这些情形须无需清理或所有已启动及失败 lane 都已回滚，才可跳过 HIXL。模块 ABI 1 保持布局不变，使用能力快照的首个保留字节标记失败步骤。无步骤标记的原生失败不按裸状态码降级。

ACL 初始化、设备数量查询、绑定、上下文或超节点查询报错时，即使数值与 HIXL 的 `UNSUPPORTED` 相同，也不会当作无设备。缺少驱动版本文件不代表驱动不存在；驱动故障如果表现为未分类的 ACL 错误，仍须修复后重启。权限错误、无效设备 ID、资源不足、分配或注册失败、模块 ABI 错误、超时和清理不完整都不能通过换通道绕过。

启动成功后，查看 `ownerfs.hixl_capabilities` 日志或 `/health` 的 `checks.hixl.lanes[].capabilities`。字段为启动快照，未知值为 `null`，查询健康状态不会调用 SDK。Linux 或 HDK 版本缺失时，该启动日志以警告级别输出。

| 字段 | 含义 |
| --- | --- |
| `linux_kernel`、`hdk`、`soc` | 内核 release、`/usr/local/Ascend/driver/version.info` 的 `Version`、ACL 报告的 SoC 名称。非默认安装路径或容器未挂载驱动版本文件时须人工核对 HDK。 |
| `cann_runtime`、`hixl` | `aclsysGetVersionStr` 分别报告的 `runtime` 和 `hixl` 包版本。查不到时对应字段为 `null`，不用 Runtime 版本代替 HIXL。包版本不能证明进程加载了哪份动态库；混装时按上文核对实际路径。 |
| `auto_connect`、`client_server_comm` | `true` 表示 SDK 报告支持；`false` 表示查询成功且返回 0，可能是不支持，也可能是 SDK 不认识该特性；`null` 表示未取得有效结果。该值不代表启用状态或实际链路。AFS 仍显式关闭 AutoConnect。 |
| `allocator` | FabricMem 实际选择的 `adxl` 或 `acl_vmm`；普通 Host 窗口为 `null`。 |

`checks.hixl.startup_fallback=true` 时没有运行中的 lane。`fallback_reason` 给出 `reason`、`phase` 和 `native_status`，详细原因见 `ownerfs.hixl_startup_fallback` 日志。未回退时 `fallback_reason` 为 `null`。

### HIXL 模块与正文通道

部署 HIXL 需要开启 `hixl` feature 的 `afs-node`、配套的 `libafs_hixl.so` 和 CANN 运行环境。
模块默认从 `afs-node` 实际二进制所在目录加载，也可用进程环境变量 `AFS_HIXL_MODULE` 指定绝对路径。
Fabric 和 UB CTP 模式使用每条 lane 唯一的 `engine_id` 监听地址，请勿设置 `device_listen_port`。Fabric 另需 `libafs_hixl_fabric.so`；运行时从 `libafs_hixl.so` 所在目录加载这个 provider，即使主模块是用 `AFS_HIXL_MODULE` 指定的。请将模块和 CANN 库放在受部署方管理的目录。主程序可在普通 Linux 上编译，只有构建模块需要 CANN SDK。
配置 gRPC 时不加载模块。配置显式 HIXL 时，缺模块或缺运行库会报出缺失信息。
Auto 在本机缺模块或运行库时使用现有回落路径。模块 ABI 不匹配、符号损坏和本机初始化失败仍会报错。

`data_mode` 选择 Node 发起的远端正文通道。控制 RPC、元数据和释放回执继续使用 gRPC。

| 模式 | OwnerFs 远端读 | OwnerFs 远端写 | DFS |
| --- | --- | --- | --- |
| `grpc`（默认） | gRPC | gRPC | gRPC |
| `rdma` | RDMA | RDMA | RDMA |
| `hixl` | HIXL 缓冲读 | HIXL 缓冲写，须协商能力并校验授权 | Node 启动配置拒绝 |
| `auto` | 启动时优先 HIXL，否则选 RDMA 或 gRPC | 与读共用启动首选，分别校验能力和授权 | RDMA、gRPC |

`rdma` 需要 `rdma` feature 和 `rdma_device`。`hixl` 需要 `hixl` feature、`fs = "ownerfs"`
和至少一个 `[[hixl.devices]]` 条目。HIXL 要求加密 mTLS，并要求在 `[hixl].trusted_peers` 中列出
允许使用同一窗口内存池的节点 ID。每个 ID 都必须由 `cluster_nodes` 中的 IP 推导，两端分别配置对端。
设备网络只向这些受信节点开放。未列入本端名单的 Home 不建 HIXL 会话；普通文件授权有效时直接经 gRPC 打开、创建和读写，不尝试 RDMA。对端明确拒绝认证或授权时不能以回退绕过。普通 Release 只释放软件槽位占用，已注册的窗口保持注册。
在双机验证超时隔离、保留与槽复用前保持生产 HIXL 关闭。

启用 OwnerFs 时，`auto` 和 `hixl` 只使用 `[[hixl.devices]]`，不扫描设备、不默认绑定 0 号卡。空清单不调用 SDK。清单非空时共用配置校验和一次运行时初始化：

- 就绪：两种模式都复用该实例，OwnerFs 首选 HIXL，即使配置了 `rdma_device` 也不为 OwnerFs 打开 RDMA。`auto` 仍显示为 `auto`，同节点 DFS 独立选择 RDMA 或 gRPC。
- 空清单或上述已确认不可用且清理完成的情况：显式 `hixl` 启动失败；`auto` 在构建支持且已指定设备时尝试 RDMA，否则使用 gRPC。未编入 `hixl` 时，`auto` 能解析配置不代表能使用 HIXL。
- 非法配置、认证失败、其他初始化错误或清理不完整：两种模式都报错。不要通过更换设备或关闭鉴权绕过错误。

支持的远端缓冲读写不设文件大小或请求长度门槛。显式 `hixl` 或 `auto` 选中 HIXL 时，若开启 `ownerfs_snapshot_reads`，不超过 4096 字节的只读文件可复用 OPEN 回复中的内联正文，未命中时走单文件 HIXL。非快照、可写、截断、`O_DIRECT` 和 `O_PATH` 打开不使用该特例。
普通 gRPC 的只读 OPEN 预取规则不变。两端默认提供缓冲写能力，仍须协议协商，读写授权分别校验。远端 `create` 通过 gRPC 控制面创建普通文件，返回的句柄用于 HIXL 缓冲读写。`mknod` 也走 gRPC 控制面，不向应用返回文件句柄。不支持的传输请求在 FUSE `Create` 和 `Open` 边界返回 `EOPNOTSUPP`，避免内核按 `ENOSYS` 回退到 `mknod` 并创建空文件。

HIXL 在带 `O_DIRECT` 的 `Open` 和 `Create` 前检查 Home 的 `direct_io_supported`。这个协商字段不保证底层文件系统接受任意偏移或长度。HIXL 与 gRPC 都将原始标志交给 Home：只读句柄默认使用缓冲 I/O，设置 `ownerfs_peer_forward_o_direct = true` 后保留 `O_DIRECT`；可写句柄始终保留。直接读取绕过 OPEN 内联、快照窗口、预取和目录批读。

#### HIXL 运行时降级与恢复

两种入口选中 HIXL 后共用以下规则。双机验证范围见[测试说明](../testing/afs.md#ownerfs-hixl-双机回退验证)。不要用 `/health` 的本地就绪或 SDK 版本信息判断某个 Home 的读写已恢复。

- 建链失败、能力缺失或熔断时，仅在确认尚未派发、没有在途任务或未决写且原授权有效时，才可用剩余期限改走一次 gRPC，不经 RDMA。`Open`、`Create` 预检必须先于文件操作，不能重复创建或截断。鉴权、文件语义和校验错误直接返回。
- 已发 Prepare、已消费后继窗口、已派发 DMA 或已交付部分正文时，不跨通道重放或拼接。如果本次读只复制了缓存前缀，下一窗口未能准入且尚未确认 EOF，整次读返回 `NODE_TRANSFER_UNAVAILABLE`，不能把前缀作为成功短读交给应用。尚未复制任何字节时仍可按派发边界整次回退。写响应丢失只查原会话和 `write_id` 的回执，查不到不能认定未写；结果未知时禁止再次追加。
- Home 已确认整个 HIXL 运行时或所有 lane 都完成隔离时，协商向有权访问的对端报告该通道不支持，新请求可在派发前走 gRPC。不会释放旧窗口。隔离未完成、服务关闭、授权失效或一般 `Unavailable` 不等于能力缺失。会话额度耗尽不计入建链故障。
- 多 lane 仅一条建链失败时，继续使用健康 lane。失败 lane 连续 3 次建链失败后冷却 4 秒，再有需求时重试；其他 lane 探测成功不能清除它的失败记录。全部路径均不可用时才把建链失败计入 Home 级熔断。Prepare 丢回包耗尽重试只记一次方向故障，Home 拒绝正文校验也计入写故障；取消、配额和文件错误不作链路故障处理。
- 按 Home 和读写方向检查恢复。冷却后用独立窗口探测数据传输，不用业务文件试写；同方向两次验证通过后，才允许后续独立请求重新首选 HIXL。探测成功不解除未决写或 DMA 隔离。引擎故障需人工检查和处置，不能依赖自动重建。

`/health` 的 `checks.hixl.ownerfs_routing` 在访问端装配 HIXL 后显示启动首选 `preferred_backend`、当前跟踪的 Home 数 `tracked_homes`、暂停读写的 Home 数 `homes_with_paused_reads` / `homes_with_paused_writes` 和在途探测数 `active_probes`。同一 Home 可同时计入两个方向。`ready` 描述本地运行时，路由计数不改变节点就绪判定；判断实际传输请使用 `afs_ownerfiles_payload_bytes_total`。

`afs_ownerfs_hixl_route_events_total{op,reason}` 统计选路事件，不是请求数。`op` 为 `open`、`link`、`read` 或 `write`；`reason` 区分 `unsupported`、`connect_failure`、`fallback`、`tripped`、`bypass`、`home_pool_full`、`partial_unavailable`、`probe_ok`、`probe_failed` 和 `recovered`。例如持续故障时，`tripped` 表示进入熔断，`bypass` 表示后续请求绕过故障通道。恢复需要同方向两次成功，不以一次 `probe_ok` 为准。`home_pool_full` 表示访问端的 64 个 Home 池都无法回收。按每次选路检查的方向计一次，不重复记录同方向的 `bypass` 或 `fallback`，也不视为链路故障。`Open` 预检和后续正文可分别检查，前者可另有 `open/fallback`。

- 已复制非 EOF 前缀、后续窗口无法准入时，`afs_ownerfs_hixl_reads_total{outcome="partial_unavailable"}` 和 `afs_ownerfs_hixl_route_events_total{op="read",reason="partial_unavailable"}` 各增加一次。两者描述同一次读失败，不应相加。此次读不算成功短读或 gRPC 回退，正常 EOF 和未复制前缀的整次回退均不触发该指标。
- 表满时，已熔断但无人再用的 Home 在所有方向的重试时间均已过去至少 60 秒后可让出位置。仍有引用、已调度或在途探测、未交还的窗口、待确认的 Release 或未决 DMA 的池不可回收。这不是定时恢复：未被回收的池仍须通过探测；被回收后再次访问需重新协商。
- Home 已答复协商，但建链超时、失败或被取消，访问端在后台用独立的 1 秒预算尝试关闭尚未发布的控制会话。它不延长本次 I/O 或 gRPC 回退的截止时间。Close 未获确认时仍依赖 Home 侧过期清理，不能据此释放在途 DMA。
- 探测等待本地 Home 窗口许可超过期限属于资源竞争，不计入 `probe_failed` 或 `probe_ok`，不增加故障退避或成功次数。后续有需求时才会再次探测。

最近 30 秒内连续失败 3 次，或至少 10 次尝试中失败比例达到 50%，会暂停相应范围。明确不支持时直接暂停。后续有需求时在冷却结束后异步验证 4 KiB 数据，连续两次成功至少间隔 1 秒；初始冷却约 5 秒，失败后指数退避，上限 60 秒。探测不访问用户文件。旧版对端不支持探测或查询回执时，不据此判定已恢复或写入未执行；请排空在途写入后成套升级或回滚访问端和 Home，不混用旧的全局编号和新的按通道编号实现。回执只保存在 Home 进程内，不提供跨进程重启的恰好一次保证。

带回执的写入在访问端进程内共用 4096 条逻辑通道，全部占用时在派发前返回 `NODE_TRANSFER_RESOURCE_EXHAUSTED`。每条通道独立递增编号，允许跳号；Home 只保存该通道最新的结果或在途记录。同通道的旧写未结束时不接受新写；更新后的旧编号即使迟到也不能再次执行。

Home 的逻辑写回执表最多同时跟踪 1024 个持有方进程会话，每个会话最多保留 4096 条写结果或在途记录。Home 每 10 秒检查持有方会话，即使最后一个文件句柄已关闭也会检查。Meta 确认会话已失效或换代后，Home 封住旧会话；表满时，新会话可回收一个已封住且无在途写入的会话。不会根据空闲时间或 Meta 查询失败丢弃去重记录。若所有位置仍受保护，新会话的写入在执行前返回 `NODE_OWNER_WRITE_NOT_EXECUTED`，应检查活跃会话数、Meta 连通性和未完成写入。旧回执查不到不代表未执行，不能重放追加写。

#### HIXL 读写与窗口管理

Home 对直接 I/O 的内部缓冲区按文件描述符报告的内存对齐要求分配，无法获取时按系统页大小对齐。文件偏移和长度不变，底层文件系统可拒绝未对齐的请求（例如返回 `EINVAL`）。`O_DIRECT` 不代替 `fsync`。

HIXL 写使用会话协商的槽校验算法（优先 CRC32C，否则 BLAKE3）。设备 WRITE 完成后由 Home 复核实际正文，再提交文件写入。Home 确认摘要不匹配时，本次写返回错误，原句柄可继续写入和同步。Commit 结果未知时，应用应检查文件状态后处理，尤其是追加写。由于 Home 可能稍后才写入，本节点的 HIXL reader 对该 Home 的该文件持续按需读取，关闭或重开 FD 不会重新启用缓存。超过 4096 个未决身份或无法确定身份时，统一绕过读缓存，但不会全局禁写。降级写按 Home、会话和文件身份检查冲突；身份缺失时保护整个对应会话。单个 Home 的保护记录超过 8192 条后，保守阻止该 Home 的降级写，不影响其他 Home。关闭文件或探测成功都不会清除这些保护。

同一客户端通过其他句柄写入或截断时，会按文件身份清理 gRPC OPEN 预取，即使当前没有 HIXL 适配器。
若 OPEN 等待期间发生失效，客户端丢弃回复中的预取正文，后续读重新从 Home 取数。
前台返回未知写后，客户端保留原票据和会话租约，继续查询 Home 的回执或围栏尚未执行的 Commit。
后台预算取 2 秒和常规 I/O 超时的一半中较小的值，为等待同一会话的后续读取留出时间。
如果 Home 正在提交原写入，恢复查询立即返回可重试状态，由客户端在当前预算内间隔查询。
后台仅收尾原票据，不重放正文或修改应用已经收到的结果。仍无法确认时，旧会话和未释放的槽继续按原规则隔离。

普通 Host 和 Host Fabric 共用唯一的 OwnerFs HIXL 线协议 v1，协商阶段对其他版本报告不支持。
两种模式都要求请求与应答显式携带有类型的 `memory_kind`；缺省、`unspecified`（`0`）、未知值或两端不一致时均拒绝协商。
Fabric HIXL 要求双方配置匹配。启动后发现对端能力不足时，按上述派发边界处理，不重新选择 RDMA。Close 必须携带 Home 代际；空代际
会被拒绝，未收尾会话由过期流程保守处理。原生 engine endpoint 被新进程复用时，已绑定旧代际的 reader 会拒绝复用连接，恢复前需退出旧 reader runtime。

Home 最多同时接受 64 个活跃的 OwnerFs HIXL 会话。已关闭且已排空的会话仅保留有界的重试记录，不占活跃名额。
读槽已归还但回执丢失时，客户端保留票据。若原会话已从注册表退役，Home 可以对同一引擎代际、曾分配的
会话返回退役确认，客户端随后重建会话。仍有在途槽的会话不会走这条路径。
已完成并校验的读槽会依票据安排一次后台发送流程。临时失败时，客户端在 20 秒总预算内退避补发，每次
RPC 最多 1 秒。预算用尽仍保留票据。若 30 秒后 Home 仍有未确认的槽，继续按原规则隔离资源。

`/health` 的 `checks.hixl.data_mode` 报告配置模式。`auto` 未配置设备时，`configured=false`、`startup_fallback=false`。已配置但安全降级时，`startup_fallback=true`，`ready` 仍可能为 `true`。`fallback_reason` 保留 `phase` 和 `native_status`，同时报告 `step`、`reason` 和 `cleanup`。例如 `device_count` / `no_visible_device` / `complete` 表示 ACL 查询成功但进程看不到设备，`native_status=null`。启动降级没有可重连的 HIXL 实例；修复后重启 Node，不会在后台加载模块。核对实际正文通道请看 `afs_ownerfiles_payload_bytes_total`。

停机时，Home 在 gRPC 退场前停止新协商和新 Prepare，继续处理 `ReleaseHixlRead` 和 Prepare
携带的 `prior_release`。已发布导出槽等待释放，已准入的 Prepare 等待完成或回滚。排空使用同一个
15 秒进程预算，为现有服务停止和中止等待保留 12 秒。正常收到 SIGTERM 就开始排空时，Home 最多等待
约 3 秒。排空超时返回 `NODE_TRANSFER_DRAIN_INCOMPLETE` 并隔离 runtime，未确认的槽保持保留。
Fabric 建链进入 SDK 后若不能证明连接状态，或解注册、释放操作超时，节点保留该代际和两块内存，不重试结果不明的 SDK 操作。Node 在服务与挂载收尾后等待 native HIXL 清理。清理返回失败时记录
`ownerfs.hixl_shutdown_failed`，停机以失败状态结束。HIXL 构建的 15 秒进程停机预算覆盖
native 清理和 C/C++ 退出处理器，阻塞耗尽预算时以 `124` 退出。

### HIXL 双端配置与排障

`[hixl].transport` 选择链路，`buffer_pool` 控制 HIXL 中转池，`fabric_mem` 选择 Host Fabric 窗口。默认值依次为 `"roce"`、`false`、`false`。固定模式见[版本与配套要求](#hixl-版本与配套要求)。仅设置 `data_mode = "auto"` 不改变默认链路。

**启动时自动选择单一协议**：`data_mode` 为 `"auto"` 或 `"hixl"` 时，可显式设置 `transport = "auto"`。此时拒绝 `buffer_pool = true`、显式 `device_listen_port` 和 `link_priority`。普通 Host 自动直传要求 `libafs_hixl.so` 导出 ABI 1 可选符号 `afs_hixl_start_auto_direct_v1`。只检查列出的设备，不扫描选卡，也不在建链失败后改试其他 HIXL 协议。

| 窗口与设备 | 协议与 `actual_mode` | SDK 设备监听端口 | `auto_selection_reason` |
| --- | --- | --- | --- |
| 普通 Host，A2 `Ascend910B` 或受支持的 A3 | Device RoCE（`roce_direct`） | 按引擎端口推导（加 `10000`，越界则减 `10000`） | `soc_roce` |
| 普通 Host，同一超节点内的 A5 `Ascend950` | UB CTP（`ub_ctp_direct`） | 不传 | `soc_ub_ctp` |
| `fabric_mem = true`，同一 super-pod 内受支持的 A3 | HCCS FabricMem（`hccs_fabric`），不混用 RoCE | 不传 | `fabric_single_protocol_only` |

普通 Host 自动模式在配置校验时就检查候选 RoCE 监听端口是否与其他监听端口或引擎端口冲突，即使设备最终会选中 UB CTP。若所有设备都使用 UB CTP，可显式设置 `transport = "ub-ctp"`，不再推导候选端口。

每条 lane 启动后立即核对协议和所需的超节点 ID。发现组内冲突时，不再启动后续设备，按启动顺序的逆序回滚所有已启动的 lane。即使 `data_mode = "auto"`，此类冲突也会导致启动失败，不会降级。

两端按具体协议协商 OwnerFs HIXL v1，结果匹配即可与固定模式互通。`/health` 的 `transport` 表示配置，`actual_mode` 表示运行时模式；仅自动选择有运行时结果时才报告 `auto_selection_reason`。没有运行时结果时，后两项均为 `null`。

UB CTP 要求双方所有 lane 使用同一超节点内的 `Ascend950` 系列设备。Node 启动时检查本地设备的超节点 ID，跨节点协商时拒绝缺失或不匹配的 ID。两端均须使用与 Node 配套的 `libafs_hixl.so`，保留 mTLS、`cluster_nodes` 和 `trusted_peers`，省略 `device_listen_port` 和 `fabric_mem_*`。`HCCL_INTRA_ROCE_ENABLE` 须缺省或为 `0`。

**UB CTP 本地通信资源**：`transport = "ub-ctp"` 和自动选中的 UB CTP 共用以下规则，不需要额外 TOML。只有设备为 `Ascend950DT_9582`、HDK 为 `25.1.rc3.2`、Runtime 为 `9.3.0`、同库 `CLIENT_SERVER_COMM` 明确支持，并且实际加载的 HIXL 和 Hcomm 与[已验证的 ARM64 9.3.0.P257 库指纹](../../afs/crates/transport/native/hixl_capabilities.cc)同时匹配时，才传 `LocalCommRes={"version":"1.3"}`。HIXL 包版本若可查，须为 `9.3.0` 或 `9.3.0.P257`。这是单一组合的验证范围，不是所有 UB CTP 部署的版本门槛。

原生模块按进程缓存库核对结果。无法确认映射与文件身份、无法读取 `/proc/self/maps` 或可选的 `libcrypto.so.3` 摘要接口不可用时，省略该参数；原有 SDK 版本下限和启动检查仍有效。启动日志 `AFS_HIXL_LOCAL_COMM_RES version=1.3 transport=ub_ctp` 仅表明已准备该参数，不证明引擎初始化成功。两端独立决定是否传入，均保留 `ub_ctp:device`、`BufferPool=0:0` 和显式建链。初始化失败时不移除选项重试。回退前排空并停止 Node，再换回之前验证过的配套模块。

`link_priority` 仅用于固定的 `transport = "ub-ctp"`，可省略或设为 `PEER2NET`、`PEER2PEER`。显式配置时，部署方须确认实际加载的 HIXL 9.3.0 系列 SDK 支持该选项，Node 不检测此能力。健康检查的 `ub_super_pod_id` 表示硬件域，`configured_link_priority` 仅表示本地配置偏好。首选链路不可用时，SDK 可选择其他链路，实际选路以 SDK 匹配日志为准。切换前排空并停止两端 Node，同步更新二进制、模块和配置。

两种 HCCS 模式均要求双方所有 lane 使用同一 super-pod 内的受支持 A3 设备。两端须匹配链路、内存模式、中转池开关，以及启用中转池时的 `buffer_pool_count` 和 `buffer_pool_size_mib`。启动后用 Node 健康状态核对实际窗口内存模式。

RoCE 直传出现 `roce:device Initialize failed` 时，先保留 SDK 状态码和 CANN 日志，再核对设备端 HixlCS 算子库 `libcann_hixl_kernel.so` 的交付和加载情况。这里的 kernel 指 NPU 设备端组件，与宿主机 Linux 内核版本无关。`roce:device Connect failed` 时核对对端 NPU 链路和设备地址族；`engine_ip` 是主机地址，不证明设备使用 IPv6。这些提示不是对 SDK 错误原因的判定，不适用于中转池、FabricMem 或 UB CTP。

以下 SDK 参数仅适用于 `fabric_mem = true`，省略时使用 SDK 默认值。

| AFS 参数 | 取值与限制 |
| --- | --- |
| `fabric_mem_task_streams` | 1–8；大于 1 时须显式设置 `fabric_mem_unfold = "host"`。 |
| `fabric_mem_max_capacity_tb` | 1–1024 TB，指定虚拟地址池容量，不代表物理内存预算。 |
| `fabric_mem_start_address_tb` | 0–1024 TB，指定虚拟地址池起点，可显式设为 0。 |
| `fabric_mem_unfold` | `aicpu` 或 `host`。 |
| `fabric_mem_max_transfer_count_per_batch` | 1–1920，限制 AICPU 内部分批，不控制 AFS 读组大小。 |

OwnerFs HIXL v1 要求双方显式提供 `memory_kind`；不要混部未上线的旧协议原型。切换前先排空并停止双方 Node，再同步更新配置和进程环境后重启。回退 Fabric 时按同样顺序操作，恢复原 RoCE 配置，或将两端恢复为 `transport = "hccs"`、`buffer_pool = true`、`fabric_mem = false`，并移除所有显式的 `fabric_mem_*` 调优字段。如同时回退二进制，恢复与该版本配套的模块及配置（旧版本使用 `export_slots`）。

**A3 双卡 FabricMem**：同一 super-pod 内的两端从[通用 node.toml](../../build/config/examples/afs/node.toml)出发，先核对[版本与配套要求](#hixl-版本与配套要求)，将配套的 `libafs_hixl_fabric.so` 放在 `libafs_hixl.so` 旁。

- 顶层改为 `fs = "ownerfs"`、`data_mode = "hixl"`，按现场设置 `ownerfs_mount`、本机身份、地址和证书。两端与 Meta 保持一致的 `cluster_nodes` 和加密 mTLS（`auth_mode = "mtls"`、`tls_encryption_enabled = true`）。
- 在 `[hixl]` 中将对端节点 ID 加入 `trusted_peers`，设置 `transport = "hccs"`、`buffer_pool = false`、`fabric_mem = true`。两条 lane 对同一 Home 默认共用 8 个在途读写窗口，已授权并协商成功的缓冲写也可使用该路径。
- 启用两个 `[[hixl.devices]]`，分别填写本机 ACL 可见的 `device_id`（如 `0`、`1`），不要设置 `device_listen_port`。

启用中转池时，只设置 `buffer_pool = true` 即可使用默认规格。`buffer_pool_count` 是每个设备池的块数，`buffer_pool_size_mib` 是每块的 MiB 数。每条 lane 有两个池，默认 `4 × 8 MiB × 2 = 64 MiB` HBM。每池块数和每块 MiB 数均为 1..=64，两池合计每条 lane 不超过 512 MiB；Host 收发槽另算。

RoCE 启用中转池时，在两端启动 Node 前都设置以下环境变量，显式选择 RoCE 链路：

```sh
export HCCL_INTRA_ROCE_ENABLE=1
export HCCL_INTRA_PCIE_ENABLE=0
export HCCL_INTER_HCCS_DISABLE=TRUE
```

HCCS 中转池要求 `HCCL_INTER_HCCS_DISABLE` 未设置或为 `FALSE`，且 `HCCL_INTRA_ROCE_ENABLE` 未设置或为 `0`。使用服务管理器启动 Node 时，将变量设置在服务进程环境中。

以下示例在已配置加密 mTLS 和 `cluster_nodes`的 Node 上设置双卡 Auto。将 `advertise_endpoint` 的示例 IP 换成对端可达的本机 IP；若 gRPC 和 HIXL 使用不同网络，可另设 `[hixl].engine_ip`。
单卡部署只保留一个设备条目；共用参数写在 `[hixl]` 下、首个 `[[hixl.devices]]` 之前。

```toml
data_mode = "auto"
advertise_endpoint = "https://192.0.2.10:7500"

[hixl]
trusted_peers = ["node-10-0-0-12"] # 由 cluster_nodes 推导的对端 ID
transport = "roce"
buffer_pool = false
receive_slots = 256
export_slots_per_session = 32
ownerfs_read_group_bytes = 33554432
ownerfs_read_group_host_budget_bytes = 1073741824
ownerfs_sessions_per_home = 8
ownerfs_snapshot_reads = false
reader_async_depth = 0

[[hixl.devices]]
device_id = 0

[[hixl.devices]]
device_id = 1
```

上例的引擎地址为 `192.0.2.10:20000` 和 `192.0.2.10:20001`，SDK 设备监听端口分别为 `30000` 和 `30001`。

升级时，请先从 `[hixl]` 删除以下旧键。保留任意一个都会导致配置校验失败：

- 固定槽大小与空闲期限：`window_bytes`、`session_idle_ms`。
- 自动选择的读优化：`reader_shared_slots`、`ownerfs_read_group_max_inflight`、`ownerfs_batch_read`、`ownerfs_batch_max_file_bytes`。
- 已移除的正文选路和写能力开关：`ownerfs_min_file_bytes`、`ownerfs_min_write_bytes`、`ownerfs_buffered_writes`。

原先设置 `ownerfs_buffered_writes = false` 只会关闭 HIXL 写通道，不是文件只读权限。升级后需要限制写入时，请检查实际的文件授权。启用快照读的节点应同时更新配套原生模块。

- 所有 HIXL 后端的本地接收槽和导出槽均固定为每槽 4 MiB。
- `ownerfs_read_group_bytes`：单次取回的目标字节数，必须是 4 MiB 的整数倍，默认 32 MiB（八个
  4 MiB 槽）。配置和 Home Prepare 统一接受最多 128 MiB，每次最多 64 个描述符。实际取回还受
  两端较小的单槽容量、本地接收槽数和所选对端 lane 的协商导出槽数约束。
  按每个打开两个满组估算，默认 1 GiB 预算支持约
  16 个并发打开；并发更多时按需调大预算或缩小组。
- `receive_slots`（1..=4096，默认 256）和 `export_slots_per_session`（默认 32，每 lane 乘以会话数后为 1..=4096）是每条 lane 的接收槽数和每会话导出槽数；不再使用 `export_slots` 配置键。各模式共用默认值。每条 lane 的逻辑窗口容量为
  `4 MiB × (receive_slots + export_slots_per_session × ownerfs_sessions_per_home)`，默认 2 GiB。非 FabricMem 模式按逻辑容量计入 Host 预算。
- A3 FabricMem 将每条 lane 的接收池和导出池分别向上取整到 1 GiB 的整数倍，按取整后的大小分配、注册并计入 Host 预算，不增加逻辑槽数。例如 `receive_slots = 64`、`export_slots_per_session = 8`、`ownerfs_sessions_per_home = 8` 时，两池各有 64 槽（256 MiB），每条 lane 实际需要 `1 GiB + 1 GiB = 2 GiB`。
- 启动前检查所有 lane 的 Host 窗口总量。`node_host_pool_budget_bytes` 默认 16 GiB，可容纳 8 条默认 lane；FabricMem 每条 lane 至少需要 2 GiB，超过 8 条须提高预算。只有启用 Buffer Pool 才使用 HBM 中转池，沿用每条 lane 的 512 MiB 上限；HBM 和 OwnerFs 预读缓存均不计入节点 Host 窗口预算。普通 RoCE 直传的接收槽与导出槽合计不超过 4000 个；内存有限时显式调低容量并核对读组大小。
  各 lane 的池相互独立，同一 lane 上的多个 Home 和会话共享槽位。
- `ownerfs_snapshot_reads` 默认关闭。只有数据在打开期间保持不可变、授权持续有效的部署可开启。默认按需读，即使另一个节点更新文件，同一个 fd 也会再次从 Home 取数。窗口预读和目录批量仅在该选项开启时生效。
- `[hixl]` 的 `reader_async_depth` 默认 `0`（同步 READ）。非零时允许单条 lane 同时在途的 SDK READ 批数为 `1..=min(4, receive_slots)`，仅用于 RoCE 直传、UB CTP 直传或 HCCS FabricMem；不适用于 Buffer Pool。此项在本机生效，不需要两端取值相同。深度 1 使用异步 API 但不重叠多批。需配套导出 `afs_hixl_submit_read` 和 `afs_hixl_poll_read` 的 ABI 1 原生模块，以及支持异步直传的 SDK；显式启用时缺少扩展符号会拒绝启动。原模块仍可在深度 0 下使用。该选项与上层预读深度独立，不增加接收槽容量。启用前须在目标硬件验证吞吐、CPU 开销和关停。
- 启用快照读且 `receive_slots` 至少为 `2 × (ownerfs_read_group_bytes / 4194304)`（默认读组为 32 MiB，至少需要 16 槽，单组和双组在途均适用）时，非 FabricMem 的 Reader 自动共享接收槽，无需对端同步设置。需 ABI 1 模块导出 `afs_hixl_start_reply_receives_v1`，缺失时不能启动此共享模式。健康检查 `effective_reader_shared_slots` 表示本机是否启用共享，不表示每个窗口均可共享。
- RoCE 和 HCCS 中转要求 `reader_async_depth = 0`。无论是否共享，中转的接收槽和导出槽均使用普通页，不向 HIXL 注册。RoCE 和 UB CTP 直传的共享接收槽使用普通页，其余槽使用 ACL Host，均向 HIXL 注册。普通页按 2 MiB 虚拟地址对齐。无需开启透明大页或预留 HugeTLB。UB CTP 的接收池和导出池分别注册；每池达到 8 槽时每组最多注册 32 MiB，尾组按实际槽数分配。无需修改 4 MiB 槽数、预算或对端配置。
- 示例：现有直传快照 Reader 在 `[hixl]` 中设置 `receive_slots = 128`。每个读组按本机槽大小换算，单批最多 64 槽。若容量足够容纳预读深度再加一个读组，预留对应深度的工作槽，否则预留一组。以 32 MiB 读组、双窗口为例，每 lane 预留 16 槽，最多共享 112 槽。对端槽较小时按可用描述符数分窗，不让保留的旧回复阻塞后续读取。保留额度不足、非缓存读或目录批读走复制路径。对同一时间段的成功快照读，比较 `afs_hixl_reader_native_batch_calls_total` 与 `afs_hixl_reader_output_copy_seconds_count` 的增量可检查省去的整窗复制数；这不包括跨槽拼接和内核复制。
- 健康检查的 `configured_reader_async_depth` 仅表示配置。对成功完成的异步 READ，`afs_hixl_reader_async_inflight` 记录提交后本 lane 尚未回收的请求数（含本批），不代表物理链路并行度；`afs_hixl_reader_async_submit_seconds` 只计提交调用，`afs_hixl_reader_sdk_transfer_seconds` 计 SDK 提交开始至查询确认完成的时间。不同请求可重叠，不能将这些时长相加作为墙钟时间。
- 健康检查 `effective_read_group_max_inflight` 表示每个打开的在途读组上限。读预算能容纳两个完整读组时上限为 2，只能容纳一组时为 1。启用快照读且上限为 2 时，可在消费当前窗口时预取下一个。双窗口模式可在换窗等待期间提前请求后继窗口。共享槽模式下，已知长度的大文件顺序首读还可在首窗完成前发起第二窗；短窗、EOF 或失效时不采用预测结果。单文件顺序读逐步扩大窗口，缓存预算不足时按请求长度读取。若 OPEN 与本节点写入引发的缓存失效交叠，Reader 不用 OPEN 返回的旧长度判断 EOF。
- `afs_hixl_operation_duration_seconds` 的 `receive_slot_wait` 记录 Reader 等待本地接收槽的时间，`reader_prefetch_wait` 记录换窗时领取预读结果的时间。前者按实际描述符数准入，遵守原请求截止时间。
- Reader 向 FUSE 返回单个已校验窗口的切片时，首读和缓存命中都可共享普通内存或已保留的单槽切片；跨槽或跨窗口回复按需拼接。`afs_hixl_reader_output_copy_seconds_count` 统计从接收槽到普通内存的复制批次，不包含 FUSE 回复拼接或内核复制。
- `ownerfs_read_group_host_budget_bytes`：缓存窗口、在途预取和目录批量共用的进程级预算，默认
  1 GiB。预算至少容纳一个完整读组，不再设固定 4 GiB 上限；此预算与 Host 槽池分开计量。
  共享切片和 FUSE 回复持有的分配计费到最后一个引用释放。批量索引另受
  `max(4 × ownerfs_read_group_bytes, 预算 / 2)` 限制。预算不足时按需单次取回仍可服务当前请求。
- `ownerfs_sessions_per_home` 默认 `8`，限制本节点到同一 Home 跨所有 lane 的在途读窗口与缓冲写窗口总数，范围为 `1..=128`；启用 HIXL 时不得小于本地设备数。每张卡对每个 Home 复用一条控制会话；缓冲写与读共用该会话，各自持有独立票据。选定 lane 后，读优先复用可携带上次释放票据的空闲请求槽，写优先复用同一授权和文件句柄的有效后继窗口。未命中不阻塞其他空闲槽。
  例如，四卡设为 `32` 时，本节点到同一 Home 最多四条控制会话，共用 32 个在途窗口名额。一次 32 MiB 满组取回消耗一个窗口名额，但需要所选 lane 的本地接收池和对端导出池各提供八个 4 MiB 槽。导出池仍按上述公式配置，实际并发还受可用槽数约束。
  Reader 获得 Home 和访问授权后在后台预建链。对同一 Home 最多同时预热两条 lane：一条建链较慢时，另一条就绪后即可服务前台。所有 lane 共用本轮截止时间；Home 明确报告不支持后不再发起新的协商，已发出的操作会收尾。预热使用现有同步 SDK 接口，无需 `ConnectAsync`。预热命中缓存不会给 Home 续期；会话复用时间以 Home 确认的协商、Prepare 或 Release 为准。前台扫描会跳过正在预热的 lane，并给其他 lane 留出时间，不会一直等待首条 lane 补发 Release。
  Prepare 应答丢失且尚未提交 DMA 时，Reader 用原票据补发 `NotSubmitted`；对端确认释放或确认该会话已排空退役后，同一 Reader 可以继续读。原生 READ 完成状态不明，或会话过期仍有未确认的导出槽时，保留故障 lane 的资源，其他健康 lane 可继续读。隔离覆盖该设备上的所有用户；进程停机排空失败仍隔离整组。Home 明确答复不支持时，预建链与按需读取按 Home 代际共用 60 秒负缓存。
- Reader 空闲会话的复用期限为 20 秒。Home 会话过期仍为 30 秒。 需要轮换会话时，优先使用其他可用 lane；仍有旧请求占用槽时，等待计入本次请求的截止时间。DMA 完成状态未知时不会自动解除隔离。
- 开启快照读后，只有大于 4 KiB 且能放入协商单槽（本地上限 4 MiB）的只读文件才参与目录批读。文件不跨槽。若本地没有足够的批读预算，Reader 改用 HIXL 按单文件读取；无需切换到 gRPC。
  首批最多取 16 个文件，按实际认领的文件数扩大后续批次，最多 1024 个。多次越过下一批起点的跳读会暂停该目录的批读 5 秒。无需额外配置。Reader 和 Home 应同时升级：内部 `PrepareBatchHixl` 请求新增 `max_files`，Home 仅接受 1–1024，Reader 拒绝超过本次上限的回复。
  连续翻页可复用有序文件名；Home 最多保留 8 个目录快照，每个快照的名字分配不超过 1 MiB。枚举时最多收集 4096 项；超过项数或字节预算即停止，不排序部分清单。该目录跳过批量预读，文件仍可单独读取。每页重新验证读授权，每个文件仍检查当前身份和版本。
- `[[hixl.devices]]`：每张卡一个条目，最多 16 项。唯一必填项是 `device_id`（ACL 可见设备号）。
  可选的 `engine_id` 覆盖该卡的完整引擎地址（对端可达的 `IP:port`），`device_listen_port` 覆盖 SDK 设备监听端口。
- 引擎 IP 优先使用 `[hixl].engine_ip`。未设置时，从 `advertise_endpoint` 提取字面 IP（IPv4 或方括号 IPv6，URI 可省略端口）；只有未配置
  `advertise_endpoint` 时才从 `grpc_listen` 取 IP。关闭 HIXL 时可保留未解析的设备地址；启用 HIXL 且无法从发布地址或监听地址推导可达 IP 时，请显式配置 `engine_ip` 或该卡的 `engine_id`。
- 未覆盖 `engine_id` 时，引擎端口为 `[hixl].engine_base_port`（默认 `20000`）加 `device_id`。
  结果必须在 `1..=65535` 内，超出范围时拒绝配置。
- Fabric 和 UB CTP 模式只使用引擎地址，不配置独立的 SDK 监听端口。其他模式未覆盖 `device_listen_port` 时，SDK 设备监听端口为实际引擎端口加 `10000`；若结果超过 `65535`，
  则从实际引擎端口减 `10000`。例如，引擎端口 `60000` 对应 SDK 监听端口 `50000`。单卡和多卡
  都使用这个规则；推导值和显式值一样参与冲突检查，端口冲突会被拒绝。
- 中转池参数 `buffer_pool_count` 和 `buffer_pool_size_mib` 放在共用的 `[hixl]` 表中。

普通 Host 模式不自动绑核。在此模式下，每条 lane 在启动时把 ACL 可见设备号转换成驱动逻辑号，通过 Host 驱动的 DSMI 查询 PCI 总线、设备和功能号，优先从 sysfs 中唯一匹配的 PCI 设备读取 `numa_node`。

如果无法确定 PCI NUMA 节点（例如驱动未提供拓扑、PCI 地址跨域重名或 `numa_node` 未知），就在实际分配接收槽和导出槽的 owner 线程上调用 `sched_getaffinity`。只有 CPU 掩码非空，且其中所有允许 CPU 都能确认属于同一个 NUMA 节点时，才用该节点作为回退。若没有可信节点、线程已有非默认内存策略或内核拒绝设置优先策略，则沿用原策略；否则仅在 Host 内存分配（ACL Host 使用 `aclrtMallocHost`，普通页使用 `posix_memalign`）和首次触页期间使用 Linux `MPOL_PREFERRED`，随后恢复原策略。优先节点内存不足时 Linux 可从其他节点分配，因此不保证页落点。

启动日志 `AFS_HIXL_NUMA` 的 `device` 是 ACL 可见设备号。`source=pci` 表示选用 PCI 节点，`source=worker_cpu` 表示选用 owner 线程允许 CPU 共同所属的节点，`source=unknown` 和 `node=-1` 表示未选出节点。独立的 `policy=preferred|inherited` 记录首个接收槽分配时是采用临时优先策略还是沿用原策略；节点来源不代表策略已应用，也不代表实际页落点。

A3 Fabric 模式优先使用 ADXL。每条 lane 启动时，owner 线程在分配接收和导出两块 slab、首次清零及注册期间，尝试把 CPU 掩码暂时收窄为该线程原允许 CPU 与本卡已知 PCI NUMA 节点 CPU 的交集。无法取得所需拓扑或原掩码、交集为空、或无法设置亲和时，沿用原亲和继续初始化。临时设置成功后必须恢复原掩码；初始化中途报错也会尝试恢复，恢复失败则启动失败。此行为无需新增配置。ACL VMM 回退仍按 A3 物理设备选择 NUMA 和页型，不使用此临时绑核。

Fabric 的 `AFS_HIXL_NUMA` 启动日志保留 `source=sdk-managed|acl-vmm`，新增 `cpu_affinity=local|inherited` 和 `pci_node`。`local` 表示上述阶段对 owner 线程应用了 CPU 亲和，`inherited` 表示沿用原亲和；`pci_node=-1` 表示 PCI 节点未知或使用 ACL VMM。`local` 只报告绑核结果，不测量或保证 slab 的物理页落点。

Home 在窗口和目录批量 Prepare 时，使用普通缓冲定位读，按文件偏移经页缓存填充导出槽。
reader 仍通过 HIXL 拉取导出槽中的数据并校验槽摘要。

并发目录读时按需调大 `ownerfs_read_group_host_budget_bytes`：默认 1 GiB 支持约 16 个目录各驻留
一个 32 MiB 批量；更多目录同时读时按 `2 × 目录数 × ownerfs_read_group_bytes` 设置。

## OwnerFs 运行时开关

以下环境变量由 `afs-node` 进程读取，部署脚本需要显式设置或在服务单元里声明。默认值
即"不设置"时的行为，改动前请先读对应语义。

| 变量 | 默认 | 作用与代价 |
|---|---|---|
| `AFS_OWNERFS_CLOSE_SYNC` | 未设置（关闭不同步） | 未设置时，独占本地 root 上的普通 `close`/`flush` 不执行 `fdatasync`，`close` 成功只表示数据进入本机页缓存，掉电或内核崩溃可能丢失最近写入。设为 `1`/`true` 恢复逐 handle 的 `fdatasync`。peer 共享的 root 始终同步，不受该开关影响。 |
| `AFS_OWNERFS_CACHE_TTL_MS` | `1000` | 独占本地 root 的 attr/entry TTL（毫秒）。调大可减少 `getattr`/`lookup` 往返，代价是外部并发变更的可见延迟变长；该 root 一旦被 peer 校验过就不再算独占。 |
| `AFS_FUSE_TRACE` | 未设置 | 设为 `1`/`true` 时打印逐请求 trace 与 `create` 阶段计时，仅用于诊断，不要在生产常开。 |

关闭语义的完整说明见 `afs/README.md` 的「OwnerFs 关闭语义」一节，性能归因见
`afs/docs/perf/ownerfs-perf-summary.md`。
