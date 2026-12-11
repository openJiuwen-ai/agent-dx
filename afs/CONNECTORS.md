# Nydus Connector 与 lazy_fill

本实现供原生 Nydus `http-proxy` backend 读取 Registry 中已发布的 Nydus 镜像。镜像转换、bootstrap 获取和容器挂载由镜像工具／Nydus 负责。Connector 默认关闭，仅支持原生 DFS，不依赖 FUSE 挂载。

## 模块边界

```text
Node → ConnectorRuntime → 各 ConnectorModule
                           ├─ register_lazy_handlers：注册本机 kind → handler
                           ├─ http_routes：返回绑定 Service 的 Router，合入 Node REST
                           └─ stop：关闭接入、排空仍在执行的文件工作

Nydus → HTTP adapter → NydusService → vfs::Backend（DistributedFs）
                            │                    │ 缺少已提交范围
                            │                    └─ 当前 owner → LazyFillHandler
                            └─ 查询镜像描述                         │
                                 RegistryProvider ← NydusLazyFillHandler
                                      │ 返回完整范围或错误
                                 OCI Registry

DFS 收到范围正文后，沿既有写入、fsync、版本提交和 Peer 读取路径处理。
```

代码在 `src/node/connectors/{mod.rs,nydus/}`；通用合同在 `src/node/vfs/lazy_fill.rs`，DFS 实现在 `src/node/vfs/dfs/lazy_fill.rs`。DFS 不引用 Registry、Nydus 类型或凭据。

`Backend::prepare_lazy_file(ctx,parent,name,&LazyFileSpec)` 发布固定长度、不可普通写入的懒文件。`LazyFileSpec` 只保存长度及 `{kind,payload}`；绑定通过保留 xattr 持久化。临时文件完成长度和绑定后才以最终名称发布。`Backend::publish_prepared` 以 no-replace rename 发布；丢失回复时按 inode 身份确认成功，只在明确被同名文件占用时允许清理失败者。结果仍不确定时保留现场，不能按旧 inode 清空已发布目录。同名相同描述可重入，不同描述报冲突。普通 truncate、写打开、绑定修改和 COW 拷贝不得改变懒文件正文；普通稀疏文件仍读出零。

`LazyFillHandler::fill(LazyFillRequest)` 接收绑定、offset、length、deadline，返回恰好该长度的 Bytes 或错误；它不能提交文件。缺失范围直接由已提交布局判断，没有第二套持久化完成位图。owner 先在文件门闩内合并等待，再申请节点回源槽位；同文件等待者不占用其他文件的槽位。第一版仍按文件串行填充。排空计数独立覆盖等待者、回源及句柄释放。每次最多取 1 MiB，仅补请求覆盖的空缺。超时、短响应和旧 owner epoch 不作为成功提交。提交完成才供读者使用。

## 配置与调用

所有可能担任 owner 的 Node 必须配置一致的 source key、Registry 和 repository，注册同一 handler kind；凭据只在本机配置读取，不写入文件绑定。

在现有 Node TOML 中增加：

```toml
[connectors.nydus]
enabled = true
root_name = ".afs-nydus"
uid = 0
gid = 0
timeout_ms = 30000
max_requests = 16
# http_token_file = "/etc/afs/nydus-http-token"

[connectors.nydus.sources.example]
registry = "https://registry.example.com"
repository = "team/nydus-image"
# username = "reader"
# password_file = "/etc/afs/registry-password"
# bearer_token_file = "/etc/afs/registry-token"
# auth_realm = "https://auth.example.com/token"
# allow_insecure_http = true # 仅用于隔离测试的明文 Registry
```

配置身份必须有存储目录的创建／读取权限。Nydus 路由默认只接受来自回环连接的请求，适合 Nydus 与 AFS Node 同机运行。非回环请求需要在 Node 配置 `http_token_file`，并携带 `Authorization: Bearer …`，远程连接应由部署侧加密保护。原生 Nydus 的 `http-proxy` 配置没有自定义鉴权头，同机直接访问即可，跨机可由受信代理处理鉴权与 TLS。该令牌授予全部已配置来源的读取权限，应只交给受信客户端，且与 Registry 凭据分开。

Nydus backend 示例（替换实际地址与具体 manifest digest）：

```json
{
  "type": "http-proxy",
  "http-proxy": {
    "addr": "http://127.0.0.1:7401",
    "path": "/nydus/example/sha256:MANIFEST_DIGEST/blobs",
    "timeout": 30,
    "retry_limit": 0
  }
}
```

请求为 `HEAD/GET /nydus/{source}/{manifest}/blobs/{blob}`。GET 支持单一字节 Range（含开放结尾、后缀范围），返回 206；无 Range 返回 200；无法满足的范围返回 416。Nydus 自行追加 blob ID。来源信息必须包含 source key 和**具体平台镜像 manifest 的 sha256 digest**；仅有 blob ID 无法推导整张镜像。tag／多平台 index 应在调用方先解析，不接受可变 tag 作为此路径的文件身份。

### Registry 兼容入口

在来源表项下设置 `registry_proxy = true` 后，同一 Node REST 入口提供只读 Registry 请求。sandboxd 的
Registry proxy 可将 manifest 的 HEAD／GET、blob 的 HEAD／GET Range 交给此入口。每个启用该入口的
仓库名对应一个配置来源。Registry 请求按来源、仓库与 blob digest 定位懒文件，允许同仓库多个镜像
版本共享同一 blob。首次直接访问 blob 可从配置源查询长度并准备该文件。
原生 Nydus 的 `/nydus/` 路由继续按镜像 manifest 定位文件。ADX 部署和验证见
[Nydus 沙箱启动教程](../docs/deployment/afs-nydus-startup.md)。

### HTTP Range 来源批量查询

Connector 将 HTTP Range 转成文件字节区间，通过 AFS 内部读请求的可选 expected_range 参数逐次传入同步或异步读取入口；提示只属于本次读取，不保存在文件句柄上。未带提示或后端不使用提示时，沿用既有读取路径。已提交范围首次需要远端读取时，DFS 可以在现有来源查询中附带同一 Range 内后续 chunk，复用来源缓存的大小、有效期和授权检查。较大的 Range 按来源查询上限分批处理。正文仍按每片最多 256 KiB 流式读取。

## 核心流程和失败边界

1. 首次 HEAD 或直接 GET：Service 查询并校验固定 manifest，预建 `.afs-nydus/images/{source}/{manifest-hex}/blobs/{blob-hex}` 以及 `descriptor.json`；不展开容器内部文件树，不下载 blob 正文。每个 blob 是一个文件。不同镜像目录下的共享 blob 尚不合并为同一个 inode。
2. 并发准备：各请求使用私有 staging，既有 no-replace rename 决定最终目录。明确竞争失败的一方校验已发布描述并清理自己的 staging；目录 CAS 冲突的有界重试在 DFS 文件层完成，Service 不识别 Meta 错误码。进程崩溃或结果无法确认可能留下 staging，由运维确认无活动任务后清理，不影响最终目录的可读性。
3. 冷读：本节点已提交范围可读则直接读取；范围未填充则复用现有 owner 路由。owner 调本机 hook，Provider 校验 Range 响应的状态、Content-Range、长度和 deadline；DFS 提交后返回。Provider 不管理副本、选主或文件版本。转发 owner 读取时，沿既有 ReadScope 和 gRPC timeout 传递剩余预算；owner 在排队、回源及交付时使用同一截止时间。
4. 故障：失败的范围不读成零；已有范围仍可复用。回源中断后请求可重试。接管遵循现有租约与 fencing，不能承诺故障后立即切换；已提交数据的可用性取决于既有持久副本，不因绑定了 Registry 就自动重建丢失的已提交 chunk。
5. 停止：关闭 HTTP 接入，排空保留生命周期的文件工作和 lazy-fill，再执行已有 DFS 排空。删除复用 unlink/rmdir 和既有 GC；开放句柄与后台回收仍遵循 AFS 本身的合同。

默认只有按需读取。配置的 Registry 必须受信，默认使用 HTTPS，HTTPS 请求禁止降级到 HTTP。Provider 校验 manifest digest 与传输范围。首次填充的字节依赖受信 Registry 的正确性，完整 blob digest 无法独立校验单次 Range。首次验证不代表性能或跨物理机 HA 资格。

## 验证入口

通用单测过滤器 `distribution_`、`recovery_`；协议测试过滤器 `node::connectors`。真实 OCI Registry、Nydus 与三节点复现材料见 [E2E 脚本](../build/e2e/afs/nydus/README.md)。本次完整运行结果以该入口记录的证据为准。


## 通用副本读取

原生 DFS 节点可设置 `dfs_read_parallelism`（默认 1，最大 8）和
`dfs_read_stripe_bytes`（默认 256 KiB）。同一读请求跨来源时固定文件版本，
使用已有授权与 Peer 请求预算。启用 `dfs_read_cache_bytes`（默认 0）后，
同一版本的已验证范围可以在有界内存中合并。完整 chunk 在后台落入本地目录并登记为临时供数副本。
普通文件和懒文件均可使用。临时副本不计入写入持久化确认。
该配置与 `dfs_peer_cache` 分别选择，避免为同一正文保留两份磁盘缓存。

远端候选的顺序在任何 `dfs_read_parallelism` 下都相同：有读缓存供数副本时，持久副本排在它们之后作兜底，条带也只分到这些读缓存副本；其余按 (版本, chunk, 节点) 的 rendezvous hash 排序，同一 chunk 的首选固定，不同 chunk 分散到各副本。多副本文件在并行度 1 时也会分散到各副本读；排序前先去掉授权已过期的候选（全部过期时保留原列表，由持有方拒绝后重新授权）。某个读缓存副本在本 Node 读失败（非繁忙、非拒绝）后，5 s 内排在所有候选之后。
开启 `dfs_read_cache_bytes` 时：读到的完整 chunk 正文按 `dfs_read_cache_queue_bytes`（默认 256 MiB）排队等待安装，多次读拼装中的部分 chunk 受 `dfs_read_cache_partial_bytes`（默认 32 MiB）约束：FUSE 读只把读到的段拷一份交给后台拼装任务（在途段另受该值一半的字节上限约束，按实际持有的缓冲区容量计，含空闲的复用缓冲），不取任何锁、从不等待，超出即丢弃并计数；超过 2 s 仍未拼完的部分 chunk 被释放。这些暂存内存只在开启读缓存时占用，最坏约 304 MiB（队列 256 + 部分块 32 + 在途段 16）。读缓存的安装要在读者本机多做一次写入；在 2 CPU 的读者节点上，第一个读到某块的读者比关闭读缓存时慢，4 CPU 时持平。安装与发布分属两个后台任务，安装成功即触发发布；未确认的副本优先发布，最多 4 个并发，每轮最多 128 个，有进展且有剩余时立刻进入下一轮；发布失败的副本单独退避（1 s 起翻倍，最长 30 s），不挡住其他副本；已确认的副本每秒复核 16 个。候选只有一个远端 Node 的 chunk 按 `dfs_source_single_ttl_ms`（默认 500 ms）缓存来源；唯一候选繁忙时，若本次读剩余时间不少于 50 ms，就向 Meta 重查一次来源（同一 Node 上的并发重查共享一次查询），这次重查有自己的期限（最多 250 ms，且不超过剩余时间的一半），查到新的读缓存副本就改读该副本，Meta 慢时仍留出时间重试原有来源。读缓存持有者以授权拒绝回答时（例如该副本已正常退役），在原期限内为同一版本和布局重新取一次来源与授权，跳过被拒的缓存副本改读其余副本（通常是持久副本），每段至多一次；Meta 拒绝本次重取（调用方授权确实失效）时仍返回拒绝。另开 `dfs_read_share_concurrent`（默认关）时，只读打开登记为共享读者：读者向 Meta 取同时在读同一版本的其他共享读者（版本持有者，名单按 `dfs_holder_ttl_ms` 缓存；同一版本同一时刻只查一次，查询期间其他读沿用上一张名单或本次不带持有者），每块只把对该块 rendezvous 权重最高的那一个持有者排在已发布的读缓存副本之后、持久副本之前；持有者先验证 Meta 签发的版本级授权、再按该版本的 layout 检查范围（每个共享版本的范围索引只建一份；所有索引合计最多保留 64 MiB，放不下的版本不建索引、回 `NOT_READY`，读者改读副本，最后一个共享读者离开时归还额度），然后才看本地有没有这块，只供已安装的块，否则回 `NODE_TRANSFER_NOT_READY`，读者直接改读已发布副本或持久副本。读者只请权重高于自己的持有者等待它正在取的块（权重只按块与节点计算，不含版本，与在途表按块记录一致），而且只在这次读只涉及一个块时才请求等待（同时开读的读者因此不会互相等，跨块也不会）。等待默认最多 30 ms（`dfs_holder_wait_ms`，0 不等待），持有者端的上限是 500 ms。30 ms 是可调的起点，已测的形态和结果见部署文档该配置项。取持有者名单最多用本次读剩余时间的 1/4（且不超过 250 ms）；问持有者的一次尝试，最多用剩余时间按剩余候选数平分的一份；一次逻辑读（含它拆出的各批、各个分组、并行子读与重试，以及管理面预取）问持有者的时间合起来不超过开始时剩余时间的一半，到点后其余持有者直接跳过。所以持有者慢或不响应时，即使一次读跨多个块，持久副本仍有时间。持有者供数时若发现这一块已被正常驱逐（目录里已没有记录），回 `NOT_READY`，不算副本失败。一块只在本读者从非持有者副本取它、直到交给安装队列期间算"正在取"；持有者回 `NOT_READY` 或繁忙（验证名额或读槽已满）时，读者改读下一个候选，不降级、不计为副本失败；被降级的持有者在降级期间不作为候选。同一张授权的并发验证合并为一次，结果（含拒绝与错误）共享给所有排队者；拒绝在持有者上缓存 1 s，Meta 出错不缓存；每张授权最多 16 个排队者，超出回繁忙。同一窗口（10 s）内重取名单得到同一张授权，持有者的授权缓存因此持续命中。持有者形态只走 gRPC，只用于原生 DFS（外部后端上不登记共享），只承载 CRC 分段块（原生写入的块都是这一种）：持有者读是不带 BLAKE3 外挂的范围读，以整块 BLAKE3 为身份的块无法在读者侧按身份核对，照旧读其他副本。
`afs_dfs_read_cache_events_total{event}` 记录暂存、丢弃（队列满、部分块被挤出）、安装、发布、退役及繁忙重查次数；`afs_dfs_read_source_bytes_total{role="local|durable|verified_cache"}` 记录本 Node 读到的正文按来源角色的字节数。

来源恢复仅重新安装与已提交 chunk 相同的字节。校验或身份冲突时返回读取错误。

## OverlayBD 本机块设备

Linux 构建可选用 `cargo build -p afs --bin afs-node --features overlaybd-connector`。
该特性编译 `libublk` 时需要 libclang 和 Linux UAPI 头文件。
运行时仍需显式启用：

```toml
[connectors.overlaybd]
enabled = true
recover_on_restart = false
directory = "/var/lib/afs/overlaybd"
image = "registry.example.com/team/image@sha256:MANIFEST_DIGEST"
```

私有目录（模式 0700）内放部署固定的 OverlayBD `image.json`。
按底层到顶层在 `lowers` 中列出 blob 的 `digest` 和 `size`。
reader 支持未压缩的封存 LSMT 1.1 只读层，依据 blob 自身的头和尾识别格式。
启用重启接管时，同目录的 `global.json` 继续参与恢复配置的身份校验。
`repoBlobUrl` 可使用同节点
`http://AFS_NODE:7401/nydus/SOURCE/sha256:MANIFEST_DIGEST/blobs`。
使用该 URL 时须启用 Registry blob 路由并配置对应来源。
只读 reader 和 `libublk` 队列在 AFS Node 进程内运行。按需填充、提交和 Peer 读由现有 AFS 负责。

adxlet 配置 `ADX_OVERLAYBD_ROOTFS_SOCKET=/var/lib/afs/overlaybd/connector.sock`。
本地 socket 的 `POST /acquire` 接收 `{"runtime_id":"...","image":"...","acquire_deadline_ms":...}`，
返回 JSON 挂载路径，其他镜像返回 `null`，沿用现有启动路径。
借盘截止时间使用本机启动时钟，释放记录在其有效窗口内拒绝迟到请求，跨进程重启有效。
`POST /release` 接收 `{"runtime_id":"..."}`，在 sandboxd 确认实例删除后调用。
adxlet 在 socket 同目录的 `.adxlet-overlaybd-refs` 记录持有和待释放的引用。
connector 暂时离线时，已落盘的待释放引用在 adxlet 重启后继续重试。
服务身份要能管理 ublk 设备和 ext4 挂载。AFS Node 与 sandboxd 必须看到同一挂载。
同镜像共享只读挂载，实例写层由 sandboxd/gVisor 管理。

引用保存在本机。启用 `recover_on_restart` 后，新建只读设备要求内核支持
`USER_RECOVERY` 和 `USER_RECOVERY_REISSUE`，镜像层须由远端 digest 固定。
新 Node 在同一次宿主机启动内核对原设备、原挂载及镜像配置，再重新打开镜像层和
ublk 队列。用户态等待队列提交，并监听启动期间的队列错误。接管共享 60 秒预算，重试镜像打开和内核队列暂不可用，成功后继续原盘读。
确认原盘身份且无法接管时，先停止供数设备以结束等待的 I/O，最后一个实例释放引用时清理。
接管中断后的再次接管依赖 Linux 6.15 或发行版的等效修复。

懒文件补冷范围时，Meta 可把有效旧租约交给原节点的新注册 session。
其他节点先读也可触发这次交接，租约持有节点仍是原节点，epoch 递增，旧提交被拒绝。
没有来源绑定的普通文件沿用原租约规则。
