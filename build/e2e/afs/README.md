# AFS E2E 工具（OwnerFs / DFS）

单机与多namespace的基础组件验收现统一使用 [afs/tests/run.py](../../../afs/tests/README.md)。
旧单机driver和acceptance工具保留其历史合同/辅助接口，不代表新基础集合已执行；
本页的安装、后端及性能专项仍按各自边界使用。

本目录承载 Agent DX AFS 的可维护验收工具。它不是历史证据归档，也不是产品发布包的一部分；来源映射仅在文末供追溯。

## 范围

保留内容：

- `acceptance/`：标准验收 runner、环境准入、driver、probe 和小规模 case 清单。
- `ownerfs_acceptance.py`：OwnerFs 三节点/远端访问验收入口，默认从目标仓根目录定位 `afs/crates/protocol/proto`。
  Meta固定使用local-file；准入、初启和重启共用本轮`C/meta-data`目录，配置／TLS材料仍由测试流程提供。
  旧etcd选项不再接受；旧目录须保留给原二进制，不自动导入新格式。
  `acceptance/test_ownerfs_meta_storage.py`只测参数构造和拒绝，不启动SSH／FUSE，不能代替真实恢复验收。
- `scripts/dfs/r1_e2e.py`：DFS R=1 小规模本地 E2E 驱动。
- `scripts/ownerfs/`：OwnerFs workspace 控制，以及 bind ON 两节点 local-file 恢复验证入口。
- 现有两节点 AgentOS 部署的卸载重装验收使用 [reinstall.py](scripts/ownerfs/reinstall.py)。
  先在隔离环境启动旧包，给两个节点准备已解包的旧包与候选包，再运行下列入口。A 运行 Meta 与 Node，B 运行独立 Node。

  ```bash
  python3 -B build/e2e/afs/scripts/ownerfs/reinstall.py --config /path/to/reinstall.json --output /path/to/new-result
  ```

  配置中的 `old`、`new` 各含 `commit`（完整源码 SHA）、`package`（两个节点内均可读取的解包根绝对路径）、
  `manifest_sha256`（从冻结发布制品取得的 `manifest.json` 文件摘要）和 `target`（如 `x86_64-unknown-linux-gnu`）。
  在使用 NFS 出口时，`old`、`new` 可各自声明 `nfs_version`（如 `"4.1"`），B 在读写前核对内核生效的协议版本。
  两个制品都须标记 `with_afs=true` 和 `dirty=false`，且 `target` 相同。两端在停机前核对候选包 AFS ELF 的
  摘要及架构，架构须与对应运行中的基线 ELF 一致。
  `storage.home_root` 是 A 的 OwnerFs 原生存储根绝对路径，`storage.home_nfs_source` 是 B 应使用的 A 端 NFS 导出，
  例如 `172.20.64.10:/home/agentos/.users`。
  `roles.A`、`roles.B` 是透传参数及标准输入的节点命令前缀，如 `["ssh", "root@afs-a"]`。
  `lifecycle.down`、`uninstall`、`install` 和 `up` 各是从配置所在目录执行的命令数组，如
  `["./site-deploy", "uninstall"]`。这些命令须等两端的实际部署步骤完成再返回；安装命令选择候选包。
  站点命令负责远端操作的完成与超时取消。控制器等待超时后记录状态 `UNKNOWN`，由环境所有者确认状态后再操作。
  节点需要 Python 3、AgentOS 的 `agentos-afs-node.service`（A 还需 `agentos-afs-meta.service`）、
  `pgrep`、util-linux 和执行私有挂载的权限。需启用两端 workspace API 与原生 outlet，B 需能挂载 A 的 NFS 导出。
  A 需要 `exportfs`。AgentOS `uninstall` 保留数据、TLS 与二进制。验收确认进程停止、两端原服务单元文件移除，
  以及 A 端配置的 Home NFS 导出撤销。
  节点内默认使用 `http://127.0.0.1:18889`，可用顶层 `api` 统一覆盖，或用 `old.api`、`new.api` 分别指定。
  从 HTTP 升级到 mTLS 时，在 `new` 中设置 `"api": "https://127.0.0.1:18889"` 和
  `"api_tls": {"cafile": "/path/ca.crt", "certfile": "/path/node.crt", "keyfile": "/path/node.key"}`。
  证书路径为各节点内的绝对路径，服务端证书须包含访问地址对应的 SAN。旧版也启用 mTLS 时，在 `old` 中同样配置。

  用例核对运行中的 ELF 和制品摘要，由 A 请求创建工作区。若 Meta 将刚创建的空工作区放到 B，用例按该工作区的
  epoch 删除。删除前从 B 记录其出口及原生目录，删除后两端确认 API 记录和出口消失，并确认 B 的原生目录消失。
  清理通过后才换一个测试名重新申请。最多申请 16 次，找到归属 A 的工作区后固定其身份，
  通过 API 返回的 `access_path` 写入并同步随机文件。
  重装后，两端节点身份必须保持，A 保留原存储根和工作区目录，两端查询到的 Home 仍是原来的 A。
  B 在访问前核对出口实际位于 A 的 NFS 导出。两端核对字节、UID/GID 和权限，
  再验证 B 的新写入对 A 可见。B 在私有挂载命名空间内用同名空目录
  遮住入口，确认出口确实指向该空目录，捕获旧文件不存在，并在恢复视图后再次读回原文。
  成功后先核对并移除两个测试文件，再按当前 epoch 删除本次创建的工作区。两端确认 API 记录及 outlet 消失，
  A 同时确认旧工作区原生路径已移除。失败时 `result.json`
  保留专属工作区名、首错和已执行阶段，供环境所有者取证与回收。
- `scripts/check-rdma-cancellation.py`：RDMA 取消路径辅助检查。
- `nydus_startup/` 包含 [Nydus 启动工具](../../../tools/nydus-startup/README.md)的回归测试。
  在仓库根目录运行 `python3 -m unittest discover -s build/e2e/afs/nydus_startup -v`。

不保留内容：

- 源仓旧 `scripts/deploy/` 产品安装器和 release 包流程；目标仓统一使用 `build/release` 与部署适配层。
- 旧 VM 过程证据、checkpoint、日志、压缩包、镜像和历史失败原件；这些留在 Agent Runtime 工作区上一级本地归档。
- 依赖旧包身份、源仓部署器或历史环境状态的一次性验证脚本。

## 维护边界

- 本机 Lima YAML、IP/MAC 租约、实际运行 lock 和旧阶段专用驱动不作为仓内公共配置；原件、失败记录和路径/校验和索引在开发者源码树外归档，并可从整改前 Git 版本追溯。
- `runner.py --list` 不需要环境；执行必须显式提供 `--lock /path/to/run/acceptance.lock.json`。无机器身份的 `acceptance/acceptance.lock.example.json` 只说明结构，不能直接形成正式 PASS。
- 旧实验室原始观测和紧耦合判定器已归档仓外；保留底层参数化探针及合成负例。通用完整 ENV verifier 未实现，full 明确 BLOCKED，不因移出历史工具放行。
- 旧 `workspace-bind-recovery-linux.py` 依赖未迁入的
  `workspace-bind-epoch-linux.py`、`afs-processctl` 和历史 `r2/` 状态，已从当前入口移除；
  它仍可从迁移提交历史追溯。其“物理 Home inode/权限不变、重启后会话 epoch
  前进”的有效断言已并入维护中的 `bind-two-node-localfile.py`，由目标仓二进制、
  临时配置和 mTLS 材料执行。
- 跨节点锁、锁取消、bind/native↔FUSE 锁域及 RDMA 专题工具保留为后置研究/回归资产，不是本次迁移的前置，也不证明这些能力受支持。本机 ext4 锁成功不能代替分布式锁验收。
- 旧 W1/W2/S5 批次诊断及旧并发判定器退出当前入口。维护中的 `owner_remote_small.py`、`owner_remote_write_small.py` 等测量工具继续保留；工具输出不自动满足吞吐与独立操作时延双目标。

## 常用入口

在目标仓根目录运行：

```bash
python3 -m unittest discover -s build/e2e/afs/acceptance -p 'test_*.py' -v
python3 build/e2e/afs/ownerfs_acceptance.py --help
python3 build/e2e/afs/scripts/dfs/r1_e2e.py --help
python3 build/e2e/afs/scripts/ownerfs/bind-two-node-localfile.py --help
```

真实 FUSE、权限、runc、RDMA、MooseFS、3FS 和多 VM 验收只在 Linux 环境执行。macOS 仅用于静态检查、路径回归和文档整理。目标仓二进制必须通过本仓构建产生，历史 DMS/AFS 证据只能作为迁移来源和判据参考。

`ownerfs_acceptance.py`（R-OWN2）要求每个角色使用全新的运行目录，重复的
`--run-id` 不会卸载或覆盖旧现场。挂载就绪以精确挂载点、`afs-ownerfs` source
和 FUSE 类型核对，不要求挂载根中再有一个 `ownerfs` 子目录。
调用者必须通过 `--meta-ip`、`--node-a-ip`、`--node-b-ip` 提供非回环集群地址；
Node ID 由地址派生，三个地址共同组成默认 `cluster_nodes`。
每个角色的运行目录创建后通过远端 `realpath` 绑定物理路径，目录别名不替代
精确挂载检查。REST 判定保留完整正文后解析，不能把日志摘要的截断用于归属判断；
非法 JSON 或错误的 root/Home 身份仍使验收失败，日志 tail 仍保持原上限。
进程由测试端父进程持有，停止请求核对本轮身份并取得真实退出码；Meta 在 Node
之后停止。输出的 `waits` 包含产品及 FD 辅助进程回执，清理错误会使整体结果为 FAIL。
只使用正常卸载；失败时保留目录，成功时可用 `--keep-tmp` 保留完整现场。
此驱动的功能运行不等于性能、完整 POSIX 或多主机验收；实际主机、配置和二进制身份
须由调用流程记录。驱动生命周期回归可在 Linux 单独执行：

```bash
python3 -m unittest discover -s build/e2e/afs/acceptance \
  -p 'test_ownerfs_runner_lifecycle.py' -v
```

### OwnerFs workspace bind ON 两节点 local-file 验证

该入口用于当前候选的最小真实运行核对：在一台 Linux VM 上启动 `afs-meta`、`node-a`、`node-b`，使用 local-file Meta 和 mTLS，先通过 FUSE 创建 Home workspace，再对 `node-a` 开启 OwnerFs workspace bind mount。驱动在 work root 下配置独立 `node-a/egress`，核对真实 Home ext4 inode 与 egress bind 一致、FUSE 子树未被覆盖，验证本地 bind 与远端 FUSE 的读写、权限、错误传播、正常停止、local-file Meta 重启恢复和卸载排空。它不声明性能达标，也不声明跨节点锁能力。

运行前需先在 Linux 上构建目标二进制，例如：

```bash
make ADX_WITH_AFS=1 JOBS=2 afs-build
sudo python3 build/e2e/afs/scripts/ownerfs/bind-two-node-localfile.py \
  --binary-dir "${CARGO_TARGET_DIR:-target}/debug" \
  --work-root "/var/tmp/adx-dfs-bind-two-node-$(date +%Y%m%dT%H%M%S)"
```

前置条件：Linux root 权限、`/dev/fuse` 可用、`openssl`、`findmnt`、`fusermount3`、`ip`、`nsenter`、`iptables` 可执行，`--work-root` 父目录至少 1GiB 可用空间。脚本在 `10.203.0.0/24` 内建立测试网络命名空间，仅对本次临时桥增加 FORWARD 放行并在结束时删除；每个 Meta/Node 使用独立源 IP、证书和 Node ID，REST 仍只监听各自回环地址。业务挂载保留在公共挂载命名空间。脚本会在 work root 写入 `identity.json`、`checks.json`、`waits.json`、进程日志和最终 `result.json`。

### DFS 一写多读最小入口

迁移的有限功能回归可直接启动同一 Linux VM 上的 Meta 和三个独立 Node：

```bash
sudo python3 build/e2e/afs/scripts/dfs/three_node_core.py \
  --repo "$PWD" --binary-dir "$CARGO_TARGET_DIR/debug" \
  --work-root /var/tmp/adx-dfs-three-node-RUN
```

目录必须全新；要求 root、ext4、`/dev/fuse`、OpenSSL、findmnt 和 FUSE 卸载工具，使用独立的 127.0.0.1–4 端口。A 连续写入三个 64KiB 版本并 fsync，B/C 同时独立读回，检查删除可见性及实际正常退出/卸载。配置为一份必需持久副本；这只证明小规模一写多读功能，不证明跨主机、三份同步副本、3FS 性能持平或崩溃恢复。完整运行和失败证据写入外部 `--work-root`，不提交原始日志。

DFS 当前保留的是小规模一写多读的维护驱动，不负责启动集群生命周期，也不声明 3FS 性能持平。运行时先由部署层准备三个已挂载的 `afs-dfs` 根目录、同一候选身份文件和同一个 C I/O 探针，然后按 cohort 协议组织：

```bash
# 三节点各自的 worker 命令模板；coordinator 负责 START/C_DONE/FINAL 协议
python3 build/e2e/afs/acceptance/dfs_multinode_small.py worker \
  --operation write --batch 1 --member A \
  --session-token "$SESSION" --cohort-token "$COHORT" \
  --dfs-root /mnt/adx/dfs --io-tool /path/to/dfs_unique_io \
  --identity /path/to/identity.json --output /path/to/evidence/A-write

python3 build/e2e/afs/acceptance/dfs_multinode_small.py worker \
  --operation read --batch 1 --route r1 --member B \
  --session-token "$SESSION" --cohort-token "$COHORT" \
  --dfs-root /mnt/adx/dfs --io-tool /path/to/dfs_unique_io \
  --identity /path/to/identity.json --manifest /path/to/A-write/summary.json \
  --output /path/to/evidence/B-read

python3 build/e2e/afs/acceptance/dfs_multinode_small.py coordinator \
  --operation read --batch 1 --route r1 \
  --session-token "$SESSION" --cohort-token "$COHORT" \
  --output /path/to/evidence/ctl-read
```

实际多节点运行由外层 harness 连接三个 worker 的 stdin/stdout。若只需单 writer + 两 reader 的基础同步读辅助，可使用 `dfs_manyread_small.py writer/reader/coordinator`（writer／reader 必须显式传入本轮 `--product-source-commit` 和 `--compiler-input-map`，两端一致）；两者都只产生功能和测量证据，不自动给出性能达标结论。

### 对照固定包的工作区路径

两节点 bind 验收脚本支持 `--verify-quota` 和 `--nfs WORKSPACE SOURCE VERSION`。前者需要本轮专用、已启用 ext4 project quota 的工作卷。后者的三个值依次为实际挂载中的工作区路径、预期导出来源和协议版本。环境负责准备挂载及正常卸载。按实际输出的 UID、Home 目录、挂载身份、重启前后数据与错误码判断通过范围。

### 测试探针边界

`afs-workspace-probe` 是 `afs-tools` crate（`afs/tools/src/bin/workspace-probe.rs`）的 bin，只供验收流程显式构建（`cargo build --release --locked -p afs-tools --bin afs-workspace-probe`）后放入测试 rootfs。`build/e2e/afs/acceptance/prepare-workspace-rootfs-linux.py` 会校验探针和 busybox 的 sha256、复制运行依赖，并输出测试 rootfs manifest。普通产品构建和试用包不依赖、也不携带该探针；OwnerFs bind 核心和宿主 bind 逻辑不调用它。

## 源到目标映射

| 来源路径 | 目标路径 | 处理 | 原因与影响 |
| --- | --- | --- | --- |
| `tests/acceptance/runner.py`、`drivers/`、`probes/`、`suites/`、`cases.json` | `build/e2e/afs/acceptance/` | 保留 | 当前标准验收和小规模回归仍读取这些入口。路径定位已调整为目标仓根目录。 |
| `tests/ownerfs_acceptance.py` | `build/e2e/afs/ownerfs_acceptance.py` | 保留 | OwnerFs 远端/三节点验收入口，proto 默认路径已改为 `afs/crates/protocol/proto`。 |
| `scripts/dfs/r1_e2e.py` | `build/e2e/afs/scripts/dfs/r1_e2e.py` | 保留 | DFS R=1 小规模 E2E 驱动。 |
| `scripts/ownerfs/native-workspace-control.py` | 已删除 | 删除 | 只服务于已删除的 `native_workspace` 受管容器实验控制器（S1e-3）；旧 W1/W2/S5 诊断入口已归档。 |
| 来源快照的限定两节点 local-file bind ON 断言 | `build/e2e/afs/scripts/ownerfs/bind-two-node-localfile.py` | 迁移并改写 | 仅保留运行断言和证据输出；旧 `scripts/deploy/afs-trial-config`/包身份依赖被替换为目标仓二进制、脚本内临时配置和 mTLS 材料生成。 |
| `scripts/check-rdma-cancellation.py` | `build/e2e/afs/scripts/check-rdma-cancellation.py` | 保留 | RDMA 取消路径辅助检查。 |
| 旧 `tests/acceptance/*-linux.py` 中依赖源仓 release 包、`scripts/deploy/afs-processctl`、旧 package identity 的一次性驱动 | 未迁入 | 目标仓改由 `build/release`、部署适配和 `adxctl` 交付；这些脚本在源仓本地归档保留历史证据，不作为目标仓可运行入口。 |
| 源仓 `.github/`、`.codex/`、`.omx/`、`development/`、历史日志、checkpoint、压缩包、VM 镜像 | 未迁入 | 过程资产不进入目标代码仓，避免负担和证据身份混淆。 |
