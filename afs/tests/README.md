# AFS 组件集成：单 VM 与多 namespace

`run.py` 是第二、三步的共用入口，Python 用例直接位于 `suites/`；已有 Rust
`*_contract.rs` 保持原位（原 `support/` 下的度量程序已移到 `afs/tools`）。本工具不部署完整 ADX、不创建流水线或 VM，
不自动安装依赖、修改主机用户或全局挂载/网络配置。

feature 组合门禁：在 Linux 上于仓库任意目录运行 `bash afs/tests/feature-matrix.sh`，它对默认、dfs-only、ownerfs-only、rdma、diagnostics 五种 feature 组合执行 `cargo check` 与 `--tests --no-run` 构建，并检查无后端 `afs-meta` 能构建、SDK 不启用 RDMA；并运行 ownerfs-only、dfs-only 的 `config_contract`。加 `--run-lib` 再运行这两组 lib 单测，要求 `TMPDIR` 在支持 flock 与 xattr、剩余超过 1 GiB 的原生 Linux 文件系统上；adx-vm 编译容器不满足，需用 `--lib --no-run` 编译后到运行节点执行。

本地 HIXL 停机契约使用真实 `afs-node`、`afs-meta` 进程和 SDK mock。Linux 环境需设置
`ADX_CANN_PATH`，动态链接器需能加载配套 SDK 共享库（无驱动环境可用 SDK 的 host devlib），
并提供 `c++` 和 `openssl`。在仓库根运行 `cargo test -p afs --features hixl --test hixl_shutdown -- --ignored`。
测试覆盖无文件流量时等待 native 清理后退出，以及 native 清理和 C 退出处理器分别阻塞时以 `124` 退出。
三个场景都要求在发出 SIGTERM 后的 processctl 默认 20 秒等待预算内退出。
无流量场景还检查 Home 排空先于 gRPC 退场。`cargo test -p afs --lib node::rpc::data::owner_hixl::tests::drain`
使用内存槽验证排空时的拒绝准入、释放、在途回滚及超时隔离。
它不需要 NPU 或 FUSE 挂载，A3 真机停机行为需另行验证。

HIXL [启动测试](../../docs/testing/afs.md#ownerfs-正文选择与-hixl-契约)覆盖[版本基线](../../docs/deployment/afs.md#hixl-版本与配套要求)和能力探测。新增特性可参考 Mooncake [Classic TE 的能力查询](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-transfer-engine/src/transport/ascend_transport/ascend_direct_transport/transfer_executor_base.cpp#L297-L302)和 [TENT 的版本检查](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-transfer-engine/tent/src/transport/ascend/ascend_direct_transport.cpp#L178-L225)，按 AFS 实际调用路径验证限制，不影响其他模式。

公共E2E已补测试资产交接：AFS ON时，`build/e2e/prepare.py`及K8s
`stage_harness()`携带本目录的`run.py`、`suites/`、`fixtures/`、`tools/`及`runner_tests/`的Python文件和示例配置，
放在测试镜像/Pod的`/opt/adx/e2e/afs-tests/`；正式产品包不包含这些测试资产。
`build/e2e/afs_handoff.py`从候选manifest生成`inputs/artifact-identity.json`，
验证实际AFS二进制的SHA/架构后建立链接，供后续`--binary-dir .../afs-tests/inputs`使用。
产品commit与测试harness commit分别记录。CI1另增`fixtures/kubernetes.py`接入，
公共`build/e2e/kubernetes/run.py --profile full --case afs-component`准备M/A/B Pod和动态环境文件，
调用同一入口执行5项已有组件用例。CI控制端兼容既有ADX deployer的Python3.8；Pod worker沿用测试镜像的Python3.12，VM路径仍按下文3.10+准备。
K8s角色按namespace/Pod UID、实际worker UID和隔离身份核验，
不冒充多VM。适配已用Base #223新候选在Buildkite Full #76定向跑通原5项；旧#73/#75的OwnerFs准备失败保留。
本次最新master独立接线在Full #77重新准备镜像，M Pod工具62/62、原5项及正常清理通过；测试commit817078f4、固定产品/SDK仍为#223。
这只覆盖K8s组件闭环，不代表SDK产品路径或默认必需门禁已接；VM模板不能直接填Pod地址使用。
工具合同在同步后的M Pod内使用Python3.12执行，避免把新测试的tomllib依赖加到Python3.8控制端。
这些都是AFS ON测试资产，不进入产品包；Rust源码、缓存和私有环境配置不分发。
选择Rust合同还需另交付同架构测试ELF。

## CI4 功能 Full

`suites/ci_full.py`登记 29 个用例，`run.py run --suite ci-full`按该清单执行并逐项校验完整性。
在原 24 项基础上增加 OwnerFs 远端目录 FD 回收和 DFS 读缓存 FD 上限回归，以及三项 DFS 跨节点文件语义：
原子保存、文件仍打开时重命名并继续写入、删除后原打开句柄仍可读取。
它包含已有冒烟，排除20项读写专项和2项性能资产；不是`--all`。本轮候选在K8s准备matrix：
local为同一M Pod内M/A/B/C进程和私有挂载namespace，cluster为M/A/B/C四个独立Pod。
A/B强制不同worker，C为独立读者Pod，可与现有角色同worker，不宣称第三台VM或物理故障隔离。
K8s本地集合记录`kind=kubernetes, topology=local`，不改名为singlevm来通过环境校验。
仅Full M Pod额外挂载`/sys/devices/virtual/bdi`为可写；探针只修改自有FUSE BDI并finally恢复，
不修改宿主块设备或全局sysctl。sysfs只读不能通过忽略精确计数检查来绕过。

Full 包含 3 个外层 FUSE case，运行时逐项检查所需的 Rust selector。测试 ELF 由 Linux Base AFS
构建器从当前同源Cargo测试产物冻结、去除debug段后单独打包，manifest绑定product commit、
架构、两个产品二进制SHA、ELF和archive SHA。制品在`out/buildkite/afs-contracts/`，不进入产品包。
目标Pod只执行已冻结ELF，不运行Cargo；缺资产、错身份、缺case、BLOCKED、非正常清理均使Full失败。

公共入口为`build/e2e/kubernetes/run.py --profile full --case afs-component-full`。
ADX Full 的 `afs_gate.py --profile full` 在公共 11 组之后调用 `ci-full` 和 `afs-sdk-full`。
SDK Full新增namespace-identity和truncate-visibility，每模式8断言。Base L0继续原组件5项＋SDK两模式6断言，
不运行ci-full；旧候选仍可用显式`afs-component`/`afs-sdk`诊断，正常Full须准备带新测试资产的候选。
Base231冻结同源新ELF；Full89组件24/24与四内核实跑通过。正常Full90无target覆盖完成公共11＋组件24＋SDK16，
正常清理与各层汇总通过，候选MR130尚未合入。Full86/87及公共Platform两次Redis失败完整保留（Issue71仍开放）。
冲突旧句柄的安全回退与独立inode同版本零READ分别严格检查；未放宽阈值或修改产品实现。
本轮只覆盖正常进程恢复，不代表Pod删除持久性、VM断电、HA、兼容大套件、长稳或性能验收。

## 运行条件

- Python 3.10+；控制端需要 openssl。通用流程在Linux VM内作为控制端执行；多namespace通过标准`sudo`/`ip netns`/`unshare`接入。已有受管环境可另配exec入口，可选真实多VM使用SSH。
- guest 需要 Linux、root（或已有 `sudo -n`）、`/dev/fuse`、私有 mount namespace、原生 ext4 数据目录，
  以及 python3、openssl、findmnt、fusermount3、mount、unshare。每个数据目录至少 1 GiB 空间；编译空间另计。
- 预先提供同候选、同架构的 `afs-meta`、`afs-node`。Rust 合同用例还需要一个显式提供的 `fuse_contract`
  测试 ELF。测试节点不编译产品。
- 单 VM：M/A/B/C 映射到同一 guest 的不同进程/目录/loopback 地址；OwnerFs 用 A/B，DFS 用 A/B/C。
- 第三步默认一台VM内的多namespace：M为Meta、A为Home/写者、B为读者，第四角色C为第二读者。
  按下文创建角色网络，exec入口为每个worker创建PID/mount namespace；工具核验同一boot/kernel内各角色network/PID/mount namespace不同。
  这是节点隔离/真实TCP验收，不是跨VM、宿主故障隔离或VM断电验收。
- 可选SSH多VM仍支持；独立guest的boot/machine/可用UUID须能消歧，克隆machine-id可相同。
  不修改机器身份来通过测试；本轮真实验收只覆盖单VM/namespace，不声称SSH跨VM已通过。
- 测试shell和namespace入口清除HTTP(S)/ALL_PROXY的大小写变量，避免内网健康检查被代理转发；具体命令见步骤4。
- 显式选择 owner/other 的非 root 数字 UID/GID，不自动创建用户。运行文件操作在独立降权进程中进行。
- 多 VM 预先提供 SSH 信任/认证、guest 地址互通及专用目录；不接受交互认证，不关闭主机密钥校验。

默认使用local-file Meta、真实双向证书认证、OwnerFs本地egress bind/远端FUSE、DFS NodeReplicated R1。
`auth_mode`默认`"mtls"`，Plain必须显式配置。数据持续加密以有效
`tls_encryption_enabled`配置为准；证书认证不代表正文持续加密。
实际解析配置保留在每例证据中，不为说明文字调整运行模式。
S3、etcd、Redis、RDMA、VM 断电、HA、长稳和性能不在这些基础集合的验收范围。

OwnerFs A的精确bind挂载检查失败时，fixture会追加`ownerfs.bind_diagnostic`记录：
在同一worker私有mount namespace、匹配所有权token的新临时目录中，逐步探测
`open_tree`、带NOSUID/NODEV及MS_PRIVATE的`mount_setattr`、`move_mount`。
若私有传播策略失败，另测不带MS_PRIVATE的控制组，仅用于区分失败条件，不是产品回退或通过依据。
若仅缺少`mount_setattr`，诊断按产品路径继续`move_mount`和旧接口补属性，
比较被覆盖的原target fd与已附着的tree fd；控制组只修改本次bind的挂载属性，不改变业务结果。
探针关闭fd后正常卸载，只清理自己的目录；清理失败保留目录并由原worker残留检查拦截。
无论探针成功或失败，原OwnerFs拓扑失败都保留；它不改变任何业务断言。环境记录同时保存实际内核版本。
真实OwnerFs bind还须有NOSUID、NODEV和private传播属性；有挂载但策略不符同样失败。
Linux5.10兼容修复由[MR !126](https://gitcode.com/openJiuwen/agent-dx/merge_requests/126)独立交付：
根据#75诊断，对已附着tree应用/回滚旧接口策略，并用MS_BIND限制remount。
本CI0/CI1接线不包含该生产修复；此内核运行OwnerFs须选择已包含修复的候选（如以下#223），或待其合入后重新出包。
Base #223（产品commit `00f1695b`）完成Linux编译、AFS2058项测试通过／58项ignored，
Full #76用同一新包和原5项业务断言通过；拓扑同时强制检查上述挂载策略。
旧失败与探针对照、组件功能和公共SDK产品结果分开记录，详见[原总规范第四步](../../docs/testing/test-strategy.md#step-4)。

## 输入准备

复制 `fixtures/singlevm.example.json`、`namespaces-3.example.json` 或 `namespaces-4.example.json`
到仓外，替换地址、SSH alias/可选 `ssh_config`、已有专用 `base` 目录及 UID/GID。
示例中的 `192.0.2.*` 为文档地址，不能直接执行。`base` 须简短，产品 UDS 路径必须小于108字节。
程序使用新的 run-ID/短 case 摘要子目录，拒绝覆盖已有运行目录。

namespace示例的 `transport=exec` 使用标准Linux字面argv：`sudo -n env -u HTTP_PROXY -u HTTPS_PROXY -u ALL_PROXY -u http_proxy -u https_proxy -u all_proxy ip netns exec afst-m unshare --mount --propagation private --pid --fork --mount-proc --`。
M/A/B/C分别使用`afst-m/a/b/c`。`run.py`不创建网络；先按下节准备。已有受管环境也可自定义
`command_prefix`，但必须进入自己的实际角色，不能仅用不同host名称伪造隔离；仓内模板不依赖外部管理工具或本机路径。

单机控制端也可用 `transport=exec` 进入同一mgmt guest；M/A/B/C映射同一个host键和不同loopback地址。
`fixtures/matrix.example.json` 引用一份local和一份cluster环境；相对路径按matrix文件目录解析，
用于在同一公共VM上顺序运行两类集合。可选真实SSH多VM沿用 `multivm-3/4.example.json`。

`kind=hybrid`（`fixtures/hybrid-3.example.json`）用于角色跨越至少两个Linux内核、且同一内核上可有多个角色的拓扑，
例如写者在一台主机、读者在另一台。校验规则：至少两个不同boot；同一boot内各角色的network/PID/mount namespace互异，
且只报告一个机器身份；不同boot须能用machine-id或VM UUID区分。只有一个内核时应使用`namespaces`，不能用hybrid代替。
SSH角色可设 `remote_prefix`（字面argv），在远端worker之前执行，用于进入该主机上自己已拥有的角色（如受管节点的namespace与cgroup）；
它与worker命令一起整体引用，不经远端shell二次拆分。
任一host可设 `artifact_dir`（该主机上的绝对目录）：产品二进制已预置在该主机时，worker在本机复制到运行目录，
再对复制结果计算SHA-256并与`artifact-identity.json`比对，不一致即BLOCKED；未设置时仍由控制端经通道传输。
适用于控制端离角色主机较远、上行较慢的场景，不改变身份核验规则。

## 从普通Linux VM准备环境

以下是第二、三步共用的环境操作说明；五步原则仍以[原总规范](../../docs/testing/test-strategy.md)为准。
**在专用Linux VM内执行全部命令**，先进入仓库根目录。宿主机可以是macOS、Windows或Linux；
虚拟化软件不限，VM由使用者自行创建。参考本轮已验证的Ubuntu 24.04 ARM64环境，建议4 vCPU、4 GiB内存，
测试数据盘预留至少8 GiB可用空间；这不是性能基准配置。x86_64须配套同架构产物，本轮未验证该架构。
代码在每个base检查至少1 GiB，但全套累计保留传输副本，不能把该下限当成总磁盘预算。编译空间另外准备。

### 1. 安装依赖并检查VM能力

在新Ubuntu 24.04 VM中安装以下发行版软件包；其它发行版提供等价命令即可，未逐一验证。
安装是执行者明确进行的环境准备，测试入口不会自动修改系统。

```sh
sudo apt-get update
sudo apt-get install -y python3 openssl util-linux fuse3 iproute2 procps kmod ca-certificates sudo coreutils
# 已有设备时不重新加载模块；失败则先处理VM内核/FUSE支持，不能跳过必需例
if ! test -c /dev/fuse; then sudo modprobe fuse; fi
test -c /dev/fuse
sudo -n true
python3 --version
findmnt -n -o FSTYPE -T /var/tmp
df -h /var/tmp
sudo unshare --mount --propagation private --pid --fork --mount-proc --   python3 -c 'import os; print("namespace probe PID", os.getpid())'
```

Python须3.10+；最后应打印PID 1。`sudo -n true`失败时，以root在专用VM内运行，或由VM维护者预先配置合适的免交互授权；
本说明不自动写sudoers。仅执行`sudo -v`不保证后续长时间运行一直有免交互权限。
`/var/tmp`必须是原生ext4；若不是，选择已有ext4数据盘上的短路径，勿把Mac共享目录、OverlayFS或/tmpfs作为数据盘。
没有ext4盘时，先用虚拟化平台给VM添加数据盘，由环境维护者完成分区、格式化和挂载；这里不提供自动选盘/格式化命令。
不要为通过测试全局放宽`/dev/fuse`权限或修改`fuse.conf`。测试进程以root准备挂载，再以数字UID/GID验证文件操作。

### 2. 创建专用目录和四个namespace角色

第二步只需目录；第三步还需下述网络。为避免重复准备，本例一次建齐，两套测试顺序运行。
以下变量在后续步骤继续使用；路径属于当前VM，可替换，不是开发者电脑上的固定路径。

```sh
export AFS_DATA=/var/tmp/afst
export AFS_INPUT="$HOME/afs-test-inputs"
mkdir -p "$AFS_INPUT/env"
# 以下脚本有冲突即退出；失败后保留已建资源供检查，不会删除已有同名资源
sudo env AFS_DATA="$AFS_DATA" bash <<'SH'
set -euo pipefail
case "$AFS_DATA" in /|*[!a-zA-Z0-9_./-]*|*..*) echo '需要安全的专用绝对短路径' >&2; exit 1;; esac
[[ "$AFS_DATA" == /* && ${#AFS_DATA} -le 24 ]]
[[ ! -e "$AFS_DATA" ]]
[[ "$(findmnt -n -o FSTYPE -T "$(dirname "$AFS_DATA")")" == ext4 ]]
for role in m a b c; do
  [[ ! -e "/run/netns/afst-$role" ]]
  if ip link show "afst-${role}0" >/dev/null 2>&1; then echo 'veth名称冲突' >&2; exit 1; fi
done
if ip link show afst-br0 >/dev/null 2>&1; then echo 'bridge名称冲突' >&2; exit 1; fi
mkdir -m 0755 -- "$AFS_DATA"
printf '%s\n' "$AFS_DATA" > "$AFS_DATA/.afs-environment-owner"
for role in local m a b c; do mkdir -m 0755 -- "$AFS_DATA/$role"; done
ip link add afst-br0 type bridge
ip link set afst-br0 alias "afs-tests:$AFS_DATA"
ip link set afst-br0 up
for pair in m:10 a:20 b:21 c:22; do
  role=${pair%:*}; last=${pair#*:}
  ip netns add "afst-$role"
  ip netns exec "afst-$role" readlink /proc/self/ns/net > "$AFS_DATA/.net-$role"
  ip link add "afst-${role}0" type veth peer name eth0 netns "afst-$role"
  ip link set "afst-${role}0" master afst-br0
  ip link set "afst-${role}0" up
  ip -n "afst-$role" address add "10.203.0.$last/24" dev eth0
  ip -n "afst-$role" link set lo up
  ip -n "afst-$role" link set eth0 up
done
SH
```

bridge不配置VM地址、不接物理网卡；角色只在内部二层网络互通，无默认路由、NAT或互联网出口。
因此不改VM现有路由、IP转发、全局防火墙或管理网卡。M=`10.203.0.10`、A=`.20`、B=`.21`、C=`.22`；
该网段只配置在新建的独立netns内，若使用者另接网络则须自己核对冲突。
每次exec通过`unshare --pid --fork --mount-proc`新建PID视图，worker再用私有mount namespace准备FUSE；
不需要预启动长期keeper。角色共享VM内核和根文件系统，base目录各自不同，不能作为安全租户隔离或VM故障隔离结论。
第三步三角色集合不用C；此处统一建四角色，便于运行完整基础集合。

### 3. 生成本机环境配置

仓库示例都可复制编辑；下面生成与刚才目录匹配的配置，并显式选择两组不同的非root数字UID/GID。
无需创建同名Linux用户；已有实际业务目录不得作为base。不要使用自己的登录UID作为权限隔离测试的默认身份。

```sh
python3 - <<'PYENV'
import json, os
from pathlib import Path
src = Path('afs/tests/fixtures')
out = Path(os.environ['AFS_INPUT']) / 'env'
base = Path(os.environ['AFS_DATA'])
for filename in ('singlevm', 'namespaces-3', 'namespaces-4'):
    config = json.loads((src / (filename + '.example.json')).read_text())
    config.update(uid=10001, gid=10001, other_uid=10002, other_gid=10002)
    for host, settings in config['hosts'].items():
        settings['base'] = str(base / ('local' if filename == 'singlevm' else host.removeprefix('ns-')))
    (out / (filename + '.json')).write_text(json.dumps(config, indent=2) + '\n')
(out / 'matrix.json').write_text(json.dumps({
    'kind': 'matrix', 'environments': {'local': 'singlevm.json', 'cluster': 'namespaces-4.json'}
}, indent=2) + '\n')
PYENV
```

`command_prefix`只使用标准系统命令，没有session文件或外部环境工具。模板的`sudo`要求与第1步相同。
从macOS编排属于可选自定义接入；这份通用流程直接在VM内运行Python，不要求电脑能访问角色私网地址。

### 4. 放入产物，预检并运行

将同架构`afs-meta`、`afs-node`和显式选择的`fuse_contract`测试ELF放进`$AFS_INPUT/bin/`，
连同实际构建身份填写的`artifact-identity.json`。构建方式和清单字段见下一节；已拿到包时不要求VM装Rust工具链。
原始包应在仓外保留一份；测试入口会校验SHA并复制到专用数据目录，不直接修改原件。
测试shell先清除以下代理变量（只影响当前shell及其子进程），namespace模板也在sudo后再次清除，
防止内网健康检查被转发到隔离网络外的代理。安装/下载阶段如需代理，在另一终端使用原配置；测试不修改全局代理设置。

```sh
unset HTTP_PROXY HTTPS_PROXY ALL_PROXY http_proxy https_proxy all_proxy
python3 afs/tests/run.py check-env --suite all-basic \
  --env "$AFS_INPUT/env/matrix.json" --binary-dir "$AFS_INPUT/bin"
# 每次使用新的结果目录；也可按后文分别运行local-basic或cluster-basic
python3 afs/tests/run.py run --suite all-basic \
  --env "$AFS_INPUT/env/matrix.json" --binary-dir "$AFS_INPUT/bin" \
  --work-root "$AFS_INPUT/results/run-$(date -u +%Y%m%dT%H%M%SZ)"
```

READY只代表预检满足，实际PASS看本次结果；退出2/BLOCKED须补环境或输入，不能当作通过。
完整基础集合为单机14＋namespace9，不包含`--all`的可选扩展合同。

### 5. 导出证据，再回收自己的环境

先查看结果及每case的`cleanup.json`、`waits.json`，处理未确认退出/卸载；不要把网络删除当作进程正常退出的证明。
把`$AFS_INPUT`的结果、输入身份和`$AFS_DATA`内要保留的原始日志/失败现场导出到仓外，按清单/大小/SHA核对完整。
下面只回收本次创建的网络，不自动删数据；若环境搭建中途失败，按保留的`.net-*`逐项核对实际已建资源后手动回收。

```sh
sudo env AFS_DATA="$AFS_DATA" bash <<'SH'
set -euo pipefail
[[ "$(cat "$AFS_DATA/.afs-environment-owner")" == "$AFS_DATA" ]]
for role in m a b c; do
  [[ "$(cat "$AFS_DATA/.net-$role")" == "$(ip netns exec "afst-$role" readlink /proc/self/ns/net)" ]]
  [[ -z "$(ip netns pids "afst-$role")" ]] || { echo "afst-$role仍有进程，先正常停止" >&2; exit 1; }
done
ip -j link show afst-br0 | python3 -c 'import json,os,sys; assert json.load(sys.stdin)[0].get("ifalias") == "afs-tests:" + os.environ["AFS_DATA"]'
for role in m a b c; do ip netns del "afst-$role"; done
ip link del afst-br0
SH
# 确认仅剩自己的已停止数据目录、无子挂载，且证据已导出核验后，再删除$AFS_DATA。
# 保留输入原件和必要原始失败；不删公共缓存或他人的目录。
```

用`ip netns list`、`ip link show afst-br0`检查上述名字已消失；检查所有`$AFS_DATA`路径没有残留挂载后，
再由执行者删除自己的临时数据并记录前后`du -sh`。输入、结果、数据盘、VM生命周期分别管理；
只有本次独占VM且不再需要时才关闭/删除VM。不要在共享环境执行`ip -all netns delete`、全局kill、lazy卸载或磁盘prune。

初版通用setup/PYENV、预检与20项基础用例曾在Ubuntu 24.04 ARM64 Linux环境实测通过；
该历史记录不包含后来新增的缓存复用、热缓存权限与远端目录句柄回收（`ownerfs.basic.remote_dir_close_fd`）三项，当前注册基础集合为23项（`local-basic` 14 项＋`cluster-manyread` 9 项）。
代理继承导致的初次失败已保留，清除代理后完整重跑通过。该验证是在已有VM内按本文准备新namespace，
不表示从空白镜像安装软件包、所有架构/虚拟化平台均已逐项验收。

这套方法使用发行版标准的[unshare](https://man7.org/linux/man-pages/man1/unshare.1.html)与
[ip netns](https://man7.org/linux/man-pages/man8/ip-netns.8.html)能力。本轮通用步骤的Linux验证结果与范围见原总规范，
不把已验证的受管VM接入自动等同于所有发行版和虚拟化平台都已验证。

## 产品和测试ELF来源

产品继续通过已有 Linux 构建流程提供，例如：

```sh
ADX_WITH_AFS=1 cargo build --locked --release -p afs --bins -j 2
cargo test --locked -p afs --test fuse_contract --no-run --message-format=json -j 2
```

从第二条命令的 Cargo `compiler-artifact` JSON 读取 `target.name=fuse_contract` 的
`executable`，把该 ELF 作为输入目录的 `fuse_contract`；不要用不确定的 target 通配符误选旧文件。
同目录放 `artifact-identity.json`，从实际构建记录填写，不以当前 HEAD 冒充旧二进制的来源：

```json
{
  "commit": "0000000000000000000000000000000000000000",
  "source_input_sha256": "0000000000000000000000000000000000000000000000000000000000000000",
  "binaries": {
    "afs-meta": "实际afs-meta的SHA256",
    "afs-node": "实际afs-node的SHA256"
  },
  "test_elf": {"sha256": "实际fuse_contract的SHA256"}
}
```

上述零值/中文均为占位，须替换。也支持已有冻结构建清单的 `compiled_source_logical`
源摘要字段。产品 SHA、测试 ELF SHA 在执行和传输时重新核对；清单用于输入一致性，不能代替真实构建证据。
产品与测试可有独立来源，结果分别记录；不能把旧测试 ELF 的通过升级为当前测试源码已编译通过。

## 选择与执行

```sh
# 列举所有用例，无产品副作用
python3 afs/tests/run.py list
# 仅检查所选能力，不创建正式运行目录、不安装依赖或启动产品
python3 afs/tests/run.py check-env --suite local-basic \
  --env /absolute/singlevm.json --binary-dir /absolute/bin
# 单 VM 全套
python3 afs/tests/run.py run --suite local-basic \
  --env /absolute/singlevm.json --binary-dir /absolute/bin --work-root /absolute/new-results
# 三角色namespace全套；四角色换cluster-manyread与四角色环境文件
python3 afs/tests/run.py run --suite cluster-basic \
  --env /absolute/namespaces-3.json --binary-dir /absolute/bin --work-root /absolute/new-results
# 精确 case / 通配符 / 多个选择器并集（按ID去重）
python3 afs/tests/run.py run --case ownerfs.basic.read_write \
  --env /absolute/singlevm.json --binary-dir /absolute/bin --work-root /absolute/new-results
python3 afs/tests/run.py run --case 'ownerfs.basic.*' --case 'dfs.basic.*' \
  --env /absolute/singlevm.json --binary-dir /absolute/bin --work-root /absolute/new-results
```

`--all`、`--suite`、`--case` 互斥，重复 `--case` 除外。任何零匹配报错，不输出0例PASS。
`run`不写选择器默认 `local-basic`；`list`不写选择器则列出全部。
`--all`表示所有已登记用例（含可选交叉验证），不能静默过滤缺环境/输入项。
`--suite all-basic --env /absolute/matrix.json` 一次运行local-basic和四角色cluster基础集合，
不包含可选旧ELF交叉验证；matrix缺任何已选环境则BLOCKED。也可分别运行两个集合。
`ownerfs.*`同时匹配单机/cluster例，单机定位请用 `ownerfs.basic.*` 等。
默认每例预算600秒，`--case-timeout`允许60–3600秒，是超时保护，不是性能判据。

## 真实断言与集合

- `local-basic`：OwnerFs/DFS 启动和真实挂载，基本文件/目录/错误，OwnerFs双向读写及远端目录句柄回收（1000轮），
  非root/setid，DFS一写两读/版本/权限，正常停启恢复，FUSE顺序/真实DFS缓存及busy拒绝、正常清理。
- `cluster-basic`：M/A/B独立namespace节点，OwnerFs跨节点读写/命名空间/旧FD/单Home/EXDEV/权限，
  DFS R1跨机发布/读回/新鲜度，Meta/Home正常进程重启及逐机清理。
- `cluster-manyread`：上述全部，再验证独立C读者。三角色结果不冒称四角色通过。
- `all-basic`：local-basic＋cluster-manyread，共用matrix环境，完整结果包含LB01–08与MV01–08。
  MV是沿用的验收组编号，实际拓扑以每case的kind/namespace证据为准，不表示多VM通过。
- `local-extended`：单VM执行额外OwnerFs对象身份/根创建竞争断言，供多机逻辑的本机定向诊断；不属于默认基础集合。
- `s0-semantics`：DFS文件语义特征测试（A写，B/C经各自Node与FUSE读），断言**当前**行为：
  提交后新OPEN可见、已打开读者固定在open时的版本（决策4a，S1a-6起），新OPEN才看到新版本、
  unlink 并复用原名后旧 FD 仍读到原正文、close 后他人 stat 看到新长度和 mtime、
  fsync 和 fdatasync 分别在写端关闭前由对端读回、
  文件锁不跨节点互斥（决策11本轮不支持）。按决策改变的断言在对应重构步骤中同步更新；不属于默认基础集合。
- `posix-boundary`：DFS 的 POSIX 支持边界（R20），每项断言应用经真实内核挂载看到的结果，清单与归类见
  [AFS DFS 的 POSIX 支持边界](../../docs/architecture/afs-posix-boundary.md)；不属于默认基础集合。
- `local-fault`：DFS 故障场景（39 个）：GC 参与者失联、S3 回收、坏副本上报与不交付、擦盘或第三节点
  上的修复、R20 rename/追加、R76 写接纳、R75 长时间直读、R72 大目录、满盘 ENOSPC、R83 关闭后立即 rename、R82 新集群
  owner 读、Q08 巡检中重启、R12 副本被杀或挂起时的降级写、R18 SDK 客户端崩溃、S4-9 S3 删除者失联或卡住、S4-10 潜伏
  坏副本、R81 固定版本读者、S4-16 巡检、R16 Meta 在 Redis／etcd 上被杀、被 fence、后端丢失（判定见
  `faults/meta_backend_judge.py`）、R94 读者跨本机提交与他机提交后在 GC 下仍读到推进后的版本（写者正常关闭；写者未关而写租约
  失效），以及 R84 的 strict 副本失联和本地暂存盘满，检查截止时间、后台日志上限和原文件恢复。套件负责准入和制品校验。
  每个用例由 `faults/harness.sh` 在本机为 Meta 与各 Node 建立独立网络命名空间，仅对本次临时桥增加 FORWARD 放行并在结束时删除，按节点 IP 生成证书和授权名单，由 `faults/` 中的阶段脚本
  注入故障并判定；这是"复用 `Cluster`"原则的例外，因为 kill -9、擦盘、改坏副本、满盘、冻结 S3 连接不在 `Cluster`
  的能力内。需要 root；S3、Redis、etcd 场景需在环境文件写 `"fault_tools": {"minio", "redis_server", "redis_cli",
  "etcd"}` 的路径，缺失即 BLOCKED。单个用例最长约 25 分钟，运行时加 `--case-timeout 1800`。不属于默认基础集合。

### 按场景选择跨节点和恢复测试

本地组件在一个 worker 的挂载命名空间中共享挂载视图。各角色使用独立的网络命名空间、不同的非回环 IP，REST 保持回环监听。环境需提供 iproute2 的 `ip`、util-linux 的 `nsenter` 和 `unshare`，并支持私有网络命名空间、bridge 和 veth。`local-fault` 由故障脚本管理角色网络。

使用现有 `check-env` 和 `run`，两次传入同一组 `--case` 或 `--suite` 以及相同环境和制品。用例的失败条件见[用例 Prompt](../../docs/testing/afs-case-prompts.md)。

- `cluster-ownerfs-special` 使用独立 M/A/B namespace。工作区代次用例需要角色私有的挂载命名空间和挂载权限；Watch 用例在独占 local-file Meta 上推进历史水位。
- `cluster-cache` 在 B 上启用有界原生读缓存。 `cluster-sdk` 需要与当前产品一同冻结并在 manifest 中绑定摘要的 `afs-bench`。
- `cluster-performance` 要求 `--allow-performance` 和环境中的 `performance`，如 `{"bytes":16777216,"request_bytes":1048576}`。比较首读和重复读时，区分首个客户端请求与物理冷盘。耗时是观测值。
- `dfs.fault.proxy_writer_owner_crash` 由 C 接管。 `dfs.fault.proxy_writer_same_node_reopen` 在 B 仍有旧代理 FD 时尝试重新打开。保留该阶段原始失败，再单列关闭旧 FD 后的诊断结果。
- `--case 'dfs.fault.recover_*'` 选择 Redis、etcd 各自与双副本和 S3 的组合。沿用 `fault_tools`。S3 还需本机 Python 能导入 boto3，作用域限于故障驱动创建的独立 MinIO 桶。

环境变量 `AFS_E2E_META_STORE_TOML` 让每个 case 的 Meta 改用 Redis／etcd 操作日志：值是 Meta 存储的 TOML 行
（`\n` 分隔），其中的 `{unique}` 在每个集群生成一次，使每个 case 用自己的空 key 前缀。例如
`meta_store = "redis"\nmeta_redis_url = "redis://127.0.0.1:6381/"\nmeta_store_prefix = "afs/e2e-{unique}"`。
服务需事先启动（Redis 须 `appendonly yes`、`appendfsync always`、`noeviction`）。未设置时仍是 `local-file`。

DFS远端路径记录新鲜读者的内容/长度/哈希和 `peer_read_ranges` RPC调用增量。
RPC计数本身包含失败，不等于服务端成功；必须结合新鲜读者、内容正确、无外部后端来解释。
受控backend的Rust内核选择器使用 `--exact --ignored`，先核验该test，再要求实际1 passed。
受控backend的内核合同与真实DFS结果分别记录。真实DFS缓存例仅在同VM A/B双挂载下执行，
由Python直接运行非root、16MiB、H1/H2/H3、同inode新版本/旧fd尾部/新OPEN拒绝与恢复、完整SHA/EOF及B READ计数，
自有FUSE BDI readahead=0并在结束后恢复。原Rust同语义版本留在local-extended作可选交叉验证；
缺其精确selector明确BLOCKED，不影响独立Python合同的结果，不能把Python结果记成该Rust ELF通过。

## 结果和安全回收

根目录有 `identity.json`、`environment.json`、`result.json`、`waits.json`、`cleanup.json`；
每case保留各自身份/配置/断言/日志和退出、清理证据。配置文件只有生成私钥路径，不导出私钥内容；
完成回收后删除控制端临时CA/私钥，失败且资源未确认时保留本轮私有目录以便处理。
Home/Meta重启允许有界30秒会话/缓存收敛，记录全部暂态错误，不重试内容损坏。
根创建竞争验证恰有一个成功和唯一实际Home，保留失败竞争者errno；该项不替代POSIX错误码专项。

- 退出0：本次**声明范围**实际PASS；case/glob结果为partial，不能写成完整基础集合通过。
- 退出1：断言失败、超时、中断或清理失败。原始错误与随后清理错误均保留。
- 退出2：环境/输入BLOCKED。未知selector为参数错误，同样不等于通过。
- 每例先正常停止全部Node、确认真实wait，再停Meta；检查私有namespace新增挂载、进程和监听。
  Node非零退出但已确认停止不会导致Meta被遗留；Node/SSH失联、停止未知则保留Meta并报告未确认。
  不用强制kill/lazy卸载伪造正常成功，不终止未知进程。
- SSH worker是本轮父进程，保存真实子进程退出码；连接断开不宣称清理完成。
  超时/中断后的迟到RPC回复不能被误当成cleanup回复。
- 失败后只有确认清理完成才继续下一例；环境阻塞或清理不明后，其余选中项标NOT_RUN。

运行数据和输入传输副本保留在本轮专用guest目录供取证。导出并核对日志/配置/结果及失败记录后，
执行者按工作区规则清理本轮已停进程、无挂载目录，不删除共享缓存、他人任务或唯一故障现场。

## 用例组织与后续添加规则

本README是AFS组件测试的使用和扩展总入口；测试分层、Buildkite和完整ADX产品行为仍遵循
[五步总规范](../../docs/testing/test-strategy.md)。当前23项是第二/三步的**基础集合**，不是AFS全量覆盖。
`--all`仅表示全部已登记case，不能据此宣称功能、兼容性、故障、长稳和性能均已覆盖。
当前列表以`python3 afs/tests/run.py list`为准，覆盖缺口和优先级记入总规范，不另建一份平行清单。
按同一用例 ID 查询业务断言、短 Prompt、选集和实跑证据见 [AFS 测试用例与编写 Prompt](../../docs/testing/afs-case-prompts.md)。
改动 AFS 的阶段门禁除 `local-basic`、`s0-semantics` 外至少加跑 `local-resources`，并跑全部 9 个 AFS crate 的 Cargo 测试（不只主 crate）；只跑基础集合曾让两处失败漏过两个开发阶段。

### 目录各负责什么

| 位置 | 放什么 | 添加时的原则 |
| --- | --- | --- |
| `suites/ownerfs/`、`suites/dfs/`、`suites/fuse/`、`suites/cluster/` | 对应能力的用例；`test_*.py`导出`CASES` | 按被测能力归类，环境由标签/配置声明；不要为本机和namespace各复制一份相同断言 |
| `suites/operations.py`或同能力目录中的普通Python模块 | 多个用例共用的业务操作/断言 | 至少有真实复用需求再提取；普通辅助模块不必叫`test_*.py` |
| `faults/` | `local-fault` 的短时集群驱动 `harness.sh` 与各场景阶段脚本、探针 | 每个阶段脚本自带判据（失败即非零退出），由 `suites/dfs/test_faults.py` 登记；新场景复用 `harness.sh` |
| `fixtures/` | 环境接入、角色、配置/TLS、生命周期、传输、取证与清理 | 普通新case复用现有`Cluster`；新增环境能力才改fixture，不在case内复制部署或强制清理逻辑 |
| `runner_tests/` | 选择、协议、环境拒绝和清理规则的工具合同 | 工具逻辑改变才补对应测试；它们不替代真实产品用例 |
| 原有`*_contract.rs` | Rust组件/内核合同 | 原位维护，通过显式测试ELF调用；不拷贝Rust断言到另一套假实现 |
| `build/e2e/` | ADX安装、部署、SDK及产品全链路场景 | 按第四/五步融合公共体系，不放进AFS组件目录冒充完整产品验证 |

### 最小示例：新增一个OwnerFs截断用例

例如新增`suites/ownerfs/test_truncate.py`，内容如下。**这是添加方法示例，尚未登记为本轮已实现/已验证用例**；
真正加入前须在Linux实跑。用例函数只负责业务断言，入口已完成`prepare()`，结束后统一执行`cleanup()`。

```python
from fixtures.common import Case


def truncate_tail(cluster):
    name = 'truncate.bin'
    cluster.write('A', name, b'abcdef')
    cluster.python(
        'A',
        'with open(sys.argv[1], "r+b") as f:\n'
        '    f.truncate(3)\n'
        '    f.flush()\n'
        '    os.fsync(f.fileno())',
        cluster.workspace('A') + '/' + name,
    )
    cluster.read('A', name, b'abc')
    cluster.read('B', name, b'abc')


CASES = (
    Case(
        id='ownerfs.basic.truncate_tail',
        tags=('local-extended',),
        mode='ownerfs',
        groups=(),
        function=truncate_tail,
    ),
)
```

| 注册字段 | 规则 |
| --- | --- |
| `id` | 全仓AFS registry内唯一且稳定，用`能力.主题.行为`；例如`ownerfs.basic.truncate_tail`。目录/文件名不是命令行ID；重复ID会拒绝运行 |
| `tags` | 决定所选集合/环境；`local-*`用于单VM，`cluster-*`用于隔离角色。普通新case先登记适用扩展集合，不自动扩大必需基础集合 |
| `mode` | 当前fixture支持`ownerfs`或`dfs`，决定实际部署。FUSE内核合同也要明确所需产品模式；新增模式需实现和验证fixture |
| `groups` | 对应总规范已定义的LB/MV验收要求，可为空或贡献多个要求；这些是行为覆盖编号，不是case序号，不为凑齐覆盖随意填写 |
| `function` | 接收一个已准备好的`Cluster`，通过角色API执行真实操作、校验内容/权限/错误并留证据；正常返回才表示断言通过 |
| `rust` | 默认false；设为true会要求可追溯的测试ELF输入。函数仍须精确选择测试并核验实际运行计数，不能仅检查ELF存在 |

`run.py`递归发现`suites/**/test_*.py`并读取`CASES`，不会自动发现文件中的任意`test_*`函数；
普通新case不需要修改入口。导入时只定义函数和注册信息，不启动进程、不挂载、不访问测试环境。
单机与cluster集合不能混贴到同一个Case：如需复用，分别注册两个稳定ID，共用同一个业务函数。
`matrix`模式按是否含`local-*`标签分派，没有该标签的case进入cluster环境；因此新增单机集合仍使用`local-`前缀，避免被分到错误环境。

### 添加后怎么验证、怎么进入集合

```sh
# 在仓库根目录检查新ID确实被发现，且只选中预期用例
python3 afs/tests/run.py list --case ownerfs.basic.truncate_tail
# 按前面的通用说明准备环境/输入并清除代理，再显式执行
python3 afs/tests/run.py check-env --case ownerfs.basic.truncate_tail \
  --env /absolute/singlevm.json --binary-dir /absolute/bin
python3 afs/tests/run.py run --case ownerfs.basic.truncate_tail \
  --env /absolute/singlevm.json --binary-dir /absolute/bin --work-root /absolute/new-case-results
```

- 断言必须检查可观察结果：内容/长度/哈希、权限或精确错误，以及必要的实际数据路径；服务Ready、命令退出0或仅有日志不够。
  使用`cluster.record()`保留关键观测；共享操作优先使用`write/read/python/command`等角色API，避免访问控制端本地路径冒充远端文件系统。
- 环境能力不满足应显式`Blocked`并写清原因，真实功能不符用断言/异常失败；不得catch后返回成功。
  新增设备/后端/拓扑等能力要求时，先完善预检和fixture，再登记依赖它的case，不在用例里偷偷安装环境或改全局配置。
- 不自行强杀进程、lazy卸载、删除他人目录或绕开统一清理。新增FD/辅助进程/挂载须纳入生命周期与实际退出证据，
  正常/失败/中断都能收尾；检查`result.json`、`cleanup.json`、`waits.json`，保留失败记录。
- 提交Python改动前按根规范运行`make python-check PYTHON_CHECK_BASE=<已更新的目标分支ref>`，然后运行受影响测试；本地预检不等于远端CodeCheck通过。
- 定向case通过只证明该项，结果为partial；随后在所需单机/namespace环境跑受影响集合。
  修改调度/清理/环境逻辑时再跑Linux工具合同；真实FUSE行为必须在Linux验收。
- 基础集合要求短、确定、可正常回收，拦截常见回归；新case进入`local-basic`、`cluster-basic`、`cluster-manyread`须明确必要性、环境和时间预算并更新总规范。
  `cluster-basic`的必需行为也要登记`cluster-manyread`，后者再包含C读者扩展；`all-basic`由`local-basic`和`cluster-manyread`自动归集。
- 普通扩展case的标签可直接由`--suite`选取；新增正式必需集合/验收组时，须同步`run.py`的required映射、工具合同、文档和实际完整运行证据。
  CI冒烟/Full标签及调用仍属第四步接线，不因添加case自动生效；长稳/精确性能也不因归入`--all`获得验收结论。

## 工具测试与当前验收状态

```sh
# Linux工具合同测试；不产生产品或多VM通过结论
python3 -m unittest discover -s afs/tests/runner_tests -v
```

代码提供local/受管namespace/可选SSH适配、matrix调度和全部基础集合；真实通过、旧冻结输入验证、当前源码构建阻塞以及缺少多VM环境
必须分别登记。当前运行记录见 [五步测试规范](../../docs/testing/test-strategy.md#step-2)，
AFS技术边界见 [测试合同](../../docs/testing/afs.md)。K8s组件定向入口与公共产品E2E分开，
默认冒烟/Full选集未因此扩大；SDK真实使用AFS、强制门禁和全量/长稳均不由此获得通过结论。

## 读写专项与性能资产

基础集合为23项（原20项及独立的缓存复用、热缓存权限、远端目录句柄回收三项）；以下是可选扩展，不自动进入Buildkite、基础冒烟或产品Full。
用例ID和实际profile以`run.py list`为准；本节只说明归属，不维护第二份独立注册表。

| 集合 | 当前行为范围 | 配置与边界 |
| --- | --- | --- |
| `local-write-special` / `cluster-write-special` | 跨fd覆盖/截断顺序；O_SYNC/O_DSYNC/close-only/并发append；有界接纳下同文件及独立文件fsync推进；`strict`下必需副本失败恢复与失败close退役；默认`degrade`下副本Node停止时写入成功、恢复后两份副本一致 | 各6项。显式64MiB前台额度；R2例只启动A/B两个Node并要求两个不同Node的持久副本。256MiB压力不冒充实测队列峰值、严格公平性或时延SLA |
| `local-read-special` / `cluster-read-special` | off/receiver两种CRC模式下的远端非对齐/跨块/EOF正确性；显式direct顺序读触发预取、seek/close后缓冲释放；cached首读/同fd/重开正确性及direct专用预取门控 | 各4项。不加强旧fd一致性。不把正向CRC测试记成损坏注入/坏副本恢复，也不把cached内容正确当作缓存驻留或零RPC证明 |
| `all-special` | 上述单机和隔离节点专项的并集 | 20项，使用matrix环境；不含性能，不替代`all-basic`或完整AFS验收 |
| `local-performance` | 顺序写交付/同步完成测量资产及远端读测量资产 | 两个测量入口，默认拒绝执行。不是受控基线比较或性能准入，不能用PASS代表性能无退化 |

### 用同一入口选择

```sh
python3 afs/tests/run.py list --suite all-special
python3 afs/tests/run.py check-env --suite all-special \
  --env /absolute/matrix.json --binary-dir /absolute/bin
python3 afs/tests/run.py run --suite all-special \
  --env /absolute/matrix.json --binary-dir /absolute/bin \
  --work-root /absolute/new-special-results
# 只定位一项；定向结果仍为partial。
python3 afs/tests/run.py run --case dfs.write.local.required_replica_recovery \
  --env /absolute/singlevm.json --binary-dir /absolute/bin \
  --work-root /absolute/new-recovery-results
```

`DfsProfile`只接受经过范围检查的副本数/Node数、前台额度、读CRC、原生open授权、
内核预读、B预取距离和keep_cache参数，不接受任意TOML或个人环境路径。
原基础用例不指定profile时仍用原R1/默认参数；有效产品配置保留在checks/config证据中。
单机与namespace用同一业务函数、分别注册稳定ID，仍由角色API执行，不把控制端文件访问当远端证据。

需要持有FD等待副本恢复的辅助进程通过fixture的`spawn_python`接管。
故障控制采用已登记Node的正常停止/恢复；辅助进程先于Node退休，实际wait状态保留。
取消辅助进程明确记`cancelled_helper`，不能冒充其业务成功；断言、超时、异常退出和清理错误均使本例失败。
这不提供SIGKILL、断电、独立宿主或完整多副本修复结论。

### 性能资产须单独显式执行

本次迁移只验证性能资产的发现、拒绝规则和小数据功能正确性，不执行新的性能对照。
源码见[测量工具说明](tools/README.md)。使用者以后执行前，先在专门的singlevm环境JSON中加入：

```json
{"performance": {"bytes": 1073741824, "request_bytes": 1048576}}
```

该片段不是完整环境配置。仅当明确安排性能工作时再显式使用：

```sh
python3 afs/tests/run.py list --suite local-performance
python3 afs/tests/run.py run --suite local-performance --allow-performance \
  --env /absolute/singlevm-performance.json --binary-dir /absolute/bin \
  --case-timeout 1800 --work-root /absolute/new-measurement-results
```

没有`--allow-performance`时，`run`和`check-env`在启动产品前返回BLOCKED，`--all`也不能隐式绕过。
没有固定数据量/请求粒度同样BLOCKED。结果逐项标`purpose=performance`及
`performance_acceptance=NOT_EVALUATED`：通过只表示负载完成且内容/账本有效，不判断加速或退化。
需要固定基线、交错顺序、资源/缓存资格和阈值的正式性能比较，继续按第五步复用公共受控性能能力。

原始cohort、旧源码/ELF、进度写盘/BPF等诊断证据仍留仓外。源码仓不提交实际环境JSON、
证书私钥、二进制、运行正文或大日志。历史批次成绩不转移到当前代码或不同计时口径。

### 业界通用benchmark（`bench-env`、`bench-dfs`）

`suites/bench/test_bench.py`用业界通用工具测量：fio（单机分层读写）、elbencho（多读者扇出，`--nosvcshare`
使每个读者读全量）、iperf3（同一次运行内的网络上界）。工具二进制不进仓库；在每个角色主机（或每种架构一次后复制）执行
`bash afs/tests/tools/bench-tools.sh /absolute/dest`，按锁定版本（fio 3.43、iperf3 3.16、elbencho 3.3-3）下载并核对SHA-256，
从源码编译fio与iperf3（iperf3不依赖共享库），放入官方静态elbencho，生成`manifest.json`并打印`tools`片段。
不安装进系统；离线时先把四个源码包放入`$BENCH_TOOLS_CACHE`。在环境JSON中声明绝对路径；未声明或数值非法即BLOCKED，不使用隐含默认值：

```json
{"bench": {"file_bytes": 1073741824, "block_bytes": [1048576, 4194304], "threads": [1, 4], "rounds": 5,
           "tools": {"fio": "/opt/bench/fio", "elbencho": "/opt/bench/elbencho", "iperf3": "/opt/bench/iperf3"}}}
```

| case | 角色 | 测什么 |
| --- | --- | --- |
| `bench.env.localfs` | A | 同一组fio场景直接作用于A的原生ext4目录：写（单作业、`end_fsync`）、冷读、热读，作为上界 |
| `bench.env.network` | A→B | iperf3 TCP吞吐，`threads`作为并发流数 |
| `bench.dfs.sequential` | A写、B读 | DFS写（单作业，DFS单写者）；B从未打开过该文件时的远端冷读；B立即重读 |
| `bench.dfs.fanout.many_readers` | A写、`bench.readers`个读者（B–E，默认2） | 各读者上的elbencho service读全量文件（同时到达，或按`fanout_arrival`错峰），A只协调 |

缓存层由证据确定，不由场景名确定。每轮使用新文件；冷读前对文件（本地）或所有Node的`state/`后端文件
（DFS）执行fdatasync与`POSIX_FADV_DONTNEED`，再用`tools/bench_probe.py`经mmap+mincore实测驻留量。
DFS后端分两类判定：`dfs/chunks/`下的正文驻留不得超过本轮文件大小的1%（不设页下限）；其余元数据（Node会改写的
catalog、epoch等）容许max(1%×元数据总量, 64页)。任一超限时再驱逐并复测一次，两次都入证据；元数据仍超限则该case失败并列出文件，
正文仍有驻留则该轮记为`remote_cold_unverified`而不是`remote_cold`。列出后、打开前已被Node GC回收的文件（ENOENT）按不存在、驻留0处理，不算探针错误，个数记为该角色的`enoent`（只在非0时出现）。默认配置（写者持有唯一副本）下写者节点须持有整个文件，否则视为后端布局不符，case失败。声明了副本或`dfs_local_copy`
（写者可能不持有全文）时，写入前先列出各Node已有的正文作为基线；驱逐后只把基线之外的chunk算作本轮文件，
每个chunk ID只计一次（`distinct_bytes`），其余拷贝记为`replica_bytes`，基线里的旧文件残留记为`stale_by_role`，都在`placement`中；
本轮chunk之和恰等于文件大小且同一chunk各拷贝大小一致时`coverage`为`verified`，否则为`unverified`，该轮记`remote_cold_unverified`；
没有任何新chunk时视为布局不符，case失败。产品不向框架暴露文件布局，故不核对逻辑区间（同一次写入的chunk ID各不相同）。
热读前要求文件驻留不少于99%且探针无错误，否则该轮记为`hot_unverified`。读者在冷读前只做按路径stat等待可见，不打开文件。
角色同处一个内核时（`namespaces`/singlevm），远端冷读记录`same_kernel=true`：后端页缓存与写者共享，
不能当作跨机冷读；跨机需`multivm`或`hybrid`拓扑。`bench.dfs.fanout.many_readers`要求各读者位于不同的host项
（每个读者在本机固定端口运行一个elbencho service），各读者在自己worker的私有mount namespace内把工作区bind到同一路径，
不要求各host的`base`相同；读者共用一个host项时BLOCKED。

`bench`段的可选验证输入（省略时即磁盘后端、默认配置、两个读者）：

| 键 | 含义 |
| --- | --- |
| `backend` | `disk`（默认）或`memory`。`memory`在各Node worker的私有mount namespace内把Node的`state/`挂成tmpfs（大小`memory_backend_bytes`，256MiB–64GiB），声明了`dfs_peer_cache`的角色另把`peer-cache`挂成tmpfs（`capacity_bytes`+64MiB），Node停止后、worker清理前卸载。chunk按声明驻留内存，不做后端驱逐，远端读层记为`remote_cold_memory_backend`（只表示读者从未打开该文件），不与磁盘的`remote_cold`合计；`bench.env.localfs`在内存后端下BLOCKED |
| `node_overrides` | 角色（`*`或A–E）到白名单设置（范围同产品）：`dfs_read_parallelism`（1–8）、`dfs_readahead_max_bytes`（0–32MiB）、`dfs_read_crc_mode`（`receiver`/`off`）、`dfs_read_pipeline.max_rpcs`（1–128）、`dfs_peer_cache.capacity_bytes`（目录由框架建在该角色运行目录下的`peer-cache`）、`dfs_read_cache_bytes`（0或4MiB+4KiB–1TiB）、`dfs_read_stripe_bytes`（64KiB的整数倍，64KiB–8MiB）、`dfs_source_cache_max_ms`（0–60000）、`dfs_read_cache_queue_bytes`（4MiB–1GiB）、`dfs_read_cache_partial_bytes`（0或4MiB–1GiB）、`dfs_source_single_ttl_ms`（0–60000）、`dfs_read_share_concurrent`（`true`/`false`）、`dfs_holder_ttl_ms`（50–5000）、`dfs_holder_wait_ms`（0–500）。后三项产品在加载配置时对每个Node都校验范围，但只在该角色开启读缓存（`dfs_read_cache_bytes`非0）时使用：未开读缓存时照样接受，但在`bench.node_overrides.<角色>`的`inert`中列出，表示该角色运行时会忽略这个键；最后三项（H2第二步的读者间并发共享）同样只在开读缓存时生效：共享只在`dfs_read_share_concurrent = true`且`dfs_read_cache_bytes`非0时运行，未开读缓存时三项都记为inert；开了读缓存但共享未开（缺省或`false`）时`dfs_holder_ttl_ms`与`dfs_holder_wait_ms`记为inert（等待预算只随持有者名单产生的读请求发出），`dfs_read_share_concurrent = false`本身照常计入。开了读缓存但该角色合并后的普通来源TTL `dfs_source_cache_max_ms`为0时（缺省为产品默认5000），Node完全不缓存来源元数据，`dfs_source_single_ttl_ms`同样记为inert；普通TTL大于0时显式的单源TTL `0`表示沿用普通期限，不算inert。判定都在合并`*`与角色设置之后进行。`bench.summary`的`node_overrides`与`variant_applied`、以及`V0`标签的判断都不计这些inert键（`dfs_read_cache_bytes`、`dfs_source_cache_max_ms`本身照常计入）。`dfs_source_single_ttl_ms`：开读缓存时，对候选来源中远端Node少于2个的chunk，来源元数据的有效期取"普通期限"与"发出查询时刻+该值"中较早者；普通期限为`dfs_source_cache_max_ms`与授权最早到期时间（减1秒安全余量）中较早者，所以非0值同样受普通TTL和授权剩余时间限制；设为0时沿用普通期限。同一角色（含`*`合并后）同时有`dfs_read_cache_bytes`与`dfs_peer_cache.*`时BLOCKED。写入Node配置后以`--print-config`核对，任一值未生效即失败，记为`bench.node_overrides.<角色>`（`declared`、`mismatches`、有inert键时另有`inert`）。`--print-config`输出的是产品加载、校验配置文件后的生效值，不代表运行时一定使用（见inert）；inert键同样逐项核对，产品不认识该键的旧二进制因此会被拒绝 |
| `dfs_desired_copies`、`dfs_sync_required_copies`、`dfs_local_copy` | 拓扑级副本设置，Meta与每个Node写入同一组值：desired 1–5（默认1），sync 1–desired（默认等于desired），`local_copy`为`required`（默认）/`preferred`/`none`；`dfs_min_distinct_nodes`取desired，`dfs_min_distinct_failure_domains`取1。都省略时沿用夹具默认（desired=sync=1、`required`）。desired超过该case启动的Node数时BLOCKED；各角色以`--print-config`核对，记为`bench.replication.<角色>` |
| `variant` | 变体标签（默认`V0`）；有作用于环境`roles`中Node的`node_overrides`或声明了副本设置时必须不是`V0`（只指向环境里没有的角色的override不算变体）。`bench.summary`记录`variant`、`backend`、该case集群实际生效的`node_overrides`、`variant_applied`、`replication`、`arrival` |
| `readers` | fan-out读者数1–4，依次为B、C、D、E；环境须为每个读者提供独立host项 |
| `fanout_arrival` | `{"mode": "together"}`（默认，所有读者同时读）或`{"mode": "stagger", "seed": "B", "gap_ms": 15000}`：种子读者（须是本次读者之一，读者≥2）先单独读完，等`gap_ms`（0–600000）后其余读者同时读。两段各记一行（`phase`为`seed`/`followers`，同时到达为`all`），汇总按`phase`分组；每段按自己的指标窗口记`phase_send`、`local_read`并单独定层名，followers段另记`prewarm`（种子在该段送出的字节`seed_sent_bytes`）；整轮的指标差值、字节核对、日志事件与OOM窗口记在最后一段（`evidence.scope = "whole_round"`） |
| `progress_interval_ms` | 可选，100–2000。设了就让elbencho按此间隔把各读者已读字节写入扩展live CSV（`--livecsv --livecsvex --liveint`），每段读记`result.reader_timing.progress`：各读者第一次有进度与读满全文件的采样时刻（`first_progress_ms`、`done_ms`，后者没有采样到读满时为`null`）、同一采样时刻最快与最慢读者的最大字节差（`max_lead_bytes`、`max_lead_at_ms`、`max_lead_fraction`，只用所有读者都在场的采样），以及各读者第一次有进度的时刻差（`first_progress_spread_ms`）；分辨率就是采样间隔。省略时不采样，elbencho参数只多`--svcelapsed` |
| `log_events` | 追加统计的Node日志事件（每项1–200字符的单行子串）；默认已含`dfs.read_cache_install_failed`、`dfs.read_cache_reconcile_retry`、`DFS peer read admission deadline exceeded`、`peer stayed busy` |

followers 段保留 seed 读后的缓存状态，层名为 `remote_post_seed`（内存后端为
`remote_post_seed_memory_backend`），仍按本段的读路径追加副本或归因后缀。
`evidence.backend_scope = "before_seed"` 表示后端证据采自 seed 开始前。

每轮另记：主机`/proc/vmstat`的`oom_kill`差值与`MemAvailable`（角色namespace看不到cgroup文件，按内核整体判断，任何OOM或读不到`oom_kill`都使该轮失败）；
除各工具窗口外，从写入前到最后一段读结束对Meta与所有Node的内核再记一次（`evidence.round_memory`），覆盖错峰间隔和种子为followers供数的窗口；
DFS远端读前后Meta与每个Node的`/metrics`差值（`evidence.metrics.<角色>`）：Node记读、peer、服务、准入、GC、缓存及`crc32c_read_bytes`相关计数，
写者A的部分另记为`evidence.writer_metrics`；Meta记`afs_meta_rpc_requests_total`中读源、读缓存、读者登记、持有者名单（`GetVersionHolders`、`ValidateHolderGrant`）与副本放置相关方法。
`evidence.send_check`核对各Node`afs_dfs_payload_bytes_total{direction="send",operation="read"}`差值之和、N·S（读者数×文件大小）与工具读到的字节。
只有每个Node在前后两次采集中都有同一组该计数且没有变小时（`metrics = "complete"`）才计算差值；序列缺失记`missing`、变小（重启）记`reset`，
并在`metrics_issues`中列出角色。写者A持有唯一副本（desired=1且`local_copy=required`）时三者必须相等，计数不完整也使该case失败；
读者可能持有本地副本时只记录不判定（`ok=null`）。此时读者侧证据为各读者`afs_dfs_crc32c_read_bytes_total{stage="range_receive"|"trusted_segments_receive"}`
的差值（`evidence.local_read`，未从peer收到的字节记为本地读）：送出之和小于N·S、两类计数都完整且读者确有本地读时，层名加后缀`_local_replica`
（如`remote_cold_local_replica`）；计数缺失、重置，或送出不足却没有读者侧证据时加`_unattributed`；两者都不与远端冷读合计。默认单副本配置无需加这两种后缀。
`evidence.supply`（fan-out各段另记`phase_supply`）按各读者`afs_dfs_read_source_bytes_total{role}`差值记录每个读者从哪类来源收到多少字节
（`received_by_reader`、`received_by_role`），以及写者送出占N·S的比例`writer_share`（即R_A）与其余Node送出之和`readers_sent`。
`local`、`durable`、`object`之外的来源角色都算读者之间的供数（`peer_received`），新增的读者间来源角色无需改框架即被计入。
写者持有唯一副本且送出计数完整时核对两件事：读者收到的`durable`字节等于写者送出，`peer_received`等于其余Node送出，结果记为`ok`；
任一读者的来源计数缺失或重置、缺写者窗口、或有`object`字节（整对象路径不区分由谁供数，记`unattributed`）时只记录不判定（`ok=null`），不使该轮失败。
fan-out每段另记`result.reader_timing.completion`：elbencho `--svcelapsed`给出的各读者完成时间（毫秒，`by_reader`）及首末、中位与首末差（`spread_ms`）；
控制台缺这一行或服务对不上时记`status: unavailable`，不使该轮失败。`evidence.kernel_groups`列出按内核（boot id）分组的角色，不记录boot id本身；角色落在哪台机器由环境文件的host项决定。
`evidence.peer_locality`只在拓扑能唯一推断时判定读者之间的流量是否跨机：所有读者同在一个内核为`same_kernel`，
每个内核至多一个读者为`cross_kernel`，只有一个读者为`no_peer`；其余分组（如B/C共用一个内核、D/E共用另一个）记`undetermined`，
即无法判定跨机——此时"B↔C、D↔E"与"B↔D、C↔E"给出相同的分组、逐节点送出与逐读者来源字节，`supply.ok`只说明字节守恒，
不说明流量走向。产品没有按发送者、接收者配对的字节计数，框架也不推算；需要时随2b/2c的产品计数补。
开启`progress_interval_ms`时，进度CSV读不到（文件缺失、读取失败）或格式不对（缺列、短行或多字段、数值非法）都记
`result.reader_timing.progress.status: unavailable`及原因，不使该轮失败。
每轮（从写入前到远端读结束）统计各Node日志（`<角色>.log`）中含各事件的行数（`evidence.log_events`），日志被截断时从头计并标`rotated`。

每轮写入`checks.json`的`bench.round`，含工具自身报告的字节数与耗时（fio、elbencho的JSON），
每组另有`bench.summary`（全部样本、中位数、min/max及max/min）；工具版本与SHA-256记为`bench.tool_identity`。
结果只是测量记录，`performance acceptance NOT_EVALUATED`，不判断加速或退化。

```sh
python3 afs/tests/run.py run --suite bench-env --allow-performance --env /absolute/env.json \
  --binary-dir /absolute/bin --case-timeout 3600 --work-root /absolute/new-bench-results
python3 afs/tests/run.py run --suite bench-dfs --allow-performance --env /absolute/env.json \
  --binary-dir /absolute/bin --case-timeout 3600 --work-root /absolute/new-bench-results
```


## 缓存用例的前提与证据

三项基础检查独立出结果，不用一次断言失败遮住后面的权限结果：

| ID | 条件与硬断言 |
| --- | --- |
| `dfs.visibility.real_cross_handle_cache` | 旧V1句柄仍存活时发布V2；核对实际open日志，H2/H3应走安全direct回退，必须读到正确V2且确有FUSE读；保留原legacy配置下旧句柄未缓存尾部的检查，不增加通用旧fd一致性承诺 |
| `dfs.cache.same_version_reopen` | 独立fixture，无冲突旧句柄。预热必须获缓存准入；同fd复读零新增READ；关闭后同版本重开必须cached=true、keep_cache=true，仍严格要求零新增FUSE READ |
| `dfs.cache.warm_permission_change` | 确认缓存已热后改mode000，新open必须EACCES；恢复权限后内容/长度/SHA/EOF正确，不要求已有fd即时撤销 |

仅这些case设置`Case.observe_cache=true`，fixture将已有日志级别设为Info，读取原有
`dfs.fuse_cache_open`的ino/fh/versioned_read/cached/keep_cache字段；不改产品代码或缓存策略。
请求显式为O_RDONLY、没有O_DIRECT，versioned_read必须为true；该条件下实际cached结果用于核对缓存准入/回退。
日志缺失、类型不对或意外direct均失败，不推断成已经准入，也不算通过。

驻留用Linux `mincore`对本UID所有的文件做非触碰MAP_PRIVATE映射观测，保存逐页向量、页数和驻留数；
完整预热后、重开但尚未读正文、再次读完后三次均要求全量驻留。OPEN丢页会在正文重新预热前失败。
每项使用新目录与独立正常回收的fixture；旧冲突fixture已清理后才进入另一项，无固定sleep或重试OPEN来取得有利结果。
精确计数期间临时把自有B挂载的BDI预读设为0并finally恢复，不改源盘或全局系统配置；这只是功能合同，不是性能对照。
所有阶段在断言前输出JSON，失败时也保留实际日志、驻留向量和计数；零READ没有改成允许少量READ。

本批实现的冻结功能结果、制品身份与发布边界见[读写专项验证记录](../../docs/testing/afs-io-specials-validation-20261031.md)。


### DFS reader FD有界回归

`dfs.resources.reader_fd_budget`位于`suites/dfs/test_resources.py`，测试步骤在
`suites/dfs/fd_budget.py`，只读FD分类工具在`tools/fd_inventory.py`。下方的单 VM
复现方式复用 `singlevm` 的 Meta 和 A/B 进程、真实 FUSE 及正常卸载和退出协议。
该方式使用同架构固定组件包、合格 Linux VM、Python 3.10+ 和 root 权限。

```sh
python3 afs/tests/run.py run --case dfs.resources.reader_fd_budget \
  --env /absolute/singlevm.json --binary-dir /absolute/fixed-component \
  --work-root /absolute/new-fd-results
# 也可使用 --case 'dfs.resources.*' 或 --suite local-resources
```

固定768轮不同16KiB内容写入／fsync／DONTNEED后完整读取，六个128轮检查点
要求物理chunk FD为128／256／256／256／256／256，观察768个不同对象，后四批
每批淘汰128个旧句柄；再DONTNEED读取同对象100次，集合不变。
要求local_probe至少增加868、PID/start和chunk根身份不变、B无本地reader、
检查点无重复／超容量句柄，A其它FD相对基线最多增加4。
结果保留原始FD表、metrics前后值、内容断言、源码／产品身份与正常cleanup。
失败不自动重试；验收断言使用显式错误，Python `-O`也不能绕过读取计数检查。
工具单测不能替代Linux真实运行。

本例已登记在 `ci-full` 清单，随 Kubernetes 功能 Full 执行。定向复现仍可用上面的 `--case` 或 `--suite local-resources`。
它验证关闭负载检查点的封顶、淘汰和复用；不证明SDK一小时、在途并发上界、
所有泄漏路径或性能。公共正式长稳FD合同另见
[one-hour-v3](../../build/e2e/soak-contracts/one-hour-v3.json)。
