# AFS 可复用测量负载

单制品入口为 `afs/tests/run.py` 的 `local-performance`，双制品看护见下文 OwnerFs 固定制品性能回归。
`io_workload.py`也可在已准备好的真实挂载上单独使用；调用者负责环境资格、候选身份与清理。
它不配置机器、不关闭CRC/副本/Meta，也不生成一个假后端以取得更好数字。

## 两种模式

- 默认功能核验：只验证I/O计数、正文和EOF，不输出耗时/CPU数字。
- 显式`--measure`：记录声明的测量边界、客户端CPU和本进程峰值RSS；输出并不构成性能准入。

I/O数据量有界为4KiB–1GiB，请求粒度4KiB–1MiB，两者均需页对齐。
写模式使用新文件，已有文件拒绝覆盖；请求和返回字节逐笔核对。进度只在内存计数，结束后输出JSON。

## 计时和账本边界

- 写：计时前准备重复输入块和预期摘要；从open开始，分别记录全部write交付、数据fsync、close及父目录fsync后的完整时间。完整内容读回在计时后执行，额外验证读字节单列。
- 读：fixture先在A准备并fsync文件，B计时从open到全部读取/EOF校验和close；流式SHA验证包含在读计时中。来源明确为writer-hot，不假装远端冷盘。
- CPU只覆盖当前客户端进程的计时区间；峰值RSS是该进程峰值，不是整个AFS或相同瞬时区间的内存。
- Node的前后metrics快照另存，覆盖fixture准备和验证，不能冒充同一exclusive I/O时间段的CPU/字节差。
- `payload_calls`只统计正文调用，不包含EOF哨兵、fsync、close或验证读；不能当RPC/设备请求数。

读含SHA、写另做读回，这些边界不与不同定义的旧cohort直接相减；不把write交付当持久化完成。
Node完整CPU/内存、设备IO和公平性采样、交错基线及统计准入仍属于后续受控性能编排，不能从此工具单独得到。

## 业界benchmark辅助

- `benchlib.py`：`bench`参数校验、fio/elbencho命令构造、fio/elbencho/iperf3自身JSON报告解析与样本汇总；纯函数，由`runner_tests/test_bench.py`固定。
- `bench_probe.py`：在角色主机上执行，`evict`对文件/目录做fdatasync+`POSIX_FADV_DONTNEED`（不进入其他挂载），`resident`以mmap+mincore实测页缓存驻留量（与util-linux `fincore`同原理）。驱逐只是建议，调用者必须以`resident`结果为准；无法映射的文件报错而不是按0计。

- `bench-tools.sh`：在一台Linux角色主机上准备上述工具（锁定版本、核对SHA-256、源码编译fio/iperf3、官方静态elbencho），输出`manifest.json`；不安装进系统。

用法与case见[上级README](../README.md)的"业界通用benchmark"一节。

## OwnerFs catalog 版本切换

在现有 Buildkite 组件版本切换入口指定 `ADX_E2E_TARGET_CASE=afs-component-upgrade-rollback` 和
`AFS_E2E_UPGRADE_CASE=ownerfs.version.catalog_compatibility`。基线和候选各使用执行者提供的制品 UUID 与完整提交 SHA。
专项检查真实原目录升级、只退二进制、停机快照回退，以及 catalog 损坏时的安全拒绝。相同提交和制品摘要可用来跑恢复流程对照。
Linux 可用同一个 `tools.version_switch.exercise`，传入既有 role 配置和两个包含 `artifact-identity.json` 的二进制目录。
旧式目录覆盖现有 workspace 的恢复、读写、无目录的删除残留、以及身份冲突时的单工作区隔离。原生目录还验证候选创建的新 workspace 能被原二进制打开。outlet 的跨节点访问需要单独的真实 NFS 环境。

DFS 原目录升级与回退使用同一版本切换工具。固定制品和专项选择参数见 [E2E 入口](../../../build/e2e/README.md)。

## 资产去向

| 资产 | 维护位置 |
| --- | --- |
| 长期读写语义、压力/故障恢复断言 | `../suites/dfs/test_{write,read}_special.py`，复用fixtures与统一入口 |
| 无环境绑定的正文/请求/计时负载 | 本目录；通过显式性能case复用 |
| 已有低层C/Rust测量辅助 | `../support/`原位保留，不复制多份 |
| 历史交错矩阵、原始结果、冻结ELF及源码、BPF/临时探针 | 仓外实验/证据归档；不作为当前case通过或性能阈值的来源 |

当前迁移没有新增性能实验。功能核验模式跑过也不能声称测量模式已取得性能成绩。

## OwnerFs 固定制品性能回归

`ownerfs.performance.compare` 是双制品专项。它复用组件的 M/A/B 夹具、版本专项的制品和运行进程校验、
`io_workload.py` 大文件测试以及 Node 指标差分。默认 Base / Full 和单制品选集不自动运行。
[手动 Buildkite 参数](../../../build/e2e/README.md#ownerfs-performance-comparison)适用于跨 Kubernetes worker 的 FUSE 路径。

### Linux 环境

用[组件指南](../README.md)准备独占的 Linux 角色和原生 ext4 工作目录，先用
`ownerfs.cluster.read_write` 的 `check-env` 分别核实两个制品。A 为 Home，B 为访问端。
每份目录包含 `afs-meta`、`afs-node` 及带完整 commit、target、profile 和 binaries SHA-256 的
`artifact-identity.json`。两端 profile 都需填写实际的构建配置。使用同目标、同构建配置且 Node 摘要不同的两个固定版本。
有预置制品时在各 host 配置 `ownerfs_artifact_dirs` 的 `old` 和 `new` 绝对路径，替代单一 artifact_dir。
每轮新建独立本地文件 Meta 和 OwnerFs，不复用已有业务目录。

NFS 由环境预先提供。仅把 A 的本轮专用空 base 作为导出根，仅授权隔离的 B，保留 root squash。
B 预挂到单独目录，应用 UID/GID 与 A 一致且可遍历。环境 JSON 顶层示例为
`"ownerfs_nfs":{"mount":"/mnt/bench","source":"192.0.2.10:/","version":"4.1"}`。
source 必须指向实际 A 的地址，版本填写协商值。工具不会修改系统导出或代为挂载。
它从 A 本次 workspace 的相对路径定位 B 端目录，核对实际文件系统、来源、版本和每轮随机验证文件。
缺少条件不能用本地目录代替 NFS。只测其他路径时从 `--paths` 明确去掉 nfs。

```sh
python3 -B afs/tests/tools/ownerfs_perf.py --allow-performance \
  --env "$AFS_TEST_ENV" --old "$OLD_BINARIES" --new "$NEW_BINARIES" \
  --work-root "$FRESH_RESULTS" --paths native,bind,local-fuse,remote-fuse,nfs \
  --pairs 3 --files 128 --workers 1,4,16,32 --bytes 16777216 --request-bytes 1048576 \
  --extended-seconds 4
```

- 旧新、新旧交错执行 3 至 10 对。默认 3 对，前两档并发，128 个文件。
  native 是 A 上独立的 ext4 参考目录。bind 与本地 FUSE 访问同一 Home。
  远端 FUSE 和 NFS 分别测 A 本地发布、B 读回，以及 B 发布、A 读回。
- 每档 32 至 4096 个 4 KiB 文件，分 16 个目录。临时写、文件 fsync、关闭、改名后从另一端或本端
  遍历并读回两次，核对文件集合、长度、摘要，再验证并删除。每档独立记录总耗时与操作分位值。
  删除总耗时包含删除前的验证，unlink 分位数单独记录。首读保留写后缓存状态。
  大文件按上文的时钟与摘要规则运行。各阶段用客户端内部单调时钟，不拼接跨机时间戳。
- 可选 `--extended-seconds` 取 1 至 600，默认为 0。每路径测生成的依赖包解压、校验遍历、
  删除、重建。对比同挂载兄弟目录持续写同步前、中、后的保存时延和最长进展间隔。
  仅代表该观察窗口内的并发干扰。资源快照来自客户端进程。
- 查看 `report.md` 和 `result.json`。每轮另留身份、挂载、检查、RPC 计数差、进程退出、日志和清理证据。
  断言失败时检查该轮原始文件并按目录所有者回收现场。外部挂载和导出由提供者在运行后归还。

### 如何看护退化

先在同一实际部署收集版本内波动。默认只测量（MEASURED），保留所有样本，逐项列出新版本
最小耗时仍高于旧版本最大耗时的慢项。变化率用两版的耗时中位数计算，正值为变慢。
单侧波动为 `(max / min - 1) × 100%`，默认观察界限为 10%，可用 `--spread-pct` 预先指定。

发版前按团队预算设置 `--budget-pct`，可用 `--watch` 指定逗号分隔的完整指标名，例如
`remote-fuse.from-home.w1.first.open.p95_ns,nfs.to-home.w4.publish.fsync.p95_ns`。
指标名可从测量报告的 `comparison.metrics` 查到。设了预算但未指定 watch 时检查全部指标。
任一稳定指标耗时增长超预算判 REGRESSION。无已确认退化但任一受看护指标不稳定判 INCONCLUSIVE。
两种情况均非零退出。只有全体受看护项稳定且在预算内才为 WITHIN_BUDGET。
内容错误、错制品、漏阶段和清理失败始终不能通过。硬件、网络、缓存或持久化语义不同的实验不可直接合并。
