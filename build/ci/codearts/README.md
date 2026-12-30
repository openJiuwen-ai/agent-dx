# CodeArts UT 门禁

本目录保存 Agent DX 的组件测试、报告汇总和 GitCode 回评入口。合入代码不会更新 CodeArts 任务。
当前线上入口继续使用已有的内嵌命令。下列步骤供隔离验证和后续独立切换使用。

## 脚本版本与待测版本

父流水线从受保护的目标分支解析一次完整提交号 `GATE_SHA`，所有任务使用相同的脚本快照。
`PR_COMMIT` 单独指定待测提交。两个提交号都由流水线传入，不能由 PR 工作区产生或覆盖。
CodeArts 保留资源池、镜像、步骤编排、超时、凭据和加载脚本的短命令。

例如，在可信的准备任务中从干净的目标仓库导出脚本。将导出目录作为只读制品传递给下游任务，
与各自的工作目录分开。加载失败直接终止，不回退到 PR 内的文件。

```bash
set -euo pipefail
[[ "$GATE_SHA" =~ ^[0-9a-f]{40}$ ]]
gate=$(mktemp -d)
git -C "$TRUSTED_REPO" archive "$GATE_SHA:build/ci/codearts" | tar -x -C "$gate"
printf 'Gate revision %s\n' "$GATE_SHA"
```

## 任务约定

以下命令中的 `$gate` 指向上述只读快照。组件和汇总任务使用 Linux 构建镜像中的 Python 3、
GNU timeout 及现有 ADX 工具链。所有组件共享父任务的 `PR_ID`、`CI_RUN_ID` 和 `PR_COMMIT`。

1. **组件测试**。每个组件在独立、一次性的 Git 工作区设置 `WORKSPACE` 和 `CI_SUITE`，
   执行 `bash "$gate/component.sh"`。脚本检出并核实 `PR_COMMIT`，写入
   `out/codearts/$CI_SUITE/`。测试非零、超时、取消均保留失败状态。
   测试进程不注入 OBS 上传凭据或机器人令牌。继续使用 sccache，默认使用本地缓存。
   若需复用远端缓存，应由构建环境单独提供缓存服务，不把上传凭据导出给 Cargo。
2. **组件上传**。无论测试成功或失败，收集该组件输出和执行器记录的退出码。
   将输出作为只含普通文件的制品传到独立、干净的上传任务。用可信的执行器退出码设置
   `COMPONENT_EXIT`，不能从制品中读取该值。运行
   `timeout --kill-after=10s 120s python3 "$gate/publish.py" "$ARTIFACT_DIR"`。
   上传任务只接收当前组件制品，不挂载测试工作区。先传日志、HTML 等，再传 `ut_result.json`。
   原任务失败时保留其退出码，原任务成功时以上传结果为准。缺少制品或可信退出码时按失败处理。
3. **子流水线汇总**。所有上传任务结束后，即使有组件失败也执行
   `timeout 180s python3 "$gate/summary.py"`。读取
   `agent-dx/debug-ut/$PR_ID/$CI_RUN_ID/<suite>/` 的结果，在运行目录和 PR 目录各写一份
   HTML 和 JSON。缺项、过期运行、组件或提交不符均不能通过。上传和汇总任务需要
   `esdk-obs-python`、`OBS_AK`、`OBS_SK`。正式回评使用现有的 `openjiuwen-ci` 桶。
4. **父流水线回评**。独立可信任务在既有 `openjiuwen-ci` 后端检出目录运行
   `bash "$gate/reporter.sh"`。镜像预装 `python`、后端依赖和 `esdk-obs-python==3.23.12`。
   保留后端的 OBS 配置和 `number`、`owner`、`repo`、`gitcode_token`、`CI_RUN_ID`。
   仅使用当前运行的汇总，对照 GitCode 最新 PR head，再写入
   `agent-dx/ut/$number/`。先写失败标记，随后写报告和最终标记，最后调用后端原有的
   `ci/check_v2.py`。共享机器人代码和凭据不随本目录分发。

| CI_SUITE | 范围 |
| --- | --- |
| execd | adx-execd，单测试线程 |
| platform | Python UT、平台 Rust 包，保留 Redis 专项排除规则 |
| gateway | API Server 和 Gateway，兼容旧版 agent 工作区 |
| afs | 9 个包，单编译任务，测试配置 debug=0。ptrace 不可用时排除 4 个系统调用用例 |
| source-gate | 文档契约、构建脚本测试及启用 AFS 的 Rust 静态检查 |

## 离线验证与切换边界

从仓库根目录执行以下命令。测试使用临时工作区和存储替身，无需真实凭据。

```bash
bash -n build/ci/codearts/component.sh
bash -n build/ci/codearts/reporter.sh
python3 -m unittest discover -s build/ci/codearts/tests -v
```

切换前需在隔离任务验证脚本快照、真实制品传递、失败及取消时的退出码、缓存和身份隔离。
对照旧命令检查五个组件的包列表、测试过滤、日志、报告和回评判定。验证时用独立存储和回评替身，
不要覆盖正式报告。切换时保持同一运行的组件、上传、汇总和回评版本一致。回滚时成组恢复原任务。
