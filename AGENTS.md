# Agent DX development

## Development skills

Read the skill for the task at hand. Follow the applicable `AGENTS.md` and use the commands and test contracts in the checked-out branch.

| Task | Skill |
| --- | --- |
| Find the source owner, request path, interface contract, or nearest test | [ADX source navigation](.agent/skill/adx-source-navigation/SKILL.md) |
| Choose build, lint, or developer test commands for a change | [ADX build and test](.agent/skill/adx-build-test/SKILL.md) |
| Validate OwnerFs or DFS with real mounts, multiple roles, or a release candidate | [AFS acceptance](.agent/skill/afs-acceptance/SKILL.md) |

The full AI coding workflow (design / dev / review / testing) and document assets
(D/F/B/S) live under `.agents/`; see "AI coding 流程与文档基础设施" near the end of
this file. The `.agent/skill/` entries above are task-specific quick references that
complement, not replace, that workflow.

## Boundaries

- `recipes/adx-run/` owns the official optional Agent reference implementation (Template/AgentBinding APIs, stateless Activators, and `adx-run-ingress`). Platform lifecycle access goes through the Environment capability interface; user Harness traffic uses shared Gateway forwarding.
- `platform/` owns Environment scheduling and execution, the Environment SDK, Coordinator, adxlet and Execd.
- `gateway/` owns the core Environment API Server (`gateway/apiserver`) and shared data-plane Gateway (`data-plane-gateway`, `adx-ingress`, `adx-relay`), with zero dependency on `recipes/adx-run/` or Agent lifecycle.
- Root `crates/` owns product-wide error semantics, observability, process bootstrap support and transport mechanics. Platform domain models, protocol, scheduling and discovery remain under `platform/crates/`.
- Environment SDK uses adx-environment / adx_environment / ADX_ naming. Owned Agent namespaces use adx, Gateway commands use adx-, and config/headers use ADX. External runtime dependencies require functional replacement, not fabricated import renames. `docs/migration/sources.json` records exact provenance.
- Keep the Rust API Server small: public HTTP types, validation and direct Environment RPC clients. Preserve Environment entrypoints and legacy `/api/agent` proxy forwarding. Do not reintroduce the removed runtime SDK, function/Job packages, metadata watchers, or Agent dependencies into `gateway/`. Agent business logic and `adx-run-ingress` belong under `recipes/adx-run/`.

- Queue-expiry diagnostics use `adx_core::scheduling::SchedulingFailure`. Only confirmed cancellation before assignment may return `never / not_started`; preserve unknown outcomes for runtime/transport ambiguity. Keep JSON, SSE and SDK error fields aligned with `platform/api/http/error-contract.md`.

- Platform Environment (`adx_core::EnvironmentSpec` / `EnvironmentRecord`) owns execution identity and lifecycle. AgentBinding (`adx_agent_core::AgentBinding`) owns product metadata and binds to a public Environment; do not merge the two state machines. `RuntimeProfile` only configures rootfs/bootstrap.
- Process names: `adx-coordinator`, `adxlet`, `adx-apiserver`, `adx-ingress`, `adx-relay`, `adx-execd`.

- The system is not yet launched. Only explicitly confirmed compatibility interfaces require backward compatibility; other changes update callers and storage directly without legacy aliases or migrations.

## Builds and tests

- Internal gRPC contracts are Environment-centric; no legacy Frontend or POSIX protobuf adapters. Design new internal RPCs around Environment responsibilities; do not reuse old POSIX/function services. Execd user operations use HTTP. Runtime cooperation uses an Execd-initiated bidirectional gRPC stream; adxlet requires runtime_control configuration. HTTP control remains available for explicit operations and diagnostics. Both transports share adx-core runtime types and the same state machine.

- Root Cargo workspace includes the API Server; Python packages build independently.
- Use Makefile/native package commands. `build/` contains tracked scripts; outputs go to `out/` or explicitly configured external caches.
- Run focused checks for changed components; report runtime/cluster validation separately.
- Before committing Python changes, run `make python-check PYTHON_CHECK_BASE=<target-branch-ref>` against the PR's updated target branch, then the affected tests. See [Python precheck](docs/development/python-checks.md) for coverage and remote CodeCheck verification.
- Delegate long builds/tests/packaging to a narrow-context subagent when available: exact repo, commands, concurrency, success criteria and log path. The worker does not edit source. Keep complete logs, poll every 60–180 seconds and return compact results.

## Programming standards

- Rust changes follow [the repository Rust coding guidelines](docs/development/rust-coding-guidelines.md), which adopt the applicable rules from the Rust Coding Guidelines. The root `rustfmt.toml` and workspace lint configuration are authoritative; do not introduce crate-local formatting or broad lint exceptions.
- Develop behavior changes test-first. Add a failing test that expresses the contract, implement the smallest coherent change, then run focused tests before the workspace gate.
- New or modified production paths return structured errors for recoverable failures. Do not add unexplained `unwrap`, `expect`, `panic!`, `todo!`, `unimplemented!` or `dbg!`; tests may use assertion-oriented `unwrap` and `expect`.
- Keep unsafe blocks minimal and add a local `SAFETY:` comment that states the concrete invariant. Validate external values at the boundary and use checked numeric conversions where narrowing can overflow.
- Keep public APIs typed and narrow. Document caller-visible errors and intentional panics, preserve naming across API, configuration and storage boundaries, and avoid adding an abstraction until at least two real callers share the same semantics.
- Rust completion requires `cargo fmt --all -- --check`, focused tests, and `cargo clippy --workspace --all-targets --all-features -- -D warnings`. Use `make rust-check JOBS=<n>` when validating the complete repository baseline.

## Documentation consistency

- Documentation describes the checked-in implementation. A behavior, API, configuration, component, deployment mode or test is not documented as available until its implementation and required validation exist.
- Any change to public behavior or architecture updates the affected README, API/error contract, configuration examples, deployment/use instructions and architecture material in the same change. Delete stale text instead of preserving historical behavior in current-state documents; keep history in migration reports and label future work explicitly in roadmaps.
- Code names, paths, defaults, environment variables, ports, process roles and package names in documentation must match source and generated configuration exactly. Examples must remain executable and must not imply a stronger validation boundary than the recorded evidence.
- When architecture Markdown changes, regenerate its HTML with `python3 build/docs/render_architecture.py`. Before completion install `build/docs/requirements.txt` in the selected Python environment and run `make docs-check PYTHON=<python>`, which includes strict OpenAPI YAML duplicate-key validation, contract tests and documentation checks. Inspect the resulting errors and run `git diff --check`.
- Report verification evidence and material gaps together with the change. Local unit/component tests must not be presented as standalone, multi-VM, Kubernetes or full end-to-end proof.

## Commits

Use conventional commit subjects and a single CLA-compatible Signed-off-by trailer. Do not mix migration with unrelated behavior changes.

## More Detail

- Code style: `.agents/rules/code-style.md`
- Testing: `.agents/rules/testing.md`
- Git workflow: `.agents/rules/git-workflow.md`
- Rust coding guidelines: `docs/development/rust-coding-guidelines.md`
- Python checks: `docs/development/python-checks.md`
- Error contract: `platform/api/http/error-contract.md`

## AI coding 流程与文档基础设施

本仓库项目级 skill 维护在 `.agents/skills/`，按当前任务阶段读取：

- `.agents/skills/jw-coding-flow/SKILL.md`：需求、设计、开发、检视与交付的流程入口。
- `.agents/skills/jw-design/SKILL.md`：仅设计阶段，包含设计概览、架构和特性方案参考。
- `.agents/skills/jw-dev/SKILL.md`：开发、测试、契约同步及 feature / bugfix 记忆维护。
- `.agents/skills/jw-review/SKILL.md`：代码检视入口；按 agent-dx 技术定位、模块规则/spec 审视工作区、提交或分支差异，核对跨层影响、兼容与回归证据并交接复查，不限定 PR 场景。
- `.agents/skills/jw-testing/SKILL.md`：独立撰写与维护转测文档，输出暂存本地被忽略的 designs/testing/，不进入设计生命周期或索引。

**编码开发必须使用 jw-coding-flow**：凡是实现特性、修复缺陷、重构或补写测试等改动代码的任务，动手前先读取
`.agents/skills/jw-coding-flow/SKILL.md`，按其阶段路由与强制要求选择 jw-design / jw-dev 等阶段 skill，不得跳过直接改代码。

集中 spec 正在按模块逐步建立；缺失时以真实代码、`docs/` 与行为测试为依据，不虚构模块规范。

实际资产位于 `.agents/agent-docs/` 的 `designs/`、`specs/`、`features/`、`bugfix/`。
新 design 使用 `D-YYYYMMDD-HHMM-<slug>`；feature / bugfix 使用 `F_` / `B_` 加 `YYYYMMDD_HHMM` 和主题。时间均采用 Asia/Singapore，
精确到分钟；spec 使用 `specs/<module>/S_NN_<slug>.md`，`modules` 用仓库相对路径（如 `recipes/adx-run/activator`、`platform/crates`）。
具体位置与交接规则见对应 skill。

## D / F / B / S 文档约定

文档根目录为 `.agents/agent-docs/`；元数据、作者与索引规则见 `.agents/skills/jw-design/references/document-metadata.md`。

| 类型 | 用途 | 位置 |
|---|---|---|
| D | 开发前方案、取舍与真实评审/确认 | `designs/proposals/` → `active/` → `archive/` |
| F | 实际实施、开发决策、设计偏差、验证与遗留 | 新文件直接放 `features/F_YYYYMMDD_HHMM_<slug>.md`，不分模块子目录 |
| B | 故障现象、根因、修复决策与回归证据 | `bugfix/<module>/B_YYYYMMDD_HHMM_<slug>.md` |
| S | 当前有效契约、接口、状态与不变量 | `specs/<module>/S_NN_<slug>.md` |

受管文档（含说明与生成索引）必须有 YAML frontmatter。author 使用创建时仓库有效的 Git user.name，author_email 使用对应 user.email；后续普通修改不覆盖原作者；作者未确认前保持 null，不猜测署名。
F/B 必须显式声明 designs；有 D 填完整标识列表，无独立 D 填 [] 并写 design_note，历史待核实用 null 并说明。
写作、修改、迁移文档后在本任务中同步更新受影响索引。本仓不随仓分发同步脚本；
agent-protocol / agent-gateway 仓库的 `.agents/skills/jw-design/scripts/sync_documents.py`（依赖 PyYAML）
可对本仓执行同步，没有脚本环境时按
`.agents/skills/jw-design/references/document-metadata.md` 的规则手工维护索引。
这项同步是写作收尾，不安装 watcher/Git hook，不授权提交；检视阶段保持候选只读。转测资料继续由 jw-testing 独立管理，不进入正式索引。
