# Testing Rules（agent-dx）

依据根 `Makefile`、`AGENTS.md` Builds and tests 整理。

## 测试入口

| 范围 | 入口 | 说明 |
|---|---|---|
| Rust 基线检查 | `make rust-check JOBS=<n>` | `cargo fmt --all -- --check` + 聚焦测试 + `cargo clippy --workspace --all-targets --all-features -- -D warnings` |
| Rust 测试 | `make rust-test` | 聚焦受影响 crate 的测试 |
| Python 检查 | `make python-check PYTHON_CHECK_BASE=<target-branch-ref>` | 提交 Python 改动前必跑；覆盖与远程 CodeCheck 验证见 `docs/development/python-checks.md` |
| Python 测试 | `make python-test` | environment-sdk-test + admin-test |
| 全量 | `make test`（= docs-check + rust-check + rust-test + python-test）、`make ci` | 按改动范围选择，不默认全量 |
| 文档检查 | `make docs-check PYTHON=<python>` | OpenAPI 合同、合同测试与文档检查（含仓内链接） |
| AFS | `make afs-check` | afs-build + afs-lint + afs-build-identity + afs-test |

- 优先定向运行与改动相关的聚焦测试，workspace 门禁在聚焦测试之后。
- 构建缓存：Makefile 显式管理 CARGO_TARGET_DIR / sccache（`make cargo-cache-info` 查看）。
- 长构建/测试/打包在可用时委派给窄上下文 subagent：明确仓库、命令、并发、成功标准与日志路径；
  worker 不改源码；保留完整日志，60-180 秒轮询，返回紧凑结果。
- E2E：`E2E_PROFILE`（默认 standalone）、`K8S_E2E_PROFILE`（默认 k8s-basic）；
  本地单测不得单独冒充多 VM / Kubernetes / 端到端证明。

## 证据口径

- 记录真实命令、结果与未执行项；运行时/集群验证与单测分开报告。
- 聚焦测试通过 ≠ workspace 门禁通过；补齐 fmt / clippy 后才算 Rust 改动完成。
- 队列/调度错误语义核对 `adx_core::scheduling::SchedulingFailure` 与
  `platform/api/http/error-contract.md`（JSON / SSE / SDK 错误字段对齐）。
