# Code Style Rules（agent-dx）

依据根 `AGENTS.md` Programming standards 与 `docs/development/rust-coding-guidelines.md` 整理；
新增代码遵守本规则，存量代码不顺手重构。

## Rust（crates/ gateway/ platform/ recipes/）

- `rust-toolchain.toml` 钉定工具链（1.95.0）；根 `rustfmt.toml` 与 workspace lint 配置是权威，
  不引入 crate 本地格式化配置或宽泛 lint 例外。
- 行为变更 test-first：先写表达契约的失败测试，再做最小一致改动。
- 生产路径可恢复失败返回结构化错误；不加无解释的 `unwrap` / `expect` / `panic!` / `todo!` / `unimplemented!` / `dbg!`
  （测试中的断言型 unwrap/expect 除外）。
- unsafe 块最小化并附 `SAFETY:` 注释说明具体不变量；边界处校验外部值，窄化可能溢出时用 checked 转换。
- 公共 API 类型化且窄；记录调用者可见错误与有意 panic；跨 API/配置/存储边界保持命名一致；
  至少两个真实调用者共享语义才引入抽象。
- 命名：Environment SDK 用 adx-environment / adx_environment / ADX_；Owned Agent 命名空间用 adx；
  Gateway 命令用 adx-；配置与 header 用 ADX。

## Python（构建脚本与 Python 包）

- Python 改动提交前跑 `make python-check PYTHON_CHECK_BASE=<target-branch-ref>`（见
  `docs/development/python-checks.md`），再跑受影响测试。
- 保持修改处现有风格；不在任务中临时引入新 lint 工具链。

## 边界

- 不重新引入已移除的 runtime SDK / function/Job 包 / metadata watcher。
- Agent 业务逻辑与 `adx-run-ingress` 归 `recipes/adx-run/`；API Server 保持小：公共 HTTP 类型、校验与直连 Environment RPC 客户端。
- 系统未发布：仅明确确认的兼容接口需要向后兼容，其余直接改调用方与存储，不留旧别名。
