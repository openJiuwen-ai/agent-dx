# Git Workflow Rules（agent-dx）

依据根 `AGENTS.md` Commits 章节与仓内提交历史整理。

## 提交

- Conventional Commits 主题 + 单个 CLA 兼容的 Signed-off-by trailer。
  历史示例：`fix(rollout): ...`、`feat(release): ...`、`feat(deployment): ...`；
  scope 用模块短名（rollout / release / deployment / gateway / agent 等），描述用简洁英文。
- 不把迁移与无关行为改动混在同一提交。
- 一个提交/PR 只做一件事。
- 所有提交先展示具体计划并取得用户确认；不自动提交、推送或创建 PR。

## 分支

- 特性/修复分支从上游基线拉出；仓内习惯见现有分支命名（`feat/`、`codex/`、`flow/` 等前缀）。
- 推送与 PR 按仓库授权与用户确认执行。

## 文档同步

- 行为/架构变更在同一变更集更新受影响 README、API/错误契约、配置示例、部署说明与架构材料。
- 删除过期文本而不是在当前状态文档里保留历史行为；历史留在迁移报告，未来工作在 roadmap 显式标注。
- 架构 Markdown 变更后用 `python3 build/docs/render_architecture.py` 重新生成 HTML；
  完成前跑 `python3 build/docs/check.py`、检查错误并执行 `git diff --check`。
- 代码名、路径、默认值、环境变量、端口、进程角色与包名必须与源码和生成配置完全一致。
- 开发过程资产（D/F/B/S）按 `.agents/skills/` 流程维护；`modules` 使用仓库相对路径
  （如 `recipes/adx-run/activator`、`gateway/apiserver`、`platform/crates`）。
- 文档不写入个人信息与本机绝对路径；作者未确认前 frontmatter author 保持 null。
