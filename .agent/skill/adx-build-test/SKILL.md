---
name: adx-build-test
description: Select and run ADX build, lint, and developer tests based on the affected component. Covers the Core Rust workspace, the independent adx-run recipe, Python packages, and optional AFS checks.
---

# ADX build and test

Use the [root development rules](../../../AGENTS.md), [root Makefile](../../../Makefile), and the affected component's own rules. Run these commands from the repository root. Use the Rust toolchain selected by [`rust-toolchain.toml`](../../../rust-toolchain.toml) and the dependencies for the selected check. AFS Rust and filesystem results require Linux, as specified in the [AFS rules](../../../afs/AGENTS.md).

| Change | Checks |
| --- | --- |
| Core Rust in `platform/`, `gateway/`, or shared `crates/` | Start with the affected package and test target from its `Cargo.toml`. Use `make rust-check` for formatting and workspace lint, and `make rust-test` for workspace tests. |
| `recipes/adx-run/` | Use focused checks in its own Cargo workspace, then `make -C recipes/adx-run check` for build, lint, tests, and Helm checks. The [recipe Makefile](../../../recipes/adx-run/Makefile) also defines `e2e-test` for its Python harness tests. |
| Python SDK or admin tool | Use `make environment-sdk-test` or `make admin-test` for the relevant package. For Python changes, run `make python-check PYTHON_CHECK_BASE="$target_ref"` against the updated target branch before committing, where `target_ref` is the Git ref for that branch. See the [Python precheck](../../../docs/development/python-checks.md) for `uv` setup and scope. |
| AFS Rust | Start with the affected crate or test target on Linux. Run `make afs-test` for the AFS test set or `make afs-check` for the AFS build, lint, build identity, and test gate. Pass `ADX_WITH_AFS=1` to include AFS in root build and release targets and to include AFS lint or tests in the root Rust gates. Use the [AFS test requirements](../../../docs/testing/afs.md) when the change involves optional features or hardware. |
| Documentation or OpenAPI | Install [the documentation check dependencies](../../../build/docs/requirements.txt) in the selected Python environment, then run `make docs-check PYTHON=python3` using that environment. Follow the root rules for regenerating architecture HTML when its source changes. |

Use focused tests first to verify changed behavior and run the applicable gate for the affected workspace. For cross-component changes, include the callers and consumers of the changed contract. Check the [ADX test strategy](../../../docs/testing/test-strategy.md) for integration and deployment coverage. Use [AFS acceptance](../afs-acceptance/SKILL.md) when the result depends on real mounts or interaction across roles.

Put generated output under `out/` or an explicitly configured external cache. Report the commands and exit status, the features or scoped tests selected, and any skipped or blocked gates. Report component, deployed, and cluster validation at the level actually exercised.
