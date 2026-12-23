---
name: adx-review
description: Review an ADX change for module boundaries, cross-layer contracts, state machines, and regression evidence. Use when reviewing a working-tree diff, specific commits, or a branch range. Task-specific, not a gate.
---

# ADX review checklist

Use this checklist on demand for a concrete change scope: working tree, listed commits, or a commit range. It is not a mandatory gate before merging and does not replace the task skills [ADX source navigation](../adx-source-navigation/SKILL.md), [ADX build and test](../adx-build-test/SKILL.md), or [AFS acceptance](../afs-acceptance/SKILL.md). Prefer the root development rules and the contracts checked out at the reviewed revision.

## Pin the scope first

- Record base, head, and merge-base revisions, working-tree state, and untracked files in scope. Resolve branch ranges to concrete SHAs before comparing.
- For a PR, use `git diff <base>...<head>` (three dots) to list changed files; a two-dot diff also shows changes merged into the target branch after the fork point. Compare two snapshots directly only when the user explicitly asks for that.
- Read the root `AGENTS.md` and the module `AGENTS.md` on each changed path (`recipes/adx-run/`, `afs/`).

## ADX-specific review points

| Area | What to check |
| --- | --- |
| Scope | What behavior needs to change? Could an existing mechanism solve it with less state or fewer dependencies? |
| Compatibility | For each affected [contract](../../../AGENTS.md#development-and-review-principles), check both directions of version skew, persisted data after upgrade and rollback, and behavior with the feature disabled. |
| Test changes | Compare modified or removed cases with the original contract. Would the tests still catch a regression? Look for duplicated setup and cases that could share fixtures or use parameters. |
| Environment vs AgentBinding | `platform` `adx_core::EnvironmentSpec`/`EnvironmentRecord` owns execution identity and lifecycle; `recipes/adx-run` `AgentBinding` owns product metadata and binds to a public Environment. Do not merge the two state machines. `RuntimeProfile` is deployment configuration (rootfs, bootstrap, Execd entry, env; see [naming](../../../docs/architecture/naming.md)) — check it does not introduce independent lifecycle state. |
| Gateway dependency direction | `gateway/apiserver` and `data-plane-gateway` (`adx-ingress`, `adx-relay`) must not depend on `recipes/adx-run/` or own Environment lifecycle. API Server stays small: public HTTP types, validation, direct Environment RPC clients. |
| Cross-layer error semantics | Queue-expiry diagnostics use `adx_core::scheduling::SchedulingFailure`: only queue expiry with confirmed cancellation before assignment returns `DEADLINE_EXCEEDED` / `never` / `not_started`. Ordinary RPC timeouts and disconnects with unconfirmed outcomes stay `same_operation` / `unknown`. Validation failures such as `INVALID_ARGUMENT` and `PERMISSION_DENIED` are also legitimately `never` / `not_started`; do not mix them with the queue-expiry rule. JSON, SSE, and SDK error fields align with [error-contract](../../../platform/api/http/error-contract.md). |
| Transport contracts | Internal gRPC stays Environment-centric; no legacy Frontend or POSIX protobuf adapters. Execd user operations use HTTP; runtime cooperation uses the Execd-initiated bidirectional gRPC stream; both share adx-core runtime types and state machine. |
| Naming | Environment SDK `adx-environment`/`adx_environment`/`ADX_`; owned Agent namespaces `adx`; gateway commands `adx-`; config and headers `ADX`. |
| Independent workspaces | `recipes/adx-run/` is its own Cargo workspace with its own checks (`make -C recipes/adx-run check`). Root workspace checks do not cover it. |
| Verification range | Check what was actually exercised: focused tests, `make rust-test`, `make docs-check PYTHON=<python>`, e2e profiles. Local unit or component tests must not be presented as multi-VM, Kubernetes, or full end-to-end proof. |
| Concurrency and shared state | With shared state: lock scope, I/O under lock, and race conditions. |
| Hot paths | Check new RPCs, Redis queries and full traversals. Compare performance under the same workload. |
| Tenant and diagnostics | Authorization boundaries and sensitive data in cross-tenant requests or diagnostic output. |
| CI coverage | Verify what the current commit's CI actually covers. For affected UT/ST not covered by the gates, ask the author for commit, environment, command, and result. |

## Evidence and output

- For each finding, give the file, line, baseline vs candidate behavior, and the contract or test that shows it. Separate newly introduced issues from pre-existing ones.
- Rank findings by impact, distinguish blockers from suggestions and propose a focused fix. On re-review, rerun the original cases where possible, verify follow-up evidence and check for regressions or unnecessary complexity.
- Follow the repository's check rules: read-only checks are allowed on the candidate; do not rewrite the candidate while reviewing. Route implementation fixes back to the author.
- Use [ADX source navigation](../adx-source-navigation/SKILL.md) to trace owners and contracts, and [ADX build and test](../adx-build-test/SKILL.md) to pick the right check for a fix.
