# Agent DX development

## Development skills

Read the skill for the task at hand. Follow the applicable `AGENTS.md` and use the commands and test contracts in the checked-out branch.

| Task | Skill |
| --- | --- |
| Find the source owner, request path, interface contract, or nearest test | [ADX source navigation](.agent/skill/adx-source-navigation/SKILL.md) |
| Choose build, lint, or developer test commands for a change | [ADX build and test](.agent/skill/adx-build-test/SKILL.md) |
| Validate OwnerFs or DFS with real mounts, multiple roles, or a release candidate | [AFS acceptance](.agent/skill/afs-acceptance/SKILL.md) |
| Review a change for module boundaries, cross-layer contracts, state machines, or regression evidence | [ADX review checklist](.agent/skill/adx-review/SKILL.md) |

## Boundaries

- `recipes/adx-run/` owns the official optional Agent reference implementation (Template/AgentBinding APIs, stateless Activators, and `adx-run-ingress`). Platform lifecycle access goes through the Environment capability interface; user Harness traffic uses shared Gateway forwarding.
- `platform/` owns Environment scheduling and execution, the Environment SDK, Coordinator, adxlet and Execd.
- `gateway/` owns the core Environment API Server (`gateway/apiserver`), the shared data-plane Gateway (`data-plane-gateway`, `adx-ingress`, `adx-relay`) and the node-local Egress data plane (`gateway/egress`, `adx-egress`), with zero dependency on `recipes/adx-run/` or Agent lifecycle. The Egress data plane is a bottom-layer module hosted by the Relay service; the node control plane reaches it only through the `egress_control` node-local contract, never through in-process calls.
- Root `crates/` owns product-wide error semantics, observability, process bootstrap support and transport mechanics. Platform domain models, protocol, scheduling and discovery remain under `platform/crates/`.
- Environment SDK uses adx-environment / adx_environment / ADX_ naming. Owned Agent namespaces use adx, Gateway commands use adx-, and config/headers use ADX. External runtime dependencies require functional replacement, not fabricated import renames. `docs/migration/sources.json` records exact provenance.
- Keep the Rust API Server small: public HTTP types, validation and direct Environment RPC clients. Preserve Environment entrypoints and legacy `/api/agent` proxy forwarding. Do not reintroduce the removed runtime SDK, function/Job packages, metadata watchers, or Agent dependencies into `gateway/`. Agent business logic and `adx-run-ingress` belong under `recipes/adx-run/`.

- Queue-expiry diagnostics use `adx_core::scheduling::SchedulingFailure`. Only confirmed cancellation before assignment may return `never / not_started`; preserve unknown outcomes for runtime/transport ambiguity. Keep JSON, SSE and SDK error fields aligned with `platform/api/http/error-contract.md`.

- Platform Environment (`adx_core::EnvironmentSpec` / `EnvironmentRecord`) owns execution identity and lifecycle. AgentBinding (`adx_agent_core::AgentBinding`) owns product metadata and binds to a public Environment; do not merge the two state machines. `RuntimeProfile` only configures rootfs/bootstrap.
- Process names: `adx-coordinator`, `adxlet`, `adx-apiserver`, `adx-ingress`, `adx-relay`, `adx-execd`.

## Development and review principles

- Compare current behavior with the acceptance criteria. Distinguish a bug fix from a requirement change or optional optimization. Reuse existing mechanisms and split unrelated work. Justify new state, caches, locks, protocols and defensive checks.
- Preserve existing behavior when a feature is disabled. Document intentional changes and the versions that must interoperate. Check affected contracts during upgrades, mixed-version operation and rollback.
  - Check Redis metadata reads and writes, Coordinator–adxlet RPCs and protocols between Ingress, Relay and Execd.
  - Check SDK–API Server requests and responses and the SDK–Execd Tunnel protocol.
  - For persisted records and internal messages shared across versions, accept additive optional fields, including in nested types. Give new fields a compatible default when absent and omit them on write when older readers require it. Older writers may drop unknown fields on rewrite. Do not add generic unknown-field storage or forwarding.
  - Keep public requests and deployment configuration strict where required, even when they share a type with stored data. Check every deserialization site before changing `deny_unknown_fields`. Preserve identity, authorization, isolation, version checks and mutually exclusive inputs. Gate changes that require new behavior until all readers support them.
  - Test both directions of version skew. Cover takeover or restart with added fields, a rewrite followed by another read, and rejection of malformed known fields. Verify that existing strict inputs still reject typos.
  - Avoid aliases and migrations for unpublished prototypes.
- Follow the [unknown field rules](docs/development/rust-coding-guidelines.md#unknown-field-handling). Ignore ordinary optional extensions and preserve the older behavior. Senders must establish support before relying on a new mandatory constraint.
  - Report rate-limited WARNs by sanitized field path at configuration and public request boundaries. Never log values or dynamic identifiers. Avoid repeated diagnostics for the same input.
  - Use native Serde for internal messages, responses, Redis and other persisted data. Keep path tracking out of shared types and hot paths.
  - Review each `deny_unknown_fields`, manual allowlist, tagged enum and flattened reader individually. Justify closed shapes with a specific failure case. Preserve known-field validation, identity, authorization, isolation and operation preconditions.
- Keep locks local to the state they protect and release them before I/O or expensive work. Check retry and recovery behavior, authorization boundaries and sensitive data in diagnostics.
- Reuse test fixtures and parameterize cases that differ only in inputs and expected results. Explain changes to existing test conditions or assertions against the intended contract.
- Provide reproduction steps and results for bugs, and before/after measurements for performance changes. For affected unit and system tests outside CI, record the revision, environment, command and result. List any tests not run.

## Builds and tests

- Internal gRPC contracts are Environment-centric; no legacy Frontend or POSIX protobuf adapters. Design new internal RPCs around Environment responsibilities; do not reuse old POSIX/function services. Execd user operations use HTTP. Runtime cooperation uses an Execd-initiated bidirectional gRPC stream; adxlet requires runtime_control configuration. HTTP control remains available for explicit operations and diagnostics. Both transports share adx-core runtime types and the same state machine.

- Root Cargo workspace includes the API Server; Python packages build independently.
- Use Makefile/native package commands. `build/` contains tracked scripts; outputs go to `out/` or explicitly configured external caches.
- Run focused checks for changed components; report runtime/cluster validation separately.
- Before committing Python changes, run `make python-check PYTHON_CHECK_BASE=<target-branch-ref>` against the PR's updated target branch, then the affected tests. See [Python precheck](docs/development/python-checks.md) for coverage and remote CodeCheck verification.
- Delegate long builds/tests/packaging to a narrow-context subagent when available: exact repo, commands, concurrency, success criteria and log path. The worker does not edit source. Keep complete logs, poll every 60–180 seconds and return compact results.

## Asynchronous tests and review

- Synchronize setup and assertions with observable events. Register the waiter before triggering work, release blocked operations explicitly, and signal completion after the expected state change. Distinguish a request starting from its completion.
- Avoid sleeps, fixed retry counts and busy polling to guess when work has finished. Use bounded timeouts to diagnose hangs. When testing a deadline or retry policy, control the clock or inject the triggering event and assert the specific outcome.
- During review, check that a slow worker or an early notification cannot change the verdict. Flag ignored errors, unrelated timeouts that can satisfy an assertion, and fixes that only increase a timeout. For a timing regression, verify the same scenario before and after the fix with the relevant operation delayed or blocked.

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
