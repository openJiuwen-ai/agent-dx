# Scale task 03: author verification

Date: 2026-12-08 (Asia/Shanghai).

- Development base: `4375594d7d09aa484957f72506d1a667876dff9b`, fetched from official
  `openJiuwen-ai/agent-dx` master, rather than the plan's historical `cf857592`.
- Integration master: `1dd081bc7f849d7c71e3f9b9acce40403d814c02` (scoped V1 migration, merged without conflicts).
- Tested combined implementation: `700f74ae139fb00c98e9d128f0cb1978326495b3`.
  The initial task-only implementation `9a36e739114861a8f1e86c12d70d4c61f1c6c628`
  passed 793 functional tests before integration. The combined run below adds the
  two inherited upstream unit cases. Snapshot source versions use the committed
  Snapshot revision, so publication does not compare large template/reference
  payloads under the inventory lock.
- Included dependencies: task 01 `f8956530` / `8b1aefe3` and task 02
  `67902e4295c01925651ef6f8dade8be633b2e699`; ancestry checks passed.
- Branch: `perf/scale-03-artifact-index`.
- Worktree: `/Users/robb/.codex/worktrees/scale-03-artifact-index/agent-dx`.
- Protocol and follow-up integration: [artifact reference inspection](../development/artifact-reference-inspection.md).

## Environment and commands

Linux aarch64 in local Docker, Rust 1.95.0, Redis 7.2.5. Image:
`adx-heartbeat-linux-check:20261120`, image ID
`sha256:331b6f126c01a64f61a4b9a66faf59f811c8976b563fcc5bc89d815365b079c8`.
The checkout was mounted at its real absolute path so Cargo's manifest identity
and generated protocol bindings belong to this worktree. The dedicated target
volume is `adx-scale03-target-20261208` (`CARGO_TARGET_DIR=/target`).

Environment: `CARGO_BUILD_JOBS=2`, `CARGO_INCREMENTAL=0`,
`RUST_TEST_THREADS=2`, `CARGO_PROFILE_DEV_DEBUG=0`,
`CARGO_PROFILE_TEST_DEBUG=0`, `ADX_TEST_REDIS_SERVER=/usr/local/bin/redis-server`.
All long commands were delegated to execution-only workers; full output was
retained and monitored every 60–180 seconds. Workers did not edit source.

All paths below are relative to that worktree. Exact orchestration commands and
exit codes are retained in `out/scale-plan/03/linux-run.sh` and
`out/scale-plan/03/linux-11/exit-codes.txt`.

| Command | Result | Log |
| --- | --- | --- |
| `cargo check --locked -p adx-protocol -j 2` | exit 0 | `out/scale-plan/03/linux-11/protocol.log` |
| `cargo test --locked -p adx-protocol -p adx-coordinator --lib -j 2 -- --test-threads=2 --nocapture` | exit 0; 22 + 181 passed, 120 ignored here and executed by control-rpc below | `out/scale-plan/03/linux-11/unit.log` |
| `cargo test --locked -p adxlet --lib --test node_reconciliation --test reconciliation -j 2 -- --test-threads=2 --nocapture` | exit 0; 124 + 29 + 81 passed | `out/scale-plan/03/linux-11/adxlet.log` |
| `python3 build/ci/run.py storage --jobs 2 --output out/scale-plan/03/storage-linux-11` | exit 0; 165 passed, 3 filtered by the runner's `--ignored` selection | `out/scale-plan/03/storage-linux-11/02.log`, `result.json` |
| `python3 build/ci/run.py control-rpc --jobs 2 --output out/scale-plan/03/control-rpc-linux-11` | exit 0; 120 + 1 + 72 passed | `out/scale-plan/03/control-rpc-linux-11/03.log`, `result.json` |
| `cargo fmt --all -- --check` | exit 0 | `out/scale-plan/03/linux-11/fmt.log` |
| `make rust-check JOBS=2` | exit 0; default workspace Clippy and production unwrap checks passed | `out/scale-plan/03/linux-11/rust-check.log` |
| `cargo clippy --locked --workspace --all-targets --all-features -j 2 -- -D warnings` | exit 101; only the same four libublk/Serde errors as clean base | `out/scale-plan/03/linux-11/full-clippy.log` |
| `cargo clippy --locked -p adx-protocol -p adx-coordinator -p adxlet --all-targets -j 2 -- -D warnings` | exit 0, native macOS on task-only `9a36e739`; combined Linux workspace gate above covers the integrated source | `out/scale-plan/03/assignment-version-clippy-final.log` |
| `make docs-check PYTHON=out/scale-plan/03/docs-venv/bin/python` | exit 0; 14 tests, strict YAML duplicate-key validation, 210 documents / 1,473 links / 66 JSON examples / 5 SVGs; zero errors | `out/scale-plan/03/docs-check-integrated.log` |
| `git diff --check` and staged diff check | exit 0 | recorded with the delivery |

The functional run totals **795 passed, zero failed**. This counts the 120 ignored
Coordinator cases when they run in control-rpc. The runner still explicitly skips
`local_first::existing_terminal_claim_reconciles_a_late_commit_into_scheduler_accounting`
because its fixture assumes a 300 ms Redis budget. This task does not claim to
have executed that case or the three default-only Storage cases filtered above.

## Author UT/ST beyond the ordinary gate

These are local unit, socket/Redis component and simulated-scale tests. They are
not a standalone deployment, three-VM, Kubernetes or production capacity test.

| Scenario | Evidence |
| --- | --- |
| 100,000 shared references, stable-version Arc reuse, bounded changes and history gap | `storage::inspection::reference_tests`; `rpc::inspection_sync::tests` in `unit.log` |
| 100,000 Snapshots and 100,000 holds across 1,000 source nodes; query returns 100 shared Snapshot handles and copies no holds | `hundred_thousand_snapshots_and_holds_read_only_the_source_node`; `unit.log` |
| Another source node's Snapshot keeps an artifact referenced after its Environment drops the reference; deletion exclusion rejects a concurrent new reference while unrelated publication succeeds | `storage::checkpoint_contention_tests::committed_reference_index_preserves_cross_node_snapshots_and_excludes_new_references`; control-rpc log |
| Real Redis 512-way first publication with artifacts | `publication::concurrent_initial_publications_with_artifacts_preserve_every_result`; Storage log |
| Fixed reference set and skewed node directory each exceed the 64 MiB single-message size and assemble completely | `inspection::tests::chunks_larger_than_one_message_publish_only_after_last_page`; `inspection::skew_tests::skewed_node_catalog_exceeding_one_message_is_assembled_completely`; protocol unit log |
| Partial transfer, missing/reordered pages, changed epoch and changed recovery identity never authorize partial cleanup | protocol inspection tests, `large_node_record_is_paged_and_recovery_fences_an_unfinished_transfer`, and adxlet `interrupted_or_changed_epoch_reference_chunks_never_authorize_cleanup` |
| Slow reference continuation keeps reporting and does not apply an incomplete catalog | `slow_reference_continuation_keeps_heartbeats_and_does_not_apply_a_partial_catalog`; adxlet log |
| Active slow transfers renew the idle timeout; abandoned transfers expire | `slow_active_transfer_renews_idle_expiry`; Coordinator unit log |
| Same version sends no reference payload; Snapshot metadata changes do not advance unrelated source-node or shared-reference versions | `inspection_same_reference_version_sends_no_global_set` and scale reference unit tests |
| Cancelled/ambiguous writes and transport replacement require recovery; reconnect rebuilds the committed Environment reference index | inspection tests and `reconnect_rebuilds_reference_index_with_the_recovered_catalog` |
| A stalled response builder releases State; independent Snapshot writers and inventory reads do not wait for a slow transaction | existing `rpc::inspect_node_tests` plus `independent_writes_and_reads_do_not_wait_for_a_slow_snapshot_transaction` |
| Journal assignment queries retain only a fully received reference version and reuse it for the next query | `journal_assignment_queries_reuse_the_completed_global_reference_version`; adxlet log |

The lock tests use controlled blocking and successful `try_lock`, not a short
wall-clock sleep as a proxy for lock availability. The heartbeat tests retain
startup admission and live-session fencing assertions. Physical deletion still
requires the existing per-artifact guard and a current reference check.

## Simulated performance sample

Linux debug-profile sample from `linux-11/unit.log`, on a shared local host with
two test threads. These are measurements of the fixtures, not production SLOs.
The old-algorithm comparison runs a reproduction of the previous scan/clone
operations against the same in-memory data; it is not a separate deployed base.

| Work | Sample |
| --- | --- |
| Old Snapshot/hold query operations | 100,000 Snapshot visits, 100,000 hold copies, 50,599 µs |
| Indexed query | 100 Snapshot handles, zero Snapshot payload copies, zero hold copies, 1,561 µs |
| First 100,000-reference encoding | 2,788,890 B; 106,814 µs |
| Same-version reference payload | 0 B; completed views and encoded artifacts reused |
| Two changed identities with a cross-source retained reference | 53 B; 43 µs |
| Removed per-query hold-clone logical payload | 22,866,780 B |
| Shared wire-index logical payload | 16,177,780 B |

Logical bytes count the tested values and string capacities. They exclude tree
nodes, allocator overhead, reference-count/source membership indexes, and retained
historical persistent-map paths. Total index RSS and production p99 lock wait or
latency were not measured. Node records still travel independently from the shared
reference payload; task 06 owns change-triggered reconciliation policy.

## Failures retained and remaining boundaries

- Full-feature Clippy also fails on clean base
  `4375594d7d09aa484957f72506d1a667876dff9b`: `libublk-rs-sys 0.1.2` generates
  `blk_zone.reserved: [u8; 36]` and derives unsupported Serde implementations.
  Four E0277 errors occur at generated `ublk_cmd.rs:152/160`. Baseline evidence:
  `out/scale-plan/03/baseline-full-clippy.log`. This change does not repair that
  dependency or claim the complete all-feature gate passed.
- The reconnect index regression initially returned zero references after catalog
  recovery; `reconnect-red.log` retains the failure and `reconnect-green.log` the
  fix. The 512-publication test initially exposed remaining shared-header CAS
  contention; no-volume artifact publication now uses its object predicates and
  existing artifact exclusion rather than a global inventory workflow lock.
- Earlier macOS whole-adxlet UT hit the unchanged OverlayBD offline-release
  fixture. The complete Linux adxlet library suite above passed. Earlier Linux
  run 07 hit the unchanged lease-supervision timing fixture; isolated retry and
  the complete Storage retry passed (`linux-08/lease.log`, `storage-linux-08`).
- Intermediate validation mounted different worktrees at the same container path
  and reused old generated protocol bindings. Final runs 09–11 use the worktree's
  real path. Earlier failed logs remain available under their original run IDs.
- No real 1,000-node/100,000-Environment cluster load, production traffic, or task
  05 combined GC deployment was run. Local metadata and deletion-exclusion
  component tests do not replace those acceptance layers.
- Internal peers must deploy this protocol together. No mixed-version adapter,
  public SDK change or SDK version update is included.
