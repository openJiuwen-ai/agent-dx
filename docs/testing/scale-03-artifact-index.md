# Scale task 03: author verification

Date: 2026-12-10 (Asia/Shanghai).

- Development base: `4375594d7d09aa484957f72506d1a667876dff9b`, official master with
  tasks 01 (`f8956530` / `8b1aefe3`) and 02 (`67902e4295c01925651ef6f8dade8be633b2e699`).
- Integrated master: `1dd081bc7f849d7c71e3f9b9acce40403d814c02`.
- Previous delivery: `d46d95891484d04805128a51cd4419d4bd2b18e1`.
- Tested implementation: `443fe8c69ac2decbd5dfc6edc0edf571ea68e806`.
- Official master fetched again at `ef6cdafe` before this refinement; the owning
  inventory, reference, inspection and protocol paths had no upstream changes.
- Branch: `perf/scale-03-artifact-index`; worktree:
  `/Users/robb/.codex/worktrees/scale-03-artifact-index/agent-dx`.
- [Protocol, locking and task 05/06 integration](../development/artifact-reference-inspection.md).

## Environment and exact commands

Local Docker Linux aarch64, Rust 1.95.0, Redis 7.2.5. Image
`adx-heartbeat-linux-check:20261120`:
`sha256:331b6f126c01a64f61a4b9a66faf59f811c8976b563fcc5bc89d815365b079c8`.
The checkout and common Git directory were mounted at their actual absolute paths;
`CARGO_TARGET_DIR=/target` uses the dedicated `adx-scale03-target-20261208` volume.

`CARGO_BUILD_JOBS=2`, `CARGO_INCREMENTAL=0`, `RUST_TEST_THREADS=2`,
`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`,
`ADX_TEST_REDIS_SERVER=/usr/local/bin/redis-server`. Execution-only subagents ran
long commands with complete disk logs and 60–180 second monitoring; no worker
changed source.

Paths below are relative to `out/scale-plan/03/refine-20261210/` in this worktree.
Exact orchestration is retained in `linux-run.sh` and `linux-resume.sh`; exit codes
are in `linux-01/exit-codes.txt` and `linux-02/exit-codes.txt`.

| Command | Result | Log |
| --- | --- | --- |
| `cargo check --locked -p adx-protocol -j 2` | exit 0 | `linux-01/protocol.log` |
| `cargo test --locked -p adx-protocol -p adx-coordinator --lib -j 2 -- --test-threads=2 --nocapture` | exit 0; 23 + 186 passed, 122 ignored here and executed by control-rpc | `linux-01/unit.log` |
| `cargo test --locked -p adxlet --lib --test node_reconciliation --test reconciliation -j 2 -- --test-threads=2 --nocapture` | exit 0; 125 + 30 + 81 passed | `linux-01/adxlet.log` |
| `python3 build/ci/run.py storage --jobs 2 --output out/scale-plan/03/refine-20261210/storage-linux-01` | exit 0; 165 passed, 3 default-only cases filtered by the ignored-test selection | `storage-linux-01/02.log`, `result.json` |
| `python3 build/ci/run.py control-rpc --jobs 2 --output out/scale-plan/03/refine-20261210/control-rpc-linux-02` | exit 0; 122 + 1 + 72 passed | `control-rpc-linux-02/03.log`, `result.json` |
| `cargo test --locked -p adx-apiserver --test host_path_denylist --test e2b_network --test reload --test readiness_drain --test create_replay -j 2 -- --test-threads=2 --nocapture` | exit 0; 106 passed, 1 ignored | `linux-02/apiserver.log` |
| `cargo fmt --all -- --check` | exit 0 | `linux-02/fmt.log` |
| `make rust-check JOBS=2` | exit 0; default workspace Clippy and production unwrap checks passed | `linux-02/rust-check.log` |
| `cargo clippy --locked --workspace --all-targets --all-features -j 2 -- -D warnings` | exit 101; only the four baseline libublk/Serde E0277 errors | `linux-02/full-clippy.log` |
| `cargo check --locked -p adx-protocol -p adx-coordinator -p adxlet --all-targets -j 2` | exit 0, native macOS | `check-01.log` |
| `cargo test --locked -p adx-coordinator --lib storage::inspection -j 2 -- --test-threads=2 --nocapture` | exit 0; 12 passed, 3 Redis cases ignored in this native phase | `inspection-green.log` |
| `make docs-check PYTHON=out/scale-plan/03/docs-venv/bin/python` | exit 0; 14 tests, strict YAML duplicate-key check; 210 docs / 1,473 links / 66 JSON / 5 SVG, zero errors | `docs-check.log` |

The functional/component total is **911 passed, zero failed** after the recorded
control-rpc retry (209 + 236 + 165 + 195 + 106).

The existing runner skips
`local_first::existing_terminal_claim_reconciles_a_late_commit_into_scheduler_accounting`
(300 ms Redis fixture). The API Server Prometheus evidence case requires native
Prometheus and is also outside this run. Ignored or filtered cases are not counted
as passed. Repeated native/isolated retries are not added to the functional total.

## Author UT/ST and observed boundaries

These are local unit, socket/mTLS/Redis component and simulated-scale tests.
They are not a standalone deployment, three-VM, Kubernetes or production load run.

| Scenario | Evidence |
| --- | --- |
| Removing the largest metadata variant falls back to the remaining size and scope; duplicate owners keep the old version until the last owner leaves | `reference_metadata_follows_the_remaining_live_owners` |
| Removing a representative with equal-size alternatives changes to a still-referenced scope | `reference_metadata_does_not_keep_a_retired_scope_at_the_same_size` |
| A removed Snapshot owner produces an upsert with the remaining Environment metadata, rather than removing its identity | `removing_a_snapshot_owner_sends_the_remaining_environment_metadata` |
| A rebuild paused before Redis reads or before construction does not block an independent real Redis Snapshot commit; the old rebuild is rejected and a subsequent rebuild includes that commit | `inventory_recovery_allows_commits_during_reads_and_construction`, executed by control-rpc |
| Pending writes, ambiguous cancellation, superseded rebuilds and transport changes cannot publish stale inventory or invalidate a completed newer rebuild | `recovery_rejects_pending_cancelled_and_superseded_work`, `transport_replacement_fences_an_in_flight_inventory_writer` |
| 100,000 references / 100,000 Snapshots and holds, 1,000 source nodes; version reuse, bounded delta/history gaps and zero hold copies for one node | `storage::inspection::reference_tests`, `rpc::inspection_sync::tests` |
| Cross-node references and concurrent new-reference/deletion exclusion | `committed_reference_index_preserves_cross_node_snapshots_and_excludes_new_references` |
| 512 concurrent initial publications with artifacts | `publication::concurrent_initial_publications_with_artifacts_preserve_every_result` |
| Reference and skewed node-directory payloads above 64 MiB; interruption, EOF, ordering, epoch and recovery fencing | protocol inspection and Coordinator inspection regressions |
| Slow synchronization keeps heartbeats progressing; cancelled streams release captured owners; journal lookup retains its total deadline | adxlet node-reconciliation and Coordinator inspection regressions |
| Local references stay countable for deletion but do not enter the global wire set; repeated Snapshot/hold events stay balanced | reference unit regressions |

Metadata and recovery contracts were tested before implementation. Two metadata
cases failed with the departed scope / size; the real Redis case failed because
recovery blocked the independent durable write. Logs: `metadata-red.log` and
`recovery-red.log`. Their corresponding cases pass in the completed suites.

Recovery uses only a short revision/pending-count check for publication. It holds
no global lock during Redis waits or full construction; construction runs on a
blocking worker. Concurrent changes return `Unavailable` to the existing recovery
retry path. Sustained Snapshot/hold churn can require repeated attempts; recovery
completion latency under that load has not been measured. An unavailable reference
view never proves zero references. Physical deletion retains current-reference
validation and the existing artifact exclusion guard.

## Simulated performance sample

Linux debug-profile sample from `linux-01/unit.log`, two test threads. The old
algorithm is reproduced against the same in-memory fixture, not a deployed base.

| Work | Sample |
| --- | --- |
| Old query | 100,000 Snapshot visits and 100,000 hold copies; 51,742 µs |
| Indexed query | 100 shared Snapshot handles; zero Snapshot payload/hold copies; 187 µs |
| First reference encoding | 2,788,890 B; 128,645 µs |
| Same-version reference payload | 0 B |
| Two-identity delta preserving another source's reference | 53 B; 38 µs |
| Old hold clone logical payload / current wire-index logical payload | 22,866,780 B / 16,177,780 B |

Logical bytes exclude tree nodes, allocator overhead, metadata-variant counts,
source membership and retained persistent-map paths. They are not total RSS.
Production p99, lock-wait SLOs and actual 1,000-node capacity remain unverified.

## Production diff and remaining failures

Against integrated master `1dd081bc`, production Rust/proto source is
**+1,384 / -453 lines, net +931 in 24 files**. Tests, cfg(test) items and docs are
excluded; comments/formatting are included. Two dependency metadata lines are
additional. The previous +881 net became +931: current metadata multiplicities
and short recovery publication bookkeeping replace historical metadata retention
and the long recovery barrier; client identity deduplication was removed.
Details: `production-diff.json`, generated by `production_diff.py`.

- Complete all-feature Clippy has a clean-base blocker: `libublk-rs-sys 0.1.2`
  generates unsupported Serde derives for `[u8; 36]`. Clean-base evidence remains
  `out/scale-plan/03/baseline-full-clippy.log`; the final run above reports its
  actual outcome separately from default workspace rust-check.
- The first complete control-rpc run failed
  `local_first::claim_rpc_auth_session_directory_and_real_delayed_redis_write`
  with Redis `Unavailable` after its deliberate 500 ms write pause. The unchanged
  fixture passed in isolation (`linux-02/delayed-claim.log`) and the complete
  control-rpc retry passed. The failure remains in `control-rpc-linux-01/03.log`;
  its timing-related cause is not independently established.
- No real cluster capacity, production traffic or task 05 combined GC deployment
  was run. Recovery retry latency and metadata-count index RSS remain unmeasured.
- Internal peers use the streaming contract together. Public SDK APIs and versions
  are unchanged.
