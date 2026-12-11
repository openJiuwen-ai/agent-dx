# Change-driven adxlet reconciliation: author validation

## Revision and scope

Base: `fa8c0f7e456408c1afd8a0c9e588000b851528d7`, fetched from the official
GitHub master on 2026-12-11 (Asia/Shanghai). Branch:
`perf/scale-06-reconciliation`. The implementation commit containing this report
is the code under test. The original checkout was left unchanged.

Dependencies verified as ancestors of this base:

| Dependency | Commit |
| --- | --- |
| 01 independent heartbeat | `f8956530ab541f2c0483a40c865d101c4a9c2915` |
| 02 node membership directory | `2f8e170b8bc8c5dbce5a5758d60abd8575069f17` |
| 03 inspection versions | `8e080a7ab64b7004c6b59bd25bef004754f2626c` |
| 03 complete inspection stream | `cedb42b88a8513184582b5365ab5a3fcc4ce6ace` |
| Inspection authority across writes | `7f4d6d875bc7853c4ff7e059d26d486c119c4cac` |
| Relay publication recovery | `96d9cdf73b3c1e01d4b46cdccd58a1cfd783513b` |

The Coordinator protocol, node-failure processing and recovery candidate queues
are unchanged. No SDK package or version changed. The node consumer reuses the
existing reference cache and completed directory versions. See the
[node lifecycle contract](node-lifecycle.md) for configuration and recovery rules.

## Behavior

The three triggers are a completed control/reference view, a local Controller or
runtime event, and the fallback full audit. Every normal poll still receives the
complete existing inspection protocol; this change removes repeated conversion
and controller comparison after an unchanged view. It does not eliminate wire
transfer or protobuf decoding.

A received version identifies session, Coordinator epoch, node directory,
snapshot directory, recovery generation and shared references. Only complete,
validated views replace authority. Received, enqueued and applied checkpoints are
separate. The applied checkpoint waits for successful work, pending changes,
audit cursors and inventory buffers to drain. A slow task does not withdraw
healthy node admission. Unknown unaccounted occupancy still restricts allocation.

Controller authority work is serialized per Environment. Each queued future owns
the actual assignment, runtime and Controller handle; existing generation and
same-controller checks remain authoritative. One active future and one latest
replacement are retained for a key. Orphan work additionally keys by runtime ID.
Completion of an older future cannot remove its replacement. The FIFO caps work
keys at 1,024 and active futures at 64. Rejected new keys retain a retry signal;
existing keys can still replace pending work. Pending changed IDs coalesce per
Environment and are bounded by the tracked object set rather than event count.

Per round, up to 128 changed IDs, 128 full-audit IDs and 128 inventory entries are
selected by default. Full-audit cursors progress independently of hot IDs. The
backend inventory API is unpaged; receiving and validating a full sample is still
O(N). Unprocessed unaccounted executions remain fenced across batches; fully
accounted large inventories retain admission. Classification holds the admission
lock for at most 128 membership checks at a time. Accounted IDs are rechecked
after adoption, so an individual recovery failure cannot retain a stale occupancy
fence. After successful unknown-runtime cleanup, a fresh inventory confirms occupancy before reopening admission; this
read never authorizes deletion. Directory conversion, validation and large view releases run off the main
Tokio thread. Large pending-ID updates yield every 128 insertions. Runtime operations run outside queue/map locks, in the existing
Controller queues. Only running/resource-holding controllers receive audit ticks;
normal authority comparison retains its existing data-only behavior.

Startup and session recovery preserve the full admission barrier, journal,
authority/inventory, ledger and Relay recovery. Pending old rounds are invalidated
before recovery; unstarted futures hold no admission read guard. An epoch/recovery
change requests inventory before applying the new authority. Version regression,
failed validation or cancelled application forces a complete refresh. A failed
read never supplies an empty catalog. Incomplete reference streams cannot publish
new references or authorize runtime/artifact deletion. Shared artifact references
include other nodes; Snapshot source identity is provenance.

## Measurement and detection tradeoff

The baseline was measured before selecting the 60-second default fallback audit.
The gRPC component fixture uses a 10ms report interval and 128 running records.
After initial startup/cache warmup, 20 unchanged cycles were measured with
cumulative node-wide work counters (`Adxlet::reconciliation_stats`). The baseline
measurement added only these counters and the measurement harness to the base;
the scheduling algorithm was unchanged. Running-status responses and orphan
inventory are mock-backed. Neither workload measures real backend inventory cost.

| Work in 20 steady rounds | Baseline | Optimized |
| --- | ---: | ---: |
| Converted records | 2,560 | 0 |
| Controller comparison entries | 2,560 | 0 |
| Started comparison tasks | 2,560 | 0 |
| Inventory calls | 20 | 0 |
| Maximum heartbeat gap | 10.885ms | 15.301ms |
| Lost orphan notification detection | 19ms | 994ms with a 1s test audit |

Logs: `out/scale-plan/06/baseline/work.log` and
`out/scale-plan/06/final-6/work.log`. These are short local measurements,
not a statistically established latency SLO. Startup work is excluded from the
steady counters in both runs. The optimized fixture shortens the configurable
audit to one second to exercise a real timer without a minute-long test.

Additional evidence:

- A 100ms audit detected an unnotified orphan in 108ms over the production gRPC
  client/server fixture.
- A virtual-clock test kept a silently exited runtime unchanged at 59s and
  discovered it at the default 60s audit deadline. This proves timer behavior,
  not a 60s wall-clock production result.
- A full audit detected missing execution reservation, silent exit and orphan
  cleanup. Once triggered, the combined local exit/orphan work took 199us in
  that mock-backed unit run.
- 1,000 cold object keys progressed while one slow key received 10,000 updates:
  peak keys 1,001, active limit 64, actual executions 1,002. A separate test
  reaches the hard 1,024-key bound and verifies backpressure and replacements.
- Existing blocked-inventory, blocked-inspection and interrupted-reference tests
  kept reporting; observed maximum gaps were 10.231–11.746ms at a 10ms interval.
- Existing 100,000-reference tests kept the single-thread event loop responsive;
  reference recovery took 145,256us with 10,400 event-loop progress steps in one
  component run. This is a reference-view test, not a 100,000-Environment cluster.

With successful reads and bounded object operations, dispatch latency after a lost
event includes the full interval T, the next poll P, bounded batch rounds and FIFO
waiting. For M controllers, R inventory entries and batch B, reaching the last
object can require another `max(ceil(M/B), ceil(R/B))` rounds. One reconciliation
cycle can also wait up to P for ongoing work, in addition to inspection/RPC time.
For the example P=5s and no more than 128 members/entries, allow T=60s plus one to
two poll/read/processing rounds before discovery. Queue service and cleanup can
add further time. Heavy skew must include batch and FIFO delay; 60s is not a hard
cleanup deadline. Persistent transport or backend failure has no finite successful
detection bound and never authorizes deletion. The initial full inventory sample
is immediate; the first timed audit has a node-specific phase within T, followed
by interval-spaced samples. Repeated authority retries do not postpone this timer.

The baseline sample period in supplied deployments was 5s; the measured 19ms
baseline uses the deliberately shorter fixture period. Optimized short-run
maximum heartbeat gaps ranged from 11.259ms to 19.077ms across recorded runs;
the final run was 15.301ms. This jitter is not a production heartbeat SLO. CPU, lock-wait latency,
RSS and real backend inventory timing were not profiled. No Redis traffic reduction
is claimed: the consumer still polls the same completed stream.

## Commands and records

All Rust commands used Rust 1.95.0, `CARGO_BUILD_JOBS=2`,
`CARGO_INCREMENTAL=0`, test threads 2 and isolated
`CARGO_TARGET_DIR=/Users/robb/.codex/worktrees/scale-06-reconciliation/target`.
Full output and exit codes are under `out/scale-plan/06/`; test workers did not
modify source and monitored at 60–180 second intervals.

The exact requested starting commands were run on base and updated code:

```sh
cargo test --locked -p adxlet --lib -j 2 -- --test-threads=2
cargo test --locked -p adxlet --test node_reconciliation --test reconciliation -j 2 -- --test-threads=2
```

| Run | Tests | Exit | Log |
| --- | --- | ---: | --- |
| Base library | 118 passed, 1 failed | 101 | `baseline/lib.log` |
| Base node reconciliation | 32 passed, 1 failed; Cargo did not continue to next target | 101 | `baseline/integration.log` |
| Base reconciliation, separately | 81 passed | 0 | `baseline/reconciliation.log` |
| New dirty-notification contract before implementation | 1 failed, latest update never ran | 101 | `baseline/dirty-contract.log` |
| Final library | 138 passed, 1 base failure | 101 | `final-6/lib.log` |
| Requested node reconciliation target | 32 passed, 1 base failure | 101 | `final-5/requested-integration.log` |
| Final reconciliation, separately | 81 passed | 0 | `final-6/reconciliation.log` |
| Final work/detection measurement | 1 passed | 0 | `final-6/work.log` |
| Final broad adxlet package | 707 passed, 1 ignored, 2 explicitly filtered base failures | 0 | `final-6/adxlet.log` |

The updated commands add `--nocapture` to retain measurement output; the starting
commands' package, target, concurrency and test-thread selection are preserved.
Logs in the table are relative to `out/scale-plan/06/`.

The 20 added library contracts cover unchanged views, one-object changes, shared
references, FIFO fairness, key/task bounds, replacement notifications, old-result
completion, missing ledger state, silent exits, orphan batches, default deadlines,
epoch/session/recovery changes, version regression, interrupted application,
unknown runtime notifications and old queued work at recovery. Existing component
coverage includes startup, journal replay, checkpoint/resume, concurrent creates,
revocation, Relay publication recovery and incomplete reference streams. Tests
that formerly required immediate late-runtime inventory now explicitly wait for
a short configured full-audit deadline.

Two failures were independently reproduced before implementation:

1. `sandboxd::overlaybd::tests::offline_release_survives_adxlet_restart_without_enrolling_unrelated_sandbox`:
   `overlaybd.rs:247` unwraps `None` on this macOS host. OverlayBD control requires
   Linux, so acquisition does not create the expected journal record.
2. `reference_recovery::startup_and_recovery_consume_only_complete_reference_views`:
   `reference_recovery.rs:234` fails the retained/orphan filesystem assertion.
   The directory-GC implementation is unchanged; this base fixture still fails
   with valid local source metadata. The failure remains open;
   passing incomplete-stream tests do not substitute for it.

The final broad package command was:

```sh
cargo test --locked -p adxlet -j 2 -- --test-threads=2 \
  --skip sandboxd::overlaybd::tests::offline_release_survives_adxlet_restart_without_enrolling_unrelated_sandbox \
  --skip reference_recovery::startup_and_recovery_consume_only_complete_reference_views
```

Its 707 passing tests include the final source changes; the two exclusions above
are not passing tests. The separately ignored test is
`main_backend_timeout_late_start_lost_response_and_restart_converge`, which requires
a dedicated empty sandboxd/main and a reachable OCI image. No zero-test target or
ignored/filtered case is counted as successful functional validation.

| Required check | Exit | Evidence |
| --- | ---: | --- |
| `cargo fmt --all -- --check` | 0 | `final-6/fmt.log` |
| `make rust-check JOBS=2` | 0 | `final-6/rust-check.log` |
| `cargo clippy --workspace --all-targets --all-features -j 2 -- -D warnings` | 101 | `final/clippy-all.log` |
| `make docs-check PYTHON=out/scale-plan/06/checks/venv/bin/python` | 0 | `checks/docs-final.log` |
| Strict YAML source and rendered Helm validation | 0 | `checks/strict-yaml.log` |
| `git diff --check` | 0 | `checks/diff-check-final.log` |

The default Rust gate includes formatting, all features/targets for the supported
Core workspace and the production unwrap policy. The explicit whole-workspace
all-feature check reaches unchanged Linux AFS code and cannot compile on macOS:
`afs/crates/transport/src/eventfd.rs:55` calls `libc::eventfd`, which is unavailable
on this host. No AFS source was changed to bypass that failure. A Linux whole-
workspace all-feature Clippy run remains unverified.

Documentation dependencies were installed in the task's isolated venv. Strict YAML
checking parsed 27 non-template tracked YAML files and 30 documents rendered from
the two minimal Helm examples using a loader that rejects duplicate mapping keys.
The final documentation gate passed 14 tests and checked 219 documents, 1,577
local links and 66 JSON examples, including OpenAPI schemas and references.
No Python source or architecture Markdown changed, so Python source checks and
architecture HTML regeneration were not applicable.

Focused logs include earlier implementation iterations; `final-6` records final
production source validation. The raw node target log is retained alongside its
base reproduction, and all its non-excluded cases also pass in the final broad run.

## Validation boundary

The evidence is local unit and in-process gRPC component testing. No real
sandboxd/jiuwenbox process deployment, Redis durability acceptance, multi-VM,
Kubernetes, live shared-artifact GC or 1,000-node/100,000-Environment combined
acceptance was run for this change. No deployment or SDK release is included.
