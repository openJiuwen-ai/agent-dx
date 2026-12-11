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
healthy node admission. Allocation follows the configured resource,
oversubscription, pressure and maintenance policies; orphan cleanup progresses
independently and preserves retries until removal is confirmed.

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
O(N). Directory conversion, validation and large view releases run off the main
Tokio thread. Large pending-ID updates yield every 128 insertions. Runtime
operations run outside queue/map locks, in the existing Controller queues. Only running/resource-holding controllers receive audit ticks;
normal authority comparison retains its existing data-only behavior.

Unidentified Jiuwenbox native executions use one tracked work key in the same
queue after a complete current authority transfer. Native cleanup has a per-round
budget and rotating cursor, so a failed delete does not starve later IDs. The
current catalog protects authorized live executions. A backend-ID index and the
same per-backend gate used to register Creating protect concurrent starts; the
collector rechecks local ownership under that gate before deleting. Locks are
specific to a backend ID and do not cover other executions. Cleanup confirms
absence through the backend protocol; read/delete errors remain retryable. An
uncertain deletion retains its backend ID even after it vanishes from a listing;
only a start reusing that same ID waits for confirmed cleanup. Other IDs continue
to use the existing admission policies. Startup recovery still requires complete
native backend reads. If native deletion fails, unknown physical IDs remain in
adapter retry state while identifiable executions are returned for ledger and
Controller recovery; the next live inventory requests native cleanup. A failed
backend read still fails the initial recovery.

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

| Work in 20 steady rounds | Baseline | Initial task-06 optimized run |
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
the initial task-06 final run was 15.301ms. This jitter is not a production heartbeat SLO. CPU, lock-wait latency,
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
| Initial task-06 library | 138 passed, 1 base failure | 101 | `final-6/lib.log` |
| Initial task-06 node target | 32 passed, 1 base failure | 101 | `final-5/requested-integration.log` |
| Initial task-06 reconciliation | 81 passed | 0 | `final-6/reconciliation.log` |
| Initial task-06 work measurement | 1 passed | 0 | `final-6/work.log` |
| Initial task-06 package | 707 passed, 1 ignored, 2 explicitly filtered base failures | 0 | `final-6/adxlet.log` |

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

The task-06 broad package command was:

```sh
cargo test --locked -p adxlet -j 2 -- --test-threads=2 \
  --skip sandboxd::overlaybd::tests::offline_release_survives_adxlet_restart_without_enrolling_unrelated_sandbox \
  --skip reference_recovery::startup_and_recovery_consume_only_complete_reference_views
```

The initial delivery recorded 707 passing tests; the two exclusions above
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

The `baseline`, `iteration-*` and `final-6` logs record the initial task-06 delivery.
The admission/convergence follow-up records are listed separately below. The raw node target log is retained alongside its
base reproduction, and all its non-excluded cases also pass in the final broad run.

## Validation boundary

The evidence is local unit and in-process gRPC component testing. No real
sandboxd/jiuwenbox process deployment, Redis durability acceptance, multi-VM,
Kubernetes, live shared-artifact GC or 1,000-node/100,000-Environment combined
acceptance was run for this change. No deployment or SDK release is included.

## Admission and orphan convergence author checks

The follow-up keeps allocation governed by the existing configured resource and
pressure policies while orphan work retries independently. The Rust runtime
adapter hook now receives the complete Environment catalog and an object budget;
its callers and implementations are updated together. Coordinator wire contracts
and Python SDK versions are unchanged.

Author scenarios cover:

- Startup, session recovery and ordinary periodic cleanup failures while local
  resource reservation, a new Environment create/delete and healthy control succeed.
- A 400-entry orphan inventory processed in batches while allocation stays open;
  failed cleanup and late restore eventually disappear after the backend recovers.
- Inventory read failure retaining existing executions and live node authority.
- Unidentified supervisor/Conch cleanup retrying automatically without a session
  restart; one failed native delete does not starve other IDs under a one-object budget.
- Incomplete authority transfer preserving native resources, terminal catalog
  records becoming eligible for cleanup, and a create of the same backend ID
  waiting only for that ID's already-started cleanup.
- Native supervisor/Conch orphans present before first startup: failed deletion
  preserves admission after complete reads, and recovery of the backend permits
  automatic reclamation in later live cycles.
- An errored deletion retaining its ID through a later empty backend listing,
  then confirming absence before permitting reuse of that ID.

The backend must eventually provide complete reads and accept deletion for physical
reclamation to finish. Persistent backend failures have no fixed completion bound;
errors remain visible and retries remain scheduled.

The final follow-up was validated with these commands (the environment and the
two explicit baseline exclusions remain as recorded above):

```sh
cargo test --locked -p adxlet --test jiuwenbox_runtime native_orphan_ -j 2 -- --test-threads=2
cargo test --locked -p adxlet --test jiuwenbox_runtime --test sandboxd_rpc --test reconciliation -j 2 -- --test-threads=2
cargo test --locked -p adxlet --test reconciliation_work -j 2 -- --test-threads=2 --nocapture
```

| Follow-up run | Tests | Exit | Log |
| --- | --- | ---: | --- |
| Startup orphan contract before implementation | 1 failed with backend HTTP 503 | 101 | `native-startup-red/test.log` |
| Native orphan contracts | 7 passed | 0 | `native-startup-green/focused.log` |
| Native HTTP/UDS, reconciliation and sandboxd RPC targets | 53 + 81 + 58 = 192 passed | 0 | `native-startup-green/integration.log` |
| Full adxlet package with the same explicit baseline exclusions | 714 passed, 1 ignored, 2 filtered | 0 | `convergence-gates/adxlet.log` |
| Final work/detection measurement | 1 passed | 0 | `convergence-gates/work.log` |
| Format and default Rust gate | Passed | 0 | `convergence-gates/fmt.log`, `convergence-gates/rust-check.log` |
| Documentation/OpenAPI | 14 passed; 219 documents, 1,577 links, 66 JSON examples | 0 | `convergence-gates/docs.log` |
| Strict YAML | 27 source files, 30 rendered Helm documents | 0 | `convergence-final/strict-yaml.log` |

The final 128-member, 20-round measurement still records zero conversions,
comparisons, started checks and inventory reads in the unchanged steady period.
Lost-orphan detection took 1,008ms with the one-second test audit; the maximum
heartbeat gap was 15.930ms at a 10ms configured interval. The initial baseline
remains 2,560 converted/compared/queued entries, 20 inventories, 19ms detection
and a 10.885ms maximum heartbeat gap. These local samples retain the limitations
described above.

Intermediate `admission-red`, `convergence-red*`, `admission-green` and
`admission-final` logs retain failing contracts and fixture corrections. The
first broad follow-up caught an obsolete inventory-failure admission assertion
in `sandboxd_rpc`; that assertion now exercises continued admission plus retained
execution and successful later cleanup. The final broad command passes. The
explicit all-feature workspace Clippy attempt in `admission-final/clippy-all.log`
still stops in unchanged macOS-incompatible AFS code; the successful default Rust
gate covers all features and targets of the supported Core workspace.

## PR review of admission checks

PR #579 was opened against master `00c94358767c3ab48fba089bf1dfc9468ec11d1f`.
Its additional Helm and Coordinator-test commits do not overlap this change's
files. The review inspected reconciliation error handling, queue bounds,
ownership checks, native cleanup locks, lifecycle notifications and configuration.

Two overly broad admission paths were reproduced and corrected:

1. An individual adoption error set the node-wide allocation fence. It now keeps
   the current reservation and retries the affected Environment, while peer
   control and new allocations continue under the existing resource policies.
   A pending adoption still prevents advancing the applied version.
2. A directory version regression in the same session/epoch/recovery identity
   returned a generic application error, which the caller used to close admission.
   It now returns the existing stale-catalog outcome: discard the old response,
   retain the last trusted catalog/admission, and sample inventory before applying
   the next complete authority response. The stale response cannot authorize cleanup.

The first contract injects a conflicting local reservation, exercises healthy peer
control and a separate reservation, repairs the injected discrepancy, then verifies
adoption retries successfully without a new directory version. The second uses the
actual gRPC cycle, injects a regressed directory and an orphan, verifies admission
and execution preservation, then confirms a fresh inventory and successful removal.

```sh
cargo test --locked -p adxlet --lib reconciliation:: -j 2 -- --test-threads=2
cargo test --locked -p adxlet --test node_reconciliation --test reconciliation -j 2 -- --test-threads=2 \
  --skip reference_recovery::startup_and_recovery_consume_only_complete_reference_views
```

| Review contract | Tests | Exit | Log |
| --- | --- | ---: | --- |
| Adoption conflict before correction | 1 failed | 101 | `pr-review-red/adoption.log` |
| Regressed directory before correction | 1 failed | 101 | `pr-review-red/regression.log` |
| Reconciliation unit contracts after correction | 37 passed | 0 | `pr-review-green/lib.log` |
| Node and reconciliation integration after correction | 34 + 81 passed; 1 baseline case filtered | 0 | `pr-review-green/integration.log` |
| Full adxlet package with the same two baseline exclusions | 716 passed, 1 ignored, 2 filtered | 0 | `pr-review-final/adxlet.log` |
| Format and default Rust gate after review | Passed | 0 | `pr-review-final/fmt.log`, `pr-review-final/rust-check.log` |

Retained checks have concrete ownership or progress purposes: complete initial
authority/inventory and journal/ledger preparation, session invalidation, malformed
global facts, complete shared references, execution/generation/Controller identity,
same-backend-ID deletion confirmation, bounded background queues, and positive
audit intervals/batches. The same-ID guard prevents a late delete from removing a
new execution; it does not serialize different backend IDs. Queue saturation keeps
retry state and accepts replacements without denying ordinary Environment admission.
Read errors preserve trusted live state; incomplete data never becomes empty authority.

## CI follow-up and automated review

The first GitCode !446 unified report was labelled for `8fe4e467` but all five
component receipts identified `c689cfea`. Execd and Gateway exited zero; the
Platform, AFS and source-gate jobs ended with signal-style exit 143. The report
therefore rejected all five receipts with a commit mismatch. It is not validation
of the later head and must not be treated as a test pass for it. The original
report and complete component logs are retained in `ci-failure/`.

Automated review also exposed three reproducible defects:

- A device reservation conflict after restoring a missing scalar reservation
  left a half update. The monitor now rolls back only the scalar entry inserted
  by that tick under the same admission lock. Device restore validates before
  mutation. Healthy ticks retain the existing idempotent lookup/check behavior;
  they do not clone the full node ledgers. A regression verifies rollback,
  another owner's device preservation, twenty stable ticks and device-only repair.
- A direct error from live comparison lost the selected pending IDs. The error
  path now reinserts them and retains the full-refresh request before propagating
  the error. A regression verifies successful retry of the same directory version.
- A delete-before-create record could divert a native orphan into a cleanup path
  that left its pending physical ID behind. Empty-owner records now use the same
  backend-ID gate, physical cleanup and absence confirmation as unidentified IDs,
  then complete the pending entry. The regression covers both still-present and
  already-absent backend instances.

These contracts failed before the corrections: 37 of 39 reconciliation unit tests
passed with two failures, and the native contract failed once (`ci-red/lib.log`,
`ci-red/native.log`, exit 101). After correction, 39 unit tests and the focused
native/node/reconciliation/sandboxd targets passed: 54 + 34 + 81 + 58 tests,
plus the one work-measurement case, with the same reference-recovery baseline
exclusion (`ci-green/lib.log`, `ci-green/integration.log`, exit 0).

The unknown-runtime notification regression now warms the completed view first,
asserts that inventory would be skipped, injects an actual unowned execution, and
verifies that the notification changes the request to a full sample without
deleting anything before fresh authority. The work measurement uses a bounded
five-second observation window around the one-second audit policy and still
reports actual elapsed detection time. In the focused run it measured 914ms
detection and a 66.335ms maximum heartbeat gap at a 10ms configured interval;
these remain host-dependent short samples, not a heartbeat SLO.

Snapshot source identity remains provenance. The direct reconciliation API doc
now describes the Coordinator snapshot view and cross-node shared retention.
Snapshot publication identity validation and source-owned deletion checks remain
separate from consumer retention. The phase-one comment also states explicitly
that complete authority/inventory, owned reservations and Relay seeding precede
normal admission; orphan cleanup retries independently under the configured
resource and oversubscription policies.

| Final local follow-up check | Result | Exit | Log |
| --- | --- | ---: | --- |
| Full adxlet package with the same baseline exclusions | 719 passed, 1 ignored, 2 filtered | 0 | `ci-final/adxlet.log` |
| Independent work measurement | 1 passed; 992ms lost-orphan detection, 17.814ms maximum heartbeat gap | 0 | `ci-final/work.log` |
| Format and default Rust gate | Passed | 0 | `ci-final/fmt.log`, `ci-final/rust-check.log` |

The independent final measurement retains the same 128-member, 20-round workload
and records zero converted/compared/enqueued entries and inventory calls during
the unchanged period. Its audit policy is one second and heartbeat configuration
is 10ms. Both the focused and independent samples are retained; no production
latency bound is inferred from either sample.

The first complete five-group CI run for `b6d45de1` (`6e8e15d1bb824cf19b85ecf8e9439270`)
passed Execd, Gateway, AFS and source-gate, but failed the 1,000-record steady-work
unit test. Its fixed ten-round warmup had compared all records while only 924 of
the 1,000 initial tasks had started. Later rounds legitimately started the remaining
76 tasks, violating the fixture's premature steady-state queue-count assertion.
The fixture now waits, with a five-second test budget, for a Complete outcome,
empty pending IDs, matching received/applied versions and an empty task queue
before recording the unchanged-work baseline. The twenty-round zero-additional-work
assertions remain unchanged. This adjusts test warmup, not production scheduling.
The failed CI receipts and full logs are retained in `ci-watch/b6d45de1/`.

The corrected warmup test passed 30 separate local executions (one test per run),
then the complete library target passed 141 tests with the one documented macOS
OverlayBD baseline exclusion. Formatting and the default Rust gate also passed;
all four commands exited zero. Logs: `ci-warmup/repeat.log`, `ci-warmup/lib.log`,
`ci-warmup/fmt.log`, `ci-warmup/rust-check.log`. The prior 719-test package result
belongs to `b6d45de1`; this follow-up changes only the test warmup and its report.
