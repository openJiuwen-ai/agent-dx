# Scale task 08 author validation

Base: `4375594d7d09aa484957f72506d1a667876dff9b` (official master fetched on 2026-12-08).
The base includes task 02 commits `2f8e170b` and `76c5fce8`.
Branch: `perf/observability-scale-08-20261208`.

This record covers local macOS arm64 component validation with Rust 1.95.0 and
Redis 7.2.5. The 100,000-record datasets are generated fixtures, not a deployed
1,000-node cluster. Creation measurements include storage reservation, first
Running commit and observation publication; resume measurements cover durable
Running resume admission and observation publication, not runtime restore completion.

## Publication and counting semantics

| Observation | Update source | Read work |
| --- | --- | --- |
| Environment states by node/shard | Task 02 `Directory::publish` old/new pair | 16 short summary locks; no Environment snapshots |
| Starting count, missing start time, oldest wait | Same publication; ordered `(time, id)` set | Scalars per summary shard |
| Unrecovered and operation unknown | Same publication, latest interruption only | Fixed state counts |
| Queued first creations | Scheduler queue changes; recovery tickets excluded | Counts and extrema per scheduler shard |
| Lifetime business totals | Existing CounterUpdate object CAS, exact decimal deltas | 39 scalar dimensions plus metadata in one fixed hash |
| Pending retirement | Same retirement transaction; removal with fold | HSCAN of separate pending hash |
| Private details | Commit-driven compact view and equality indexes | At most 1024 candidates, copied in batches of at most 64 |

The existing object CAS, assignment/creation generation and result revision
checks remain authoritative. Summary updates run after those checks in the same
Redis script. Duplicate/replayed commits retain their original outcome and do
not increment totals. Retirement moves object facts into pending or retired
buckets; only new lifecycle deltas count. The historical seven-column reason
mapping remains covered by the original decoding tests.

Writers add no Redis round trip or summary CAS. In-memory publication adds
old/new scalar updates and O(log E) ordered/index operations for the changed
object under its node-summary shard and, when an interruption or unknown
operation is present, its object-detail shard. A node's labels occur in only
one summary shard. A node move takes its two summary locks in ascending order;
summary locks are released before the detail lock. Readers copy only the
maintained aggregate and merge it after releasing the lock; detail filtering
and JSON encoding also happen outside locks. There is no new global observation
workflow lock.

Startup and 300-second reconciliation use HSCAN pages with COUNT 512, deduplicate
scan results, decode/sum on the blocking pool and install only if epoch, header
and summary revision still match. Redis COUNT is a hint; this is recovery work,
not an HTTP scan budget. Reconciliation runs independently of the one-second
scalar reader and repairs Redis only; that reader is the sole display-cache
writer, avoiding publication of an older audit result after a newer read.
Failed summary reads preserve the previous snapshot and expose its increasing
age. Notifications are not the source of counts or index correctness.

Summary overflow marks the summary unavailable and preserves object lifecycle
commit behavior; it does not invent zero or truncate unsigned values. Coverage
initialization, epoch fencing and existing retirement-bucket overflow checks
retain their prior responsibilities. Clock skew suppresses unavailable wait age
and unknown-count samples rather than scanning timestamps to count future entries.

## Pagination and samples

`pagination=live_sharded_cursor`. Keep filters and URL-encode the opaque cursor.
The chosen equality index is retained in the cursor. An empty page can have a
continuation. Stop only at `next_cursor=null`. The scan budget is 1024 candidates
and the result limit is 1–1000. Totals come from the selected index only when it
fully represents the filter; otherwise `totals_exact=false` and totals are null.
Worker de-duplication reads per-index worker counts, with cost proportional to
workers rather than Environment records. Cross-page mutations are observable;
this is not a historical or globally atomic snapshot.

Ordinary metrics add no Environment-ID labels. Opt-in per-Environment metrics
retain O(E) formatting and output size. adxlet stats sampling remains independent
with a 32-request concurrency bound and existing request timeout. Missing/stale
resource samples omit memory totals and expose availability, missing and stale
counts; details retain sample age.

## Commands and evidence

All long commands run in isolated test workers, build jobs 2, with complete
logs under `out/scale-plan/08/`. Redis is the existing native 7.2.5 test binary.
The target directory is selected by
`eval "$(python3 build/cache/cargo_cache.py env --mode isolated)"`.

Original implementation/test revision: `c1a1689943794971c43db1c34cf93dc39ce7ca7d`.
The follow-up below adds test instrumentation and a Grafana consumer correction;
production Rust paths remain at this revision. The delivery report is committed
separately, with the performance-revision distinctions below.

| Command (from repository root) | Result | Log under `out/scale-plan/08/` |
| --- | --- | --- |
| `cargo test --locked -p adx-coordinator --lib -j 2 -- --test-threads=2` | 173 passed; 121 Redis-dependent/author cases ignored here | `unit-delivery.log` |
| `cargo test --locked -p adx-coordinator --test storage counter_compaction -j 2 -- --ignored --nocapture --test-threads=2` | 13 passed | `counters-06.log` |
| `python3 build/ci/run.py storage --jobs 2 --output out/scale-plan/08/storage-06` (macOS) | 167 passed | `storage-06/02.log` |
| `python3 build/ci/run.py control-rpc --jobs 2 --output out/scale-plan/08/linux-control-rpc-final-c1` (Linux, test threads 2) | 121 lib + 1 trace + 72 RPC = 194 passed | `linux-control-rpc-final-c1/03.log` |
| `python3 build/ci/run.py storage --jobs 2 --output out/scale-plan/08/linux-storage-01` (Linux, test threads 2) | 167 passed, 3 ordinary tests filtered by `--ignored`; storage code unchanged in subsequent summary-only commits | `linux-storage-01/02.log` |
| `cargo test --locked -p adxlet --lib metrics:: -j 2 -- --test-threads=2` | 7 passed | `adxlet-metrics-final.log` |
| `cargo test --locked -p adxlet --test pause_resume busy_controllers_do_not_starve_other_runtime_samples -j 2 -- --nocapture --test-threads=2` | 1 passed; 32 blocked controllers, 33 runtime samples, 1013 ms including the intentional 1-second hold | `adxlet-sampling.log` |
| `cargo test --locked -p adxlet --test pause_resume scale08_skewed_stats_are_bounded_and_missing_samples_remain_unknown -j 2 -- --nocapture --test-threads=2` | 1 passed; 64 samples, 32 delayed 200 ms, peak concurrency 32, total 205 ms | `adxlet-skewed-sampling.log` |
| `cargo test --locked -p adx-coordinator --lib scale08_redis_outage -j 2 -- --ignored --nocapture --test-threads=2` | 1 passed; real Redis process killed, State held, retained count 7, age 1.203 seconds; missing cache rejected instead of zero | `cache-age-delivery.log` |
| `make rust-check JOBS=2` | Passed, including workspace all-target/all-feature Clippy and unwrap policy; configured optional AFS exclusions | `rust-check-delivery.log` |
| `make docs-check PYTHON=out/scale-plan/08/docs-venv/bin/python` | Passed, including strict duplicate-key YAML validation | `docs-check-final-c1.log` |

Strict YAML checking is part of `build/docs/openapi_check.py`, whose
`UniqueLoader` rejects duplicate mapping keys; its normal success output is the
OpenAPI report rather than a separate YAML verdict.

Linux commands ran in the dedicated `adx-scale08-validation` Docker container,
Rust 1.95.0, Redis 7.2.5, CPU quota 2 and independent target volume
`adx-scale08-target-20261208`; the final comparison used the separately named
`adx-scale08-benchmark` container with the same quota and a serial build target.
This is native Linux arm64 container validation,
not a deployed ADX cluster. The container was stopped after validation; its
build cache and logs remain available.

## Author UT/ST scenarios beyond the ordinary unit run

| Scenario | Evidence |
| --- | --- |
| 100,000 published records; 1 and 8 scrapers; State deliberately held | `rpc::metrics::tests::scale08_hundred_thousand_shared_observations_and_sparse_pages` passed in Linux control-rpc; ordinary scrapers performed zero catalog snapshots |
| Sparse reason lookup and sparse time predicate | Same test: reason index examined 1 candidate; empty time-filter page examined exactly 1024, returned a continuation and null totals |
| Multi-page indexed queries | Same test traversed 100 matching records with page size 9, without duplication or loss |
| Oldest removal, worker move, duplicate publication and prepared rebuild | `summary_tracks_oldest_deletion_moves_duplicates_and_rebuild`; 100,000-to-1 replacement and nonduplicated node-summary labels also checked in scale fixture |
| 100,000 persisted Environment records and business facts; Redis restart | `scale08_summary_reads_are_fixed_and_reconciliation_repairs_missed_notifications`: summary matched authoritative sum 100001, then 100000 retained objects survived restart; totals unchanged after deleting the separately created live object |
| Duplicate commits, retired generations, node loss/recovery, historical reason mapping | 13 counter-compaction tests, storage observability cases and the legacy seven-column decoder tests passed |
| Missing notification/subscriber and summary repair | Transactions maintained totals without a notification consumer; deliberate summary corruption was repaired by authoritative reconciliation |
| Full unsigned precision and overflow | Exact `u64::MAX` Lua summary checked; overflow invalidated only the summary, preserving lifecycle behavior; retirement-bucket overflow test passed unchanged |
| Redis outage and missing history cache | `scale08_redis_outage_retains_counters_and_exposes_cache_age` killed Redis while State was held; counter 7 and increasing age remained readable; an absent cache returned unavailable |
| Slow and missing node samples | Skewed stats test and metrics unit tests; unavailable memory totals omitted, true sampled zero retained, details expose age |

The evidence directory retains failed/interrupted development runs. In
particular `control-rpc-06` on macOS had eight Volume-test failures because the
existing fixture requires `/proc/self/mountinfo`; the complete Linux rerun above
passed those scenarios. Earlier storage failures were fixed before the passing
runs. They are not passing acceptance evidence.

## Performance observations

The same `scale08_tests.rs` workload runs at the recorded base and measured
implementation revisions. The macOS table is from `45ff705b`; final `c1a16899`
also separates the low-frequency audit from scalar refresh. The Linux table
below runs final `c1a16899`. It publishes 100,000 synthetic records assigned across 1,000 node IDs;
these are not 1,000 registered live nodes. Each phase admits 30 creations and
30 Running resume demands; creation also includes fetching the committed record
for publication. Quantiles use sorted samples at floor((N-1)*p).

For the final comparison, test binaries were compiled and copied before timing,
then run in alternating base/head, head/base, base/head order, one invocation at
a time. Readers wait 200 ms after responses; admissions wait 50 ms between
pairs, outside the measured request latency. Faster responses still permit more
completed scrapes, so this is fixed pacing rather than identical completed QPS.
The following macOS table shows the median of three per-run statistics in milliseconds.

| Readers | Measurement | Base | Final code |
| ---: | --- | ---: | ---: |
| 0 | Creation P50 / P95 | 11.699 / 13.230 | 11.602 / 14.222 |
| 0 | Resume admission P50 / P95 | 4.704 / 5.671 | 4.880 / 5.733 |
| 1 | Scrape P95 | 567.450 | 7.715 |
| 1 | Creation P50 / P95 | 8.856 / 11.259 | 11.854 / 12.800 |
| 1 | Resume admission P50 / P95 | 3.863 / 4.887 | 4.728 / 5.555 |
| 8 | Scrape P95 | 852.212 | 10.522 |
| 8 | Creation P50 / P95 | 10.318 / 16.398 | 11.425 / 13.813 |
| 8 | Resume admission P50 / P95 | 4.688 / 10.409 | 4.715 / 5.507 |

Scrape P95 ranges across the three paired runs: with eight readers, base
823.412–1085.579 ms and final code 10.088–14.699 ms. Ordinary scrapes performed
six full catalog snapshots each at base and zero at final code. The committed
all-interruption fixture completed five one-reader scrapes in 17.405 ms and
40 eight-reader scrapes in 38.280 ms, with State held throughout.

The macOS results do not support a universal lifecycle latency non-regression
claim. One-reader creation/resume P50 and P95 are higher; all figures are
retained here, including the unfavorable cases. These debug-build/AOF-fsync
measurements use a shared host without an agreed production threshold.

Final comparison logs: `stability/node-{base,head}-{1,2,3}.log`, machine-readable
`stability/node-results.json`, `node-summary-code-revision.txt`, and the copied binaries
under `stability/bin/`. The workload file is identical in both checkouts.

The final Linux comparison uses the same workload and alternating order in a
2-CPU container, with no concurrent compilation. Each copied binary ran exactly
one test. Medians of three per-run statistics, in milliseconds:

| Readers | Measurement | Base | Final `c1a16899` |
| ---: | --- | ---: | ---: |
| 0 | Creation P50 / P95 | 7.318 / 9.329 | 7.677 / 8.937 |
| 0 | Resume admission P50 / P95 | 1.985 / 2.328 | 1.910 / 2.272 |
| 1 | Scrape P95 | 595.357 | 10.040 |
| 1 | Creation P50 / P95 | 4.329 / 6.630 | 7.961 / 9.175 |
| 1 | Resume admission P50 / P95 | 0.992 / 1.720 | 1.971 / 2.210 |
| 8 | Scrape P95 | 4277.579 | 13.806 |
| 8 | Creation P50 / P95 | 27.230 / 49.735 | 7.856 / 10.282 |
| 8 | Resume admission P50 / P95 | 1.829 / 8.150 | 1.909 / 2.795 |

Linux zero-reader P95 shows no observed additional commit-path latency in these
runs; eight-reader creation/resume P95 improves substantially. The one-reader
increase triggered the controlled follow-up below. This original saturation
workload waits after each completed response, so its offered rate and host CPU
load differ by implementation; it is not sufficient to establish lifecycle
latency regression. The unfavorable original data is retained. No real-cluster
SLO is inferred from either OS's data. Logs, binaries, revision and machine-readable results:
`linux-benchmark/{base,head}-{1,2,3}.log`, `linux-benchmark/bin/`,
`linux-benchmark/code-revision.txt`, `linux-benchmark/results.json`.

| Redis workload: 100,000 business records | Base | Final code |
| --- | ---: | ---: |
| 8 cumulative reads, P50 / P95 | 943.547 / 1013.465 ms | 0.209 / 0.250 ms |
| Full object records returned across 8 reads | 800,000 (8 HVALS) | 0 (8 fixed-summary HGETALL) |
| Fixed summary fields per read | Not applicable | 43, including metadata; 39 scalar dimensions |
| Empty pending-retirement round | 196 HSCAN pages, 25.295 ms | 1 empty-index page, 0.226 ms |

See `compare-redis-{base,head}-final.log`. A separate 100,001-record authoritative
reconciliation took 1406 ms on macOS and 1665 ms in the CPU-limited Linux run.
Subsequent 16 summary reads took 4.588 / 3.770 ms respectively, with exactly
16 fixed-hash HGETALL calls, zero HVALS and zero HSCAN. With one pending record
among 100,000 retained active records, compaction returned one pending fact and
left cumulative totals unchanged.

The Redis comparison uses unchanged storage code from the initial implementation;
subsequent node-summary and timer commits do not change these storage paths.

Plain starting-object fixture RSS before/after population was approximately
21/550 MiB at base and 21/561 MiB at head in an isolated run. The final fixture
where all 100,000 objects retain an interruption used 21,952/695,200 KiB RSS
before/after population; this includes authoritative records and indexes and is
not index-only allocation accounting. Optional detail output remains 100,090
series and 8,996,744 bytes in the comparison workload; one head run formatted it
in 344 ms. Caching does not remove per-instance detail formatting or wire cost.


The control-rpc runner skips
`local_first::existing_terminal_claim_reconciles_a_late_commit_into_scheduler_accounting`
for its existing 300 ms Redis timing fixture. This task does not change Claim
acceptance or late-commit reconciliation and does not claim that skipped case.

## Integration boundaries

Task 03 can add its own old/new hook beside the nine-line observation wiring in
`rpc/lifecycle/node_index.rs`; observation logic lives in `observation_index.rs`.
State summaries hash by node, while interruption detail indexes hash by object;
each node label occurs once across all state-summary shards.
Prepared directory build/install also rebuilds/swaps observations. InspectNode
protocol and artifact/Snapshot GC ownership are unchanged by this task.
Tasks 04/05 continue using CounterUpdate; its internal encoded argument adds a
delta list, and all existing writer scripts consume the same helper. Do not
introduce a writer that updates the object business hash without that helper.

No SDK package or version changes are included. Full runtime restore latency,
standalone/multi-VM/Kubernetes acceptance and production SLO validation remain
separate evidence requirements.

## Necessary defenses and remaining validation boundaries

- Existing epoch/object-version CAS checks reject stale lifecycle writes; summary
  installation additionally checks its own change revision to avoid overwriting
  concurrent facts read across HSCAN pages.
- Exact decimal addition preserves full unsigned counters. Summary overflow
  exposes unavailable telemetry while preserving the independently valid object
  commit; it does not impose a new lifecycle counter limit.
- HTTP filter length, duplicate-filter validation, page/result limits and cursor
  bounds constrain private request work. Existing tenant/ownership/lifecycle
  authorization is not derived from this observation cache.
- Reconciliation still allocates a temporary O(E) fact map to deduplicate HSCAN,
  and startup rebuild has O(E) work. Pending-index installation is proportional
  to pending retirement records. These are not per-scrape or per-object costs.
- The 300-second audit trigger was not subjected to a long soak; the reconciliation function, revision fencing and independent refresh wiring were checked with the focused tests and source review.
- This validation does not establish a real 1,000-node/100,000-runtime cluster
  SLO, public HTTP create latency or full runtime restore latency. The additional
  total RSS when every object retains a latest interruption is reported by the
  committed scale test; index-only allocation accounting is not isolated.


## Single-reader latency diagnosis, 2026-12-08

Follow-up test/consumer revision: `25e8858ad3720fbfbdc3def66f80ce202c67a0ef`.
The production Coordinator/storage code is unchanged from `c1a16899`.
The diagnosis corrects the benchmark comparison, rather than adding CPU work or
changing durability in the lifecycle path.

`rpc::scale08_latency_tests::scale08_fixed_cadence_latency_diagnosis` uses one
collector configuration per process, 100 warm-up and 200 measured admissions,
20 ms absolute admission cadence, and 1 Hz absolute scrape cadence. Each single-collector
case executes exactly six scrapes. It records every admission's reservation,
commit, record fetch, create publication, Running-resume admission and resume
publication. Separate Redis PING and same-transport revision reads are controls.
Rows, arrival lateness, Redis command statistics and cgroup throttling counters
are retained in JSON. Quantiles here use nearest rank; tables summarize the
median of three run P95s, not a percentile of pooled or selected samples.

The fixture still has 100,000 synthetic records across 1,000 node IDs. These
measurements use unoptimized Rust test binaries, Linux arm64 in Docker Desktop,
Redis 7.2.5 and AOF `appendfsync always`. The diagnostic `FSYNC=no` cases change
only the isolated Redis fixture; production durability is unchanged. They did
not remove the low-load difference. No other compile/test ran during timed
workloads.

Three controls separate implementation work from host execution conditions:

1. `CPU_MS=600` replaces metrics with a 600 ms CPU-only blocking task each second;
   it never reads the directory. The identical head binary's create P95 median
   changed from 5.851 to 4.087 ms, resume from 2.345 to 1.998 ms, and PING from
   0.485 to 0.282 ms. Reducing admission latency therefore does not require a
   different implementation or a directory scan: changing background CPU load
   alone reproduces it.
2. `BACKGROUND_CPU=1` adds identical continuous CPU-only work to both revisions
   while preserving their actual 1 Hz scrapes. The initial 2-CPU control was
   confounded: base had 31–36 throttled periods (308–498 ms) while head had none.
   Those results remain in the evidence and are not acceptance data. With a
   temporary 4-CPU quota, all six matched cases had zero throttled periods/time.
3. A shared `START_UNIX_MS` starts independent base/head processes at the same
   time. Each owns its Redis server, catalog and admissions, while both
   experience the same host load, including the base collector. Launch order
   alternates. This corroborates the matched-load result without a synthetic
   background task; it is a diagnostic comparison, not isolated-service
   throughput or cluster capacity evidence.

| Single collector, three runs | Base create / resume P95 (ms) | Head create / resume P95 (ms) | Base / head PING P95 (ms) |
| --- | ---: | ---: | ---: |
| 2 CPU, actual scrapes, no added work | 3.883 / 1.880 | 5.851 / 2.345 | 0.204 / 0.485 |
| 2 CPU, CPU-only replacement | 3.915 / 1.810 | 4.087 / 1.998 | 0.251 / 0.282 |
| 4 CPU, matched background + actual scrapes, no throttling | 3.164 / 1.256 | 2.649 / 1.207 | 0.137 / 0.158 |
| 4 CPU, simultaneous actual scrapes, no added work | 4.058 / 2.105 | 3.964 / 2.252 | 0.227 / 0.234 |

Matched 4-CPU run pairs (base → head) were create 4.317 → 2.777,
2.787 → 2.371, 3.164 → 2.649 ms, and resume 2.235 → 1.281,
1.182 → 1.168, 1.256 → 1.207 ms. No pair showed higher head admission P95.
Create publication P95 medians were 17.208 → 20.750 microseconds; resume
publication 9.417 → 12.292 microseconds (exact values in raw JSON). The added
summary maintenance has a small measurable cost, not a zero-cost claim. Redis
EVAL mean server execution medians were 14.03 → 17.12 microseconds across the
whole fixture's EVAL mix; this is not a per-commit percentile or a direct measure
of only the helper. No extra writer round trip was introduced.

Base actual scrapes performed 36 catalog snapshots per six scrapes; head
performed zero. In the first split-stage base run, admissions during a scrape
had faster Redis controls but create-publication P95 1.260 ms versus 0.026 ms
between scrapes, exposing the old scan's record-lock interference separately
from the host-load effect. The head publication stage remained tens of
microseconds. P95s of separate stages cannot be added to obtain total P95.

The observed millisecond single-reader increase is a systematic workload/host
execution bias plus run variation, rather than evidence of a millisecond
regression in the added observation publication/counter code. Fixed-rate,
matched-load controls do not reproduce that millisecond regression. The shared-
host control still has a 0.147 ms (7.0%) higher median resume P95, with head higher
in two of three pairs; this residual is retained and does not certify exact
latency equality. Create P95 is lower in two of three shared-host pairs. These
controls establish the dominant load bias, not that every remaining difference
is random noise. The experiments do not
identify a particular CPU-frequency, idle-state or hypervisor mechanism; no
frequency tracing was performed. They close this local diagnosis, not a universal
latency guarantee. Stable target-host thresholds, optimized-build public-API
latency, runtime restoration and real-cluster SLO acceptance remain separate.

The old `scale08_compare_scrapes_and_lifecycle_admission` is explicitly labeled a
saturation workload. Use the fixed-cadence diagnostic for latency comparisons.
The nonignored paused-clock contract
`scrape_starts_follow_the_clock_instead_of_response_completion` proves that a
40 ms response does not shift starts away from 0, 100, 200 and 300 ms.

Reproduction (from each checkout, build concurrency 2; run one case at a time
unless reproducing the explicitly simultaneous control):

```sh
cargo test --locked -p adx-coordinator --lib --no-run -j 2
ADX_SCALE08_LATENCY_READERS=1 \
ADX_SCALE08_LATENCY_SAMPLES=200 ADX_SCALE08_LATENCY_WARMUP=100 \
ADX_SCALE08_LATENCY_ADMISSION_MS=20 ADX_SCALE08_LATENCY_SCRAPE_MS=1000 \
ADX_SCALE08_LATENCY_FSYNC=always \
ADX_SCALE08_LATENCY_OUTPUT=/tmp/scale08-latency.json \
cargo test --locked -p adx-coordinator --lib -j 2 \
  rpc::scale08_latency_tests::scale08_fixed_cadence_latency_diagnosis \
  -- --exact --ignored --nocapture --test-threads=2
```

Copy the test module and its fixture helper/module registration unchanged to the
recorded base checkout; do not replace baseline production modules. Select
`ADX_SCALE08_LATENCY_CPU_MS=600` for the CPU-only replacement or
`ADX_SCALE08_LATENCY_BACKGROUND_CPU=1` for matched background work. The shared
start is a future Unix millisecond timestamp converted once to a monotonic
clock. For simultaneous control, the archived `run-simultaneous.py` and per-case
`*-command.json` contain the exact launch sequence and arguments. CPU quota was
restored to 2 after each expanded-quota control.

All follow-up artifacts are under `out/scale-plan/08/followup-single-reader/`:
`{base,head}-{0,1,heat,no-0,no-1}.{log,json}` retain exploratory controls;
`{base,head}-{actual,matched,placebo}-{1,2,3}.{log,json}` retain the full first
matrix; `*-matched4-*.{log,json}` retain the nonthrottled control;
`*-simultaneous-*.{log,json}` retain the shared-host control. Build logs, binary
hashes, the launch script and machine-readable `results-summary.json` accompany
them. The first exploratory four cases lack cgroup statistics because the
initial instrumentation checked only the v2 path; later cases explicitly support
this container's cgroup v1 path. Missing measurements are not zero.

| Follow-up validation | Result | Log in follow-up directory |
| --- | --- | --- |
| Ordinary Coordinator lib UT, `cargo test --locked -p adx-coordinator --lib -j 2 -- --test-threads=2` | 176 passed, 123 ignored | `unit-followup.log` |
| Future creation timestamp with State held, no catalog snapshots, skew flag exposed and unavailable age samples omitted; clearing the record restores zero samples | 1 passed | `clock-skew-contract.log` |
| Fixed-cadence paused-clock contract | 1 passed | `clock-contract-v3.log` |
| 40 isolated/paired diagnostic cases, 200 measured admissions each | 40 passed; 8,000 measured create/resume pairs | Individual logs/JSON above |
| `make rust-check JOBS=2` | Passed: fmt, workspace all-target/all-feature Clippy, unwrap policy | `rust-check-followup.log` |
| `make docs-check PYTHON=out/scale-plan/08/docs-venv/bin/python` | Passed: OpenAPI strict YAML, 14 tests, 209 documents | `docs-check-final.log` |

The Grafana Wait Age Validity consumer now plots the existing fixed-dimension
clock-skew flag alongside unknown-age counts. It does not turn unavailable
counts into zero or scan objects to count future timestamps. Other reviewed
suggestions did not require code changes: publication subtracts the exact prior
record under its record shard; reconciliation contention returns retryable
Unavailable, while Conflict fences the obsolete epoch's audit. All three review
threads were answered and resolved after verification.
