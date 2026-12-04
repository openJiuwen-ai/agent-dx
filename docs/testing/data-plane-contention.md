# Data-plane contention validation

The task-10 changes cover Ingress route publication, traffic aggregation and
backend HTTP pool maintenance. The RouteFrame wire contract and Coordinator
publication are unchanged. Task 11 must validate combined real route changes and
business traffic on the integrated commit.

## Reproduce

Use an isolated worktree target and keep both revisions' build profiles and
host load comparable. The commands below use debug builds with debug info and
incremental compilation disabled; results are not release-mode capacity numbers.

```sh
export CARGO_TARGET_DIR="$PWD/out/scale-plan/10/target"
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo test --locked -p data-plane-gateway --features mock-e2e --lib -j 2 -- --test-threads=2
cargo test --locked -p data-plane-gateway --features mock-e2e --lib -j 2 scale_data_plane_contention -- --ignored --nocapture --test-threads=1
ADX_TRAFFIC_BENCH_MODE=metered cargo test --locked -p data-plane-gateway --features mock-e2e --lib -j 2 loopback_traffic_overhead -- --ignored --nocapture --test-threads=1
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

Run the combined contention probe at least three times per revision, saving
complete output and process resource usage, for example with `/usr/bin/time -l`
on macOS. `SCALE10` lines record workload and distributions. It constructs 100,000
routes and 20,000 registered byte-counter pairs, performs three full route
replacements while four threads read admission snapshots and scrape traffic,
and runs concurrent connection registration, close and incremental route writes.
Each load thread pauses 100 microseconds between operations. There is no warmup
beyond initial fixture construction. Route replacement timers exclude incoming
cache construction; total duration includes it. Final assertions compare each
route's full content, final incremental execution identity, count and byte total.
The registration/close probe measures in-memory bookkeeping, not TCP handshakes.
The separate loopback probe measures actual forwarding throughput and request
latency, but does not combine route replacement and pool churn with sockets.

Correctness tests also cover reads while replacement preparation is paused,
revision retention and deletion through aliases, concurrent scrape/sample/close,
bounded sampling, background sampler progress, endpoint key reuse, invalidation
of older revisions, and bounded reaping with borrowed endpoints.

## Evidence boundaries

No latency SLO is assumed. Compare P95/P99 and maxima, not only averages. The
combined probe's final oracle does not prove every production authorization
path; existing revocation, command-watch isolation and HTTP-fallback tests
remain required. Existing ignored tests are not counted as passing unless
explicitly selected. CPU/RSS from a Cargo wrapper includes build-driver overhead;
use the compiled test executable directly for process-only resource comparisons.

Replacement preparation records intervening increments and merges them before
publishing, so stale snapshots cannot overwrite a newer execution or deletion.
Only concurrent replacement builders serialize across their full preparation.
The initial snapshot copy keeps other writers on the writer gate so they cannot
queue an exclusive publication waiter ahead of admission readers. Other writers
also serialize during final revision assignment, publication and event delivery. A large change set can still delay another writer in that final phase.
Requests only share the short publication lock; reclamation and notification
construction happen outside it. HTTP pool selection uses a global
registry lock for indexed lookup and bounded candidate selection; individual
queues have separate locks. No new runtime, storage or cluster scale guarantee
follows from these local checks.

The ignored `traffic_sampling_lock_bound` probe adds 100,000 registered counters,
four concurrent scrapers and connection churn, then measures 512 sampler calls.
It asserts the 256-entry budget on every call and checks the exact final byte
count. Its reported maximum includes lock acquisition and bookkeeping, so it is
a conservative upper bound on shard lock hold time, not an isolated hold-time
measurement. Run it explicitly with `--ignored --nocapture --test-threads=1`.
