# Author-run data-plane validation record

These checks supplement ordinary unit-test gates. They were run locally on
2026-12-04–05; they are component and synthetic stress evidence, not a production
capacity or creation-latency acceptance result. See the
[reproduction commands and test boundaries](data-plane-contention.md).

## Tested revisions and environment

- Original implementation base: `cf8575922118a95dbb9d97e08339f4fe7f6bce7a`.
- Implementation head: `28b76ed7a1401c542335d8242bf4d29067a6c798`.
- Benchmark follow-up head: `88f281b3a3076d6b11a69325bf5e54a48a31b217`.
- The PR rebases those changes onto `5692e7ffcc54093609d39b992835c3cfc692bea6`.
  Historical numbers below remain attached to the original tested revisions;
  rebasing does not make them measurements of the updated dependency graph.
- Apple M5, 10 CPUs, 32 GiB, macOS arm64, Rust 1.95. Shared developer host,
  no CPU pinning. Long builds/tests ran through separate execution workers,
  with full logs retained under the author's `out/scale-plan/10/`.
- Original contention comparison: debug/test profiles, debug info and
  incremental compilation disabled. Sampler comparisons: optimized release
  test binaries, default opt-level 3, debug info and incremental compilation
  disabled. Performance runs invoked compiled executables after builds ended.

## Correctness and manual checks beyond default gates

| Check | Workload and oracle | Recorded result |
|---|---|---|
| Concurrent route publication | 100000 routes, replacements plus incremental writes and admission readers; compare final routes, revisions and identities | Three comparisons per revision passed |
| Traffic accounting | Concurrent scrape/sample/close; exact final aggregate and per-connection bytes | Unit tests and all sampler experiment invocations passed |
| Sampling budget | 100000 counter registrations, four scrapers and registration/close churn; 512 batches, each at most 256 entries | Three explicit runs passed |
| Pool maintenance | Instance index isolation, bounded reaping, borrowed endpoints and reused endpoint identities | Deterministic regression tests passed |
| Socket forwarding | Actual loopback forwarding and echo, independently of route replacement | Three comparisons per revision passed |
| Sampler experiment | Bulk forwarding, RTT clients, connection churn and four scrapers together | 36 primary runs, 12 longer confirmation runs and 12 frequency runs passed |

Default gates on the benchmark follow-up: 242 library tests passed, six ignored;
four mock E2E tests passed; fmt, Gateway Clippy, strict YAML/documentation checks
and Linux workspace all-targets/all-features Clippy passed. Four ignored benchmark
categories were explicitly exercised; two unrelated transfer-observer benchmarks
were not run. Linux Clippy used the existing `adx-afs-validation-uapi:20261118`
image. Initial macOS workspace checks hit the existing AFS Linux-only dependency;
an older Linux image also lacked the required UAPI. Neither failure was hidden by
changing unrelated source.

## Original contention comparison

Three-run ranges, baseline versus implementation:

| Measurement | Baseline | Implementation |
|---|---:|---:|
| Admission maximum | 472–519 ms | 0.120–0.368 ms |
| Scrape P99 | 4.23–5.04 ms | 0.084–0.125 microseconds |
| Registration P99 | 3.08–4.14 ms | 9.08–9.54 microseconds |
| Incremental route-write P99 | 461–511 ms | 93–103 ms |
| Peak RSS | 337–340 MiB | 422–424 MiB |

The approximately 25% RSS increase and remaining route-writer tail are explicit
costs. Closing P99 stayed in the same microsecond range. The sampling probe's
47–68 microsecond maximum includes lock acquisition and bookkeeping; it is an
upper bound, not a direct measurement of pure lock hold time.

## Sampler observations and attribution limits

[All 60 per-run measurements](data-plane-contention-measurements.csv) are retained
without removing outliers. `formal` uses six balanced three-mode orderings at
0/100000 background records, with two-second warmup and eight-second measurement.
`confirmation` uses six alternating registered/sampled pairs at 100000 records,
with twenty-second measurement. Both used the same release executable with SHA256
`72a79dc3d244034f77aeb33f33f8a746131f4102d45c1c18642134de4eb2111d`.
`frequency` uses six alternating 10/50-ms pairs, also twenty-second measurement,
with executable SHA256
`d40a22480e475b2dc45dd2679880c2716ccf3f1402a086853ad2b021a1365f24`.

Background records are static registered counters, not 100000 open/transferring
sockets. Four Tokio workers run clients, proxy and echo backend in one process.
CPU includes all three roles. Throughput counts both payload directions; CPU/GiB
normalizes process CPU by completed bulk bytes. Register/drop measurements include
MeteredIo construction/destruction, including stream destruction in the latter.

The longer sampler-on/off comparison observed paired-median throughput −0.50%,
CPU/GiB +0.16% and RTT P99 +2.51% (about six microseconds between group medians).
The 50-ms versus 10-ms comparison observed CPU/GiB −0.59%, throughput −0.53% and
RTT P99 +2.10%. These small differences are **not established causal effects of
sampling**: there is no A/A noise baseline, isolated CPU allocation or
sampler/slow-request time correlation, and only six independent runs per arm.
A large request count inside one run does not replace independent repetitions.
The frequency result also does not establish that 10 ms is inherently faster.

Retain the 10-ms interval because there is no demonstrated benefit justifying a
fivefold slower metric refresh. This is not a zero-regression guarantee. A pilot
with a 1-ms churn pause exhausted ephemeral ports; its failure was retained and
excluded from the formal performance dataset. All formal runs use a 10-ms churn
pause. Separate TCP-connect outliers also occurred with sampling disabled; their
cause remains unresolved.

## Remaining acceptance

Task 11 must validate the integrated directory, routing, revocation and HTTP pool
behavior with real traffic. This record does not establish 1000-node/100000-socket
capacity, Environment creation latency/QPS, TLS or Relay H2 performance, or an
agreed production SLO. Further microsecond-level attribution needs an isolated
A/A baseline and randomized independent comparisons before changing parameters.

## Fixed sweep boundaries: starvation regression follow-up

Review of `c84c04272b48297099a753c1a16f0021319d5c01` identified that both cursors
could chase newly inserted IDs indefinitely. Previous tests established batch
budgets and accounting correctness but did not establish progress under sustained
turnover. Four new Rust tests were run before the production fix: all four
compiled and failed their intended assertions (exit 101). With fixed per-sweep
upper IDs, the same four tests passed (exit 0).

- `sampling_sweep_revisits_open_connection_under_constant_churn`: keep 258
  registrations in one shard, replace the newer registrations between batches,
  and require updated bytes from the still-open oldest connection within two
  further visits to that shard. Repeat for four successive byte updates, with
  every batch checked against the 256-entry budget; final close stays exact.
- `sampling_sweep_finishes_after_boundary_connection_closes`: remove the
  unvisited upper-bound registration, add a newer one, verify that it waits for
  the next sweep, and check sweep completion, final totals and an empty meter.
- `reaping_sweep_closes_returned_connection_under_constant_churn`: initially
  borrow the oldest endpoint, return and expire a Hyper connection over a Tokio
  duplex transport, replenish the population to 258 endpoints between reap
  calls, and require cleanup within two further calls. Check idle/discard totals,
  old endpoint removal, and EOF at the peer. Tokio time is paused; expiration is
  set directly, avoiding timing-dependent sleeps.
- `reaping_sweep_finishes_after_boundary_endpoint_is_removed`: delete the
  unvisited upper endpoint, defer a newer endpoint, revisit the oldest endpoint,
  and verify bounded batches plus clearing/reuse during a partial sweep.

Both scans retain their existing locks and batch sizes. Their only new state is
one optional upper ID per traffic shard or endpoint registry. Empty or short
batches finish a sweep even when the upper entry was deleted. A full last batch
may need one empty follow-up call. Forwarding byte updates and close-time merging
are unchanged. These are real implementation-level regression tests; the duplex
transport check is not a real TCP, Relay H2 or deployment-level acceptance test.
