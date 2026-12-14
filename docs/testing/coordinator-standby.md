# Standby acceptance for scale-plan tasks 09 and 11

Use a private Redis executable native to the test host, an isolated Cargo
target, and two build/test workers. All tests create dedicated temporary Redis
processes; they do not operate on a deployment's Redis.

```sh
export ADX_TEST_REDIS_SERVER=/absolute/path/to/native/redis-server
export CARGO_TARGET_DIR="$PWD/out/scale-plan/09/target"
export CARGO_BUILD_JOBS=2 RUST_TEST_THREADS=2 CARGO_INCREMENTAL=0
cargo test --locked -p adx-coordinator --lib -j 2 -- --test-threads=2
python3 build/ci/run.py storage --jobs 2 --output out/scale-plan/09/storage
cargo test --locked -p adx-coordinator --test standby_scale -j 2 \
  standby_100k_read_cost_and_authoritative_takeover -- --ignored --nocapture --test-threads=2
python3 build/ci/run.py control-rpc --jobs 2 --output out/scale-plan/09/control-rpc
export ADX_TEST_TLS_DIR="$PWD/out/scale-plan/09/control-rpc/tls"
export ADX_TEST_EVIDENCE="$PWD/out/scale-plan/09/process"
mkdir -p "$ADX_TEST_EVIDENCE"
cargo test --locked -p adx-coordinator --test standby_scale -j 2 \
  process:: -- --ignored --nocapture --test-threads=2
```

The storage suite includes real TCP proxy faults. It holds an actual full
Redis response, proves that a small query on the same multiplexed connection
queues, and compares an independent header channel and lease connection. It
also checks shutdown, acquisition during a slow full read, one full round in
flight, Redis restart, corrupt full state with valid headers, separate check
timestamps and the existing readiness latch. A missing startup header is
repaired before the steady period. An expired lease without a successor and
a lease with the wrong binding must both reject writes.

The scale test seeds 100,000 individually validated Running Environment
records across 1,000 nodes (100 per node), a retained snapshot reference and
durable business facts.
It counts commands and actual response bytes for one and three Standby
instances, comparing three legacy full-refresh cycles with three lightweight
cycles over the same state. It also runs the real standby loop with default
5/600-second periods and measures an 11-second steady-state window after all
startup checks finish. It then performs authoritative begin and verifies
membership, scheduler reconstruction, artifact reference and business totals.
The library-only readiness transition in this cost test is not a serving
process. The process test below provides that separate evidence.

The five native-process cases use real Redis and mTLS. The scale case starts
one primary and three ready standbys over three records and then 100,000.
It omits `lease_seconds`, verifies the 15-second default in Redis and lets
the stopped primary's lease expire naturally. The RPC timeout is 60 seconds.
The fixture waits for the elected candidate to report a corrupt authoritative
record before repairing it. The same holder must complete recovery and be
the only new primary. The old primary must exit on SIGCONT. Existing
Environments are read through mTLS RPC. Membership, retained references,
business totals and the current epoch are verified against Redis.

At 100,000 records an additional standby receives SIGTERM after the worker
starts decoding the full control hash. The timer includes signal delivery
and waiting for actual process exit. The regression limit is two seconds on
the test host. The storage suite separately measures standby-loop latency
while a Redis reply is stalled.

Two tests delay the outbound epoch or discovery script until ownership
changes, shortening the old lease for those small races. The current holder
must remain usable and the former candidate must leave no discovery address.
A fourth test delays the reply after discovery publication and requires
the former candidate to exit without opening primary service. The final case
holds each outbound script for 16 seconds in separate runs. The same holder
must have renewed the unbound or bound lease while blocked, then open
primary service after the script completes.

This is a single-host control-plane acceptance test. It does not start adxlet,
sandboxd, guest execution, public SDK traffic, cross-host partitions or a
Kubernetes deployment. The current control-rpc runner deliberately skips
`local_first::existing_terminal_claim_reconciles_a_late_commit_into_scheduler_accounting`
because that fixture assumes a 300ms Redis budget. Report this separately;
a green runner is not evidence for that skipped case.

## Resource accounting at 100,000 allocations (tasks 12 and 11)

Coordinator restores scalar and device ownership for one ID at a time.
A full rebuild still validates every record and reconstructs placements.
The following probes isolate this work from Redis and process startup.
Run both distributions on the combined commit. Set a fresh target and the
same build profile on both sides of a comparison.

```sh
export CARGO_TARGET_DIR="$PWD/out/scale-plan/12/target"
export CARGO_BUILD_JOBS=2 RUST_TEST_THREADS=2 CARGO_PROFILE_DEV_DEBUG=0
for gpu in 0 1; do
  export ADX_LEDGER_GPU="$gpu"
  for shape in 1000x100 1x100 1x1000 1x10000 1x100000; do
    for mode in shard full single; do
      if [ "$shape" = 1000x100 ] && [ "$mode" = single ]; then continue; fi
      ADX_LEDGER_NODES="${shape%x*}" ADX_LEDGER_HELD="${shape#*x}" \
        ADX_LEDGER_MODE="$mode" cargo test --locked -p adx-coordinator --lib \
        -j 2 ledger_tests::ledger_scale -- --ignored --nocapture --test-threads=2
    done
  done
  for held in 100 1000 10000; do
    ADX_LEDGER_HELD="$held" cargo test --locked -p adxlet --lib \
      -j 2 ledger_tests::ledger_scale -- --ignored --nocapture --test-threads=2
  done
done
unset ADX_LEDGER_GPU
```

The Coordinator fixture uses one shard, a session per node and pending
assignments with resources held. With GPUs enabled, each node has two cards
and its first assignment holds one. The probe verifies every assignment,
generation, device owner, remaining inventory and resource totals. `shard`
times registration on pre-registered nodes. `full` times `Coordinator::restore`
including validation and snapshot reconstruction. Both exclude fixture setup.
`single` preloads the node accounting directly and measures a local candidate,
a confirmed claim and Central submit plus schedule. It omits prior placements
from the scheduling snapshot. Use the single-node shapes for this comparison.

The adxlet probe preloads scalar reservations with empty device entries. The
measured operation requests one card when GPUs are enabled. It measures lock
acquisition, reserve and release inside the admission lock, hold adoption and
restoration with an explicit runtime ID. Each single-operation probe prints
21 samples in nanoseconds. Discard the first as warmup. The default ignored
test invocation uses 100 reservations on one node without GPUs.

On one Apple M5 host (Rust 1.95 test profile, debug info disabled), three
runs with allocation counting and sampled lock timing gave the following
medians for the fixture without GPUs. At 1,000 nodes × 100 reservations, shard
registration took 403 ms and full recovery took 928 ms, down from 1,499 ms
and 2,013 ms on `091fcba8`. For one node × 100,000, registration took 669 ms
and full recovery took 1,284 ms. Each corresponding baseline run stopped
at 45 seconds with at least 23,000 entries processed. There is no completed
baseline time for that shape. The commands above omit the timing instrumentation
inside the resource lock and the allocation counter.

These in-memory cases do not establish a takeover SLO. Use the Redis and
process tests above for separate evidence of authoritative recovery.

Task 11 should run these commands again against the combined commits,
especially `run_primary`, `RedisStore::begin_leased`, maintenance index reconstruction and standby configuration wiring.
Task 05's primary maintenance and stop/drain tasks remain owned by task 05.
