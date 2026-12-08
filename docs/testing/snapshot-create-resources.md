# Snapshot creation resource validation

## Behavior

New snapshot-based Environments use the current creation resource policy after
source defaults are resolved. With oversubscription enabled, explicit limit,
explicit request, then saved effective limit determine the new limit. The new
reservation is `ceil(limit / ratio)`, using the same decimal rounding as image
creation. Without that policy, requests and limits inherit independently and
explicit overrides remain independent. Existing Environments, admitted retries
and resumes retain their persisted resources.

The API Server supplies the deployment-owned ratios on the internal create
specification. Coordinator consumes them before admission and persistence.
Native and E2B create paths are covered. Adxlet permits a new reservation while
retaining source identity, runtime, snapshot-reference and storage checks.
Runtime-specific compatibility of changed execution limits remains the backend's
responsibility. API Server and Coordinator must be deployed together for the
new internal field; no new public HTTP field or SDK argument is required.

## Author validation: 2026-12-08

Baseline: `e79f46ae0597ca4e018d15714317da049c507d9b`.
Host: macOS ARM64, Rust 1.95.0, Python 3.12, Redis 7.2.5.
Logs are retained under `out/snapshot-resources/` in the development checkout.

| Check | Result | Evidence |
| --- | --- | --- |
| New scheduling-request regression on baseline | Failed on the original resource-equality check | `red.log` |
| Coordinator snapshot normalization | 20 passed, 1 Redis test ignored | `cloning.log` |
| API contract, create replay and oversubscription | 133 passed, 1 ignored | `apiserver2.log` |
| Protocol wire and stored-record contracts | 11 passed | `protocol.log` |
| Adxlet clone, pause and resume | 4 passed | `adxlet-clone.log` |
| Redis + mTLS Coordinator/Adxlet restore scenario | 1 passed, explicitly enabled ignored test | `restore-rpc2.log` |
| SDK create contracts | 24 passed, 87 subtests passed | `sdk-create.log` |
| Python precheck | Passed | `python-check.log` |
| Standard Rust format and Clippy gate | Passed | `rust-check.log` |

The initial restore scenario failed because Adxlet independently enforced the
same resource-equality restriction (`restore-rpc.log`). Removing that check made
the same scenario pass. It verifies a new reservation, preserved effective
runtime limits, normalized wire records, and stable replay after a ratio change.
The Adxlet clone tests also verify that pause/resume retains the new resources.

The restore scenario uses real Redis, mTLS RPC, Coordinator and Adxlet, with a
test runtime backend and temporary checkpoint artifacts. It does not establish
Firecracker/runsc resizing support, production capacity or cluster upgrade
acceptance. The HTTP fixture checks policy forwarding; Coordinator tests own
normalization rather than duplicating that algorithm in the fixture.

## Reproduction

```bash
eval "$(python3 build/cache/cargo_cache.py env --mode shared)"
cargo test --locked -j 2 -p adx-coordinator --lib rpc::cloning::tests
cargo test --locked -j 2 -p adx-apiserver --test contract --test create_replay --test oversubscription
cargo test --locked -j 2 -p adx-protocol --test records
cargo test --locked -j 2 -p adxlet --test pause_resume clone
python3 build/ci/rpc_certificates.py out/snapshot-resources/tls
# Set ADX_TEST_REDIS_SERVER to a native redis-server executable.
ADX_TEST_TLS_DIR="$PWD/out/snapshot-resources/tls" \
  cargo test --locked -j 2 -p adx-coordinator --test rpc \
  snapshot_gc_waits_for_node_ack_and_recovers_from_lost_ack -- --ignored --test-threads=1
make rust-check JOBS=2
```

The certificate command requires a new output directory. Use another directory
when rerunning certificate generation and adjust `ADX_TEST_TLS_DIR` accordingly.

## CI follow-up: scheduling comparison under host pauses

Remote UT for `e2d8e8b54143ec5037eb9d707c81dc2aff7609fc` failed only in the
Platform component, at
`optimization_matches_uncached_selection_under_mixed_mutations`. Execd,
Gateway, AFS and source-gate passed. The failing comparison and scheduler were
unchanged by the snapshot resource work.

The comparison used the production 10 ms round budget for both cached and
uncached schedulers. A host pause can make only one round yield, advancing the
queues differently before their assignments are compared. The baseline passed
50 normal runs, but failed its first run with repeated 20 ms pauses of the
test process. The test now disables wall-clock expiry for both schedulers while
retaining identical attempt budgets and exact assignment assertions. Production
budgets are unchanged; `optimization_safety.rs` separately tests timed yields.

Evidence is retained under `out/pr549-ci/`: the remote report and complete
Platform log, `baseline-normal.log`, and `baseline-paused.log`.

After the fix, all 100 runs with the same pause injection passed. The complete
`optimization`, `optimization_safety` and `fairness` suites also passed,
including the independent timed-yield test. See `fixed-paused.log` and
`scheduling-tests.log`. These are local scheduler checks, not cluster acceptance.

```bash
cargo test --locked -j 2 -p adx-coordinator \
  --test optimization --test optimization_safety --test fairness -- --test-threads=2
```
