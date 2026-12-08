# Coordinator node membership index

`rpc/lifecycle/node_index.rs` owns the indexed Environment catalog.
`rpc/node_directory.rs` owns the shared WatchNodes publisher. Neither changes
protobuf fields, Redis node membership, nor EnvironmentDirectory chunking.

## Internal interfaces and ownership

- `EnvironmentCatalog::node_records(node)` returns only that node's
  `Arc<StoredEnvironment>` handles and a `NodeVersion` change token. Missing nodes
  return an empty vector without visiting record shards.
- `node_is_current(node, version)` compares the node change counter and directory
  identity. It is a local publication token, not an Environment business version.
  InspectNode retains its epoch, recovery generation, transport generation,
  connection identity, session and heartbeat checks.
- `insert`, `insert_retired`, `update`, `remove` and `remove_retired` all call
  `Directory::publish(id, old, new)` under the affected record shard. This is the
  incremental hook for subsequent reference and metric summaries. Both records
  carry their existing creation/assignment generation and result revision.
  Callers must first perform their existing durable-publication/ownership checks;
  this hook does not authorize a write or order independent storage outcomes.
- Existing provisional assignments also pass through this catalog, so node
  reconciliation retains ownership before first-result publication. A consumer
  requiring only persisted results must distinguish these entries; it must not
  interpret every catalog insertion as a new successful durable creation.
- `replace` builds a complete separate directory before acquiring the directory
  publication write lock, then swaps it atomically. Old readers retain their
  captured records and identity. `build` constructs a private replacement;
  `install` swaps it and returns the old catalog for retirement outside State.
- RoutePublisher separately owns `View::node_members`. `replace_source` and
  `remove_source` update it from the same committed changes as routes; full repair
  builds it before acquiring the view publication lock.

## Locks and costs

The lock order is directory read guard, one Environment record shard, then one
or two node shards in ascending shard index. Readers of a node acquire only its
node shard. Migration publishes both memberships before releasing either shard.
There are 16 record shards and 16 node shards; hash collisions can serialize
short updates. No steady-state write copies the full directory.

A node read copies O(local members) Arc handles and no record payloads. The node
index retains one additional key and Arc per Environment, plus node map entries.
RoutePublisher retains one member ID per source record. The scale test reports
logical index payload bytes separately from unmeasured BTree allocator overhead.

InspectNode still scans shared artifact references and reads Snapshot/hold
inventory. Its shared-artifact scan runs outside State, but remains O(all
Environments). Reference and Snapshot/hold indexing belongs to implementation
package 03; the complete InspectNode cost is not yet O(local members).

`Inner::recovered_state` serializes authoritative recovery with a separate recovery
mutex. It marks State unhealthy and detaches its input maps under a short State
lock. An owned task then performs the claim barrier, inspection refresh, durable
snapshot read, volume-owner read, scheduler restoration and index construction
outside State. The scheduler/index build runs on the blocking pool. Cancelling
the requesting RPC does not cancel this owner or lose queued specifications.

Publication reacquires State, checks epoch, recovery generation and Lifecycle
identity, then holds the storage publication cursor stable while checking its
revision, transport generation, active epoch and dirty set. Only prepared maps
and handles are swapped at publication. Replaced schedulers, records, indices
and metrics are destroyed after State unlock. Failed reads or stale evidence
restore the detached inputs, keep authority unhealthy and use the existing
recovery backoff. Normal state mutations and independent Running publications
remain fenced during recovery. Full restoration is still O(all records), but
that work no longer occupies State.

## Verification

```sh
cargo test --locked -p adx-coordinator --lib -j 2 -- --test-threads=2
python3 build/ci/run.py control-rpc --jobs 2 --output out/scale-plan/02/control-rpc
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -j 2 -- -D warnings
make docs-check PYTHON=/path/to/docs-venv/bin/python
```

Use an executable `ADX_TEST_REDIS_SERVER`, two test threads and a dedicated Cargo
build directory. The control-rpc runner continues to skip
`local_first::existing_terminal_claim_reconciles_a_late_commit_into_scheduler_accounting`.
The new deterministic late-result test checks newer revisions and moved owners
without relying on that timing fixture.

The index tests cover duplicate insertion, cross-node updates, deletion,
unassigned records, complete replacement, concurrent moves, and 10,000/100,000
record populations with 100 records per node. They hold all global record shards
while querying one node to detect accidental global-catalog access. RPC tests
hold the response builder to exercise migration and existing recovery/session
fences. The route test uses 1,000 nodes and 100,000 records and verifies address
updates, routability revocations, migration, and node deletion. WatchNodes tests
check shared frame identity and delivery while State is held. Authoritative
recovery tests pause storage reads and prepared builds, assert State is available,
cancel the requester, replace the recovery generation or durable node session,
and fail/reconnect Redis. They verify that stale views are rejected and pending
inputs survive both failed recovery and caller cancellation.
