# Coordinator background maintenance

The active Coordinator runs each maintenance class independently. Artifact storage
or a node collector can delay its own class without holding the scheduler State
mutex or preventing other classes from starting their next round. Standby
selection and configuration are unchanged.

## Work and budgets

These are fixed internal bounds, rather than new deployment settings. They limit
records examined and operations admitted per round; they are not latency SLOs.

| Class | Discovery | Examined / selected per round | Concurrent operations | Tick |
| --- | --- | --- | --- | --- |
| Recovery admission | Committed recoverable Environment index | 128 / 16 | 1 admission at a time | 2 s |
| Recovery execution | Committed pending recovery index | 128 / 16 | 4 | Same recovery loop |
| Resume | Committed resume intent index | 128 / 16 | 1 | 2 s |
| Dormant expiry | Invalidated Paused records with checkpoint expiry | 128 / 16 | 1 | 5 s |
| Failed retirement | Committed Failed index; retention and restart checks still apply | 128 / 16 | 1 | 5 s |
| Checkpoint cleanup | Durable outbox IDs | 16 / 16 | 1 | 5 s |
| Shared artifacts | Durable registry IDs; current reference counts filter candidates | 16 / 16 | 1 | 5 s |
| Snapshot GC | Committed collectable Snapshot IDs | 16 / 16 | 1 | 5 s |
| Consumed and orphaned Snapshot restores | Committed restore-reference pairs | 16 / 16 references | 1 | Same Snapshot loop |
| Snapshot preparation | Durable template IDs | 16 / 16 | 2 builds | 2 s |
| Retired volume references | Durable fixed-reference IDs | 16 / 16 | 1 | 5 s |

Recovery admission and execution are successive phases of one loop. Bounded
restore-reference repair precedes Snapshot GC in its own loop. The seven other
classes have separate loops. Their total operation concurrency is at most 13
(4 recovery, 2 preparation, 7 other classes), independently of the existing node
failure/retirement, discovery, routes and observability tasks. The existing node
failure path separately permits two node jobs. Process-wide RPC activity also
includes the existing scheduling and user-operation admission limits. Background
preparation skips a busy build and counts only builds that made progress.

Environment discovery rotates bounded shard cursors. It stops at 128 examined
records even when filters reject every record; it never advances past an
unexamined page tail. Record eligibility is conservative, so a referenced artifact,
future expiry, active volume reference or idle template may use a scan slot.
Redis pages use `ZRANGEBYLEX ... LIMIT 0 16`, with all scores zero. `HSCAN COUNT`
is not used as a hard bound. Empty pages wrap the cursor on the following round.
Changed keys preceding a cursor are revisited in the next cycle. Retained failures
rotate with other work, and skipped timer ticks prevent catch-up retry bursts.
Restore-reference repair attempts the entire selected page before advancing its
cursor. A per-object failure is returned after the other entries and physical GC
have had their turn; incomplete reference views still postpone destructive work.
Malformed checkpoint cleanup, artifact, preparation or fixed volume reference
metadata stays pending. The cursor advances by raw Redis key even when a key
or value is invalid UTF-8. Only a missing hash field removes the index entry.
An empty value is reported after processing valid neighbors. Artifact GC and
template reconciliation check decoded identities against their registry keys.
Background resume skips a busy publication guard before issuing work. It
holds the per-Environment resume guard, awaits issued metadata mutations
and makes at most two driver passes per candidate.
It leaves capacity waits and unfinished intents for a later round. The foreground
API keeps its existing caller deadline and wait behavior.

Cleanup tasks retain the existing maximum of 1,024 artifacts each, so 16 selected
tasks can admit at most 16,384 artifact deletions in a round. Artifact deletion
concurrency within that class is one. Busy per-Environment publication guards
are skipped by maintenance rather than queued behind an in-flight claim.

The bounds apply to catalog records and admitted operations. Existing validation
and transport limits still govern the payload of one Environment, Snapshot,
cleanup task or preparation. A selected object's own references, artifacts or
preparation stages are not redefined as separate global catalog records.

## Publication, references and recovery

The existing Environment old/new publication hook updates pending indexes beside
the node and observation indexes. Startup and authoritative recovery build and
install them with the recovered catalog. Recovery admission uses the existing
checkpoint/upgrade policy; Failed collection retains pending recovery, restart,
quota failures and checkpoints needing their owner. A node that loses its last
Environment retains the new empty directory revision until catalog rebuild.
This keeps inspection revisions increasing within a recovery generation.

Recovery checks the epoch on every round. Empty indexes skip the upgrade payload.
Recovery and resume share a Session index of unsettled operations, deferred
source assignments and node phases. Each upgrade commit, scoped acknowledgement
and worker retirement advances `node-upgrade-version` in the same Redis write.
Resume reads this version with the Environment and compares it again when
committing demand. Unrelated catalog updates leave the decision valid.
Task saves seed the index. Concurrent readers of one cold version share a load
after startup, reconnect, scoped updates or an uncertain write. That rebuild
scales with the task payload and runs outside State. New coordinators can read
existing data without a version. Older binaries that reject unknown control
fields cannot load the new field after an upgrade write.

Initial publication and Snapshot hold changes queue by tenant and volume
before reading the volume catalog. Multiple mounts acquire distinct volume
guards in sorted order. Redis still checks the header and object predicates
on every attempt. Disjoint writers can still contend on the shared header.
After a conflict, volume writers release their volume guards before a randomized
retry delay of 1 to 4 ms initially, growing to at most 64 ms. The existing
32-attempt limit remains. Continuous contention can still exhaust that budget.

The four durable domain hashes have a `:maintenance-ids` sorted set. Existing Lua
commits insert/remove the ID with the record. Startup rebuilds these ID sets from
authoritative hashes after fencing the previous epoch and before exposing the
Session. Reconnect preserves atomic Redis updates; the existing publication and
inspection recovery resolve unknown writes. No separate asynchronous index writer
or new Environment deletion script is used.

Snapshot and hold publication update the existing inspection inventory. GC uses
its artifact reference counts and bounded Snapshot/restore-reference indexes.
Cleanup uses targeted task identity reads and indexed references. A retiring
Environment's own references are subtracted using only its current record.
Unavailable inspection is unknown and postpones maintenance deletion. Physical
deletion still requires the existing object guard, current epoch and reference
check, followed by the existing immutable-task or Snapshot revision commit.

Dormant and offline Failed retirement use the existing Session retirement commit,
including node membership, volume references, cleanup outbox and CounterUpdate.
The full candidate record is rechecked on every CAS attempt because a new
resume intent or renewal may leave the result revision unchanged. A pre-existing
intent cannot wake an invalidated Paused owner after the checkpoint expires.
Expiry retires that record. Quota termination releases the claim and retains
the committed Failed record locally until explicit deletion. A rejected worker
preflight leaves the inspection cache usable. Redis I/O
and Snapshot reference release occur outside State. The short local apply checks
Coordinator epoch, recovery generation, transport generation and record identity.
Cancellation or uncertainty between durable retirement and local apply invalidates
inspection, forcing the existing authoritative recovery before reusing the ledger.

A confirmed deletion of an Environment restored from a Snapshot finishes reference
release and local application in an owned task, retaining its per-Environment
publication guard. Cancelling the RPC only stops its caller's wait. A separate
512-permit admission limits these owned completions, acquired before durable
deletion and held through reference release and local application. A full admission
waits before the destructive write. Only after reference I/O completes does the
result enter the general 512-slot commit application queue, whose drainer retains
its batch of at most 16. Slow Snapshot writers therefore cannot reserve all general
apply slots. This preserves the prior bound on unfinished restored deletions;
it adds no deployment setting or maintenance executor. Snapshot reference I/O runs
outside State and the shared queue drainer. Failed or interrupted completion
invalidates inspection for authoritative recovery.

An exact deletion receipt can arrive again after a same-name create has pinned
its input but before it has a durable assignment. Under the per-Environment
publication guard, a receipt only completes local cleanup if the original
assignment is still present. Otherwise the Coordinator acknowledges the retry
without touching the queue or the Restore reference.

If deletion commits but releasing a Restore reference fails, the retained
reference stays in the existing 16-entry repair page rotation. Once recovery
removes the retired Environment, repair can release the orphan without a restart
or a replayed Delete. Each attempt skips busy per-Environment create and
publication guards and checks queued specs, assignments and in-flight claims
under State. This protects a restore that has pinned its input before publishing
a durable owner. References for the same Snapshot in the selected page share
one owner read and at most one Snapshot update. The Redis script compares the
current epoch, Snapshot bytes and each released Environment's exact bytes
(including absence) atomically. If one changes, the group remains indexed for a
later pass. A replacement using the same Snapshot keeps its pin. The Snapshot
writer computes reference differences outside the shared inventory mutex and
applies only the changes under it. Each update still reads and encodes one
complete Snapshot. A settled quota termination keeps its Failed record and
evidence. Once invalidated and free of runtime, checkpoint and source dependencies,
it can release a remaining Restore reference through the same owner comparison.

After epoch fencing and before admitting creates, startup groups missing owners
by Snapshot. It uses one owner read and at most one Snapshot commit per group.
The startup group can span the entire Snapshot. The running primary keeps its
16-reference limit per round.

Queue expiry cancels scheduling under State and releases input references and
volumes after dropping State. The per-Environment publication guard excludes
concurrent claims while pins are released. Local Snapshot claims recheck the
worker session, owner, recovery generation and placement after Snapshot I/O.
Manual dormant retirement shares the background retirement checks and releases
Snapshot references outside State.

## Exit and validation

Every class receives the existing primary stop token. Graceful exit stops between
rounds and drains already-issued operations while lease supervision continues.
Lease loss or the drain deadline aborts the owned task handles. Durable cleanup
intent remains until confirmed acknowledgement; dropping a wait never records a
physical deletion failure or success. A subsequent primary fences old Redis writes
and rebuilds discovery from authority. Artifact identities and existing deletion
exclusion remain the recovery contract for a destructive call whose response is
unknown.

Focused author checks use real isolated Redis and controlled node sockets. Run
with a real `ADX_TEST_REDIS_SERVER`, an isolated `CARGO_TARGET_DIR`, and two jobs:

```sh
cargo test --locked -p adx-coordinator --lib -j 2 maintenance_ -- --ignored --nocapture --test-threads=2
cargo test --locked -p adx-coordinator --lib -j 2 maintenance::regression_tests -- --ignored --nocapture --test-threads=2
cargo test --locked -p adx-coordinator --lib -j 2 rpc::checkpoint_gc_tests -- --ignored --nocapture --test-threads=2
cargo test --locked -p adx-coordinator --test snapshots -j 2 -- --ignored --test-threads=2
cargo test --locked -p adx-coordinator --bin adx-coordinator -j 2 -- --test-threads=2
python3 build/ci/run.py storage --jobs 2 --output out/scale-plan/05/storage
python3 build/ci/run.py control-rpc --jobs 2 --output out/scale-plan/05/control-rpc
```

The scale fixtures distinguish simulated 100,000-record Environment catalogs,
real Redis pagination over 100,000 keys per domain, and an in-memory committed
inventory with 100,000 Snapshots plus 100,000 holds. The blocked collector tests
measure State wait, handler registration/control latency and independent
maintenance while an actual outbound socket remains unserviced. These component
checks do not establish a 1,000-node runtime cluster latency or throughput SLO.
The regression group additionally checks ordinary deletion caller cancellation,
unrelated commit progress while Snapshot reference release is blocked, and 512
blocked restored deletions alongside an unrelated Failed commit that requires the
general apply queue. The saturation case checks admission before the 513th durable
delete, measures State wait and unrelated completion, then drains all 512 jobs and
checks local records, Snapshot references and node membership. Other cases cover a
transient restore-reference failure with independent physical GC, and malformed
record isolation in artifact and preparation pages.
The orphan cases exercise repeated release conflicts, pending and recreated
owners, and a new owner published between inspection and Snapshot commit.
The regression suite also checks one commit per page of up to 16 releases from
a single Snapshot with up to 100,000 references. Blocked Snapshot writers
exercise local claims, central queue expiry and manual dormant deletion.
A malformed checkpoint task or fixed volume reference stays pending while
the other 15 entries finish. Receipt tests cover both a missed local apply and
a queued same-name replacement followed by Snapshot deletion and GC. Quota
retirement tests inject a release conflict and verify recovery retains the
failure evidence. Startup tests keep a durable owner alongside up to 100,000
orphaned Restore references and count the resulting Snapshot writes.

The migration case checks that an emptied source node can still report its
directory. The volume suite races 64 writers on one volume and on 64 independent
volumes, checking references, holds and receipts. Include the ordinary storage
tests to compile the external two-field CommittedEnvironment API. The maintenance
suite also races an upgrade fence against resume demand and measures cold and
warm reply bytes with 100,000 upgrade operations and 16 concurrent readers.

```sh
cargo test --locked -p adx-coordinator --test storage -j 2 -- --test-threads=2
cargo test --locked -p adx-coordinator --test on_demand -j 2 -- --ignored --test-threads=2 resume defer scoped_ abort_ migration
cargo test --locked -p adx-coordinator --test volumes -j 2 -- --ignored --test-threads=2
```
