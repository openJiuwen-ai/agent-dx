# Node upgrade management

The Coordinator's optional `autoscaling_listen` HTTP listener also serves
`/v1/node-upgrades`. It has no bearer authentication and must be isolated to
trusted operator Pods. It must never be forwarded by the public API/Ingress.
Node controls use the existing authenticated Coordinator-to-node RPC channel.
Management capability `version:2`, `node_protocol_version:3` and each node
inspection's `protocol_version:3` are required before upgrade work. Durable tasks
also carry `protocol_version:3`. Earlier upgrade protocols must finish or abort
with their original binaries before rollout; they cannot continue under this
version. Upgrade-specific canary authorization and probe journals are removed.

Capacity exhaustion returns HTTP 429 with `error.code=ResourceExhausted`.
Node RPC unavailability remains HTTP 503; unclassified failures remain HTTP 500.
Target capacity can disappear after the source has paused, so a 429 response
does not prove that migration never started. Query the task and reuse the same
`operation_id` when continuing an accepted operation.

For an in-place task the executor upgrades one native Kubernetes DaemonSet: evacuate its
current workload, obtain strict empty evidence, replace that Pod with UID/RV
preconditions, verify its registered session and recovery capabilities, then
restore admission. Runtime and checkpoint compatibility use the same scheduling
and restore checks as ordinary Resume/Recover.
Upgrade Pause first waits for Relay streams and Execd business requests to become
naturally idle, bounded by the default 300-second Pause budget. When the task
sets `disconnect_streams_after_seconds` (0-3600), the source closes remaining
existing streams before checkpoint and adds that grace to the Pause budget.
The passive wait does not hold a checkpoint concurrency slot. Slot admission
after the wait uses the same deadline; task authorization and runtime activity
are rechecked before capture. A failed admission restores the running route.
The migration RPC timeout is 600 seconds plus grace, keeping 300 seconds of
margin over the Pause budget. The release script budgets 1260 seconds plus grace
per migration request; the management connection cap is 4860 seconds. Ordinary
script HTTP timeouts stay 660 seconds. When idle is observed, Relay closes
admission only if the activity version still matches; Execd preparation independently rechecks and fences its runtime
activity version. Reusable HTTP CONNECTs conservatively remain busy until they
close, so without a grace period a long-lived stream stops the migration instead
of being forcibly cut. This protocol does not promise transparent stream
continuity. Before checkpoint starts, failures retain the source execution and
reopen local admission; unresolved task fencing still requires same-operation
continuation or the normal abort protocol. They do not authorize Pod deletion.

Requests blocked by a planned migration wait without creating competing wake
intent or holding the Coordinator state mutex. The original request deadline
bounds the wait; expiry uses the existing `ENV_RESUMING / not_started` protocol
only for business requests that have not been forwarded. Already forwarded
requests are never automatically replayed. Preparing a source conflicts before
pausing scheduling if an earlier durable resume remains accepted; let that resume
settle, then retry the same upgrade task.
Only an explicit external `EnsureRunning` request may create ordinary wake demand.
Background resume scans and internal retries advance existing intents only. If
an intent has disappeared, they exit idle without recreating it or counting it
as a completed Running execution; the per-Environment lock wait shares the
background attempt's bounded timeout.

These guarantees require the source adxlet/Relay and Ingress to include the idle
barriers and connection-lifetime changes, as well as the Coordinator wait behavior.
Updating only the target or Coordinator cannot protect streams on an old source.
Unplanned process/network loss and sessions longer than the idle-wait budget remain
separate failure cases; this protocol does not promise transparent stream migration.

| Method/path under `/v1/node-upgrades` | Purpose |
| --- | --- |
| `GET /capabilities` | Protocol support; each original node is also probed. |
| `POST /tasks` | Begin or replay a durable task. |
| `GET /tasks/{task_id}` | Persisted task, node bindings and operation progress without waiting for a write operation. |
| `GET /nodes/{node_id}/inspect` | Current session and local inventory; errors never mean empty. |
| `POST /tasks/{task_id}/drain-node` | Stop new placement on the source while retaining current execution and same-owner Resume. |
| `POST /tasks/{task_id}/prepare-node` | Stop admission and fence execution on the source. |
| `POST /tasks/{task_id}/rebind-session` | Recover a known same-Pod binding after adxlet restarts. |
| `POST /tasks/{task_id}/migrate` | Pause, transfer ownership by CAS, adopt/restore at the target. |
| `POST /tasks/{task_id}/quiesce` | Revoke grants, settle local work, issue an empty-node permit. |
| `POST /tasks/{task_id}/revoke-delete` | Revoke a pending delete after Kubernetes CAS advances that Pod's RV. |
| `POST /tasks/{task_id}/enroll-node` | Enroll or replay a bootstrap-isolated worker in a scoped validation task. |
| `POST /tasks/{task_id}/retire-node` | Retire a permanently lost scoped target worker after a different worker has been verified. |
| `POST /tasks/{task_id}/prepare-retire-v1` | Seal an empty old worker and authorize its handoff to the scaling controller. |
| `POST /tasks/{task_id}/confirm-retire-v1` | Record the offline old worker after the scaling controller confirms retirement. |
| `POST /tasks/{task_id}/verify-node` | Recheck empty evidence, registered recovery capabilities and session, then restore original admission. |
| `POST /tasks/{task_id}/complete` | Release verified node gates and complete the task. |
| `POST /tasks/{task_id}/abort` | Freeze, restore an untouched original Pod, or finalize rollback. |

Begin takes `task_id`, positive executor `epoch`, `namespace`, `daemonset_uid`,
`target_image` fixed by SHA-256 digest, and `nodes` containing `node_id`,
`pod_uid`, `node_session_id`. A task ID cannot be reused for another release.
`daemonset_uid` is an opaque workload controller UID; it can also carry a
StatefulSet UID without changing the field name or task storage schema.
Node inspection always reports `observed_pod_uid` independently of the task's
nullable `pod_uid` binding. It is the current adxlet process's trimmed
`ADX_POD_UID` (Downward API `metadata.uid`), or an empty string when absent.
It is kept only in memory, never reused from durable upgrade control, and does
not replace the executor's Kubernetes owner, UID or image validation.
Task queries do not reconcile operations. After an ambiguous result, retry the
same operation ID to reconcile durable ownership and local progress.
An Environment with an unsettled migration rejects another operation ID.
Actions carry the same task/epoch, a stable `operation_id`, and the relevant
Pod/session binding. Migration also carries `environment_id` and an optional
`target_node_id`. An explicit initial target stays fixed across retries.
Automatic selection rechecks capacity and checkpoint compatibility after Pause
and can update the Prepared target while ownership remains on the source.
For an automatic operation the recorded selection policy takes precedence over
any target hint sent on retry. The ownership CAS fixes the target.
Executors must treat an automatic Prepared target as provisional and read the
durable receipt again after retrying the same operation.
For in-place `drain-node` migrations, both automatic and explicit targets must
be compatible, remain `pending` in the task and match the registered session.
A source prepared with `prepare-node` can transfer to an already verified,
schedulable node if its runtime, rootfs and checkpoint storage are compatible.
The Coordinator does not prefer a node simply because it has been upgraded.
Existing Prepared operations without a recorded selection policy keep their
stored target. Optional `expected_source_generation` and
`expected_source_revision` fence the initial intent before any Prepared record or
Pause call; explicit zero is checked, not treated as absent. They do not replace
the stored identity when continuing an existing operation ID.

### Validation scoped to new workers

When `capabilities.scoped_registration` is true, the executor may begin a
validation-only task with `scoped_registration:true` and a nonempty list of
registered new workers. Before submitting each binding the executor must verify
its cloud instance, Node and Pod identity, immutable image and rootfs. Each
new worker starts with bootstrap isolation enabled. The Coordinator checks the
live adxlet reports an isolated, unused session before recording the binding.
The result of the first strict-empty check is produced by `quiesce`.
Normal registration, restart and retirement of nodes outside this task keep their
existing scheduling policy.

Later capacity is added by POSTing `enroll-node` with the task identity,
`operation_id`, `node_id`, `pod_uid` and `node_session_id`. Enrollment is
idempotent for that Pod and session. After a same-Pod restart, replay enrollment
for an unverified worker, or use `rebind-session` for an already verified worker.
The latter rechecks recovery capabilities without requiring running Sandboxes
to exit. If Kubernetes rebuilt a Pod on the same worker, the executor
must recheck its cloud instance, Node, DaemonSet, image and rootfs before replaying
`enroll-node` with the new Pod UID and session. Replacement requires a task-owned
isolated session, strict empty evidence and no outstanding ownership. It resets
the binding to `quiescing`, including for a previously verified worker, and
requires a fresh permit and verification.

Run `quiesce` and `verify-node` for each first acceptance. While the task shows
`verifying`, the permit has been consumed and the worker remains paused for
scheduling. For the same Pod and session, retry `verify-node` to replay the
saved control revision. If the session changes, enroll the current binding and
obtain a fresh empty permit. After the bound session acknowledges the control
with a known inventory, the Coordinator records `verified` and releases the
task's scheduling pause in one write. A lost response can be reconciled by
reading the same task. Within a session, a verified worker remains pinned to its
Pod UID.
Run `complete` after all remaining members are verified. Verification and completion
preserve an independent administrative pause. A scoped task accepts Pod retirement
only through the scaling controller. Keep serving workers running and retry the same
task if verification or finalization is interrupted.
Upgrade every Coordinator replica before starting scoped validation. Keep all
writers on a version that recognizes `verifying` until the task completes.
Coordinators predating scoped registration reject its persisted task field,
including after completion while that task remains the latest record.

#### Permanent loss of a worker

If worker A disappears, first confirm its cloud and Kubernetes identities
have been removed. Enroll and verify replacement B in the same task.
Check that every Coordinator supports `capabilities.scoped_retirement`, then
POST `/tasks/{task_id}/retire-node` with the task ID, epoch, a stable operation
ID, A's last enrolled Pod UID and session, and B's node ID.

```json
{"task_id":"upgrade-42","epoch":1,"operation_id":"retire-a","node_id":"worker-a","pod_uid":"pod-a","node_session_id":"session-a","target_node_id":"worker-b"}
```

ADX requires a durable retirement record for A. On abrupt loss, collection waits
for session invalidation and the configured `node_retention_seconds` (default
1800). Pending ownership writes and remaining Environment references prevent
collection. B must still have its verified session and be eligible for
scheduling. Each replacement can back one retirement. Cloud purchase attribution
and the cohort's capacity floor remain the executor's responsibility. An
executor tracking the original workers must reconcile its own membership before
handing back scaling control.

After success, A appears in `retired_nodes` and B stays in `nodes`. Retry the
same request if its reply is lost, then complete the original task. If a worker's
successor session was lost before rebind, use A's last enrolled Pod UID and
session. This also applies before verification. ADX accepts the successor's
retirement record only if it retained the scheduling pause for this task, and
permanently fences both sessions. A different session using A's node ID may
register again after the task ends. Keep all Coordinator replicas on a version
that understands `retired_nodes` while this receipt is the latest task record.

#### Migrating between old workers during a dual-pool upgrade

Require `dual_pool_v1_migration:true` on every Coordinator. Set
`source_daemonset_uid` at task creation to enable this behavior. Omit it for
scoped validation that waits for the old workloads to exit.

Enroll old workers with `drain-node`, `register_source:true`, the source
DaemonSet UID and the current Pod and session. Mark the workers that will
receive migrations with `migration_target:true`. Both roles stop accepting new
Sandbox placements. Start a migration from a source with an explicit compatible
receiver, expected source generation and expected source revision. The Coordinator
checks the receiver's local restore admission before pausing a running Sandbox
and again before transferring ownership. If the receiver temporarily rejects
admission or the check fails to connect or times out, the attempt is deferred.
The Sandbox keeps running if capture has not started. After a completed capture,
the Coordinator restores it on the source with its original generation. The
persisted operation and Deferred receipt include `retry_target_admission: true`
so the executor can retry after a delay even when advertised resources and
sessions stay unchanged. If no Pause was recorded, the same source revision is
eligible after the delay. Capacity loss, an older adxlet that lacks the check,
or missing cross-node checkpoint evidence also settles on the source before
ownership transfers.
A user Pause that wins the race stays paused. If an old checkpoint
expires or a completed user operation supersedes the Pause revision, or the
runtime rejects checkpoint capture as unsupported, the Coordinator defers
the attempt after confirming the source is still Running. Use the task's
Deferred receipt to resume draining.
If adxlet restarts in the same Pod, use `rebind-session` with the current
isolated session, then wait for reconciliation before retrying the same move.
Reuse the operation ID and the `source_session_id` recorded in the operation
for `Prepared` or `Assigned`. A source rebind can update a `Prepared` receipt.
An `Assigned` receipt keeps the original source session as its replay identity.
For `Deferring`, use the acknowledged current source session for local recovery.
The new session can adopt only the generations it owns in the durable catalog.

Before asking the scaling controller to remove an old worker, call
`prepare-retire-v1` with its bound Pod and session. Wait for
`retirement_ready`, which records strict empty evidence and a local release
acknowledgement. The Coordinator keeps scheduling paused. A same-Pod session
restart preserves the previous authorization for a removal already submitted.
Before submitting a new removal, check that the current session acknowledges
release and remains empty. After the scaling controller confirms removal,
replay the same retirement operation ID with
`confirm-retire-v1` and the saved binding. The Coordinator records `retired`
after the session goes offline. Complete the original task once every enrolled
old worker is retired and every new worker is verified.

`register_source:true` explicitly adds a late source with its current Pod UID and
process session. It is accepted by Active `prepare-node` or `drain-node`, or by Aborting
`abort` with `stage:restore-original` for release only. A matching pending peer
can acquire its original source identity once; an existing original identity is
never overwritten. The executor must first prove the Pod belongs to this task's
DaemonSet and still runs the original image. Task isolation is recorded
separately from administrator pause intent; releasing it preserves manual pauses.

The `drain` capability requires Coordinator and adxlet builds supporting the
`draining` gate and revision-guarded Resume. Check `guarded_resume:true` in
management capabilities and in every source node's inspection before starting
the task. The Coordinator also checks each source before pausing its scheduling.
The task pause excludes the source from new placements.
Existing operations and same-session Resume continue unless an administrator
paused the node or the Sandbox has an unsettled migration. Optional migration
selects a compatible, pending node registered with the same upgrade task.
When abort starts, new Resume intents are blocked on draining sources. An
already accepted same-session Resume can settle before evacuation closes the
node gate. If the freeze conflicts with an outstanding Resume, retry the same
abort after it settles.
Quiesce still requires strict emptiness before Pod deletion.

Before accepting a migration, the source request Pod UID and process session must
match the task binding and the current live node.
Accepting a new migration also checks the source owner, revision, execution
state and both registered node sessions in the durable write that records `Prepared`.
Before ownership transfer, the operation checks both sessions and records the
source's authenticated, per-Environment stop inspection for the published Paused
revision. The ownership CAS checks that exact revision and both stored sessions.
After the CAS, retry with the original Pod UID and source session from the task.
The Coordinator verifies the durable source and target generations and the
original target session. It inspects the current source process, including a
replacement, when live. If the source is offline, continuation requires both
the stop evidence recorded by the CAS and durable invalidation or replacement
of the old session. A heartbeat timeout alone grants no recovery authority.
A historical Completed receipt does not require the source to remain live.

The task uses the existing Redis header CAS, in a separate control field so
ordinary lifecycle commits do not rewrite its journal. Migration retains the
Environment ID, uses a new ownership generation, and requires shared, unexpired
checkpoint data. Target selection enters the existing recovery scheduler with
the source excluded and any explicit target constraint; resource reservation and
ownership CAS recheck the same checkpoint requirements. The internal Pause for an originally Running Environment uses
`Forever` retention so migration waits cannot expire that execution; the user's
configured pause policy is unchanged. A previously Paused Environment remains Paused with its original TTL;
its transfer never calls Recover. Device requests, managed Volume mounts and node-local root/mount
sources are rejected before Pause. Managed Volumes retain their existing exclusive
execution authorization and are not yet qualified for planned migration. Scoped
checkpoint stores must advertise a common exact backend identity; a matching alias
alone does not qualify different S3 buckets or filesystem directories. Unscoped
shared filesystems are rejected. Captures record measured runtime binary and
the fingerprints of the assets actually mounted in `recovery_profile`.
A runsc default root requires the local EROFS path and SHA256. A bind
deployment additionally requires the original Execd path and SHA256.
The Coordinator checks the receiver's history capability during placement.
After assignment, the receiver fetches a missing ELF from the original checkpoint
storage scope and verifies it before restoring. A paused transfer defers this
step until Resume. A transient fetch failure can be retried on the receiver
and does not transfer ownership back to the source.
A custom bind capture requires the original
tree path and Execd SHA256 instead, with an immutable OCI root for cross-node
recovery. Such captures cannot use legacy proofs or planned migration. Ordinary
cross-node recovery and upgrade migration filter against this profile and the
checkpoint's actual backend scope, then recheck before transferring ownership.
The destination rechecks the profile before restoring. Host kernel release, CPU
model and `/proc/cpuinfo` flags are not exact-match requirements; runsc checks
the CPU features required by the checkpoint during restore. A legacy point can still
resume on its original compatible owner. Ordinary cross-node Resume/Recover may
qualify a legacy point using an exact audited `legacy_checkpoint_proofs` entry
configured on Coordinator. The target still has to match the verified scope and
profile. Planned migration requires evidence on the checkpoint itself. Follow
the [deployment preparation steps](../../../build/config/examples/README.md)
before updating Coordinator.
`runtime_rootfs_identity:true` exposes the deployment default EROFS file's actual
`runtime_rootfs_sha256` and `runtime_rootfs_path` through node inspection. Operators
must not replace runtime inputs during the process lifetime. This flow currently
accepts only the deployment default local rootfs, including a persisted matching
RuntimeProfile; custom image/rootfs overrides are rejected. Matching rootfs bytes
alone is insufficient: the common recovery profile and backend checks also apply.

Whole-node `strict_empty` requires closed admission, no Controllers, holds,
authority work, runtime executions or ledger allocations, and a current
authoritative inventory. Isolated replacement sessions can report this evidence
before binding to the task. Only Quiescing issues a delete permit, which binds
task, epoch, process session, Pod UID and control revision. Before
DELETE, the executor persists intent and sends the current Pod RV. The same
permit and RV can be confirmed again. While an intent is unresolved,
confirmation with another RV and another quiesce for the same Pod are rejected.
Release requires either that UID to be gone or the
executor first CAS-patches it and submits the new RV to `revoke-delete`, together
with `expected_delete_resource_version` containing its original persisted DELETE
RV. The current intent must match that expected RV, and the new RV must differ.
A same-task/Pod/session replay after the intent was cleared succeeds without
changing admission or any newer permit; an old revoke cannot clear a newer DELETE
intent. If the process restarts in the same original Pod or in the same
Quiescing rollback Pod, the caller can revoke the old intent using the current
session once it is isolated for this task. Revocation leaves the binding
unchanged. Both paths save UID/RV intent before confirming the permit so they
can reconcile lost replies.

After a process restart in the same Pod, `quiesce` can bind the new session
once the task's operations on that node have settled. This applies to the
original Pod and to a Quiescing replacement during abort with `rollback:true`.
That rollback path also accepts a strictly empty original Pod still recorded as
`pending`, such as a late old-image Pod registered before its first release.
The caller supplies the same Pod UID and current session. The replacement
process must already be isolated for this task and report strict empty, with no
durable Environment assignments or outstanding delete intent. Quiesce issues a
fresh permit for the new session. Verify the restored Pod during abort before
finalizing with the restored template.

New sessions receive isolated control in their registration response before
catalog adoption. The response derives control after the session CAS from the
current task and its persisted pause marker; a task that already ended cannot
return an old isolation instruction. Source Pause grants bind the exact
Environment generation; no reserved probe names or wildcard generations bypass
normal execution authorization. Per-ID inspection still confirms that a migrated
Environment's old execution retired, its source backend is absent and its new
owner published the expected state. A Paused target must also have no backend for
that Environment. After transfer, Coordinator can wake the affected node
processes to compare against the authoritative catalog before the
next periodic report. Already reconciled sessions keep their other routes during
this live comparison. A wake acknowledgement grants no execution authority.
Completion requires source retirement or fenced durable stop evidence and target
adoption. Periodic comparison remains available if a wake is unavailable.
Shared checkpoint garbage collection retains its existing reference protection
and is separate from execution cleanup.

The Pod executor distinguishes container startup from admission readiness. A
running replacement can remain Kubernetes-unready while registration correctly
isolates it for the active task. The executor waits for the known original
session to leave the catalog, then requires the fresh observed Pod UID, session,
protocol, task/epoch, target image digest and controller revision before binding.
It obtains the replacement's strict-empty permit and calls `verify-node` to
restore admission before waiting for Kubernetes Ready. It does not advance the
batch until Ready and the same verified binding are observed. New-session
identity or protocol mismatches still stop execution even while unready.
A `Published Failed` restore or a lost reply does not complete migration. Query
the persisted receipt, then retry the migrate action with the same operation ID;
sources are not deleted while any accepted operation remains unresolved.
An operation's `Completed` journal entry means ownership transfer settled or an
explicit Published deletion was confirmed, including through its durable
deletion receipt. It is historical progress, not a guarantee that the user has
kept the Environment running afterward. A successful migrate response still
requires the expected target execution state.

If capacity runs out after Pause and the original source still owns the
Environment, `Deferring` fences further transfer. Retry that same
operation if source recovery is pending. Once a task-paused Environment has
published Running on the original owner, or an existing user Pause is
confirmed unchanged, the operation records `Deferred`. The migrate response
is HTTP 200 with `outcome:"deferred"`, `completed:false`, and the source
`environment_id`, `node_id` and `generation`. Drain leaves the Environment on
that node to finish naturally. For a `prepare-node` source, send
`defer_on_capacity:true` when the Coordinator advertises `migrate_deferral:true`
and the source supports `guarded_resume`. Once the attempt is `Deferred`, recheck
capacity and use a new operation ID and the current source generation/revision
within the same task. Replaying the old ID returns its historical receipt.
Clients that do not opt in retain the 429 and replay contract. Pod deletion still
requires strict emptiness. If ownership already moved, settle the original transfer.

If the source process restarts before `Deferred`, verify that the original Pod
UID still identifies the current, non-terminating Pod. Retry the same migration
operation with that UID and the freshly inspected session. The Coordinator
requires isolation for the same task, the durable original ownership generation,
and evidence of the task checkpoint or the already published restore before
binding the new session. The source controller must reconcile any surviving
backend before another restore. The migration receipt keeps the original session.
Retry a 503 while the new session reconciles. If Abort freeze
has entered `Aborting`, supply `rollback:true` in that replay, then retry freeze.

If the same original Pod restarts again after `Deferred`, replay the settled
operation with `rebind_source:true`, its original Pod UID and the freshly
inspected session. The Coordinator rebinds the isolated source to the same task
only when no unsettled operation involves that node. It builds grants from
current authoritative ownership and leaves the historical operation and its
receipt intact. Omit the flag to read the historical receipt without rebinding.

`Cancelled` is an abort-only receipt for a Prepared operation whose ownership
never left its original source generation/session. Freeze removes new Pause
grants while preserving business routes and waits for already admitted work.
If the migration already published its Pause on the original source, abort may
restore the Sandbox there under a task-scoped grant for that assignment. It uses
the same rollback operation ID on retry and records `Cancelled` after the source
has published Running. A Sandbox that was already Paused remains Paused. If a
user Pause wins before the task's Pause, forward migration waits for abort; abort
can cancel the operation while preserving the proven user checkpoint.
If the CAS already moved ownership, retry the same migrate action with
`rollback:true` to settle the existing transfer while the task is Aborting.
Cancellation requires matching Coordinator and node-local Published
Running state (or the original Paused state), without pending recovery or
restart. Missing, Journaled or unknown evidence and target ownership transfer
remain unresolved. Cancellation is not successful migration: `migrate` rejects
its replay, while abort may restore the original Pod and finish.

With `session_rebind:true`, post `rebind-session` on the same active or Aborting
task using the original Pod UID and the current session from Inspect. A source
in `draining` or `evacuating` can rebind before its first migration or after all
its previous source migrations reached `Completed`. The Coordinator checks that
the old execution generations are fenced and issues grants for current owners.
The next migration uses the new session, and earlier receipts remain replayable.
During Abort, a cancelled migration may also rebind once the Coordinator confirms
its original owner and generation or its deletion. Unsettled and deferred
migrations retain their operation-specific replay path.

A recorded `verified` replacement can use the same action after its adxlet
restarts. The executor confirms the same DaemonSet-owned Pod UID, image, and
rootfs. The Coordinator verifies the task-owned isolation of the new session,
revalidates recovery capabilities, and restores scheduling after it acknowledges
the `verified` gate. Existing assignments stay in place. The action rejects
unsettled operations involving the node and outstanding delete permits or
intents. The reply carries the task with its current node binding.

Lost control replies can be reconciled with the same task and Pod/session
binding. Replaying `verify-node` on a verified node restores its original
admission setting. Completion, abort and original-Pod restoration retain their
workflow phase while controls are sent, so retries finish pending admission
restoration.
A durable `released` control also survives process restart when an existing Pod
still carries its old bootstrap-isolation environment. Startup lifecycle remains
closed until registration; a subsequent active task's isolation is applied before
catalog adoption, while fresh or unreleased nodes keep bootstrap isolation.
Terminal persistence checks all bound sessions and remaining task pause markers
in the same Header CAS; a concurrent registration keeps the task active.

Abort first freezes new forward work. Rollback actions carry `rollback:true`.
An original Pod can be reopened after confirming its UID, settled operations
and absence of a delete intent. After a lost release reply and a process restart
in that Pod, replay `restore-original` with the same UID and the current session.
The persisted `RestoredOriginal` phase records the release intent. An original
Pod already recorded as `verified` during abort can use the same replay after
a process restart. The Coordinator verifies that the new session is isolated
for the task and keeps scheduling paused until that session acknowledges release.
Existing Sandbox assignments stay in place.
If explicit Resume or traffic-triggered Resume arrives before adxlet has
recreated the local controller, the same resume intent waits for reconciliation
within the caller's timeout. Replacements need strict empty evidence, current
session and registered recovery capability checks.
Finalization also requires the
executor's confirmed old template and fresh owner inventory. No-Inspect rollback
is deliberately unavailable: an unreachable replacement remains isolated.

Tests cover Redis fencing, protocol replay, dormant transfer, failed/unknown
restores and node gates. Real multi-host checkpoint compatibility and Kubernetes
Pod replacement remain separate deployment qualification.

This rootfs preflight does not change sandboxd Start/Delete, uncertain-start
cleanup or Quiescing admission. A lost Start result and an empty runtime List do
not prove cleanup completed; existing failure protection remains in effect.

## Process maintenance

The same operator-only listener serves `/v1/node-process-maintenance` for
adxlet process replacement. These operations do not upgrade Relay.

| Method and suffix | Body | Result |
| --- | --- | --- |
| POST `/prepare` | `owner`, `node_id`, `pod_uid`, optional `expected_session_id` | Pause new allocation while retaining existing execution ownership and routes. |
| GET `/{owner}` | None | Read the active maintenance or durable terminal receipt. |
| POST `/release` | `owner`, `node_id`, `expected_session_id` | Complete maintenance after the replacement session is reconciled. |
| POST `/abort` | `owner`, `node_id`, optional `expected_session_id` | End maintenance without requiring a replacement session. |

Preparation requires a fresh, reconciled registered process. An existing
owner can replay its preparation across same-Pod session replacement.
Maintenance expires 30 minutes after preparation. Release, abort and expiry
restore allocation only when a fresh heartbeat confirms a reconciled session
accepting allocations; they preserve an administrator's scheduling pause.
An unavailable process subsequently follows normal node-loss recovery.

Maintenance reads target control records and an atomic owner-to-node index;
it does not scan Environment records. Redis waits run outside the Coordinator
State lock. Publication retains epoch, recovery, transport and node checks so
an intervening registration or scheduling change is not overwritten. Active
owner entries are removed with completion or node loss and rebuilt from the
existing startup snapshot when a new Coordinator epoch begins.

Explicit node unregistration or an authenticated replacement with a different
Pod UID ends maintenance and invalidates the old execution ownership. A
same-Pod process takeover retains routes while reconciliation completes;
retained routes do not authorize new allocation before reconciliation.

Terminal receipts survive node removal. Replaying completion returns the
receipt without changing a newer maintenance operation or node session.
Receipts include `state` (`released` or `aborted`), `abort_reason`, the original
and terminal session IDs, and terminal scheduling facts. GET and completion
replays report current scheduling facts while the terminal session is still
registered. Recovery keeps scheduling closed until a fresh heartbeat confirms
that the registered session is accepting allocations. Abort reasons
are `operator`, `expired`, `pod_replaced` and `node_unregistered`.
