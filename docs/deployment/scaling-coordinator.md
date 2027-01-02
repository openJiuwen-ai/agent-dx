# Coordinator capacity decisions

This opt-in pilot covers homogeneous `runsc` and `runc` pools with at least one
node in their target minimum. Set API Server `create_mode` to `central`. The
default empty `scaling_pools` list leaves ordinary placement and the existing
[administrative HTTP listener](coordinator-autoscaling.md) unchanged.
The Coordinator registers no ScalingService in this mode. Shadow can read plans
but cannot wake scheduling queues, change placement or extend deadlines.
Only coordinator-mode runtimes opt into cross-shard placement and load retries.

## Ownership

* `platform/coordinator/src/scaling/` owns observation history, read-only
  placement simulation, admission holds, waiting budgets and plan validation.
  Its state ends with the current leader. It writes no scaling keys to Redis.
* `platform/coordinator/src/rpc/scaling/` authenticates the controller,
  captures the existing scheduler and lifecycle view, reads dependencies
  off the scheduler lock and checks versions again before returning a plan.
* adxlet aggregates the current scan into the next new heartbeat. Retransmission
  of a heartbeat reuses the complete message. Missing, stale or inconsistent
  usage cannot authorize removal. A change of session or safety source starts
  a new window.
* The external Scaling Controller (SC) exclusively owns the cloud operation log,
  Kubernetes cordon and uncordon, physical protection checks and cloud actions.
  The repository supplies a mock SC and cloud for testing. No production SC,
  cloud credentials or Kubernetes controller are installed by this feature.

## Service configuration

These are JSON fragments for the corresponding service configs. Use the same
cluster, pool, controller, policy and template versions in SC. One pool ID
identifies one runtime and one net template. Capacities use mCPU and bytes.
The sample sizes illustrate units only. Measure actual net capacity, initial
overhead, workload budget and phase peaks before enabling load prediction.

```json
{
  "scaling_pools": [{
    "mode": "shadow",
    "cluster_id": "cluster-a",
    "controller_id": "sc",
    "pool_id": "runsc-a",
    "runtime_class": "runsc",
    "policy_version": 1,
    "template_revision": 1,
    "template": {"cpu_millis": 16000, "memory_bytes": 68719476736, "disk_bytes": 0},
    "labels": {"zone": "a"},
    "limits": {
      "min_nodes": 1, "max_nodes": 20, "max_step_size": 20,
      "pending_grace_seconds": 10, "cooldown_seconds": 180,
      "sample_seconds": 15, "max_wait_seconds": 120, "balance_wait_ms": 0,
      "allocation_cpu_percent": 80, "allocation_memory_percent": 80,
      "top_n_candidates": 10, "max_concurrent_operations": 1
    },
    "parent_memory": false,
    "scale_down": false
  }]
}
```

In `shadow` mode plans carry the shadow flag. They cannot be authorized,
change placement, extend a ticket or apply a hold. In `coordinator` mode
managed nodes wait for a verified full frame and a matching fresh registration.
The cloud controller must be the only writer. Configure a separate, pinned
client certificate in the Coordinator peer map under `scaling-controller`.
The isolated network test fixture uses declared principals on loopback.

Set each worker's four binding labels from trusted node metadata. The UID
and memory capacity must identify the same Kubernetes Node. Configure the
effective CPU denominator and a read-only root cgroup v2 counter for that
worker. The example uses the kubelet resource endpoint. The token file and
CA file must be readable only by the intended service. Use a local endpoint
with a matching server certificate and a read-only identity.

```json
{
  "labels": {
    "ADX_SCALING_POOL": "runsc-a",
    "ADX_NODE_UID": "uid-a",
    "ADX_PROVIDER_ID": "provider-a",
    "ADX_INSTANCE_ID": "i-a",
    "zone": "a"
  },
  "metrics_interval_seconds": 15,
  "report_interval_seconds": 5,
  "scaling_observation": {
    "node_uid": "uid-a",
    "source_revision": 1,
    "cpu_stat": "/sys/fs/cgroup/cpu.stat",
    "cpu_limit_millis": 16000,
    "memory": {
      "source": "kubelet",
      "endpoint": "https://node-a:10250/metrics/resource",
      "ca_file": "/etc/adx/kubelet-ca.pem",
      "token_file": "/run/secrets/adx/kubelet-token",
      "capacity_bytes": 68719476736
    }
  }
}
```

A pool explicitly configured with `parent_memory: true` uses
`{"source":"sandbox_parent","path":"/sys/fs/cgroup/sandboxes"}` for memory.
It reads the raw `memory.current` and finite `memory.max` in that directory.
Increment `source_revision` for changes in scope, denominator or identity.
No automatic substitution between memory sources occurs.

The optional `prediction` object in a pool contains `budget`, `safety_limit`,
`baseline`, `create_peak`, `resume_peak` and optional `margin`. Use the same
three resource keys as `template` in each. Size these for one homogeneous
workload class. Without a reliable calibration, omit the object. The planner
can still establish a hard deficit. Disk remains a hard resource.

## Reading a plan

The planner takes two passes over the same tenant and shard turns. Each pass
works on a private scheduler snapshot. It consumes eligible existing capacity,
then confirmed deliveries, then new template nodes. Required labels, devices,
volume locality, hard reservations and prior rejections still apply. A bound
worker contributes only the smaller of its real free capacity and its
remaining template capacity. A failed slot contributes nothing.
With prediction disabled, existing workers with no free CPU or memory
still count toward capacity and utilization, but skip both placement trials.
With prediction enabled, they remain in the trials to detect missing samples.

| Plan reason field | Interpretation |
| --- | --- |
| `pending_nodes` | New nodes needed after the pending grace period. |
| `before_grace_nodes` | New nodes needed when all actionable requests participate immediately. |
| `high_water_nodes` | Five-minute pressure estimate, capped by the immediate deficit and suppressed during delivery. |
| `minimum_nodes` | Gap to the minimum after accepting and confirmed future nodes, suppressed during pressure or a drain. |
| `allocation_nodes` | Diagnostic estimate from reservations. This estimate alone cannot trigger a purchase. |

The expansion delta is the largest of the pending, high-water and minimum
signals, limited by step size and headroom above the larger of desired and
actual membership. During cooldown only the pending deficit can pass.
A confirmed delivery without an instance binding blocks a second purchase.
A reversible drain that can resolve the deficit takes priority.

For example, with four requests per node, 16 eligible requests and one empty
bound delivery, the outstanding deficit is three nodes. With no binding the
same simulation reports three but the action stays `Hold`. When a default
queue ticket matches a confirmed arrival, the Coordinator can move its
deadline once, up to ETA plus five seconds. The pool limit and the create
deadline less initialization time stay in force. An explicit 30-second
ticket and a ticket from an older client retain the original expiry.
For snapshot creates the effective runtime class and initialization timeout
come from the normalized request, including inherited values. Recovery
ranking uses the resume peak within and across shards.

A drain needs 30 minutes of node age and 30 minutes since the last addition,
with a one-minute interval after a removal. The remaining accepting nodes
must cover all current reservations at the configured CPU and memory ratios.
This check includes capacity already set aside for drains. A claim, local
snapshot dependency, execution hold, occupied volume or unconfirmed owner
can prevent a node from qualifying. The final proof rechecks membership,
owner counts, reservations and the post-pause inventory.

## Balancing a delivery

In coordinator mode set `limits.balance_wait_ms` to a positive millisecond
budget (for example `1000`) to opt in per pool. Zero or omission preserves
normal placement. The budget must fit within `max_wait_seconds`. The SC
continues to report delivery slots and ETAs through the existing protocol.

At final validation the planner groups the requests it placed on **new**
template nodes. It needs at least two nodes and the full pending deficit
must fit the order. Requests must have equal resource and scheduling
requirements. Recoveries, snapshot or volume placement and previous
rejections disqualify the group. A hint lives only on those queue tickets.
It takes effect on admitted nodes bound to that confirmed order.

For nine requests of 2 CPUs each on three empty 8-CPU workers, the soft
target is three requests (6 reserved CPUs) per worker. Lower slot indexes
take one extra request when division leaves a remainder, so ten requests
target 4/3/3 in slot order. The scheduler first
checks its normal candidate. At the target it looks across shards for a
worker in the delivery below target, preserving hard placement filters and
rechecking reservations. If none fits, the request may stay queued until
the next confirmed ETA. The batch shares one wait budget from the first
deferral. An ETA outside that budget or within one second of queue expiry
does not justify waiting. A failed delivery releases the preference.
Balancing never extends the queue deadline or moves an assigned environment.

Installing a validated SC frame builds an in-memory member index and maps
confirmed instances to their order and stable slots. An extra balance probe
groups just that order's bound node IDs by their current shard, then uses
the normal admission, exclusion, placement and scoring checks. First readiness
updates the next ETA only on peers in that order. The initial scheduling
pass and ordinary cross-shard capacity search retain their existing scope.
A replacement frame replaces these indexes, including failed slots and
rebindings. A restart requires a new full frame.

This is a best-effort tradeoff. Early workers can have free capacity while
some requests wait for later workers. Measure creation latency with the
pool's actual delivery gaps. To roll back, omit the setting or set it to
zero and restart the Coordinator. No persisted state or SC change is required.

## Controller sequence

Use [ScalingService](../../platform/api/proto/scaling.proto) on the existing
internal Coordinator gRPC port. All calls originate at SC.

1. Probe `SyncCloudFacts` with leader epoch zero and operations omitted.
   Fence the new leader and executor in the SC journal. Reload and reconcile
   version 10 before sending a full frame with the returned nonzero epoch.
   An empty operation set must be present explicitly. Each frame contains a
   complete set of facts and operations. An incremental frame also requires
   the immediately preceding base revision. After a gap, send a new full frame.
   Set a validity interval of at most 45 seconds and refresh every 15 seconds.
2. After installing facts, open `SubscribePlans(ScalingScope)` on the same
   authenticated connection for each pool. Read the initial plan and then
   the latest recommendations from this server stream. `WatchPlans` remains
   a unary query. An older SC can continue polling. A new SC encountering
   `UNIMPLEMENTED` on an older Coordinator can use the unary method when the
   pool is configured. Retry aborted reads against a fresh view. After a
   disconnect or epoch change, re-establish the scope and facts before
   subscribing again. There is no history replay.
   Deduplicate on both epochs, pool and plan sequence. Respect the exact
   delta or target set. A five-second proof cannot outlive the plan.
3. For expansion call `RevalidatePlan`, atomically record the accepted
   sequence, operation ID, quantity, intent timestamp and last-add time in
   the SC journal, then `ReportOperation`. The winning writer checks the same
   operation with `final_check` before one cloud submission. Missing receipts
   require reconciliation by original operation ID. Bind stable slot indexes.
   Only confirmed deliveries count. Virtual slots block another order until
   binding completes. A worker first accepting replaces its delivery slot.
4. For drain record Preparing, request `ApplyAdmission(PAUSE)`, cordon,
   then report Marked and the confirmed pause timestamp. A marked worker
   drains naturally. Record the returned empty evidence and report Releasing
   before requesting a removal plan. Revalidate the exact batch before and
   after the conditional write of the removal intent. A submitted deletion
   stays fenced pending reconciliation. Record retired identities and the
   removal completion time when confirmed.
5. To cancel a reversible drain, win the competing Restoring write, call
   `RESUME_CHECK`, uncordon, report its confirmation and call `RESUME`.
   Administrative and upgrade pauses retain their own ownership.

### Recovering operations

Retain terminal results in the SC journal until the Coordinator acknowledges
the installed revision. Replay them in a full frame after a gap. If a completed
expansion was already compacted, a verified full frame can also close a
previously bound slot when the Coordinator observed it accepting and the same
identity is still a non-isolated member. Missing proof requires replay.
Keep unresolved submissions and retired identities across executor changes.

If final validation fails before any cloud call, only the original writer
that can exclude a concurrent send may conditionally withdraw the intent.
Require `CloudAck.supports_withdrawal` from the current leader and a journal
writer that understands the flag. Increment the operation revision, set
`withdrawn_before_send`, keep the intent timestamp and accepted plan sequence,
then report and wait for acknowledgement. An expansion keeps its ID and
quantity, has no slots and can restore the previous last-add time. A removal
keeps its batch and pause, returns to Marked, discards empty evidence and
needs a fresh empty window before a new removal batch. Use the ordinary
Restoring sequence to reopen admission.

When a request may have reached the cloud, keep it fenced and reconcile by
ID. Reserve `cloud_rejected` for a definitive cloud rejection. Without
withdrawal support, keep unresolved intents fenced until reconciled.
Reconcile outstanding withdrawals before rolling back either writer.

### Subscription behavior

The SC initiates the stream. A subscription observes the queue for its
runtime class and cloud, admission and first-ready changes for its pool.
The Coordinator coalesces bursts for up to 10 ms. For nonzero grace, if
the last evaluation had queued demand, no high-water pressure and no drain,
queue notifications can wait an additional four times that evaluation's
duration (at most 100 ms). Further arrivals do not restart the timer.
Zero grace and the first enqueue after an empty evaluation incur no extra
delay. Pool changes, grace expiry and cloud retry expiry bypass the extra
wait. A periodic check at the configured sample interval covers water
windows even without another enqueue.
A slow reader does not hold a scheduler lock. Repeated results with the
same plan sequence are suppressed. Each published plan has a short lifetime.
Discard expired plans and query again if needed.

Repeated heartbeats refresh liveness. When a managed worker has no free
CPU or memory, an identical registration need not restart placement across
shards. Capacity changes and releases still wake pending shards. A scheduling
notification cannot postpone expiry of an unassigned ticket. The Coordinator
rechecks the ticket under the assignment lock before cancelling it.

An expansion tolerates a newer sample
while computing, then repeats the simulation at each validation. Changes to
admission, session, reservations or ownership invalidate the read. Queue
churn triggers a lookup of the captured demand by request ID. A cancelled,
expired or replaced contributing request invalidates the purchase. When high
water does not contribute, short-lived entries still in grace do not rotate
an otherwise unchanged expansion plan. Drain evidence requires a stable sample.

Reporting an unconfirmed expansion alone installs the new facts without
running another placement trial. Decision gauges refresh on the next
evaluation. A drain still requires fresh evidence, and a confirmed
delivery can trigger a deadline extension for queued requests.

The stream carries recommendations only. Keep the SC journal, intent
report, both validation steps, periodic facts refresh and reconciliation.
A pending final proof retains its original comparison baseline during
subscription refresh. To roll back the subscription, close the stream
and resume unary queries. No persisted state or new listener is required.

High water uses 5-minute CPU and memory windows independently at 70% and 80%.
Low water requires both 15-minute means strictly below 20% and 30%. Empty
evidence must span at least 60 seconds within one session and both epochs.
A queue entry blocks new drains in matching pools even during grace. When
templates overlap, the first matching pool by ID in the same mode buys the
capacity. An old sample alone cannot bind a relabeled worker to its former
pool. Conflicting live membership or removal evidence keeps admission closed.
No timer forcibly removes
a running environment. A missing or incompatible controller log must freeze
execution. For rollback, stop new intents, reconcile outstanding operations,
transfer the journal and holds explicitly, and rebuild the original controller's
monitoring windows before returning ownership.

Inspect `adx_coordinator_scaling_*` for readiness, full-sync age, sample
coverage and age, window state, pending and future capacity, estimated startup
cost and decision reason. Compare against the old controller in shadow mode.
Enable scale-down separately after verifying node sources in the real pool.

## Local acceptance

Set `ADX_TEST_REDIS_SERVER` to a local Redis executable. Each integration
test creates its own Unix socket and data directory. Run from the source root.

```sh
cargo test --locked -p adx-coordinator --lib scaling::
cargo test --locked -p adx-coordinator --test on_demand scaling:: -- --ignored --nocapture
```

The second command includes the real-time low-water and empty windows. Tests
use loopback gRPC, a real Coordinator, Redis and adxlet services. Runtime
execution, object storage, node cgroup fixtures, SC journal and cloud are local
test doubles. To isolate delivery balancing, replace the second filter
with `scaling::balance_deliveries`. It prints per-request gRPC create times
in milliseconds including queue time, in ascending order, for both settings.
Use `scaling::subscription_rechecks_grace_and_preserves_the_final_proof`
to exercise authenticated subscription, grace, reconnection and final
validation with a live Redis instance. The
`scaling::expired_demand_withdraws_only_an_unsent_intent` case exercises
queue expiry between the two proofs and the next purchase after withdrawal.
These tests do not establish cloud API behavior, production resource
calibration or multi-host rollout readiness.
