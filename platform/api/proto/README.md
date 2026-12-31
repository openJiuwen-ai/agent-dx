# Protocol boundaries

Internal component protocols are designed for the Environment architecture. Do not
extend the old POSIX, function, or generic signal services for new functionality.

Public HTTP contracts are separate from these internal gRPC protocols:

- [Coordinator autoscaling HTTP](../../../docs/deployment/coordinator-autoscaling.md)
- [Environment management OpenAPI](../openapi/environment.yaml)
- [Environment data-plane OpenAPI](../openapi/data-plane.yaml)

| Contract | Responsibility | Status |
|---|---|---|
| `environment.proto` / `adx.control.v1` | Coordinator/Node registration, allocation and node-owned state submission | Direct typed RPC from API Server |
| `environment_types.proto` | Shared Environment, Assignment, resources and scheduling types | Shared by control services |
| `snapshot.proto` | Snapshot catalog, references and collection | Coordinator and Node snapshot services |
| `volume.proto` | Tenant Volume definitions, references, node execution grants and initialization | Management: API Server identity; execution: owning node session |
| `credentials.proto` | API Key validation and administrator operations | AuthService and CredentialService |
| `routes.proto` | Versioned Environment directory and committed route publication | EnvironmentDirectoryService and RouteService |
| `node.proto` / `adx.node.v1` | Versioned Relay bindings and activity | Node-local UDS services |
| `runtime_control.proto` / `adx.runtime.v1` | Execd-initiated Ready/state events and node checkpoint commands | Opt-in [bidirectional control stream](runtime-control.md) |
| `access_control.proto` / `adx.control.v1` | Credential bindings, policies, access grants, resolved configurations and applied revisions | `AccessControlService` contract for publication, grants, watches and reports. The inline HTTP path does not invoke this service. |
| `egress_control.proto` / `adx.egress.control.v1` | Install and remove inline HTTP rules and report listener readiness | Node-local Unix-domain socket hosted by Relay. adxlet sends the inline configuration from `environment_types.proto`, not a resolved access-policy frame. |
| EXECD HTTP | Commands, files, health and tunnels; control when no stream is configured | See [HTTP runtime contract](../http/runtime-control.md) |
| Management errors | Stable HTTP/gRPC/SDK code, retry and outcome semantics | See [error contract](../http/error-contract.md) |

The shared types include Volume definitions (default `shared` access), fixed UID
references, and execution occupancy identities. User `MountSpec` selects either
an existing inline `StorageSource` or a `VolumeRef`; Rootfs retains its original
`StorageSource`. Coordinator implements internal ensure/get/list/delete RPCs;
ensure returns the existing tenant/ID definition unchanged. Deletion removes only
unreferenced, unowned, unoccupied metadata. Ensure can idempotently associate an
opaque owner; owner release follows confirmed Environment absence and removes only
its associations and unused last-owner definitions. It persists no deleted-owner
marker. Inspection includes initialization state and errors. Placement reserves exclusive occupancy atomically
with the execution assignment. Before start or restore, the owning node requests
an execution grant, verifies the configured mounted backend, and resolves fixed
Volume references into runtime-only paths. Shared first-use initialization has a
durable owner and result; interrupted or failed work requires repair. The original
Environment specification retains its Volume references. `CommitEnvironment`
carries confirmed stopped runtime IDs; releasing compute capacity alone cannot
release exclusive occupancy. Node heartbeat expiry atomically invalidates its
assignments and releases matching occupancy; interrupted initialization requires
repair. Public integration remains tracked in the [Volume implementation plan](../../../docs/development/platform-volume-design.md).

The Rust API Server converts public HTTP JSON directly into Environment RPC types.
All owned protobuf definitions are generated through the Cargo protocol crate.
The control files retain the `adx.control.v1` package. This internal rename is a
schema boundary: deployments must upgrade all components together and start
with a fresh Redis/SQLite control state. Public Environment lifecycle responses use `environmentId`; Python SDK and
AgentBinding identities use `environment_id`. Platform execution settings are
`EnvironmentSpec.execution` / `ExecutionOptions`. The existing `/api/instances`
directory retains its query parameters.

EXECD user operations use HTTP. Runtime cooperation uses an Execd-initiated
bidirectional gRPC stream when `adxlet.runtime_control` is configured; otherwise
it uses the HTTP control interface. Both transports share the same typed operations
and runtime state machine. The removed POSIX and signal services are not used.

The external sandboxd protocol is pinned upstream source under
`third_party/sandboxd`; it is an execution-backend dependency, not an internal
legacy interface owned by ADX.

## Snapshot deletion acknowledgements

Use `adx_protocol::SnapshotDeletionAck::try_from(&reply)` for `DeleteSnapshot`.
`Deleting` confirms that the catalog has closed admission. When cleanup completes,
`DeleteSnapshot` and reference cleanup retries can return a compact `Deleted`
reply with the ID and tenant but no artifact. The ten-minute receipt preserves
the revision and kind. After expiry both decode as `None`. Check the returned ID
and tenant against the request. Use `Snapshot::try_from` for complete captures.

## Node-local gRPC

`RelayService.UpdateBinding` orders requests by ownership generation and
binding revision. An identical retry is acknowledged without reapplying. An old
request, or a changed payload at the same version, returns FAILED_PRECONDITION.
Retirement leaves a tombstone so a delayed activation cannot revive a binding.
The service retires the previous execution binding before installing a newer
one. Adxlet uses two binding revisions per state revision, reserving the
later one for cleanup when creation fails.

Relay serves this service over the protected `route.sock` UDS; the old
custom length-prefixed protobuf framing is removed. Both embedded and standalone Relay use the same `RelayService` implementation and UDS control contract; process assembly is implemented.
`GetBindingState` returns a proxy process UUID and synchronization epoch.
`BeginBindings` compares that identity, advances the epoch, closes admission and
retires existing streams. `ReplaceBindings` validates the complete snapshot
before reopening admission. Updates carry both session fields, fencing delayed
requests across full sync and proxy restart. Adxlet detects proxy restarts
and replays its in-memory binding catalog; after its own restart it first obtains
the authoritative Coordinator catalog.

`SetEnvironmentAdmission` can close new CONNECT streams for a runtime whose
availability cannot be verified. It checks the Environment, runtime, ownership
generation, Relay session, synchronization epoch and admission revision. This
gate is independent of planned quiesce and preserves accepted streams. Relay
preserves a closed gate for the same execution before serving a replaced catalog.
A live takeover transfers
the gate for an unchanged live execution. A binding installed during takeover
stays closed until the new controller verifies readiness. A client opening a new
CONNECT on a closed execution receives HTTP 503.

`NodeActivityService.ReportSnapshot` sends complete snapshots to Adxlet at
`adxlet.sock`. Each report carries a registered proxy session ID and a
strictly increasing sequence. The receiver rejects foreign sessions and
conflicting duplicates; stale reports cannot overwrite newer observations.
Omitted Environments are zero only in a fresh snapshot. No snapshot or an expired
snapshot means unknown, not idle. The session must be supplied by node process
registration/assembly; receiving activity never implicitly authorizes a session.

All changes here intentionally require matching component versions in the
unified release. Environment lifecycle paths are rooted at `/api/environment/v1/environments`.
The SDK, API Server, Ingress and Activator must use this same contract.

## Scheduling payloads

`environment_types.proto` defines typed SchedulingPolicy selectors, hard/soft node and
Environment affinity, topology spread, device requests and physical allocations.
RegisterNode carries labels, healthy device inventory and a complete `storage_mounts`
map of verified domain/backend/root reports. Missing mounts withdraw eligibility
for dynamically admitted storage domains. Reports use the existing authenticated
node session and heartbeat sequence; Coordinator refreshes queued Volume topology
and resolves execution roots from the same current view. Fixed domains retain
`node_roots` constraints. Storage access mode does not control topology. Assignment carries
node-local GPU/NPU IDs and models; Adxlet checks these against the request
and local inventory before forwarding sandboxd `xpu_allocations`.

Conversions reject unknown enum values, missing constraint submessages, invalid
operands/weights and duplicate physical allocations. Empty scheduling policy
preserves scalar-only behavior. See [rule semantics](../../crates/scheduling/README.md).


### Node process session and reconciliation

RegisterNode includes the process session ID, a monotonic heartbeat sequence and
reconciliation flag. Duplicate reports do not extend liveness. The heartbeat also
carries the structured node pressure snapshot (`NodePressureReport`: per-resource
level, percent and last transition, plus the observation stamp and consecutive
sampling failures); the field stays absent until the first successful sample and
feeds in-memory coordinator state only, without persistence. Only enabled
pressure resources populate their optional `memory` or `disk` message; disabled
resources are omitted. A rejecting heartbeat can also carry
`admission_blockers` from its current local admission decision. The list
can contain several reasons and distinguishes pressure thresholds from
resource-ledger overcommit. An empty list on a rejecting heartbeat provides no
cause information. Coordinator can add its own admission gates when serving the
node-scoped autoscaling management query. InspectNode reads
the complete authoritative catalog only for the current registered session with
allocation admission closed. Startup uses the reconciliation flag; a validated
live session closes allocation admission for periodic inspection while preserving
published routes. Unchanged local bindings keep their existing synchronization
session and active streams.
StartAssignedEnvironment and CommitEnvironment carry the destination/source node process
session to reject delayed requests from a superseded process. Full Assignment and
record revision checks remain mandatory. See [recovery contract](../../../docs/testing/recovery-discovery.md).

## Coordinator directory and route publication

`EnvironmentDirectoryService.WatchEnvironments` is restricted to the `apiserver`
mTLS identity. A new stream starts with the complete retained Environment
directory; later frames contain revision-linked upserts and deletions. API
Server rejects a revision gap or Coordinator epoch change, clears the local view and
resubscribes for a new full frame. Normal lifecycle lookups use this local
directory. `CoordinatorService.GetEnvironment` remains a targeted read-after-write and
uncertain-result recovery operation.

Coordinator seeds its publication catalog from Redis once at startup. A successful
object CAS updates the catalog and enqueues its typed value or deletion under one
short lock; unchanged replays do not republish old results. Each atomic batch has
one publication cursor. Recovery captures the in-memory snapshot, subscription
and watermark together; it does not scan Redis or wait for other writers to stop.
In-process scheduler repair retains unpublished local and central assignments
already handed to the same live node session, without renewing their deadlines.
Durable ownership wins over this volatile view; replaced or retired node sessions
are excluded. A new Coordinator process recovers only durable assignments.
Both receive and batch-drain overflow reset this cursor. Ambiguous writes are
repaired by bounded, object-locked reads of the affected keys. Publication recovery
does not change node admission. The Coordinator runtime uses four worker threads;
deployments should budget four CPUs for sustained concurrent publication.

Redis requests that time out or are cancelled invalidate their transport lease.
Before replacement serves reads or repairs, it confirms that the old Redis client
has terminated; a delayed write cannot overtake repair on a new connection.
Healthy command-error responses retain the connection. Only safe reads retry at
the transport layer; mutation retries retain their existing identity and CAS.


`CoordinatorService.WatchNodes` publishes every live node with an explicit
`accepting_allocations` bit. API Server keeps the complete view for resource
queries and only rotates accepting nodes as local-first creation entries.
`GetSchedulingQueue` exposes the bounded in-memory ShardScheduler wait view,
while `SetNodeScheduling` persists an administrative pause that blocks new
assignments without changing existing Environment ownership. These internal RPCs
do not carry an end-user identity or restrict the internal component caller;
administrator authorization is enforced once at the public HTTP boundary, and
trusted internal controllers can call Coordinator directly.

`RouteService.WatchRoutes` is restricted to the `ingress` mTLS identity. Each stream
begins with a full `RouteFrame` (`reset=true`); subsequent frames specify the
exact `base_revision`. Epoch identifies the Coordinator storage session. A gap,
conflicting cursor or regressed execution version causes a fresh subscription.
Coordinator publishes only committed, Running Environments on routable nodes. API key
verification is shared by trusted API Server and Ingress callers. Route publication
and credentials do not transfer Environment lifecycle ownership to Coordinator.

## Durable checkpoint cleanup after deletion

A Deleted `CommitEnvironmentRequest` may include `cleanup_artifacts`. Coordinator
unions these with the previously persisted checkpoint and writes a durable cleanup
task atomically with Environment retirement. Nodes hand off physical artifact
removal after publication. `CollectCheckpointCleanup` is a Coordinator-only,
node-session-fenced RPC; its ACK identifies the Environment, generation and
Deleted revision. Coordinator compares the full persisted task before retiring
it. Missing objects are idempotent success; incomplete removal keeps the task.
A matching scoped shared collector may handle a retired source's objects; local
artifacts remain source-only. See the [cleanup contract](../../../docs/testing/failed-environment-gc.md).
## Creation and interruption observations

CreateEnvironmentRequest and ClaimEnvironmentRequest carry request_id for tenant-scoped
identity replay. The first successful publication atomically binds the success receipt;
ordinary central and local reservations remain in memory. EnvironmentResult.newly_created is true
only for the actual initial start operation; replay, reuse, resume and recovery return false.
EnvironmentRecord.creation_request_id carries the current Env's original creation
request, from Coordinator-owned CreationSummary. CREATE, GetEnvironment and the
existing directory stream carry it with the current record. StartAssignedEnvironmentRequest
passes the same identity to adxlet so central and local-first CREATE return it
without an additional lookup. Node lifecycle commits cannot replace this metadata.
The Coordinator also supplies `EnvironmentRecord.creation_generation` from its stored first assignment. Directory consumers may use a nonzero value to identify the logical lifetime across assignment transfers. Older producers leave it zero.
Successful receipts bind incoming request IDs to Env names; replay resolves the
current tenant-owned record, including same-name recreation. Assignment generation
continues to fence execution, not to classify CREATE replay as terminal.
EnvironmentRecord.observation carries bounded initial-create stage, normal-operation intent
and old-execution interruption evidence through journal/replay and final Running publication.
Coordinator retains its latest interruption/recovery summary in the Redis env record.
Outside the creation-ID cutover below, participating components use matching generated contracts. See the
[metric and persistence contract](../../../docs/testing/sandbox-observability.md).

## Rolling out creation request IDs

The creation-ID addition supports a new Coordinator with old adxlet nodes on the
central CREATE path. A missing node response ID is filled from the Coordinator's
existing CreationSummary after spec, assignment, Running state and durability
checks. A nonempty ID that differs from that summary is rejected. This adds no
RPC. Creation IDs are derived from persisted metadata; retain Redis and node journals.

Component releases are independent. A Node StatefulSet rolling update does not
order Coordinator or API Server releases. Use this order with matching release
artifacts, including for single-replica Recreate control-plane deployments:

1. Upgrade Coordinator and wait for `kubectl rollout status deployment/coordinator`
   to succeed. Keep API Server on its old release during this phase.
2. Upgrade all adxlet nodes using the existing node drain/preserve procedure.
   Wait for `kubectl rollout status statefulset/adx-node`, verify every node Pod
   runs the target image, and verify registration and reconciliation complete.
3. Upgrade API Server only after both gates pass; wait for
   `kubectl rollout status deployment/apiserver`. Its local-first CREATE path
   requires creation IDs from upgraded nodes. New API Server with old Coordinator
   or old nodes is unsupported and can reject an empty ID with `data_loss`.
4. Upgrade standalone Activators and verify CREATE, replay and deleted-Env recovery.

Run those commands with the deployment's explicit kubeconfig, context and namespace.
Single-replica Recreate causes a control-plane interruption; node updates also follow
the [node lifecycle constraints](../../../docs/testing/node-lifecycle.md).

If an earlier strict Coordinator rejected a node response after the Env started,
retain the Env ID and requestId. The durable result can satisfy the same CREATE
without starting another runtime. API Server's generic validation error remains in
its existing 600-second cache; completing its replacement in step 3 clears that
process-local cache. Then retry the original identity. A validation conflict is
not the confirmed-absence terminal signal used by Activator.

The Coordinator RPC regression uses real Redis/mTLS with a fixture that drops the
new request field and omits the response ID, and also checks nonempty mismatches
and recovery by replay. The API replay test covers service replacement after a
cached validation error. These verify wire behavior and retry semantics, not a
mixed-release binary deployment or Kubernetes upgrade.

Environment directory snapshot and large-delta transfer semantics are defined in
[directory synchronization](directory-sync.md).

## Optional scaling controller

[scaling.proto](scaling.proto) defines the optional field 18 of
`RegisterNodeRequest` and the controller-initiated `ScalingService`.
The worker sends an immutable per-scan summary. Missing samples mean unknown.
`CreateEnvironmentRequest` fields 9 and 10 carry the queue timeout source
and absolute extension ceiling. Legacy senders omit both and retain their
existing deadline. A controller may report `withdrawn_before_send` on an
expansion or drain only after negotiating `CloudAck.supports_withdrawal` and
durably excluding a cloud send. An unknown outcome still requires reconciliation.
These fields leave Redis ownership records and the Execd tunnel unchanged. See [configuration and validation](../../../docs/deployment/scaling-coordinator.md)
for scope fencing, delivery slots, shadow mode and the mock controller.
