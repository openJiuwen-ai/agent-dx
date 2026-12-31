# Agent DX Environment Python SDK

`adx-environment` is the high-level Python client for the frontend
**environment v1** API. It creates and manages environments, including reusable
Snapshots and a paused-environment lifecycle. It also provides the gateway routes
used for reverse tunnels.

```python
from adx_environment import Environment

with Environment(image="python:3.12-slim", cpu=2000, memory=4096) as environment:
    environment.files.write("/tmp/hello.txt", "hello world")
    print(environment.commands.run("cat /tmp/hello.txt").stdout)
```

`close()` releases local SDK resources and leaves the remote environment alive.
`kill()` deletes a non-detached remote environment as well.
The context manager explicitly calls `kill()` on exit; garbage collection does
not make a remote delete request. If the block raises, its original exception
remains visible even when cleanup also fails.

## Server compatibility

The successful create result includes authoritative `newlyCreated` ownership.
`environment.newly_created` is true for a confirmed new instance, and false for
reuse, `from_id()` or an absent ownership bit. Constructor failure only deletes
a confirmed new instance; failed reuse closes local clients. Explicit deletion
and `kill()` retain their documented lifecycle semantics. The [HTTP create
contract](../../../api/http/environment-create.md) defines retry behavior.

The new Environment backend supports basic lifecycle, on-demand pause/resume, reusable snapshots, grouped placement, idle deletion/pause and restart policy. It requires an image containing the release EXECD at the configured command path; generic `python:3.12-slim` below is only an illustrative image name.

The Environment backend supports S3/Local rootfs, S3/image/Local mounts, entrypoint inheritance,
creation and runtime network policy, `extra_config`, `failover=True`, independent
resource limits, and per-environment data-plane security. Declared user ports use
Ingress and Relay routing. Caller-prepared Local rootfs paths must exist on the execution node. Local bind
mounts accept `host_path` (alias `hostPath`), with exactly one mount source and
pre-existing node-visible directories. Arbitrary host paths require a trusted
management caller; the API does not enforce per-tenant source-path authorization. `upstream` reverse tunnel uses the published
`/tunnel/{environment}` route; the legacy `/invoke` fallback remains unavailable. See the
[current HTTP contract](https://gitcode.com/openJiuwen/agent-dx/blob/refactor/gateway/apiserver/docs/environment-lifecycle-api.md).

On sandboxd, a custom OCI image supplies its own `PATH`. Pass
`env={"PATH": "/opt/tools/bin:/usr/bin:/bin"}` when creating an Environment to
set the request's `PATH` explicitly.

## Read-only control queries and retries

Control-plane GET queries for Environment details, resource capacity, capabilities,
Volumes and Snapshots retry transient connection/read/write failures and HTTP
429/502/503/504. A response with `retry="never"` or `outcome="terminal"` stops
immediately; other HTTP errors, including authentication and not-found errors,
are not retried. Mutations, command execution and file streams keep their own
existing retry policies.

Reads allow at most **12 attempts** within a **10-second retry window**, shortened
by a smaller caller timeout. Attempts and sleeps share the same monotonic budget;
each HTTPX network phase receives the remaining time as its timeout. This is a
retry budget, not a hard wall-clock cancellation of a blocking HTTP request.
Backoff starts at 0.1–0.2 seconds, doubles to a maximum of 1–2 seconds, and uses
random jitter. Numeric and HTTP-date `Retry-After` values are respected; if the
requested delay cannot fit the remaining budget, the current error is returned
without another attempt. Exhausted HTTP retries preserve the final status,
request ID, retry/outcome fields and `first_error`; exhausted transport errors
retain their original HTTPX exception type.

`Environment.list()` reads one directory page through the same retry policy:

```python
items, token = Environment.list(page_size=100, timeout=10)
while token:
    next_items, token = Environment.list(page_size=100, page_token=token, timeout=10)
    items.extend(next_items)
```

The result is `(list[EnvironmentInfo], next_page_token)`. `page_size` is 1–1000;
pass `connection=ConnectionConfig(...)` for an explicit endpoint. Retries preserve
the page cursor. Each page has its own budget; pagination is not a transaction
across directory revisions. During Coordinator reconnect, a 503 for an invalid
local directory can be retried until a complete snapshot is available. A lasting
outage still surfaces as an error; successful retries increase end-to-end latency.

## OOM diagnostics

Command results and background-command info preserve `exit_signal`, such as
SIGKILL=9. EXECD does not observe OOM. A user process can be killed while the
Environment stays Running; a signal alone is not an OOM classification. The current
sandboxd API does not expose a separate user-process OOM reason.

If the execution backend itself is OOM-killed, `environment.get_info().failure`
contains an `EnvironmentFailure(reason="OomKilled", exit_code=..., message=...)`
after the terminal state is committed. A failed direct invocation can raise
`EnvironmentError` with `code="ENVIRONMENT_OOM"`, `retry="never"`, `outcome="terminal"`
and `failure` details. A committed Failed record with another structured reason
raises `ENVIRONMENT_FAILED` with the same terminal contract. A backend that stops before reporting the workload status yields `failure.reason="RuntimeStopped"` and preserves the backend code. These exceptions
retain `request_id`, `operation_id`, `environment_id` and `first_error` (the first
transport failure). An unavailable route known not to have accepted the operation
raises `ENVIRONMENT_UNAVAILABLE` / `same_operation` / `not_started`. Otherwise,
before failure publication the result can remain `OUTCOME_UNKNOWN`; query
`get_info()` instead of interpreting route errors as OOM. Successful calls do
not perform an additional catalog query.

Background `commands.run(..., background=True)` preserves these confirmed
`ENVIRONMENT_OOM` and `ENVIRONMENT_FAILED` exceptions directly, including their
failure details and first error; it does not wrap them as an uncertain command
submission. If a direct retry changes from `ENV_RESUMING` to a missing route,
the SDK consults the current authenticated Environment catalog instead of
reporting the earlier resuming state. A missing route alone still cannot prove
backend failure or authorize a control-plane replay.

## Working directory

`Environment(cwd="/workspace/task")` sends the constructor directory to the server.
Execd creates the directory and any missing parents before reporting Ready;
the SDK does not issue a separate filesystem initialization call. An existing
directory and its contents are preserved. Initialization failure makes creation
fail through the normal lifecycle cleanup path.

Commands without an explicit `cwd` use the constructor directory. A per-command
`commands.run(..., cwd="/other")` override must already exist; create it explicitly
with `files.make_dir()` when needed. A failed command does not stop Execd. The
constructor setting does not change Execd's own working directory or an inherited
OCI entrypoint's `WORKDIR`.

## Image startup process

Set `inherit_entrypoint=True` on a fresh image-backed environment to start the
image's effective `Entrypoint` and `Cmd` as its managed workload:

```python
environment = Environment(image="example/worker:latest", inherit_entrypoint=True)
exit_code = environment.wait_entrypoint()
print(exit_code, environment.entrypoint_exit_info)
```

Creation fails when the image has no effective startup command or cannot start
it. A managed process may exit successfully; its terminal status remains
available through bounded polling while the environment and its other APIs remain
usable. Configure workload probes when creation must wait for a service.

## Workload probes

```python
from adx_environment import Environment, ReadinessProbe, HealthcheckProbe, EnvironmentError

try:
    environment = Environment(
        image="example/server:latest",
        inherit_entrypoint=True,
        init_timeout=120,
        readiness_probe=ReadinessProbe.http_get(port=8080, path="/ready"),
        healthcheck_probe=HealthcheckProbe.http_get(
            port=8080, path="/health", failure_threshold=3,
        ),
    )
except EnvironmentError as error:
    print(error.probe_failure)
    raise
```

Both probe types provide `http_get(port=..., path="/")`,
`tcp_socket(port=...)`, and `exec(command=[...])` factories. HTTP and TCP check
environment loopback; the port need not be publicly exposed. HTTP requires a 2xx
response and does not follow redirects. Exec uses argv, the image workload's
user, working directory and effective environment; exit code zero succeeds.
Use an explicit shell argv when shell syntax is needed.

| Setting | ReadinessProbe | HealthcheckProbe |
| --- | --- | --- |
| `initial_delay_seconds` | 0 | 0, measured after readiness |
| `period_seconds` | 2 | 10 |
| `timeout_seconds` | 1 | 2 |
| `failure_threshold` | retries until initialization deadline | 3 consecutive failures |

Execd runs readiness once per startup/resume/restore and only then reports
Running. Adxlet activates routes and publishes Running after that report.
`init_timeout` bounds Execd initialization and readiness after backend preparation.
The total `create_timeout` also covers scheduling, cold image preparation, runtime
startup and publication; by default it is scheduling plus initialization plus a
30-second buffer. Set it explicitly for a cold image that needs more time.
Readiness failure raises `EnvironmentError` with `probe_failure` and is terminal
for that create attempt. Initialization is transient runtime state, not a
separate persisted Environment lifecycle state.

Healthcheck starts after readiness (or immediately after runtime startup when
readiness is absent). A success resets the failure count. At the threshold,
Execd reports a sticky failure; Adxlet retires the execution and applies the
existing restart/failover policy. `environment.get_info().failure` is a
`EnvironmentFailure(reason="ProbeFailed", ...)`; its `probe_failure` dictionary
contains the probe kind, message, consecutive failures and available exit/HTTP
status. Backend OOM and exit failures retain their existing reason values.
Internal probes do not extend the environment's user-activity idle window.
Pause/resume and restore cancel in-flight checks and reset healthcheck counts.
The SDK checks server capability before a probe-dependent create; unsupported
API servers return an error before submission. Use the matching release of
API Server, Adxlet and Execd.

## Lifecycle overview

There are three deliberately different checkpoint paths:

| Path | Public SDK API | Artifact and placement | When to use it |
| --- | --- | --- | --- |
| Reusable Snapshot | `create_snapshot()` then `Environment.create()` | New Environment identity; shared storage prefers the source node with eligible-node fallback, local-only pins it. | Independent clones from a prepared source. |
| Pause / resume | `pause()` then `resume()` | Same Environment ID; Coordinator first tries the owner, then schedules a compatible node after definitive resource rejection or owner loss. | Stop and resume one logical environment. |
| Failure recovery | `failover=True` | Same Environment and node; restores the latest unexpired checkpoint after unexpected backend exit. | Workloads that must recover execution state rather than cold-start. |
| Explicit reload | `reload()` | Same Environment; replaces a Running backend from its latest unexpired checkpoint. | Operator-requested reset to a known recovery point. |

The SDK is a client-side validation, request-ID, attempt, and result-shaping
layer. Adxlet owns lifecycle and checkpoint bytes; Coordinator owns placement, committed state and the snapshot catalog.

## Reusable Snapshots

Create a reusable Snapshot from an open environment:

```python
from adx_environment import Environment

source = Environment(image="python:3.12-slim", name="source")
snapshot = source.create_snapshot(name="python-ready")

# The source stays running. `snapshot` is a SnapshotInfo value.
clone = Environment.create(snapshot, name="worker-1")

clone.kill()
source.kill()
```

The public signature is:

```python
Environment.create_snapshot(*, name=None, timeout_seconds=300, mode="full") -> SnapshotInfo
```

`name` is optional, but if supplied it must be a nonblank string.
`timeout_seconds` must be an integral, non-boolean value from 1 through 3600.
The result is a frozen `SnapshotInfo` with `snapshot_id`, `names`, and `mode`.
The Snapshot has no TTL: delete it explicitly when it is no longer needed.
Snapshots preserve fixed Volume UIDs and protect their definitions through completed
Snapshot deletion, even after the last Binding is deleted. External directory data
is not copied. Full clones declare their Volume mounts on create. Filesystem clones
inherit configured Volume mounts and pass normal Volume admission. Declare any source
host-path mounts again on clone creation with the same configuration so the current
allowlist is checked. These snapshots are consumed on the source node. Volume
inspection exposes `snapshot_ids`.

```python
same_snapshot = Environment.get_snapshot(snapshot.snapshot_id)
snapshots, next_page_token = Environment.list_snapshots(
    name="python-ready", environment_id="default-source", page_size=20,
)
Environment.delete_snapshot(same_snapshot.snapshot_id)
```

The source must have a valid lifecycle identity. In particular, an Environment with
an active reverse tunnel cannot create a reusable Snapshot. A successful
Snapshot leaves the source running and publishes an immutable artifact; the
server records READY metadata only after that artifact is available.
During a node snapshot attempt, a locally Journaled source state is republished
until Coordinator accepts it or the attempt's checkpoint budget expires. This
wait keeps the same record and revision and does not repeat backend capture.
The backend receives the remaining budget, rather than a fresh full timeout.
The Coordinator catalog-publication RPC receives that remaining budget too;
the ordinary short control-RPC timeout does not truncate the snapshot attempt.
This does not replay an uncertain publication or extend the original deadline.
Publication conflicts and other errors still fail immediately. If publication
times out after capture, local pending metadata and artifact references remain
available for reconciliation; the SDK does not report a successful Snapshot.
The SDK does not expose the reusable-Snapshot request ID and generates a fresh
identity for each call. Raw HTTP clients that retry an uncertain request must
reuse it only for the same source and name; they must not reuse one request ID
for different catalog content.
The SDK keeps its local tunnel client active while the checkpoint request is
in flight; expected reconnect noise during that scope is logged at debug level
without changing the checkpoint result.

### Create from Snapshot

Use `Environment.create(snapshot_id, **kwargs)` with either a `SnapshotInfo` or a
Snapshot ID string. It performs the normal environment create request with a
`snapshotId`, so the result is a new `Environment` handle that reaches RUNNING in
the usual way.

Restoration retains the source environment's inherited-entrypoint setting and its managed image-process metadata mount. The captured workload resumes from memory; the entrypoint is not dispatched again. Callers still omit `inherit_entrypoint` when creating from a Snapshot rather than treating restoration as fresh initialization.

Rootfs and readiness/healthcheck policies also inherit from the snapshot. Omit
probe and `rootfs_readonly` options when restoring; they cannot replace captured
configuration. Execd re-runs readiness and resets healthcheck counts through its
existing resume protocol, and Adxlet continues handling terminal probe failures.
`clone.wait_entrypoint()` (also on a handle returned by `Environment.from_id()`)
polls the captured process and records its exit status. It does not launch an
entrypoint; snapshots without one report an `EnvironmentError` from Execd.


```python
clone = Environment.create(
    snapshot,
    name="worker-2",
    # Source defaults and explicit resources use the current server creation policy.
)
```

The Coordinator inherits the source image/runtime and resolves resource overrides before scheduling. With server oversubscription enabled, explicit limit, explicit request, then saved effective limit determine each new limit; requests are recalculated with the current ratios. Without that policy, omitted requests and limits inherit independently. Explicit limits remain subject to runtime restore compatibility. Environment overrides and placement constraints are carried into the new Environment; local-only snapshots require the source node.

For S3, AFS and JuiceFS snapshots, omitting placement constraints automatically adds a soft preference for the snapshot's source node, including selection of its scheduling shard. This can reuse a node-local cache, but does not guarantee a cache hit. If the source is unavailable, lacks resources or fails a hard constraint, another eligible node can restore from shared storage without waiting for the source. Explicit placement policies take precedence over this default. Snapshot-based creates use Coordinator scheduling even when the API Server enables `local_first`; no extra SDK argument is required. Concurrent creates retain independent identities and reservations, while retries of one identity reuse its assignment.

The source briefly pauses during snapshot creation and resumes before success. Cloning leaves the snapshot reusable. Deletion of a regular distributed filesystem snapshot with verified deferred reclamation support closes admission and defers physical cleanup until existing readers release their inputs. After deletion, Get returns HTTP 404 and List omits the snapshot. An admitted restore can still complete or retry. Other in-use snapshots return `SNAPSHOT_IN_USE`. See [storage and cloning](../../../../docs/testing/snapshot-storage.md).

Later dual-clone FC runs exposed a network failure, tracked in the [investigation](https://gitcode.com/openJiuwen/agent-dx/blob/refactor/docs/testing/2026-09-16-fc-clone-network.md); successful earlier batches do not close that issue.

## Pause and resume

Pause one open environment and later resume the same logical environment:

```python
from adx_environment import RetentionPolicy, Environment

environment = Environment(image="python:3.12-slim")

paused = environment.pause(retention=RetentionPolicy.for_seconds(90_000), timeout_seconds=300)
print(paused.snapshot_id, paused.expires_at)

running = environment.resume()
print(running.route_address, running.port_mappings)
```

The public signatures are:

```python
Environment.pause(retention=None, *, timeout_seconds=300, mode="full") -> PauseResult
Environment.resume() -> ResumeResult
```

`retention=None` inherits `pause_policy.retention`; the default policy retains the
restore point for 90,000 seconds. Use `RetentionPolicy.for_seconds(seconds)` for
a positive integer TTL or `RetentionPolicy.forever()` to retain the point until
explicit deletion or replacement. Finite retention begins after publication.
Permanent pause returns `expires_at=None`; the stored record and RPC use an absent
expiry, rather than a large timestamp. `PauseResult` also contains `environment_id`,
`snapshot_id`, byte `size`, `state="paused"`, and `mode`.

`timeout_seconds` is keyword-only, integral and non-boolean, from 1 through 3600.
It bounds the sandboxd capture RPC and sets the SDK's per-attempt HTTP wait with
an extra 30-second transport allowance. It is not a total pause deadline: OBS
publication follows capture and uses its own storage request timeout. Losing the
HTTP reply does not cancel an accepted lifecycle operation; its outcome can remain
unknown and the SDK retries the same operation identity.

`resume()` returns a frozen `ResumeResult` with `environment_id`, `state`,
`route_address`, `function_proxy_id`, `node_id`, and `port_mappings`. The SDK
requires the response to identify this environment, report `"running"`, and
include a route address and function-proxy ID. Resume uses Coordinator EnsureRunning, first admitting on the owning node. A shared checkpoint allows another compatible node after definitive NoCapacity or owner invalidation; an uncertain RPC result retains ownership and retries there. The selected node restores the checkpoint, rearms the runtime listener and commits Running. Route-cache convergence after
that result is outside the resume success boundary.

Pausing validates the configured store's artifact and commits Paused after removing the old execution. Full local-only captures follow the configured runtime writeback policy. Filesystem capture synchronizes its local data before stopping the source. S3 publication waits for upload completion. A SQLite-only result is not cluster success. Public resume uses authoritative ownership and a valid checkpoint. Local-only points remain tied to the original node; shared points preserve the Environment ID across a new ownership generation. Node loss preserves Paused until demand, expiry or deletion.

### Filesystem capture

Use `source.create_snapshot(name="workspace", mode="filesystem")` to keep the
source running and create a point for cold-starting independent clones. Use
`environment.pause(mode="filesystem")` to stop the execution and release its
resources after capture. Call `environment.resume()` to cold-start under the same
Environment ID. Traffic leaves this pause in place. Get and list results expose
`checkpoint_mode` while paused.

Filesystem captures include the writable rootfs and its metadata. Cold start
runs Execd and the declared startup processes. Clients reconnect, and each
execution receives a fresh tmpfs. Supported external mounts are reattached with
their current contents. Repeat the original host-path mounts in a clone request
to authorize them. The snapshot supplies the pinned named volume references.
Flush application state to the filesystem before capture.

The mode defaults to `full` for each operation. An Environment configured with
a pre-pause or post-resume hook requires `mode="full"` for Pause. Filesystem capture requires a
matching sandboxd and runtime deployment. Firecracker uses the source node,
including for shared storage. Runsc can use shared storage across nodes when
both nodes meet the existing recovery requirements.

### Idle pause and traffic resume

```python
from adx_environment import CheckpointStorage, IdleAction, PausePolicy, RetentionPolicy, Environment

environment = Environment(
    image="example/execd:latest",
    idle_timeout=60,
    idle_action=IdleAction.PAUSE,
    pause_policy=PausePolicy(retention=RetentionPolicy.forever(), timeout_seconds=300, storage=CheckpointStorage.SHARED),
)
```

`idle_action` is an `IdleAction` enum and defaults to `IdleAction.DELETE`; `IdleAction.PAUSE` requires a positive idle timeout
and a checkpoint-capable runtime. `CheckpointStorage.CONFIGURED` uses the node backend,
`CheckpointStorage.LOCAL` retains files on that node, and `CheckpointStorage.SHARED` requires complete publication
to its configured object store. Configure an OBS S3-compatible endpoint on every
eligible node, with the same alias/bucket/prefix. The shared setting also limits
creation placement to nodes advertising shared checkpoint storage.

An automatically paused environment also supports `environment.resume()` explicitly.
It uses the same restore intent as traffic-triggered wake-up, so concurrent
manual and automatic requests do not start two runtimes. The checkpoint must
still be valid and unexpired; local-only restore requires the owning node.
The idle policy stays enabled after resume.

### Lifecycle hooks and graceful termination

`lifecycle_hooks` and `termination_grace_period_seconds` were introduced in
`adx-environment` `0.1.0rc26`. When either is configured, the SDK queries
`GET /api/environment/v1/capabilities` and rejects a server without
`lifecycle-hooks-v1` before sending create, so an older API Server cannot
silently ignore the requested policy. Creates without these fields keep the
existing path without a capability query. Upgrade API Server, Coordinator,
adxlet and Execd before enabling these fields.

The constructor accepts optional `lifecycle_hooks` and
`termination_grace_period_seconds`. Hook mapping keys use the same nested
snake_case shape as the Agent Template; the SDK encodes the catalog's
camelCase wire fields and exports the matching `LifecycleHook` and
`LifecycleHooks` types:

```python
environment = Environment(
    image="example/execd:latest",
    idle_timeout=60,
    idle_action=IdleAction.PAUSE,
    lifecycle_hooks={
        "pre_pause": {"exec": {"command": ["/app/hooks/pre-pause.sh"]}, "timeout_seconds": 10},
        "post_resume": {"exec": {"command": ["/app/hooks/post-resume.sh"]}, "timeout_seconds": 10},
    },
    termination_grace_period_seconds=30,
)
```

Each hook requires a bounded argv (1–256 items, non-empty executable, no NUL,
at most 16384 UTF-8 bytes) and an integral timeout from 1 through 3600 seconds;
unknown actions or fields are rejected before transport. The combined encoded
hook pair is limited to 32768 bytes. `pre_pause` runs after pause admission is
closed and before checkpoint capture; `post_resume` runs after restore and
before readiness, or once as compensation when a started pre hook is rolled
back while the original execution continues. Failures and timeouts are logged
and do not block the lifecycle flow, and commands should be idempotent.
Normal creation, snapshot preparation, cloning, reload and workload checkpoints
do not trigger hooks.

`termination_grace_period_seconds` accepts 0–3600 (default 0, disabled). With a
positive value, `DELETE`, `/stop` and idle deletion of a running Environment
close new stream admission, send SIGTERM to all managed workload process
groups, and reclaim immediately after every group exits or when the grace
deadline expires. Existing streams may continue during the grace window;
deleting a paused Environment never wakes it. Omitted hook and grace fields are
not sent in the create body.

`Environment.kill()`, context-manager teardown and `Environment.delete()` wait
through the configured termination grace period; `Environment.delete()` accepts
`grace_period_seconds` when the caller knows the created policy. Calling
`Environment.delete(environment_id)` without that value uses a zero-grace
client wait budget and cannot extend the server's policy; pass the configured
grace explicitly for long-grace environments. This parameter only sizes the
client wait and never overrides the server policy. Without a positive grace the
delete keeps the original three-attempt, 60-second-per-request policy. With a
positive grace, the overall wait budget covers the grace period and retries are
bounded by an explicit attempt limit; all retries reuse the same request ID,
never renew the server deadline and never send a second signal. Constructor
rollback after a failed initialization reuses the
same configured grace only for a newly created remote environment; handles
attached with `from_id` remain detached and are not deleted by `close()` or
`kill()`. Use `Environment.delete(id, grace_period_seconds=...)` for explicit
teardown of attached environments.

The existing idle window observes Execd client operations and Relay streams;
health, metrics and command observation do not keep the environment busy. A detached
background command can be checkpointed. Automatic pause atomically closes new
admission and rechecks activity. New demand before capture cancels pause; demand
once capture starts waits for publication and restores afterward.

Authorized business traffic through Ingress shares the manual resume entry for
both automatic and manual pauses; no auto-resume opt-in is required. Concurrent first requests coalesce into one durable intent.
Ingress waits for the committed Running route before sending application bytes;
passive route subscriptions and health/metrics do not wake a paused environment.
Requests already sent upstream are not replayed. Transient owner RPC failures
retry on the same owner within the resume budget. A temporary wake failure before
forwarding returns HTTP 503. A finite SDK HTTP request sends
`X-ADX-Processing-Timeout-Ms`: authentication, route lookup, wake, route delivery
and connection admission share the initial Ingress deadline. Forwarded non-empty
upload data renews the response-header processing window. Successful `2xx`
responses finish that window at their headers; file/tar downloads, port-forwarded
HTTP streams and SSE may continue past the initial deadline. Error response
bodies retain the latest processing deadline.
SDK read-inactivity timeouts and single-file Range retries still apply. Ordinary
file copies share their download budget across retries. Other SDK data operations
default to 300 seconds per request and add a configurable communication margin
(30 seconds by default) to the HTTP timeout. Without the
header, wake and route delivery share a 300-second default; existing forwarding
and streaming lifetimes remain unchanged. Negative invoke timeouts omit the
header and retain unbounded application HTTP waits.

If readiness is still pending when the deadline expires before application
forwarding, Ingress returns HTTP 503 with `X-ADX-Error-Code: ENV_RESUMING`,
`Retry-After: 1`, and a JSON `error` containing `code: ENV_RESUMING`,
`retry: same_operation`, `outcome: not_started`, `requestForwarded: false`,
`requestId`, and `environmentId`. The durable restore continues independently.
Direct invoke retries retain the request ID and body and share the original
processing and HTTP deadlines. The communication margin applies to the HTTP
deadline. Reads during a bounded command wait also respect the remaining wait
budget. Retry count is configurable via
`ConnectionConfig.request_max_attempts` / `ADX_REQUEST_MAX_ATTEMPTS` (default 3,
including the first data-path attempt). Connection failures and absent direct
routes never trigger an implicit control-plane invoke: the current API Server
does not implement that operation. After ordinary transport retries, the SDK
checks the authenticated Environment catalog and preserves a confirmed OOM or runtime
failure, including the original operation identity and first transport failure.
A terminal gateway `ENV_UNAVAILABLE` rejection also checks the catalog once for
this cause without retrying the rejected operation. If no backend failure is
confirmed, its HTTP status, error code and retry prohibition remain authoritative.
If an earlier attempt may have executed, the SDK reports `outcome="unknown"`
even when the last gateway response says `not_started` or `terminal`; the raw
`payload` retains that last response for diagnosis. This does not enable another
retry. The initial failure remains available as `first_error`, including when
a later attempt receives an operation-level 404 or an HTTP error is wrapped.
A still-running or unavailable catalog cannot confirm a terminal backend failure:
known-unsent requests remain `not_started`, and ambiguous execution remains
`unknown`. Neither case disables later direct calls. Retry-After and jitter apply
between demand retries.
Exhaustion raises `EnvironmentHTTPError` with the same `ENV_RESUMING` contract; callers
can choose to try again. No sticky Ingress routing is required: replicas share the
Coordinator intent and independently subscribe to the committed route.

On the native direct invoke endpoint, Ingress returns HTTP 504
`RELAY_CONNECT_TIMEOUT` when Relay terminates CONNECT before any application
bytes are sent. The SDK requires the reserved `X-ADX-Error-Code` marker and
matching `X-Request-Id` and JSON `requestId`. If every attempt was confirmed
unsent, it raises an `EnvironmentHTTPError` with `retry="same_operation"`,
`outcome="not_started"`, and `request_forwarded=False`. A plain 504, a missing
marker, or a lost response remains ambiguous even if a later attempt receives
a confirmed rejection. For a command status read, this error describes the
read operation. Callers can continue observing the same command ID within their
wait budget.

HTTP 504 after forwarding carries `PROCESSING_DEADLINE_EXCEEDED`, `outcome: unknown`,
`requestForwarded: true`, and `retry: never`; it is not a safe demand retry. If
response headers have already been delivered, deadline expiry ends the body stream
instead. Existing idempotent invoke transport retries keep the same EXECD operation
ID and never cross into a control-plane fallback after an unknown outcome.
File bytes and seekable file bodies support safe demand retry. Consumed iterators
are not replayed automatically and surface the structured error instead.
Expired or unavailable checkpoints return HTTP 409 `ENV_UNAVAILABLE`, `retry: never`.

A timeout may leave the durable operation pending. If every node rejects admission,
rejected nodes are excluded for a 30-second capacity round before reevaluation.

### Pausing while an inference request waits

With `inference_wait_pause` the SDK pauses the environment on its own while a
streaming inference request is waiting for its response, and resumes it when the
response arrives:

```python
from adx_environment import Environment
from adx_environment.inference_trigger import InferenceWaitPolicy

environment = Environment(
    image="python:3.12-slim",
    upstream="127.0.0.1:8000",
    tunnel_http_timeout_seconds=3600,
    inference_wait_pause=InferenceWaitPolicy(threshold_seconds=300),
)
```

The environment is paused once the oldest streaming inference request has waited
`threshold_seconds`, only streaming inference requests are in flight and no
application WebSocket is open. Omit the policy, or pass
`inference_wait_pause=None`, to keep the tunnel as it is without this feature:
nothing pauses or resumes on its own.

The feature needs an Execd that speaks tunnel protocol version 3; the version is
negotiated on every tunnel connection. With an older Execd the policy has no
effect: nothing pauses, the SDK keeps no copy of a response and requests are
served as without the policy. The SDK logs a warning when the negotiated version
is lower.

| Setting | Default | Meaning |
| --- | --- | --- |
| `threshold_seconds` | 1800 | How long the oldest streaming inference request must have waited before the environment is paused |
| `max_concurrent_pauses` | 2 | How many environments may be paused this way at once. Environments that share one `InferenceWaitPolicy` instance share this cap |
| `rescue_window_seconds` | 30 | How long a response the SDK collected but could not finish delivering is kept while the tunnel is reachable |

The policy applies to POST requests to the OpenAI- and Anthropic-style inference
paths (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`,
`/v1/embeddings`, `/v1/messages` and `/v1/messages/count_tokens`) whose JSON body
sets `"stream": true`. Pass `inference_detector` to use a different rule.

A request pauses its environment only while it is still open. The wait the
environment allows a request, `tunnel_http_timeout_seconds`, is 600 seconds by
default, and the HTTP client inside the environment may give up sooner. Both
must be longer than `threshold_seconds` plus the time the response needs, or the
request ends before a pause can help.

#### Retries and charges

Every request is independent: the SDK never merges two requests and never
answers one with another's response, not even when their bytes are identical.
Two situations are therefore different.

- **The same request reconnects.** The tunnel drops and returns while a request's
  response is still being delivered. The SDK keeps that response and continues
  from the byte offset the environment has acknowledged. The inference runs
  once, so the upstream receives one request. This also holds when the tunnel
  returns only after the request's own wait has passed: Execd gives a request
  that waited across a checkpoint a fresh wait, and the SDK keeps the response
  for it.
- **The caller retries.** The caller disconnects or times out and sends the same
  request again. This is a new inference: the upstream is called again, the
  answer may differ and the provider may charge again. That holds for a
  byte-identical request sent within `rescue_window_seconds` too. The setting is
  a retention time, not a window in which retries are deduplicated.

To avoid a second charge, keep the original request open rather than sending it
again, and make its waits long enough for a pause, as described above. Where a
retry cannot be avoided, treat it as a separate inference, for example by sending
an idempotency key if the provider offers one.

A response that could not be delivered is released once `rescue_window_seconds`
has passed without delivery progress. While the tunnel is unreachable it is kept
instead for one HTTP timeout, counted from the moment the response became
undeliverable: it is complete and the tunnel is down. The SDK takes the timeout
from its own HTTP timeout, `http_timeout_seconds` (600 seconds by default). It is
not counted from the request, because a restore may arrive after the request's
own wait has passed and the caller may still be waiting.

Once the timeout has passed, the SDK drops the response, stops waiting for the
tunnel and logs that it did. The request's ID stays on record: if Execd still
waits for the request when the tunnel returns, the SDK answers with an error
instead of running the inference again. A request whose response had not started
then receives `502` with the SDK's message, and a response that was partly
delivered ends with an error. The caller may send the request again, which is a
new inference as described above.

When Execd reports that the caller's connection is gone, a response collected
for it is released at once.

## Recovery methods

`failover=True` restores from the latest unexpired checkpoint after an
unexpected backend exit on the owning node. If no valid checkpoint exists, the
Environment becomes Failed and is not recreated from the original image.
`Environment.reload() -> bool` explicitly replaces a Running backend from that same
recovery point. It returns `True` only after the replacement reaches Running and
the authoritative result is committed. Automatic restart policy is a separate cold
restart mechanism. Shared-checkpoint node-failure recovery is coordinated by
Coordinator and is not selected by either public call.

## Timeouts, attempts, and errors

For `create_snapshot()` and `pause()`, `timeout_seconds` defaults to the
public `ADX_GET_DEFAULT_TIMEOUT` value of 300 seconds. It is the logical server
checkpoint timeout sent as `timeoutSeconds`; each SDK HTTP attempt uses that
logical value plus a 30-second transport buffer. `resume()` and `reload()`
have no public logical-timeout body field and use the SDK default plus that
buffer for each transport attempt. SDK argument errors are raised
before any request; closed `create_snapshot`, `pause`, and `resume` handles
raise `RuntimeError`.

The SDK generates request IDs; callers of `Environment` cannot set them. Its
attempt rules intentionally differ by operation:

- Reusable Snapshot creation makes one SDK transport attempt only. A connection problem or
  gateway 502/503/504 produces `EnvironmentError` with an **uncertain** outcome,
  because the immutable Snapshot might already have committed. Reconcile it
  explicitly instead of assuming that another attempt is safe.
- Pause, resume, and reload make up to three transport attempts for transient transport
  or gateway failures, all with one internal request ID. If the final result is
  still uncertain, reconcile the instance state instead of changing the request
  under that identity.
- Create from Snapshot uses the normal create policy with up to three attempts
  and one `create-*` identity. When the caller omits `name`, the SDK derives a
  stable name from that identity, so another API Server replica receives the
  same Environment ID. An uncertain result must still be queried or retried with
  the same identity.
- `Environment.delete()` treats HTTP 404 as an idempotent success. HTTP 403 raises
  `PermissionDenied` with the request ID and is not retried; transient transport
  or gateway failures retain one request ID across bounded retries.

Structured server failures raise `EnvironmentHTTPError`, whose `code`, `retry`,
`outcome`, `request_id`, `operation_id`, and `environment_id` fields implement the
[management error contract](https://gitcode.com/openJiuwen/agent-dx/blob/refactor/platform/api/http/error-contract.md). Transport
failures with an uncertain write result surface the same fields on
`EnvironmentError`. Other malformed typed-result
shapes can instead surface `ValueError` or `TypeError` while values are
converted, or `RuntimeError` when resume `portMappings` is not an object.
A confirmed cancellation before assignment returns
`DEADLINE_EXCEEDED / never / not_started`; the SDK makes no additional attempt
or backoff after that response. `error.scheduling_failure` contains placement
rejection counts, requested resources, and worker capacity/available maxima
when the server supplies them. Maxima are per dimension and may describe
different workers; diagnostics describe the current snapshot, not future
capacity after scaling. A deliberate new create call can start a new queue wait.
Unconfirmed runtime/transport results retain the same-operation retry policy.
After retries, a complete service failure remains `EnvironmentHTTPError` with
its status, payload and metadata; it is not labeled as a connection failure.

`reload()` translates `EnvironmentError` into `False`; it does not normalize those
other programming/shape exceptions.

### SDK versus raw HTTP

These are SDK semantics, not a substitute for the [frontend REST contract](https://gitcode.com/openJiuwen/agent-dx/blob/refactor/gateway/apiserver/docs/environment-lifecycle-api.md).
The SDK uses these paths internally:

```text
POST /api/environment/v1/environments/{id}/snapshots
POST /api/environment/v1/environments                 # create from Snapshot: snapshotId
POST /api/environment/v1/environments/{id}/pause
POST /api/environment/v1/environments/{id}/resume
POST /api/environment/v1/environments/{id}/reload
PUT  /api/environment/v1/environments/{id}/network
```

Raw HTTP has intentionally different validation in a few places. A raw
Snapshot request has `name` as its handler field: an omitted or empty name is
accepted, while a supplied whitespace-only name is rejected. Its
`timeoutSeconds` defaults to 300, is validated in the range 1 through 3600,
converted to milliseconds, and forwarded as the checkpoint RPC logical timeout. Raw Pause accepts optional `retention` as `{"kind":"forever"}` or
`{"kind":"ttl","ttlSeconds":3600}`; omission inherits the creation policy.
Its `timeoutSeconds` is validated from 1 through 3600 and defaults to 300. Only Snapshot and Pause currently accept this caller-provided logical
timeout body field. The SDK sends `{}` for resume and reload, and their
handlers define no body fields. Raw HTTP requires a pattern-valid
`X-ADX-Request-ID` header;
the SDK generates that header internally.

Internal signal/POSIX/runtime SDK APIs are not part of this package or the new Environment protocol.

## Other create options

Request one kind of whole device with `type:model:count`:

```python
Environment(xpu="gpu:l20:1")
Environment(xpu="gpu:h100:2")
Environment(xpu="gpu::1")  # any GPU model
Environment(xpu="npu:ascend910b4:1")
```

The SDK accepts one `gpu` or `npu` request with a positive whole-device count.
An empty model leaves the scheduler to select a model. Real device execution
requires a suitable worker and is a separate pending validation gate; see the
[whole-device acceptance](../../../../build/e2e/device/README.md).

Temporary writable storage is specified in MiB:

```python
Environment(storage_mb=153600, storage_limit_mb=153600)
```

The SDK sends resource fields unchanged. With API Server `oversubscription`
omitted or `null`, `storage_mb` is the scheduling request, a zero limit follows
that request, and a positive limit below the request is rejected by API Server.

With an explicit cluster policy, for fresh creates a positive `storage_limit_mb` is the writable-layer limit
and takes precedence over `storage_mb`. With a zero limit, `storage_mb` becomes
the limit; omitting both leaves the disk limit at zero. API Server derives the
scheduling request as `ceil(limit in bytes / oversubscription.disk)` while
preserving the runtime limit. CPU and memory use the same precedence with their
own cluster ratios. The SDK sends the supplied fields unchanged; it does not
apply the cluster ratios. Snapshot restores retain their captured resources.
See the [create contract](../../../api/http/environment-create.md).

## Inline egress access

`Access` and `Rule` configure static egress rules for one Environment at creation
time. Omit `access` to keep the existing ACL. Empty Access is invalid. Only
the selected HTTP endpoints are constrained; the network must already permit
them. Use non-secret headers and a runtime advertising selective delivery with sandboxd DNS. For example, pass `runtime="runc"` on a node reporting `ADX_INLINE_ACCESS=v1:runc,runsc`. The server checks the selected runtime separately from the SDK protocol check. Resolve the domain
inside the sandbox before connecting and refresh it when its TTL expires.
Without a live learned IPv4 address, new connections follow the network ACL
alone, which can mean direct delivery under default ALLOW. No node alias is
required:

```python
from adx_environment import Access, Environment, Rule

access = Access(rules=[
    Rule.http(
        "reports.example.test",
        method="POST",
        path_exact="/v1/reports",
        set_request_headers={"X-Report-Source": "build-agent"},
    ),
])
environment = Environment(image="example/builder:latest", runtime="runsc", access=access)
clone = Environment.create(snapshot_id, name="worker-2", access=access)
```

`Rule.http(host, *, port=80, method=None, path_exact=None, set_request_headers=None)`
stores the rule as `{scheme: "http", host, port}` plus the supplied optional fields;
`host` must be an exact domain and `path_exact` must start with `/`, exclude
query strings and stay within 1024 printable bytes. `method` must be an uppercase
HTTP method. Header names are case-insensitively unique, control headers are
rejected, and values must be non-empty printable ASCII without newlines.
Rules that can match the same request must set identical headers. `Rule` and
`Access` omit header values from `repr` and from validation errors.

Both `Environment(...)` and `Environment.create(snapshot_id, ...)` use the same
serialization and capability check. When `access` is not `None`, the SDK first
queries `/api/environment/v1/capabilities`; if the server lacks
`inline-access-v1` (or returns 404/405/501), create fails before sending with
`EnvironmentError(code="UNSUPPORTED", retry="never", outcome="not_started")`.
Configuring access requires an administrator API key; the server returns
`PERMISSION_DENIED` otherwise. Omitting `access` never sends the field.

Rules and header values persist for the Environment lifetime, survive pause and
resume, and are applied again before the runtime becomes ready. Creating from a
snapshot does not inherit the source Environment's access rules or header values;
pass `access=` explicitly to configure the new Environment. The create result
reports only the applied state (`revision`, `appliedRevision`, `state`); header
values are never returned, logged or placed in errors. See
[Inline access](../../../../gateway/apiserver/docs/environment-lifecycle-api.md#inline-access)
and [Egress data plane hosting](../../../../docs/testing/relay-process-modes.md#内联访问规则与请求头).

## Rootfs and mounts

`rootfs=S3Config(...)` starts from an S3-compatible EROFS root filesystem.
`rootfs=LocalRootfs(path="/var/lib/agentos/images/tools/rootfs")` selects a caller-prepared
directory or file on the execution node. Import `LocalRootfs` from `adx_environment`.
Local sources do not resolve Docker metadata or inherit an OCI entrypoint. Supply
image environment values through `env`; an HTTP caller can provide an explicit
`process` to start a workload. Each eligible worker must have the source path,
or the caller must select a node where it is available.
`Mount` supports image-backed read-only bind mounts, S3-backed bind or EROFS
mounts, and Local bind mounts through `host_path`. Local mounts accept `options`
(`ro` by default, or `rw`, plus `nosuid`/`nodev`/`noexec`) and `create_if_missing`
for directory creation. Missing parents can be created only below a
[verified worker mount](../../../../docs/deployment/standalone.md#hostpath).
On other paths and legacy workers the parent must already exist. Optional `create_options=CreateOptions(uid=10001, gid=10001, mode="0700")` requires `create_if_missing=True` and sets ownership/permissions only for a new leaf directory; existing directories remain unchanged. IDs must be integers from 0 to 4294967294; mode is a four-digit octal string from `0000` to `0777`. Import `CreateOptions` from `adx_environment`. The shared filesystem must already be mounted in
the worker runtime namespace. For example, an SFS/MooseFS user workspace uses
`Mount(target="/home/jiuwen", host_path="/home/agentos/users/user-1",
options=("rw",), create_if_missing=True)`. Credentials are sent to the control plane and sandboxd; callers should
use scoped object-store credentials. EXECD is still supplied by the deployment's
local runtime environment, so a custom rootfs does not need to bake in ADX.

The deployment Runtime Environment is the rootfs baseline. `runtime=` overrides
only its isolation runtime. `rootfs_readonly=True` or `False` overrides only its
read-only setting. Passing `image=`, `rootfs=S3Config(...)` or
`rootfs=LocalRootfs(...)` replaces the source atomically. An omitted runtime
inherits the deployment default. With runsc, an explicit Local source defaults
to a private writable overlay over the read-only host source. Set
`rootfs_readonly=True` to make the sandbox root read-only. Other supported
runtimes require a read-only Local rootfs. Non-Local sources inherit the
deployment read-only default. Runtime-only and read-only-only overrides keep
the baseline source and do not add the bootstrap mount.

## Network policy models

`NetworkPolicy`, `NetworkRule`, and `PortRange` are accepted at creation.

Deny-all policies retain platform rules for Execd and declared public TCP
ports. Stateful mode uses connection tracking for replies; stateless mode
matches those local service ports in both directions. When runtime control is
configured, a separate rule preserves the node's exact control IPv4/TCP
endpoint. Ordinary traffic remains subject to the user policy; see the
[node network contract](../../../../docs/deployment/runtime-control-stream.md).
`update_network_policy(policy)` atomically replaces the complete runtime policy;
passing `None` clears it. Adxlet reserves the EXECD control port and declared
published ports with the highest rule priority so a user default-deny policy
cannot cut the control route. User priorities must be in `1..UINT32_MAX-1`.
Enforcement is provided by sandboxd's network policy implementation.

After each acknowledged update, the owning SDK reconnects the reverse tunnel
asynchronously. Policy-triggered reconnects allow 5 ms for back-to-back
updates and wait at most 100 ms in total for overlapping policy calls.
Ordinary disconnects retain their usual retry schedule. A further acknowledged
update during a WebSocket handshake retires that attempt and starts a new
one for the same session. Policy acknowledgement does not guarantee that
the replacement tunnel is already connected.

To configure concurrent reverse-tunnel requests, pass `tunnel_max_inflight=32`
with `upstream=` when creating an Environment. The default is 32; the supported
range is 1–64. The server must advertise `tunnel-concurrency-v1` and confirm the
requested setting. The SDK uses that value for its upstream HTTP connection
pool as well as tunnel admission. Streaming LLM responses hold their slot until
completion or cancellation; requests beyond the negotiated limit receive 429.

```python
with Environment(
    image="your-image:latest",
    upstream="http://127.0.0.1:9000",
    tunnel_max_inflight=32,
    connection=connection,
) as env:
    # All subagents in this environment use the same reverse-tunnel proxy.
    print(env.get_tunnel_url())
```

The limit is fixed at creation. Snapshot restores inherit the saved setting;
passing `tunnel_max_inflight` with `snapshot_id` is rejected. Reusing a named
Environment returns the existing setting; explicitly requesting a different
value raises an error without deleting the existing Environment. When omitted,
the SDK adopts the server-confirmed value, or 32 on an older server.
An existing Environment with a persisted limit of 16 keeps that limit. An older
peer advertising 16 still negotiates 16 with the updated default-32 client.
Standalone `TunnelClient(max_inflight=32)` applies the same range; if omitted,
`ADX_TUNNEL_MAX_INFLIGHT` configures that client process, defaulting to 32.
Standalone Execd accepts the same startup environment variable and rejects
invalid values. Managed Environments use the persisted creation option.
The two peers negotiate their smaller limit. This per-environment bound does
not establish the total capacity of a shared SDK host or upstream LLM service.

Upgrade the SDK host and Execd together. The first application frame must be a
V1 or V2 Hello. Execd closes the connection after 10 seconds without Hello.
V2 clients report retained HTTP request IDs in `active_http_ids` so Execd can
cancel abandoned requests before forwarding new ones. If response headers
were lost after an upload, the SDK resends them without repeating the upload. Existing
Environment calls can omit the new option. Explicit concurrency configuration
requires a supporting server, and values above 64 are rejected.

**Upgrading standalone tunnels:** earlier versions accepted
`ADX_TUNNEL_MAX_INFLIGHT` values up to 1024 and capped larger values. Standalone
Execd also fell back to the default for malformed or non-positive values;
the Python client already rejected those values. The supported range is now
strictly 1–64: invalid values fail `TunnelClient` initialization or Execd
startup. Before upgrading, check this
variable on both the SDK host and the standalone Execd process. Set it to an
integer from 1 through 64, or remove it to use the default of 32. For example,
replace an old value of 128 with 64 on both peers; changing only one peer does
not make the other peer's invalid configuration valid. Existing persisted
Environment limits of 16 remain unchanged. Standalone Execd also exits with
a nonzero status if either tunnel listener port is already occupied.

During reconnection, each response replays its unacknowledged data in its own
task while the receive loop continues processing window updates and heartbeats.
Credits are renewed for the new connection. Failed upstream responses release
their retained response state. These changes use the existing tunnel protocol.

To set the HTTP wait for a fresh Environment and its SDK-side TunnelClient,
pass `tunnel_http_timeout_seconds=3600` together with `upstream=` when creating
the Environment. This option accepts integer seconds from 1 through 86400 and
requires a server that confirms the configured value. It is separate from
`tunnel_connect_timeout`, which controls WebSocket setup. Snapshot restores
inherit the captured server setting. If the option is omitted and the server
has no explicit setting to confirm, the client continues to use its process
`ADX_TUNNEL_HTTP_TIMEOUT` configuration (600 seconds by default). Deployment
defaults for Execd are configured separately via adxlet `execd_env`.

Reverse tunnels also retain their server-owned WS listener (default 8765;
`upstream` HTTP port minus one). The HTTP proxy remains guest-loopback only.
Tunnel ports cannot overlap the Execd control or published ports, and caller
`EXECD_TUNNEL_*` environment overrides are rejected. With a traffic policy,
reverse tunnels require stateful mode; stateless combinations are rejected at
creation and replacement. After a successful policy update, an Environment
that owns a tunnel actively retires its current WS transport. The existing
reconnect loop retains the session and resumable requests and makes its first
replacement attempt immediately. Failed attempts, peer disconnects and heartbeat
timeouts keep their usual backoff. Policy-update completion does not wait for tunnel readiness; retry
application requests during recovery. Updates through another client or raw HTTP
are detected by the existing application heartbeat (20-second interval and
10-second pong timeout by default). Only tunnel ingress is protected, so its
local source port does not authorize new outbound connections.


## Connection configuration

Pass an immutable `ConnectionConfig` to avoid process-global environment
configuration:

```python
from adx_environment import ConnectionConfig, Environment, resources

connection = ConnectionConfig(
    server_address="frontend.example.com:443",
    token="<token>",
    use_tls=True,
    gateway_address="gateway.example.com:443",
    gateway_use_tls=True,
    communication_margin_seconds=30,
    request_max_attempts=3,
)

with Environment(image="python:3.12-slim", connection=connection) as environment:
    print(environment.id)

nodes = resources(connection=connection)
Environment.delete("environment-id", connection=connection)
```

`resources()` reports scheduling capacity and remaining allocatable resources.
Online nodes that are not accepting allocations remain in the result with
status 1, zero CPU/Memory/Disk resources and no GPU/NPU resource entries.
Existing allocations remain held; this view does not report actual utilization
or the rated capacity of admission-disabled nodes.

Without a `ConnectionConfig`, the SDK reads `ADX_SERVER_ADDRESS`, `ADX_TOKEN`,
`ADX_TLS`, `ADX_GATEWAY_ADDRESS`, `ADX_GATEWAY_TLS`,
`ADX_COMMUNICATION_MARGIN_SECONDS`, and `ADX_REQUEST_MAX_ATTEMPTS`.
The communication margin must be finite and between 0 and 3600 seconds;
request_max_attempts must be a positive integer. The gateway address
defaults to the frontend address for reverse-tunnel and user-port routes. PTY
uses the Ingress data-plane route when a gateway address is configured, and falls
back to the server address for combined deployments.
A fast PTY child may finish before the initial resize. The SDK drains queued
terminal frames when that resize encounters an already closed connection; a
closed connection without terminal status still raises `PtyError`.

`get_port_auth_headers()` returns headers built from the configured token. The
caller chooses whether to attach them according to the port-forwarding policy;
optional port authentication refers to that policy. WSS reverse tunnels also use
the configured token. `token_provider` refreshes credentials for pooled HTTP
requests, command watch connections, and explicitly configured PTY sessions.

## Build and test

From this directory:

```bash
PYTHON=python3 bash build.sh /tmp/adx-environment-dist
PYTHONPATH=. python3 -m unittest discover -s tests/unit
```

The SDK version is defined once in `pyproject.toml`, matching the AKernel SDK
packaging model. Change `[project].version` when publishing a new SDK release;
the build does not infer or override it from repository tags or environment
variables.

From the monorepo root, the SDK wrapper does the same:

```bash
PYTHON=python3 bash platform/sdk/environment/build.sh /tmp/adx-environment-dist
```

Live K8S/frontend checks also need `ADX_SERVER_ADDRESS`,
`ADX_GATEWAY_ADDRESS`, and a valid token:

```bash
PYTHONPATH=. python3 tests/e2e_execd_direct.py
PYTHONPATH=. python3 examples/reverse_tunnel.py
```

## Runnable examples

Examples are client demonstrations. Basic commands/files are supported; tunnel and user-port examples require matching published routes and are not part of the new basic K8s acceptance:

- `examples/basic_usage.py`
- `examples/command_stdin.py`
- `examples/persistent_shell.py`
- `examples/tunnel_large_response.py`
- `examples/port_forwarding.py`
- `examples/reverse_tunnel.py`
- `examples/named_environment.py`
- `examples/bench_cp.py`
- `examples/recoverable_command.py`

Infra-specific demos should be documented separately instead of being shipped as
runnable SDK examples.

## Architecture

- **Control plane** — environment v1 create, delete, lifecycle, and invoke routes.
- **Direct data plane** — frontend/gateway `/direct/{environment}/...` routes for
  command invoke and binary file I/O.
- **Reverse tunnel** — gateway `/tunnel/{environment}` WebSocket back to a local
  upstream (`adx_environment/tunnel_client.py`).

See [`TODO.md`](TODO.md) for remaining SDK work.

## File listing and concurrent transfers

`files.stream_file(path, *, chunk_size=262144, timeout=None)` returns a synchronous
byte iterator with `close()`, `closed`, `completed`, and context-manager support. It reads on
demand, yields nonempty `bytes` no larger than `chunk_size`, and neither writes
local files nor starts a background reader. Chunks may be shorter than requested:

```python
import hashlib

digest = hashlib.sha256()
with environment.files.stream_file("/workspace/output.zip", timeout=1800) as chunks:
    for chunk in chunks:
        digest.update(chunk)
    if not chunks.completed:
        raise RuntimeError("file stream was cancelled before completion")
artifact_sha256 = digest.hexdigest()
```

The source must remain unchanged from metadata lookup until iteration completes;
rotate active logs or finish writing artifacts before streaming them. Direct
streams use the authenticated `/direct` download route and the same gateway-error
and retry budgets as file copies. Interrupted or short responses resume at the
number of bytes already delivered to the caller. After bytes have been delivered,
an ignored Range (HTTP 200), conflicting Content-Range, changed size, non-identity
encoding, or excess data fails with `EnvironmentError(code="INVALID_DOWNLOAD_RESPONSE")`;
bytes are never replayed. Normal EOF succeeds only when the known length matches.
A transport error after all bytes of a known-length response have been delivered
also completes the stream; it does not request a range beyond the file end.
Symlinks follow the download endpoint and use response length information instead
of the link's own stat size. Length checks cannot detect same-size modifications.
Explicit non-direct clients use bounded `file.read_chunk` RPC requests instead.

The total timeout defaults to `ADX_DIRECT_DOWNLOAD_TIMEOUT` (300 seconds), starts
on first iteration, and includes metadata, retries, and consumer waits. A negative
timeout disables that deadline. Direct body reads retain
`ADX_DIRECT_DOWNLOAD_IDLE_TIMEOUT` (30 seconds). Deadlines are checked between
network reads and delivered chunks; an already running network operation remains
subject to its transport timeout. Expiry raises `EnvironmentError(code="DOWNLOAD_TIMEOUT")`.

Use `with` or `close()` when stopping early; `break` alone does not close a retained
stream. One thread may iterate while another closes it. Close releases the active
download response without closing the shared HTTP client, prevents subsequent
reads/retries, and lets an in-progress reader clean up when its network call
returns. Metadata and RPC calls already in progress also finish within their
transport budgets. There is no watchdog while a consumer is idle, so explicit
close is required on cancellation. An incomplete HTTP connection may be discarded.
`closed` describes resource cleanup, including failure and cancellation.
`completed` becomes true only after successful iteration and available length
checks; closing an unfinished stream leaves it false, even if iteration then
ends without an exception. Closing a completed stream preserves that result.

SDK buffering is independent of file size; total process memory also includes
transport buffers and queues or multipart bodies retained by the consumer. For
multipart uploads, complete the object only when `stream.completed` is true,
and abort unfinished uploads on failure or cancellation. The SDK does not manage
the destination object. See [`examples/stream_file.py`](examples/stream_file.py).

`files.list()` raises `FileNotFoundError`, `NotADirectoryError`, or `PermissionError`
when Execd returns the corresponding typed filesystem error. The exception includes
both the requested path and the original HTTP error. Other failures remain SDK errors.
Traversal depth is bounded at 64 by Execd.

Direct file uploads open the destination in place and truncate it before writing.
Existing symlinks are followed, including links to a missing target. Overwriting
retains the existing inode, ownership and hard-link identity, with normal OS
write-permission checks and mode semantics. An interrupted upload may leave partial data; concurrent readers may observe empty or partial
content and concurrent writers require application coordination.

Each file download reads metadata and bytes from one opened descriptor. Full
responses use chunked framing without a fixed Content-Length. The server can
emit a valid ending chunk after an in-place truncation. For a direct regular-file
`files.copy_to_local()`, the SDK checks the received length against the size from
the initial `file.stat`, even when the response uses chunked framing. A length
mismatch never publishes the destination. A clean response that ends short
rolls back bytes written by that attempt and retries using the existing
`ADX_RESUME_MAX_RETRIES` limit (default 3) and remaining download budget. A
retry can use Range from the retained partial-file offset. Exhaustion raises
`EnvironmentError(code="INVALID_DOWNLOAD_RESPONSE")` and preserves any existing
destination. Invalid ranges, conflicting lengths and excess response bytes
fail without these retries. A transfer interrupted before the ending chunk
also remains eligible for Range resume. Copy and resume require the source length
to stay stable from the metadata lookup through the transfer. Size checks cannot
detect changes that preserve the file length. The stat size of a symbolic link describes the link
itself, so a copy through a link uses the response's length information.

Regular-file downloads also retry HTTP 502/503/504 unless the error explicitly
declares `retry="never"` or `outcome="terminal"`. These failures share the
`ADX_RESUME_MAX_RETRIES` allowance with interrupted and short-body attempts;
the SDK retains the partial-file offset and original download deadline. Gateway
status retries use exponential backoff starting at 0.1 seconds, capped at
30 seconds, plus 0–0.1 seconds of jitter. With a total timeout, the SDK waits at
least the numeric `Retry-After` delay when supplied; if that delay cannot fit the
remaining budget, it fails with `DOWNLOAD_TIMEOUT` before sleeping or sending
another request. When a negative total timeout disables the deadline, each retry
wait is capped at 30 seconds, including `Retry-After` and jitter. Exhausting the
retry count preserves the final HTTP status and error metadata. Other HTTP
errors remain immediate failures. This policy applies to regular-file copies and
`stream_file()`; complete in-memory reads and directory tar downloads retain their existing policy.
Ordinary uploads do not acquire these gateway-status retries. Resumable uploads
retain their existing upload-ID and progress-query recovery.

For a direct regular-file `copy_to_local()`, the transfer budget starts after
metadata lookup. By default it is the file size divided by
`ADX_DIRECT_DOWNLOAD_MIN_BYTES_PER_SEC` (65536 bytes/s), bounded to 300–3600
seconds. A 50 MiB file gets 800 seconds. Unknown sizes use 300 seconds.
An explicit `ADX_DIRECT_DOWNLOAD_TIMEOUT` overrides this calculation. A negative
total disables the deadline. The independent read-inactivity timeout
`ADX_DIRECT_DOWNLOAD_IDLE_TIMEOUT` still defaults to 30 seconds.
`stream_file()` keeps its own default total of 300 seconds.
The SDK caps each request's phase timeouts and deferral retries using the remaining
budget, and checks the deadline before and after reading each body chunk and before
publishing the destination. A synchronous read already in progress returns
according to its HTTPX timeout before the SDK can check the deadline again.
Directory tar downloads and uploads use their existing timeouts.

A `206` resume response must cover the requested offset through the end of the
file, with a consistent total size and matching body length. A
successful full `200` response restarts the partial file. Transfers write to a
`.part` file until the response has completed and its declared lengths match.
Applications downloading immutable archives should verify an expected checksum
before unpacking them.

## Native filename/path search

```python
matches = environment.files.search(
    "/workspace", "*.py", exclude_patterns=["test_*", "*/.git/*"],
    depth=64, max_results=1000, max_entries=100000, timeout_ms=10000,
)
for entry in matches:
    print(entry.path)
```

This invokes Execd's `file.search` action in the Environment. Traversal and matching
run in Execd; the SDK receives matching `EntryInfo` values in full-path order and
does not fetch the directory tree to filter locally. Search matches names/paths,
not file contents. Case-sensitive globs support `*`, `?`, `[abc]`, `[a-z]`, and
`[!abc]`; `*` can match separators and leading dots. Braces and backslashes are
literal, unmatched `[` is literal, and invalid character ranges are rejected.
Both the basename and full path are tested. Exclusions filter results, so excluding
a directory's basename alone does not exclude its descendants. Descendant directory
symlinks are never followed. Missing roots and non-directory roots return `[]`;
permission/I/O failures remain errors.

| Parameter | Default | Allowed range |
| --- | --- | --- |
| `depth` | 64 | 1–64 listing levels, including the root listing |
| `max_results` | 1000 | 1–10000 matches |
| `max_entries` | 100000 | 1–1000000 inspected entries |
| `timeout_ms` | 10000 | 1–30000 ms, checked between filesystem operations |

`path` is a nonempty string of at most 4096 UTF-8 bytes. Patterns are at most 1024
UTF-8 bytes, with at most 64 exclusion patterns. A conservative 4 MiB response
budget also bounds result metadata. Exceeding a match/scan/response budget returns
HTTP 429 with `error_code=RESOURCE_EXHAUSTED`; deadline expiry returns HTTP 408
with `error_code=DEADLINE_EXCEEDED`. Invalid parameters/patterns return HTTP 400
with `error_code=INVALID_ARGUMENT`. Errors carry an empty `entries` array and never
masquerade as successful partial results. SDK callers receive `EnvironmentHTTPError`
and can inspect `error.payload["error_code"]`. Filesystem errors retain their
`FILE_NOT_FOUND`, `PERMISSION_DENIED`, `NOT_A_DIRECTORY` or `FILESYSTEM_ERROR` code.

The HTTP contract is `POST /invoke` with
`{"action":"file.search","args":{"path":"/workspace","pattern":"*.py"}}`.
Success contains `entries`, `scanned_entries`, and `error:null`. Use an Execd build
that implements this action together with the matching SDK; unsupported runtimes
fail explicitly.

## Recover a background command

Command handles read the authoritative result by stable command ID. If an older
runtime returns normal terminal status with a missing exit code, the SDK reads
that same ID once more; it does not infer success or submit the command again.
A second inconsistent response raises `COMMAND_RESULT_INCONSISTENT` with unknown
outcome, preserving the environment and command operation identities. Legitimate
signal, timeout and spawn-failure results retain their nullable exit-code contract.
This check applies both to direct result reads and to the HTTP `process.wait`
response. A runtime observation failure (`COMMAND_STATE_UNAVAILABLE`) raises
`EnvironmentError` with `retry=same_operation` and `outcome=unknown`, preserving
the command, environment and request identities; polling, listing and waiting do
not turn an unavailable observation into a successful command result. Retry only
the same read/wait operation, not command submission.
For non-2xx responses this remains the original `EnvironmentHTTPError`, including
its HTTP status, payload and request ID, with the same structured observation fields.

Background commands run without an execution deadline by default. Pass
`timeout` to set one explicitly; foreground commands default to 60 seconds.

Command output is bounded. The API Server supplies defaults of 4 MiB per stdout/stderr
stream. Operators can configure `ADX_EXECD_COMMAND_STDOUT_LIMIT_BYTES` and
`ADX_EXECD_COMMAND_STDERR_LIMIT_BYTES` on the API Server. Environment creation rejects
`EXECD_*`, `RRT_*` and `ADX_*` variables except `ADX_TOKEN`. `CommandResult.truncated`, `stdout_truncated`, and
`stderr_truncated` indicate retained prefixes. To retrieve larger output reliably,
redirect it to a file and download that file. Increasing the stream limits retains
the independent command-registry memory budget.

Recoverable commands share their execution timeout with stdout/stderr capture:
if the tracked process exits early, capture uses the remaining time from the
original launch deadline. With no execution timeout, capture continues for up
to 600 seconds after the tracked process exits. Both streams complete early at
EOF. Repeated reads do not restart these budgets.

While output is pending, `poll()` returns `RUNNING` promptly and `wait(timeout)`
respects its own wait deadline. A shorter wait returns `WAIT_TIMEOUT` without
stopping the command or discarding its remaining output. Once capture ends,
repeated reads return the same captured result. A stream that has not reached
EOF at the capture deadline is marked truncated; the process exit code and
signal are preserved. Existing result TTL and capacity limits still apply;
eviction wakes pending waits and releases their output budget for other commands.

Output written after the capture deadline is discarded from the command result.
To retain output beyond that budget, redirect it to a file and download it.
The capture deadline does not terminate a background child that outlives the
tracked process. Existing `run()` and `wait()` calls need no changes. Use SDK
0.1.0rc18 or later for foreground runs: after the local execution deadline it
allows one normal observation interval to retrieve a result still being
published. This does not renew the execution or output-capture budget.
If `kill()` returns `False` and this final interval expires without a terminal
result, foreground `run()` raises `EnvironmentError` with
`code="COMMAND_STATE_UNAVAILABLE"`, `retry="same_operation"` and `outcome="unknown"`.
If a retryable read exception exhausts this interval, the SDK preserves its
`request_id` and chains the original exception. Nonretryable errors and reads
that exhaust their retry attempts before the deadline still raise the original error.
Use `environment.commands.get(error.operation_id)` in the environment identified
by `error.environment_id` to resume observation. Do not submit the command again.

`CommandResult.output_complete` reports whether both streams reached EOF;
output size limits can still make `truncated=True` when `output_complete=True`.
`stdout_end_reason` and `stderr_end_reason` identify `eof`, `deadline`,
`read_error`, or `reading`. These three optional fields are `None` when the
server does not provide capture metadata. Existing `run()` and `wait()` calls
require no additional retries or exception handling for incomplete capture.

The SDK process does not persist command handles. Generate a command ID and
persist the `(environment_id, command_id)` pair in the caller's own database before
submission, then bind fresh handles after a restart:

```python
from adx_environment import Environment

environment = Environment.from_id(saved_environment_id)
command = environment.commands.run(
    "python train.py",
    background=True,
    command_id=saved_command_id,  # generate and persist before submission
)

# In a later SDK process:
environment = Environment.from_id(saved_environment_id)
command = environment.commands.get(saved_command_id)
result = command.wait()
```

`wait()` and `wait_async()` use one hidden multiplexed WebSocket per connection
context as a notification channel. The final result is always read back from
EXECD's authoritative command registry. Subscription changes wake the shared
transport immediately, and an idle transport is retained for up to five seconds
for subsequent waits. Status notifications never replace the final registry read.
During an explicit wait, the SDK also reads the same command's registry state
after at most ten seconds of passive watching, making caller activity visible to idle reclamation. The
Environment's idle window must exceed that interval; the AgentOS 60-second tool
idle window supports commands that run longer than a minute. Simply submitting
with `background=True` does not start these reads. For watch-backed waits,
completion, wait timeout and async cancellation stop periodic reads without
killing the command.
These short reads do not mark the background command itself as an active HTTP
request or change checkpoint admission. An explicit checkpoint can still capture
the running command; automatic idle checkpointing waits for client activity to end.
For watch-backed waits with a positive `timeout`, the initial registry read,
watch intervals, subsequent reads and transport retries share the same deadline.
For `wait_async()`, this includes waiting for a thread to run the registry read.

When a `process.get` returns HTTP 504 with `code="PROCESSING_DEADLINE_EXCEEDED"`,
`requestForwarded=true` and an explicit `outcome="unknown"` in the original
response's `error` object, a wait can issue a new
read for the same command ID within its remaining budget. Each read gets a
fresh request ID. Foreground polling uses the same rule within its execution
deadline. Submission and generic invoke retries are unchanged.

If this 504 exhausts a positive wait timeout on the initial read, both
`wait()` and `wait_async()` return
`CommandResult(status=RUNNING, error_code="WAIT_TIMEOUT", exit_code=None)`
with empty stdout and stderr. Here `RUNNING` means the wait ended without a
terminal result. The SDK has no current snapshot and does not reuse output
from a previous call. It logs the command ID, request ID and error code and
increments `command_wait_initial_504_total`.

For example, three successive `handle.wait(timeout=2)` calls can return
`WAIT_TIMEOUT` after a normal watch interval, `WAIT_TIMEOUT` after a two-second
initial read hits that 504, then `SUCCEEDED` with the original command output.
Keep an overall deadline across calls so a sustained outage cannot extend the
task indefinitely.

Transient initial reads have at most three attempts, one second apart, within
the 30-second read-retry ceiling and caller deadline. Each attempt is capped
at ten seconds. Exhausting attempts or the retry ceiling before the caller
deadline preserves the read error. Other initial read failures still raise.
If the async timer expires before an HTTP response is available, the initial
read reports `COMMAND_STATE_UNAVAILABLE` with an unknown outcome. HTTP request
timeouts apply per network phase. `wait(0)` and `wait_async(0)` remain one-shot
queries without a watch or additional initial-read attempts.

Once a wait has observed a pending or running command, a watch timeout or
retryable periodic read reaching the caller deadline returns `WAIT_TIMEOUT`
with the last output observed during that call. This includes an async periodic
read still queued for a worker. Periodic reads retain their 30-second retry
ceiling. Terminal and nonretryable errors preserve their exception metadata.

A client restart also
does not terminate the remote command. `CommandHandle.kill()` and
`environment.commands.kill()` return `False` when the command is absent or already
finished, and still raise on other execution or transport failures.
Long-running command polling retries connection failures and errors marked
retryable by the server. Terminal errors keep their original error and request ID.
Temporary downstream subscription failures (including a checkpoint freeze)
reconnect the watch for the same command, without starting it again. The SDK
uses a 30-second continuous-outage budget; an Ingress WebSocket handshake alone
does not reset it. Receipt of an actual PENDING/RUNNING or terminal command state
resets the budget. Authorization and permanent subscription errors fail directly.
When that transport budget expires, the SDK wakes every waiting command to read
its HTTP registry state instead of failing the waits. Periodic reads keep their
existing ten-second interval and caller deadline; the next wait interval can
reconnect the shared watch. A watch outage never resubmits or kills the command,
and HTTP registry errors retain their normal retry and failure semantics.

Subscriptions on the shared watch initialize independently. A stalled environment
handshake does not delay other environments' subscriptions or state notifications
on that connection. Unsubscribing cancels pending initialization, and disconnecting
releases the connection's pending and active subscriptions.


### Placement

`Environment(..., labels={"app": "worker"}, schedule_affinities=[...])` exposes the
platform's grouped node and same-tenant instance placement rules. Conditions
use the public `scheduleAffinities` shape with `kind`, `affinity`, `labelOps`,
optional `weight` and `preferredPriority`. `node_id` remains a hard requirement
when combined with alternatives. See [placement rules](https://gitcode.com/openJiuwen/agent-dx/blob/refactor/docs/testing/http-node-placement.md)
for the matching, ranking and label contracts. Caller-provided option lists are
copied before the SDK adds a node constraint.


## Tool execution identity

`Environment(image="tools:v1", runtime="conch", user="1001", group="1002")`
selects the POSIX identity used to launch Execd. Commands, native file operations,
and files created on Local/MooseFS mounts use that identity. Supply both fields
as POSIX names or decimal IDs; Conch resolves names on the worker. The shared
filesystem must already grant that UID/GID access; ADX does not recursively chown
mounted data. Omitted fields preserve the runtime deployment's identity.

Conch requires `python3` in the guest template's PATH for its native privilege-drop
wrapper. Sandboxd accepts decimal UID/GID through the same pair, for example
`Environment(image="tools:v1", runtime="runsc", user="1001", group="1002")`.
It configures the initial OCI process without looking up names. Supervisor rejects
the pair. The pair cannot be combined with `process_user`,
`inherit_entrypoint=True`, or a snapshot identity override. Image entrypoint
`process.user` retains its separate meaning. Use matching API Server,
Coordinator, adxlet, and SDK versions so identity is preserved across the complete
create path. Unknown Conch account resolution fails creation.

Sandboxd also supports a typed initial-process identity and image PATH selection:

```python
from adx_environment import Environment, ProcessUser

environment = Environment(
    image="tools:v1",
    runtime="runsc",
    process_user=ProcessUser(uid=1001, gid=1002),
    prefer_image_path=True,
)
```

Both IDs are required integers from 0 to 4294967294. `ProcessUser(uid=0, gid=0)`
explicitly selects root; omitting `process_user` preserves the base OCI identity.
The selected identity needs access to the bootstrap and mounted paths; ADX does
not change existing ownership. `prefer_image_path=True` lets the OCI image's
PATH override the request PATH; absent image PATH still falls back to the request.
False or omission on fresh creation preserves existing PATH precedence, including
omission of the built-in profile PATH for a custom rootfs. On snapshot creation,
omitted options inherit the source settings; explicit `False` and explicit
`ProcessUser` configure the target. The runtime owns restored credentials and
compatibility checks. Conch and Supervisor reject `process_user` and
`prefer_image_path=True`.

## Managed Volumes

```python
from adx_environment import DirectoryVolumeSource, Environment, Mount, VolumeSpec

volume = Environment.ensure_volume(VolumeSpec(
    id="workspace-alice",
    source=DirectoryVolumeSource(storage_domain="sfs", path="workspaces/tenant-a/alice"),
    access_mode="exclusive",
    create_if_missing=True,
))
mount = Mount(target="/workspace", volume_id=volume.spec.id, volume_uid=volume.uid, options=("rw",))
```

Pass the mount to Environment creation as usual. Default access is shared; ensure
returns the existing definition unchanged. `Environment.get_volume(id)`,
`Environment.list_volumes(page_size=100)` and `Environment.delete_volume(id)` use
the same connection configuration. List returns `(items, next_page_token)`.
Deletion requires no references, owners or occupancy and retains directory data.
References cannot mix inline sources or leaf-creation options. AgentBinding
ownership is managed by Activator; SDK-created definitions without an owner use
explicit deletion. See [Volume API](../../../api/http/volumes.md) for topology,
initialization status and the accepted disconnected-writer policy. Real shared
storage/runtime acceptance remains in P7.

Volume IDs accept 1–256 ASCII letters, digits, dots, underscores or hyphens;
`.` and `..` are rejected because URL clients normalize those path segments.
The SDK validates both definitions and lookup/deletion IDs before sending requests.


Create retries retain the authoritative final error type/status, request identity,
retry and outcome fields, and expose the initial failed attempt as `first_error`.
An unsuccessful capability query preserves its transport/domain exception; only
a confirmed response missing the required capabilities is `UnsupportedFeature`.
These diagnostics do not change operation replay or source ownership rules.


### SDK behavior updates

SDK 0.1.0rc6 wakes command-watch subscriptions immediately when local waiters change,
without a periodic receive timeout. Terminal events continue to trigger an authoritative
result read; reconnects replay current command states.

SDK 0.1.0rc9 validates mkdir/list paths and list depth before sending requests.
Paths must be nonempty strings without NUL. Listing depth defaults to 1 and
explicit values must be integers in 1–64; invalid values are not clamped.

```python
env.files.make_dir("/work/parents/leaf")                   # Recursive, unchanged default.
env.files.make_dir("/work/parents/leaf", recursive=False)  # Parent must already exist.
env.files.list("/work", depth=3)
```

The default mkdir request keeps its original wire format for older servers and
AKernel callers. Explicit `recursive=False` is sent directly to `file.make_dir`
and requires a Runtime that supports non-recursive creation. Runtime
HTTP/auth/transport errors propagate.
Existing directories return `False`, new directories return `True`, and a
regular file at the target remains an error. Concurrent requests report only
the actual creator as `True`. Runtime validation also covers direct HTTP callers.

Directory creation accepts only `path` and `recursive`; `mode` is unsupported.
Direct HTTP calls that supply `mode` return HTTP 400 with
`error_code=INVALID_ARGUMENT` before filesystem access. New directory permissions
follow the runtime process umask, and existing directory permissions are preserved.
To set permissions explicitly, run `chmod` through `env.commands.run()`, for example
`env.commands.run("chmod 700 /work/parents/leaf")`.

## Portable workspace mounts

For a runsc workspace backed by a host or Volume bind, callers may explicitly use
`options=("rw", "disable_file_handle_sharing")`. ADXlet observes the prepared source
on the execution node and normalizes only that explicitly requested option in the
sandboxd request. Local sources retain one copy; NFS/FUSE sources let runsc append
one copy. This temporary compatibility workaround for the pinned runsc preserves
effective options across local-owner and remote-NFS restore without changing the
stored Environment specification. Unmarked mounts and other runtimes are unchanged.
Source observation failure or an unresolved autofs mount fails creation/restore;
the node and sandboxd must share the same source-path mount view. Existing snapshots
retain their captured options and must be checked before changing their mount policy.

### Filesystem and command capacity errors

A direct filesystem failure exposes `EnvironmentHTTPError.code` and `filesystem`. HTTP 507 carries `FILESYSTEM_NO_SPACE` or `FILESYSTEM_QUOTA_EXCEEDED` with the reported errno and operation. ENOSPC may include sampled available bytes and inodes. A failed upload may have written part of its destination. Resumable uploads honor a terminal error and restart reads at the server's confirmed offset after a lost response. A full command registry reports its request, environment and command IDs, HTTP 429, and the service's retry and outcome fields on `ResourceExhausted`.

Resumable uploads require a nonnegative integer offset in each status reply and chunk acknowledgement. If the value is missing, malformed or outside the attempted byte range, the SDK stops before commit with `INVALID_UPLOAD_RESPONSE` and exposes the upload ID as `operation_id`. Other command-start service errors retain their HTTP status and code, including rate limiting and service unavailability.

Create failures can include `EnvironmentHTTPError.stage`. Scheduling diagnostics in `scheduling_failure["compatibleResources"]` include the count of workers that fit the whole request at total capacity after non-scalar placement filtering.
