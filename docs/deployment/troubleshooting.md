# ADX troubleshooting

AI agents can start with the [ADX troubleshooting skill](../../.agent/skill/adx-troubleshooting/SKILL.md),
which selects evidence and verification steps for the reported operation. This
guide provides the detailed command and component reference.

For Codex named invocation, install the skill in a supported discovery directory.
From the repository root, with no previous installation of this name:

```sh
mkdir -p .agents/skills
cp -R .agent/skill/adx-troubleshooting .agents/skills/
```

Start Codex in this checkout and use `/skills` to confirm `adx-troubleshooting`
appears before invoking `$adx-troubleshooting`. Other agents can follow the
`AGENTS.md` link directly. See [Codex skill discovery](https://developers.openai.com/codex/skills/).

Start from the failing operation and follow the component that owns its result.
Correlate the public request with authoritative lifecycle state, runtime state
and measured resource pressure before changing configuration or restarting a
service.

## Follow the operation

| Operation | Primary path | Evidence to correlate |
| --- | --- | --- |
| Create / scheduling / recovery | API Server → Coordinator → adxlet → sandboxd/runtime | Request and operation IDs, assignment generation, queue age, node admission, readiness and published state |
| Commands / files / user ports | Ingress → node Relay → Execd or declared user port | Public Environment ID, route generation, connection result and Execd operation result |
| Reverse HTTP tunnel | Guest application → Execd → node Relay → Ingress → SDK-side TunnelClient → upstream | Tunnel connection, application heartbeat, request identity and verified response body |
| Persistence / ownership | Coordinator ↔ Redis; node-local lifecycle state ↔ runtime | Tenant/namespace, current record, runtime ID and process identity |

The API and Ingress can share one process. Coordinator owns lifecycle and
placement; a user-operation forwarding failure does not by itself establish a
scheduler failure. See [repository responsibilities](../architecture/repository-layout.md)
and the [HTTP error contract](../../platform/api/http/error-contract.md).

## Establish identity and a time window

Capture the source/package manifest, SDK version, runtime bundle, image digest,
deployment namespace and topology. For the affected Environment, retain its
tenant, public ID, node, runtime ID, request/operation/command IDs, and both the
creation and assignment generations when supplied. Record timestamps with
timezone and process start time or Pod UID.

Read the supervisor state with the running role's resolved deployment file if
available. If the file contains placeholders, match the startup environment and
overrides so that `status` selects the same `state_dir`. On Kubernetes, run this
in the identified Pod and role container. Set the example path to the role's
deployment file:

```sh
ADX_DEPLOYMENT_CONFIG=/path/to/role-deployment.yaml
adxctl --config "$ADX_DEPLOYMENT_CONFIG" status
```

If the supervisor uses the CLI default configuration under the same
environment, run `adxctl status`.

Use the effective `state_dir` to find the component configuration referenced
by the running process for metrics listeners and transport settings.
[`adxctl config dump`](adxctl.md) resolves the input file with the invoking
shell's environment. Its output can contain credential-bearing URLs, so
inspect it in a protected location and redact it before sharing.

## Query the result before retrying

Preserve structured `code`, `retry`, `outcome`, `request_id`, `operation_id` and
Environment identity from the public SDK/API. A timeout or lost response can
leave an accepted operation running. Follow the contract's retry guidance.
Keep the original `X-Request-Id` for create replay. When calling the raw pause,
resume, reload, network or snapshot API, retain the caller-supplied
`X-ADX-Request-ID` before sending so it remains available after a lost response.

Inspect the existing Environment through the
[Environment SDK](../../platform/sdk/environment/python/README.md) or the
[lifecycle API](../../gateway/apiserver/docs/environment-lifecycle-api.md).
Check its authoritative state, node/runtime identity and structured failure.
Distinguish command exit status from the Environment's lifecycle state. Direct
command and file reads can wake a paused Environment or count as activity. Use
directory state and existing evidence if the lifecycle or idle timer must stay
unchanged.

`WAIT_TIMEOUT` ends the local wait and leaves the remote command result
unconfirmed. Before waiting again or recovering a command, verify that the
original Environment still owns that identity. Compare the original create
response's `creationGeneration` with the current `creation_generation` from
`GET /api/instances?instance_id=...` using the same tenant. Require two known,
positive values that match. Missing, null or zero means continuity is unknown.
The assignment
`generation` may change across a cross-node resume. A same-name recreation
changes the creation generation and can reuse the Environment ID and a
caller-supplied command ID. A Running state or a create replay with
`newlyCreated=false` alone does not establish continuity.

A successful directory lookup can be cached. Command operations accept the
Environment ID and command ID, so a matching lookup does not fence them to
that lifetime. Check the creation generation before and after observing the
command. If recreation may overlap the observation or either lookup may be
stale, ask the platform operator to correlate the command route or records
with the original lifetime before attributing the result.

Even within the same lifetime, a command ID can refer to a new execution
after the old record and its tombstone expire or the Execd registry is lost.
If the ID may have been reused, the retention window has elapsed, or Execd
has changed, compare the observed command's creation time with the original
record or obtain operation-specific evidence. A matching command ID alone is
insufficient.

Once continuity is established, use a bounded wait on the original handle,
such as `wait(timeout=30)`. With a supported recoverable command, use
`environment.commands.get(command_id)` with the original connection
configuration. Keep the result unknown if the lifetime or original command
record cannot be verified. Python
`Environment.get_info()` does not expose the creation generation. If SDK-only
evidence cannot establish continuity, keep the result unknown and hand the
original IDs and time window to the deployment operator.

After a lost resumable chunk response, use the acknowledged offset only if
native status finds the staged part for the original upload ID and path.
For eligible resumable SDK uploads, the SDK manages chunk recovery internally.
After a lost final upload or commit response, verify the current destination
content.
Matching content confirms the file state. Keep the original commit outcome
unknown without evidence tied to that operation.

For scheduling failures, inspect the node's advertised runtime, resources,
admission state, heartbeat age and placement constraints. The private
[autoscaling management API](coordinator-autoscaling.md) can expose the scheduling
queue when its optional listener is configured. Its returned queue is bounded;
combine it with queue metrics and age rather than interpreting one response as
complete demand history.

## Correlate logs, traces and metrics

1. Choose the earliest failed operation in a bounded time window. Follow its
   request/trace ID through API, Coordinator, adxlet, Relay and Execd as applicable.
2. Read supervisor and component logs separately. Component paths come from
   `state_dir/logs`; guest stdout/stderr follow the
   [runtime log contract](../testing/runtime-logs.md).
3. In [distributed tracing](../testing/distributed-traces.md), compare queue,
   execution, readiness and publication stages. `traceparent` propagates trace
   context. Keep the individual request's `X-Request-Id` for correlation.
   Background recovery can have a distinct trace linked by Environment and
   generation.
4. Check metric freshness and Collector queues/export errors alongside business
   signals. Private metrics endpoints are monitoring interfaces; keep their
   deployment access policy intact.

Useful [resource signals](../testing/environment-resource-metrics.md) include
`adx_coordinator_queued_requests`, node schedulability/heartbeat age, resource
reservations, `adx_node_environment_samples` and `adx_node_environment_stale_samples`.
Requests/reservations describe allocation; runtime usage describes execution.

Use summary metrics routinely and enable
[per-Environment detail](../testing/observability-capacity.md) for focused
investigations. Keep detailed sampling bounded so the observation workload does
not become the cause of a throughput change.

## Diagnose resource pressure at its owning layer

| Symptom | Compare |
| --- | --- |
| Queue age rises | Admission/capacity, placement rejection, node freshness, in-flight creates and worker startup stages |
| Execution latency rises | Ingress/Relay/Execd CPU, throttling, connection queues, guest workload and disk/network latency |
| Socket failures or disconnects | Component FD limits/counts, generator local ports/TIME_WAIT, connection counts and reconnect rate |
| Runtime exits or OOM | Authoritative failure, guest and parent `memory.events` deltas, host MemAvailable and process/Pod restart identity |
| IO stalls | Filesystem free space, device latency, persistence/fsync and runtime/image-storage activity |

On a Linux host, obtain the process cgroup membership from `/proc/PID/cgroup`
and resolve it against the cgroup2 mount in `/proc/self/mountinfo`. Compare the
actual leaf **and ancestors**, including `memory.current`, `memory.max`,
`memory.events`, `cpu.stat`, `cpu.max`, `pids.current` and `pids.max`. Compare
counter deltas on the same cgroup instance at each level. Record the mount and
inode, and for Kubernetes record the Pod UID, container ID and restart count.
A Worker Pod limit may not cover a sibling runtime parent.

For Redis, correlate authenticated INFO memory, clients, command statistics,
persistence and latency/slowlog observations. Global command counters alone do
not identify a particular caller or key. Separate Redis used memory from RSS.

## Investigate memory growth

Keep a fixed Environment population before and after workload changes. Compare
process measurements for the same PID and start time, and cgroup memory for the
same cgroup instance. Observe RSS/PSS, anonymous/file pages, allocator statistics
when available, and Coordinator directory, history and state-holder counts.

Classify the mechanism before choosing an action:

- Retained Environments, history, queues and connection buffers are live owners.
  Reduce unnecessary churn, reuse/consume subscriptions and close unused clients.
- Released allocations can leave allocator-free pages resident. Observe
  [periodic reclamation](standalone.md#coordinator-内存观测与回收) counters and cost.
- Repeated growth after equivalent create/delete/expiry cycles calls for retained
  object analysis, rather than attributing all RSS to the allocator.

For deeper ownership analysis, reproduce a bounded case with a matching build
and native allocation tooling, such as heaptrack or an explicitly enabled
jemalloc sampling build. Compare retained stacks before/after the release
condition. Keep heap profiles private and off the ordinary high-load path.

Separate stop-load, deletion acknowledgement, physical zero, natural deleted
receipt expiry and the empty tail. Compare memory across the same process
identity; restarted-process RSS is a different observation. See
[capacity and memory planning](../performance/sandbox-capacity.md).

## Verify the recovery

Reconcile the original operation and recheck authoritative state through the
original public path. Repeat a side-effecting request only when that specific
replay is safe and authorized. For a tunnel, require a guest-originated request
and matching upstream response, as well as the live connection. For an isolated
reproduction, verify its exact resources and retained evidence before cleanup.
A useful issue report contains the version identities, operation IDs, redacted
error, time window, state/resource evidence and the smallest reproducer.
