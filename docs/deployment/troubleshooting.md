# ADX troubleshooting

AI agents can start with the [ADX troubleshooting skill](../../.agent/skill/adx-troubleshooting/SKILL.md),
which selects evidence and verification steps for the reported operation. This
guide provides the detailed command and component reference.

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
tenant, public ID, node, runtime ID, request/operation IDs and assignment generation
when supplied. Record timestamps with timezone and process start time or Pod UID.

Read the supervisor state on each relevant host:

```sh
adxctl --config "$ADX_DEPLOYMENT_CONFIG" status
```

Use the resolved deployment file to locate `state_dir`, metrics listeners and
transport settings. [`adxctl config dump`](adxctl.md) resolves environment
overrides, but its output can contain credential-bearing URLs: inspect it in a
protected location and redact it before sharing.

## Query the result before retrying

Preserve structured `code`, `retry`, `outcome`, `request_id`, `operation_id` and
Environment identity from the public SDK/API. A timeout or lost response can
leave an accepted operation running. Follow the contract's retry guidance and
reuse operation identity where required; a fresh create is a separate operation.

Inspect the existing Environment through the
[Environment SDK](../../platform/sdk/environment/python/README.md) or the
[lifecycle API](../../gateway/apiserver/docs/environment-lifecycle-api.md).
Check its authoritative state, node/runtime identity and structured failure.
Distinguish command exit status from the Environment's lifecycle state.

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
   execution, readiness and publication stages. `traceparent` propagates request
   identity; background recovery can have a distinct trace linked by Environment
   and generation.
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
`memory.events`, `cpu.stat`, `cpu.max`, `pids.current` and `pids.max`. Use counter
deltas for the same identity and interval. A Worker Pod limit may not cover a
sibling runtime parent.

For Redis, correlate authenticated INFO memory, clients, command statistics,
persistence and latency/slowlog observations. Global command counters alone do
not identify a particular caller or key. Separate Redis used memory from RSS.

## Investigate memory growth

Keep a fixed Environment population and compare the same PID/start time or Pod
UID before and after workload changes. Observe RSS/PSS, anonymous/file pages,
cgroup memory, allocator statistics when available, and Coordinator directory,
history and state-holder counts.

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

Recheck authoritative state and a small real operation through the original
public path, then expand coverage. For a tunnel, require a guest-originated
request and matching upstream response, as well as the live connection. For an
isolated reproduction, verify its exact resources and retained evidence before
cleanup. A useful issue report contains the version identities, operation IDs,
redacted error, time window, state/resource evidence and the smallest reproducer.
