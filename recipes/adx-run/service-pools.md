# Shared sessions on an alias pool

A published template opts in with `service_pool`. Pool capacity belongs to an alias in the authenticated tenant. Enabling the alias pool records the default version and reserves its initial capacity. Adding a published version grants ownership to the pool. A new version can start cold on its first demand. Within a tenant and template, two enabled pools cannot claim the same version.

## Enable the pool

Configure the Activator's Agent Redis before enabling the first pool. Set `service_pool_redis_run_id` to the primary's externally verified 40-character `INFO server` run ID and `service_pool_redis_replid` to its `INFO replication` master replication ID. The store checks `appendonly yes`, `appendfsync always`, `no-appendfsync-on-rewrite no` and `maxmemory-policy noeviction` when loading the pin. Pool mutations check the pin on the Redis primary inside the transaction. The ordinary Binding path does not require a pin. A primary replacement suspends pool writes. Before replacing the pin, fence all runtimes served by the previous authority and verify or rebuild durable state. Forbid in-place database rewinds, flushes, deletion of live keys and persistence-policy changes by other clients.

The optional `service_pool_metrics` object configures a trusted Prometheus `origin`, optional `token_env` and `allow_plaintext`. The Activator queries the `adx-environment-detail` job for CPU seconds, resident workload memory usage and stats age. It joins observations to the exact Environment and runtime IDs in the tenant's member roster. Missing or ambiguous measurements inhibit load-driven scale-in.

In the Helm chart, set these fields under `run`. Set `run.pool_operator_token_env` to a dedicated environment variable name and provision `pool-operator-token` in the Activator Secret. When the monitoring endpoint needs a bearer credential, set `run.service_pool_metrics.token_env` and supply `prometheus-token` from that Secret. Use a distinct credential for each purpose. Keep the native Core Environment API, SSH, management port and relay access on trusted networks. Pool application users should reach only the authenticated Agent ingress. Templates must expose an HTTP or WebSocket service with a readiness probe, disable platform idle reclamation, isolate per-session application context and implement the admission callback.

Add this object to the template submitted to `POST /api/agent/v2/templates`.

```json
{
  "service_pool": {
    "min_replicas": 1, "reserved_replicas": 2, "max_replicas": 8,
    "target_cpu_percent": 65, "target_memory_percent": 70,
    "target_concurrency": 6, "max_concurrency_per_replica": 8,
    "admission_wait_timeout_seconds": 60, "sample_period_seconds": 15,
    "scale_out_window_seconds": 30, "scale_in_window_seconds": 300,
    "scale_out_cooldown_seconds": 30, "scale_in_cooldown_seconds": 300,
    "drain_alert_seconds": 900
  }
}
```

Create the alias with the existing alias API. Send the following body to `PUT /api/agent/v2/templates/chat/aliases/prod/service-pool` after publishing version 7. Send the normal tenant credential and `X-ADX-Pool-Operator: Bearer <operator-token>` for pool administration. Reuse the same operation ID and input to recover the result after an ambiguous response. Subsequent updates require the returned revision, a new operation ID and the full managed version set. Register a new version before changing traffic weights to include it.

```json
{"default_version":"7","versions":["7"],"operation_id":"enable-prod","expected_revision":null}
```

## Send a request

```http
POST /agent/http/chat?target=urn:adx:template:chat:prod&sessionId=S1 HTTP/1.1
X-ADX-Session-Idle-Timeout-Seconds: 600
X-Request-Id: msg-001
```

The alias and its owned version share the session key. If S1 first lands on version 7, a later request to `chat:7` uses its original member. A direct request to another version for S1 returns 409. A fresh session sent to the alias uses the alias weights. A direct version request without a session continues to activate an independent Binding. Carry the same session ID through either entry point. The gateway echoes the request ID in the response and generates one when the caller omits it. Supply the ID before sending a request if you need to look it up after a disconnect. A pool member's Binding ID does not authorize a separate invocation.

Session TTL is in seconds. The first accepted request defaults to 1800 seconds. Later accepted requests can replace it using the header. With no header, the previous value persists. An active HTTP response or upgraded WebSocket retains its slot. The idle countdown starts when the last outstanding request releases the session. At the concurrency limit, the admission waits until the earlier of the caller's deadline and the configured wait timeout. When the caller deadline is earlier, admission reserves up to 100 milliseconds of its budget to return the result. Full ready capacity returns 429 after the wait. Failure to obtain ready capacity during a cold start returns 503.

## Harness callbacks

Use the runtime identity supplied by the Platform (`ADX_RUNTIME_ID`) and the trusted per-attempt headers supplied by ingress. The scope headers are percent-encoded UTF-8. Validate the target runtime before dispatching work. Post the decoded tuple to `/internal/adx/v1/harness/admissions/receive` on the Activator using `Authorization: Bearer <X-ADX-Admission-Capability>`. Forward only this scoped credential over a trusted channel. The application does not need Redis access or the Activator service token.

```json
{"tenant":"t1","runtime_id":"rt-1","admission_id":"a9"}
```

Start work only on `{"recorded":"running"}`. Any existing state or ambiguous registration must stop execution of that delivery. After all work has ended, including streams and background activities, post the same tuple and capability to `complete`, or to `cancel` after confirmed cancellation. Reconciliation can record `blocked_before_start` when it reaches Redis before the business request. Redis preserves this decision across worker restarts. Confirmed runtime isolation allows cleanup of its registration records. An unreachable Harness or unresolved running attempt retains its slot.

## Inspect and operate

The paths below are relative to `/api/agent/v2/templates/{template}/aliases/{alias}/service-pool`.

| Method and suffix | Use |
| --- | --- |
| GET on the pool | Read the current pool revision, capacity policy, managed versions and desired count. |
| GET `/members` | Inspect member state, version, binding, runtime, session count and in-flight count. Use `page_size` and `page_token` to paginate. |
| PUT `/scale` | Submit `mode` (`manual` or `auto`), `expected_revision` and `operation_id`. Manual mode also takes `desired` within the pool bounds. |
| GET `/sessions/{sid}` | Read the member, mapping revision, TTL and idle deadline. |
| GET `/sessions/{sid}/requests/{request_id}` | Inspect the attempt registered against the ingress target. A released slot reports `completed`, `cancelled`, `not_started` or `unknown` according to the available Harness evidence. |
| POST `/sessions/{sid}/close`, `recover` or `rebuild` | Supply `operation_id` and `expected_revision`. Close drains active work. Recovery checks the original runtime. Rebuild requires `accept_state_loss: true` and a ready replacement. |
| POST `/retire` | Submit `expected_revision` and `operation_id` to stop new session bindings and drain the pool. |
| GET `/operations/{operation_id}` | Inspect the result of an accepted operation. |

When changing pool ownership, retire the source alias and wait for its sessions, in-flight requests and members to drain. The destination pool can then claim the version with its normal configuration operation.

The Activator's `/metrics` exposes admission outcomes and admission latency. The pool summary includes member counts and the reserve gap. Under `last_sample.versions`, each version reports observed CPU cores, memory bytes, in-flight requests, waiting demand, sample counts and separate CPU, memory and concurrency recommendations. When no fresh CPU or memory measurement is available, it can grow from concurrency evidence and retains its current target on low load.

Pool configuration, capacity, weight changes, member inspection and retirement require the operator credential. Session APIs use the authenticated tenant scope. The business caller controls end-user authorization within its tenant.
