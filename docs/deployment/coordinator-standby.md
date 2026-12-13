# Coordinator standby checks and takeover

Every Coordinator uses the existing Redis lease to choose its role. A standby
does not take an epoch, publish discovery, or mutate control records. Only the
ordinary acquire path writes the lease when it is absent or expired.

| Setting | Default | Work |
| --- | --- | --- |
| `standby_check_seconds` | 5 | Read and validate the existing control `header` with one `HGET`; success also proves storage reachability |
| `standby_sync_seconds` | 600 | Validate the complete control hash on startup. After the first success, wait this long after each completed attempt |
| `lease_seconds` | 15 | Observe or renew the lease every lease/3, including during recovery |

Startup validation retries after the shortest of five seconds, the configured
check period and the full period. The retry delay doubles up to the smaller of
60 seconds and the full period. This handles a standby that starts before the
first primary creates the header. Only the first complete success ends startup
backoff. Later failures keep the steady period and readiness latch.

Both standby periods must be positive. The generated Coordinator JSON and
`service_overrides.coordinator.config` accept the two settings. An explicit
`standby_sync_seconds: 5` still requests frequent **complete** validation;
remove that override or increase it to obtain the lower background read cost.

The complete check reads and validates every retained Environment and node. It
does not keep a takeover catalog. Generation is computed from those records and
is deliberately absent from the lightweight result. Header revision does not
advance for every object commit and is not an incremental replication cursor.

The 600-second default budgets about one percent or less of a replica's time
for complete validation when a 100,000-record check takes a few seconds. It
increases the nominal full-check interval by 120 times relative to the former
five-second period; actual scan frequency also includes scan duration and
overruns. It does not reduce the size of one scan. Startup
checks and failed attempts still incur their actual full-read cost. Tune the
period from measurements on the deployment's Redis, payloads and hardware; the
local acceptance benchmark is not a production latency SLO.

## Connections and cancellation

Complete validation uses the existing store connection. Header probes open a
separate physical connection through the same TLS-aware Redis client. Lease
observation/acquisition retains its existing independent connection. A cloned
multiplexed connection would share ordered replies and would still queue a
header probe behind a slow full response.

The full check, header checks and lease observation are scoped concurrent
futures. No `select!` branch waits for an entire full refresh. There is at most
one full validation in flight per Standby, and missed intervals do not enqueue
more scans. The blocking pool converts the Redis reply to a map, decodes the
records, validates the snapshot and releases the maps. Promotion or stop drops
the receiver. The worker checks for cancellation between records and while
validating Environments, keeping its permit through cleanup. Already issued
Redis commands, conversion of a single reply and destruction of allocated
objects can still take time. The worker cannot publish a late status update.
The new primary performs its own complete authoritative reads.

Independent connections isolate client-side reply queues. They cannot isolate
Redis server CPU, its single command execution loop, network bandwidth, or a
server-wide pause. Lease and shutdown futures remain independently polled even
when Redis is unavailable.

## Evidence and readiness

`Standby::status(full_period)` provides separate `light` and `full` check state:
`succeeded_at` records the most recent successful completion and `failed_at`
records a subsequent failure. Only success of the same check clears that
failure. These timestamps are process-local monotonic times. Complete success
also stores the snapshot's revision, computed generation and `synced_at`.
Complete failure preserves that snapshot and sets `stale`. `full_overdue` is
true before the first full success or once its age exceeds the full period,
including while a slow check is still running.

`Readiness::recovered_at()` is separate evidence: the new primary completed
authoritative recovery and index construction. Standby checks never set it.
It is recorded after RPC/scheduler and route construction, before discovery
publication and the final successful lease renewal that opens primary service.
The process emits `standby check status` on each full completion, on changes in
probe health and at the first probe after 60 seconds without a probe report.
It reports `light_success_age_ms`, `full_success_age_ms`, `light_failed`,
`full_failed` and `full_overdue`. An absent age means no successful completion.
The recovery log records completion independently. `/readyz` keeps its existing JSON.

A standby starts with `synced: false`. Only the first successful **complete**
validation latches it to ready. Later full failures, expired validation and
Redis outages do not unlatch that role's readiness. A successful lightweight
probe cannot latch readiness, refresh a full timestamp, or clear a full failure.
Ready standby does not mean that primary RPC service is open.

## Promotion and measurement

Acquisition cancels standby work. The Coordinator supervises the unbound
lease on an independent Tokio worker through `RedisStore::begin_leased`,
including retries. Redis checks holder, expiry by server time and the unbound
epoch in the same script that compares the header and advances the epoch.
An old candidate cannot retry its way past a newer holder. The standalone
`begin` entry point remains available to storage users without election.

Recovery rereads the fenced control state and rebuilds node membership,
maintenance indexes, publication, counters and receipt inventory. A successful renewal binds the
new epoch. Supervision continues through RPC, scheduler, artifact and route
reconstruction. Every discovery write, including maintenance renewal, checks
the bound lease and control header atomically. The final renewal confirms
ownership after publication and before opening primary service. A failed
confirmation ends the role. Normal serving and drain retain lease supervision.

Logs separate lease-change observation (`expired_for_ms` from Redis server
time when an expired record exists), `acquire_us`, begin's
`authoritative_read_us`, `validation_us` and `indexes_us`, then `recovery_us`
and `ready_us` measured from entry to the primary role. `rpc_restore_us` covers
RPC construction's authoritative snapshot and scheduler/artifact indexes.
The begin read timer
includes response transfer and decoding into the raw map; its index timer
includes post-fence validation, membership, publication, counter compaction
and receipt inventory. These are durations, not a promise of a fixed failover
time. Detecting expiry is bounded by observation scheduling plus Redis/network
latency. Takeover remains proportional to complete state size.

The [task 09/11 acceptance entry](../testing/coordinator-standby.md) describes
real Redis queue, cost and native-process tests separately from deployment E2E.
