# EXECD

Build with the root Cargo workspace: `cargo build --locked -p adx-execd --bin adx-execd`.

`adx-execd` serves Environment operations over HTTP: `/healthz`, `/invoke`, command watches, uploads and downloads. Configure `EXECD_HTTP_PORT` (default 50090) and optional `EXECD_HTTP_TOKEN`. `EXECD_UMASK` sets the workload file-creation mask as an octal value up to `0777` (default `0022`); a non-UTF-8 or out-of-range value fails startup instead of falling back. Reverse tunnels use HTTP/WebSocket and are enabled with `EXECD_TUNNEL_WS_PORT` and `EXECD_TUNNEL_HTTP_PORT`. A reverse-tunnel HTTP wait whose deadline expires while a checkpoint freeze/restore cycle is in flight parks until the cycle concludes — the restore re-arms it to a fresh budget, and a cycle that concludes without a re-arm fails the wait immediately. A tunnel client that negotiated the call-registry capability (protocol version 3) is told after every reconnect which requests are still waiting for a response, an empty list when none are. `ADX_TUNNEL_REARM_FALLBACK` bounds that park in seconds (default 30) as a safety net for a cycle that concludes without notifying its waiters; a missing or invalid value falls back to the default.

Routine `GET /healthz`, `GET /metrics`, and `GET /control/v1/status` requests
without an incoming trace context do not create spans. Requests carrying a trace
context, business operations, and control mutations retain HTTP tracing. See
[distributed traces](../../../docs/testing/distributed-traces.md).

Runtime INFO, HTTP request and action access logs share a bounded stdout queue
(64 records). WARN and ERROR use a separate stderr queue (16 records). Each
stream starts one writer on first use with a 128 KiB requested stack. Producers
capture timestamps and trace context before a nonblocking enqueue. Each line is
limited to 1024 bytes plus trace context. The two streams can reorder messages.
A stdout write taking at least one second reports `queue_us` and `write_us` on
stderr after it returns. The stderr writer never logs its own slow writes.

A full queue, unavailable writer or failed write increments
`execd_stdout_log_dropped_total` or `execd_stderr_log_dropped_total` on
`/metrics`. The subset of dropped HTTP request and action access records also
increments `execd_access_log_dropped_total`. Even error logs are best effort.
If a writer thread fails to start, the next record arriving at least one
second after the failed attempt retries startup for that stream. Concurrent
records arriving during startup are counted and dropped without waiting.
Pending records can be lost at exit.

PID 1 setup, seed waiting and initial environment refresh precede these writers.
Early startup diagnostics remain synchronous. Workload stdout and stderr keep
their existing forwarding paths. Checkpoint preparation does not wait on log
I/O. Process restore retains the queues, counters and writers without creating
another pair. Pending diagnostics may appear after restore with the original
timestamp and trace context.

For `process.get` (normalized to `cmd_get`), a recording `POST /invoke` span
carries up to four integer timings in microseconds. With tracing off or an
unsampled request, Execd skips the extra timers and uses the ordinary response
write path. The existing access log still measures dispatch for `duration_ms`.

| Field | Measurement |
| --- | --- |
| `execd.blocking_queue_us` | Submission to start of blocking work |
| `execd.dispatch_us` | Action dispatch through registry lookup and result construction |
| `execd.header_write_us` | Time to write through the final header byte to the local socket |
| `execd.response_headers_us` | From the HTTP span's recording decision through the response header write |

The total starts after initial request header parsing and trace extraction.
It includes body handling, scheduling, deduplication and serialization.
A cached reply skips dispatch and its access log. A failed header write leaves
the two header measurements absent. Socket acceptance does not confirm receipt
by Ingress.

When `ADX_ENVIRONMENT_ID` is configured, the reverse-tunnel WebSocket handshake
must carry the same `X-Environment-ID`. A mismatched client is rejected before it
can replace the active connection. Restore refreshes this identity for the new
listener generation. Binary file downloads close the HTTP connection after the
body, matching their response header; chunked tar downloads stay reusable.

The first application frame from TunnelClient must be a V1 or V2 Hello.
Execd waits up to 10 seconds for Hello before closing the connection.
It forwards no new requests before negotiation. On V2 reconnect, Execd
compares the SDK's `active_http_ids` with live requests and queues missing
cancellations before admitting new requests. Both peers must support
`active_http_ids` to recover lost cancellations.

PTY sessions send the final output, `exited` status and WebSocket Close in that
order. Execd reads through the peer's Close reply before releasing TCP, including
control frames that arrive after the child exits. This prevents unread input from
resetting TCP and truncating terminal frames through Relay. A peer that does not
reply is disconnected after a five-second close-handshake deadline. Client-initiated
Close is acknowledged before the connection ends.

For persistent shells, `shell.poll` stays nonblocking. If the shell exits before
writing its command marker, polls return `running` until the PTY reader finishes
or one second elapses from the first observed exit. This bounds the wait for
descendants holding the PTY open. The terminal result includes the shell exit
code and output collected by that poll. Later bytes are discarded.

The public Ingress → Relay → EXECD operations are defined in the
[`data-plane.yaml`](../../api/openapi/data-plane.yaml) OpenAPI contract. Generic
port forwarding and reverse tunnels carry application-defined protocols and do
not have fixed ADX request schemas.

`process.wait` reports an expired wait deadline as HTTP 200 with `status=running`
and `error_code=WAIT_TIMEOUT`; it does not stop the command. `process.kill`
returns HTTP 200 with `killed=false` for a missing or already exited command.
An actual signal failure remains an error. `process.send_stdin` requires the
tracked process to be running, even while its output is still being collected.
Writes and EOF are serialized per command; a blocked stdin pipe does not hold
the command-registry lock or prevent other commands from being queried or killed.

Recoverable commands use one execution budget for the tracked process and
stdout/stderr capture. With a positive `process.start` timeout, capture ends at
the original execution deadline, measured from command launch. Without an
execution deadline, capture may continue for up to 600 seconds after Execd
observes the tracked process exit. EOF completes capture early. Repeated or
concurrent requests do not restart either budget. At the deadline, collectors
make one final bounded, nonblocking read pass to retain queued bytes before
freezing the result.

`process.get` returns immediately. Until the tracked process exits and both
streams finish capture, get/list/poll/watch report `RUNNING`; exit fields remain
unset in result snapshots. `process.wait(timeout)` and `process.poll(wait_timeout)`
spend their caller-specified wait budget across process exit and output capture.
An expired wait does not stop capture. Collecting output remains command activity
so an idle policy does not suspend a command while its result is pending.

Each stream's retained prefix, byte counts and completion reason are frozen when
capture ends, even if descendants continue writing. The process exit code and
signal remain authoritative: incomplete capture does not create a command error.
Existing result TTL and capacity eviction can still release the record and its
capture buffers before the output deadline. Eviction wakes pending wait/poll
requests so they can report the missing or expired record. These waits retain
only completion state, allowing collectors to release evicted output buffers on
the next maintenance pass.

`output_complete` means both streams reached EOF normally. It is independent of
the output size limits: a complete stream can still have a truncated retained
prefix. `stdout_end_reason` and `stderr_end_reason` are `reading`, `eof`,
`deadline`, or `read_error`. The existing `*_truncated` and `truncated` flags
also become true when a stream ends capture without EOF, so older clients can
recognize possibly incomplete output without changing their wait calls. Byte
counts describe capture up to its end, not later discarded descendant output.

A fixed pool of two to eight nonblocking collectors (sized from available CPUs)
owns the capture buffers. Commands are distributed across collectors, and new
pipes wake their collector immediately. Completed results are immutable;
conversion and copying for result queries do not acquire a collector lock.

Collectors continue draining inherited pipes after capture or result expiry,
discarding later bytes without closing a live writer's read end. Expired buffers
are released on the next collector maintenance pass (normally within 20 ms).
Pipes close at EOF or a read error, and at Execd shutdown.
`EXECD_COMMAND_REGISTRY_MAX_RECORDS` limits command records only; expired records
do not block new commands because their descendants retain pipes. Long-lived
writers still consume file descriptors, subject to the process's OS limits.
`/metrics` reports `command_output_pipes`, `command_output_drain_timeout_total`,
and `command_output_read_error_total`; both counters count streams, not requests.

The drain deadline does not kill background descendants. `process.kill` still
returns `ALREADY_EXITED` after the tracked shell exits; it does not signal a
possibly reused process group. Pipe resources are reclaimed when the remaining
writers exit or close/redirect stdout and stderr. To retain output beyond the
execution budget or the 600-second fallback, redirect it to a file and retrieve
it separately. Output after capture ends does not appear in subsequent result
reads. Background handles use the existing pending and terminal states. SDK
0.1.0rc18 also allows a bounded final observation when a foreground run reaches
its local deadline, so result publication can finish without extending execution
or capture.

`/commands/watch` replays the current state immediately for each subscription,
including a repeated subscription to an already completed command. Later state
changes wake the stream through the command registry notification channel; no
periodic status scan is needed. Notifications include command identity and state
version. Clients read the full result from the authoritative registry.

Command status, running flag, exit code/signal, completion time and state version
come from one immutable observation of the per-command publication state. A child
finishing while a response is formatted cannot produce `SUCCEEDED` without its
zero exit code. Publication guards are released before output collection, and
watch responses copy command references before acquiring a per-command guard so
they do not retain the process-wide registry lock while waiting on publication.
The inner exit-state locks are copied and released in separate statements; an
observer never holds the spawn-error lock while waiting for the exit-code lock.
If exit state cannot be observed, the response retains command identity and
explicit error status (`FAILED`, or `error` for PID clients), nullable exit fields,
`error_code=COMMAND_STATE_UNAVAILABLE`, `retry=same_operation` and `outcome=unknown`.
This is an observation failure, not evidence that the child exited or succeeded.

Finished command results are retained for `EXECD_COMMAND_RESULT_TTL_SECS`
(default 3600). After that, an explicit command ID returns `status=EXPIRED`
instead of `COMMAND_NOT_FOUND`. A repeated `process.start` with that ID returns
HTTP 410 `COMMAND_EXPIRED` and cannot run the command again while its tombstone
is retained. Tombstones are bounded by `EXECD_COMMAND_EXPIRED_MAX_RECORDS`
(default 4096) and `EXECD_COMMAND_EXPIRED_TTL_SECS` (default 3600); after that
window, EXECD can no longer distinguish the ID from one never submitted.

Adxlet supplies `ADX_ENVIRONMENT_ID`, `ADX_RUNTIME_ID` and `ADX_OWNERSHIP_GENERATION` through sandboxd. When the node configures `runtime_control`, Execd initiates a bidirectional gRPC stream using the node-injected `ADX_RUNTIME_CONTROL_ADDRESS` and, in token mode, an execution-scoped `ADX_RUNTIME_CONTROL_TOKEN`. Execd advertises `supports_source_ip_control` and sends an empty token when none is supplied. On restore it reloads the address and credentials, clearing the previous token when the restore overlay explicitly supplies an empty value. The node selects the authentication method for each execution. It sends readiness, probe failure and checkpoint state, and receives Status/Prepare/Abort/Finish commands. Otherwise runtime cooperation uses the HTTP listener. Both transports share the same control state machine. See the [stream contract](../../api/proto/runtime-control.md), [HTTP contract](../../api/http/runtime-control.md), and [node configuration](../../../docs/deployment/runtime-control-stream.md).

Execd preserves the application variable `ADX_TOKEN` in managed workload,
command and PTY environments. It filters all other `ADX_*` variables and all
`EXECD_*` and `RRT_*` variables from these environments on startup and restore.
Command overrides using reserved keys are rejected.
This exception is independent of API Server and Ingress HTTP token validation.

Checkpoint restore validates the new execution identity, refreshes child environment and HTTP credentials, retires inherited connections, replaces the HTTP listening socket after its previous accept task exits, and rearms tunnel listeners. The HTTP socket is bound afresh so neither its checkpoint-era readiness state nor its pending accept backlog is reused; Node readiness waits for the restored HTTP control endpoint. Missing or stale restored identity leaves the runtime unavailable. Backend handoff uses `/proc/gvisor/checkpoint` or `ADX_CHECKPOINT_HANDOFF_FILE`; the restored environment comes from `/proc/gvisor/spec_environ` or `ADX_ENV_FILE`. The checkpointed process environment must also carry the same `EXECD_UMASK` as the restored environment; because a running process keeps its checkpointed mask, a changed value rejects the restore.

Execd uses the new `adx.runtime.v1` protocol generated by `adx-protocol` for the optional control stream. User operations remain HTTP; checkpoint artifact persistence and Environment lifecycle remain adxlet responsibilities.

Run `cargo test --locked -p adx-execd`. `control_http.rs` starts the real runtime and uses the Adxlet HTTP client with a FIFO handoff fixture. It covers protocol/recovery behavior; it does not execute a real sandboxd checkpoint. The HTTP unit regression also verifies that a restored listener discards pending source connections while accepting fresh connections.

With checkpoint storage configured, Adxlet enables the workload-local
`POST /checkpoint` Unix HTTP listener at `/tmp/adx/execd.sock`, so non-root initial
processes can create its directory. Override the directory with
`execd_env.ADX_EXECD_CONTROL_SOCKET_PATH` (AKernel uses `/run/akernel`); an override
must be writable by the initial process user. This keeps
the runtime running and produces a lifecycle-bound local recovery point for
reload/failover. A success response requires backend handoff and Adxlet's
persistent result acknowledgement. The optional JSON body
`{"timeoutSeconds": 120}` bounds the complete operation. An empty body or `{}`
uses the 600-second default. See the [runtime control contract](../../api/http/runtime-control.md#workload-local-checkpoint).

## Workload probes

Adxlet injects validated `ADX_WORKLOAD_PROBES` configuration for creates
with an explicit workload process or `inherit_entrypoint`. Execd keeps a one-time
readiness gate in transient RuntimeStatus `initializing`; first success reports
`running`, and budget expiry
reports `failed` with a structured `failure`. Healthcheck starts after readiness
and reports a sticky failure at its consecutive-failure threshold. Execd does
not choose restart policy; Adxlet owns cleanup, routes and committed lifecycle.
See the [public probe contract](../../../gateway/apiserver/docs/environment-lifecycle-api.md#workload-probes-on-image-startup).

Probe execution bypasses user activity/command accounting. Exec checks use the
managed workload's effective identity, cwd and environment, bounded stdout/stderr,
and a private process group killed on completion, cancellation or timeout.
HTTP/TCP use loopback; HTTP accepts only 2xx without redirect handling.
Pause/restore cancels in-flight checks and rearms readiness and healthcheck.
An internal phase epoch fences checks across same-identity pause/resume.
`workload_probes.rs` verifies the production Execd process with Adxlet HTTP
readiness and health-failure reporting; it does not run sandboxd or a kernel
checkpoint.
