# Independent API Server directory acceptance

`directory_process_scale.py` starts three real `adx-apiserver` executables and a
separate Coordinator fixture process. The fixture uses `RedisStore`,
`CoordinatorRpc`, and `RoutePublisher`. It loads synthetic persisted records into
an isolated Redis hash in batches and restores them through a fresh storage epoch.
It does not start adxlets or sandbox runtimes. Redis persistence to disk is disabled;
this measures directory recovery and serving, not storage durability.

Build on Linux with the repository toolchain:

```sh
cargo test --locked -p adx-coordinator --test directory_process_scale --no-run -j 2
cargo build --locked -p adx-apiserver --bin adx-apiserver -j 2
python3 build/e2e/directory_process_scale.py \
  --fixture /absolute/path/to/directory_process_scale-TEST_HASH \
  --apiserver /absolute/path/to/adx-apiserver \
  --output out/scale-plan/07/process-scale/run-01
```

The runner needs Python 3.11+, Redis, Linux `/proc`, and `CAP_NET_RAW` / `CAP_NET_ADMIN` for loopback
packet capture with a dedicated 32 MiB receive buffer (Linux reports twice that
size for accounting). A one-instruction BPF filter truncates queued packets to
96 bytes in the kernel; the original IPv4 length remains available for counting. Use an isolated container with enough memory (the recorded debug
run uses a 16 GiB limit and 6 CPU quota). The output directory must not exist.
The fixture is an ignored service test; its process is intentionally terminated
by the driver after acceptance. The driver's exit status and `summary.json` carry
the acceptance result.

Defaults are 100,000 records on 1,000 synthetic nodes, three reconnect rounds,
10-second baseline/steady windows, and 50 requests per second per endpoint per API
process (300 requests/second total). Each record has a 700-byte environment value.
The APIs use two Tokio worker threads each, loopback HTTP and network-mode gRPC.
The fixture uses two Tokio workers. Authentication/TLS overhead is outside this
measurement. Keep the build profile in the delivery record; debug results do not
establish production capacity or an SLO.

The HTTP workload reads `/api/instances?pageSize=100` and
`/global-scheduler/scheduling_queue`; the latter calls the real Coordinator RPC.
Each request opens a new HTTP/1.1 connection. Latency includes connection time and
full response body receipt. The offered schedule continues independently of
responses; raw records include dispatch lag and scheduled-to-completion latency.
Only successful requests enter success p95/p99, with status counts beside them.
A disconnected directory can return 503 until a complete new snapshot applies.

Each round aborts all three proxies' active connections without restarting API
processes. Completion requires a new applied directory batch and synchronized
metrics in every process. The runner verifies all 100,000 public records before
and after the rounds, checks IDs, node assignments and revisions, and compares
canonical response hashes. Frame logs verify record totals, encoded totals above
64 MiB, and every frame at or below the 2 MiB target for this record distribution.
The earlier component tests cover concurrent mutations and snapshot identity;
this process workload keeps the directory stable during reconnects.

Evidence files:

- `summary.json`, `phases.json`: window boundaries, latency and resource summaries.
- `requests.jsonl`: every request's schedule/start/end, HTTP status, and error body.
- `resources.jsonl`: 100 ms `/proc` CPU/RSS samples for each service and observer;
  CPU 100% denotes one core. `VmHWM` is lifetime high water, not a per-window peak.
- `network.csv`, `headers.pcap`, `capture.json`: actual loopback IPv4 bytes including
  TCP/IP headers, ACKs and retransmissions. Outgoing packet copies are excluded so
  each loopback packet is counted once. The PCAP retains 96-byte packet prefixes.
  Counters are sampled at roughly 100 ms, so phase-boundary attribution has that
  resolution. Kernel packet drops must be zero. This is not physical NIC bandwidth.
- Per-round `socket_bytes`: actual proxy TCP stream bytes, including HTTP/2/gRPC
  framing. Both directions include control RPCs sharing the Coordinator endpoint.
  Proxy backend traffic is excluded from reported bandwidth to avoid double counting.
- `directory-frames.jsonl`, `validation.json`, `connections.json`: protocol frame
  metadata, complete-directory hashes/PIDs, and disconnection/accept timestamps.
- `api-*.json`, `api-*.log`, `coordinator.log`, `redis.log`: configuration and full
  child-process output. `coordinator.json` records epoch/revision and fixture identity.

The driver and capture process consume resources too; their CPU/RSS are reported.
The proxy and load generator share the driver process. Compare dispatch lag when
interpreting tails. Do not describe synthetic node records as a 1,000-node deployment.

## SDK retry acceptance

Install `platform/sdk/environment/python` and add `--sdk-read-retries` to run real
`Environment.list(page_size=100, timeout=10)` calls during each reconnect, alongside
the unchanged raw HTTP background workload. The driver starts four calls per API
at offsets 0, 0.5, 1 and 1.5 seconds after the shared disconnect (48 calls per
round, at most 48 SDK worker threads). A 100,000-record run with three rounds
therefore measures 144 logical SDK calls, each validating its returned page.

`directory_sdk_reads.py` attaches HTTPX request/response event hooks to SDK-created
clients for observation; it does not implement retries or alter responses. SDK
calls use the production read retry implementation and normal connection pool.
The connection supplies a fixed fixture token to satisfy the SDK credential
contract; the isolated API is configured with `unauthenticated_tenant` and ignores
that token. This run does not validate authentication. The request event records each attempt start; the response event records HTTP
status and header receipt. Logical end time includes the full body, all attempts
and all backoff. The short page responses retain no streaming state.

- `sdk-reads-N.json`: each call's scheduled/start/end time, final result, error,
  record count and underlying HTTP attempts.
- `sdk-summary.json`: per-API final success counts, initial 503 counts, attempt
  counts, total latency p95/p99/max and maximum dispatch lag.

Acceptance requires every SDK call to succeed, at least one initial 503 per API,
and at most 12 HTTP attempts per call. Permanent errors and exhausted budgets are
covered by SDK unit tests. The raw HTTP status/latency report remains separate:
a successful SDK retry does not mean the service returned no 503s or that the
caller experienced no delay. This optional mode requires the SDK dependencies;
the original raw HTTP mode still uses only the Python standard library.
