# Reverse-tunnel concurrency validation

The creation option `tunnel.maxInflight` (Python `tunnel_max_inflight`) accepts
integers from 1 through 64 and defaults to 32. The server persists it, adxlet
passes it to Execd, and the SDK uses the confirmed value for protocol admission
and its upstream HTTP connection pool. The peers negotiate the smaller limit.
Configuration is immutable for an existing Environment; snapshot restores
inherit their source setting.

## Automated contracts

- API: defaults, valid boundaries, invalid types/ranges, reserved environment
  keys, disabled tunnels, snapshot overrides, and persisted values on reuse.
- SDK: unsupported servers, response confirmation, cleanup ownership,
  adoption of the existing value, standalone configuration validation, and
  preservation of timeout exception types in error frames.
- Runtime: configured bounds, negotiated admission, streaming, cancellation,
  and reconnect behavior. The standalone verification entry point applies the
  same configured bound as the managed runtime.
- Storage and startup: protocol/record round trips, snapshot inheritance,
  adxlet environment injection, and rejection of invalid execution options.

## Local process acceptance

`platform/runtime/execd/tests/tunnel_concurrency.py` starts real Execd processes,
real SDK TunnelClients, and a local HTTP/1.1 SSE upstream. It checks simultaneous
upstream arrival, holds each stream open for 60 seconds, rejects excess requests
with 429, cancels one stream, and verifies that a replacement request uses the
released slot. A final request checks recovery after all streams complete.

```bash
eval "$(python3 build/cache/cargo_cache.py env --mode shared)"
cargo build --locked -j 2 -p adx-execd --bin adx-execd
mkdir -p out/tunnel-concurrency
cp "$CARGO_TARGET_DIR/debug/adx-execd" out/tunnel-concurrency/adx-execd
PYTHONPATH=platform/sdk/environment/python \
EXECD_RUNTIME="$PWD/out/tunnel-concurrency/adx-execd" \
uv run --python 3.12 --with httpx --with websockets \
  python platform/runtime/execd/tests/tunnel_concurrency.py \
  --duration 60 --output out/tunnel-concurrency/acceptance \
  > out/tunnel-concurrency/acceptance.log 2>&1
```

The script covers explicitly configured 16/64 streams and unconfigured default
32 streams, asymmetric peer limits in both directions (including default 32
against a 16-request peer),
three concurrent Execd processes with 32 streams each, and rejection of invalid
runtime configuration. Full Execd logs are retained per case.

## Validation record: 2026-12-07

These initial runs used a default of 16. The current default of 32 is covered
by the 2026-12-08 validation below.

Base commit: `2d5e605fcfddef08c2dea9508939c44db95d269b`.
Host: macOS ARM64; Rust 1.95.0; Python 3.12.
Evidence directory: `out/tunnel-concurrency/` in the implementation worktree.
Tested Execd SHA-256:
`21957ff762fac527264c1658f8853db3d1f3649df5026145d9d83e461b7fb58e`.

| Check | Result | Evidence |
| --- | --- | --- |
| Python precheck | Passed | `r3-python-precheck.log` |
| Complete Environment SDK suite | 643 passed, 12 skipped, 238 subtests passed | `r3-python-tests.log` |
| Rust tunnel-focused tests | 53 passed | `r2-rust-tunnel.log` |
| Protocol record tests | 10 passed | `rust-records.log` |
| Adxlet startup configuration | 1 passed | `adxlet-injection.log` |
| Repository standard Rust gate | Passed, including format and Clippy | `r2-rust-check.log` |
| Documentation and strict OpenAPI YAML | Passed | `docs-check.log` |
| Default 16, configured 32, configured 64 SSE streams | Each held for 60 seconds; passed | `acceptance.log` |
| Three concurrent Execd processes, 32 streams each | 96 simultaneous streams held for 60 seconds; passed | `acceptance.log` |
| Excess request rejection and cancellation recovery | Passed in every process case | `acceptance.log` |
| Client/server asymmetric limits | Both directions negotiated 16; passed | `acceptance.log` |
| Invalid Execd configuration | 0, 65, 1024, and non-integer values rejected; passed | `acceptance.log` |

The unrestricted `cargo clippy --workspace --all-targets --all-features -- -D
warnings` invocation fails in the unchanged AFS transport implementation at
`afs/crates/transport/src/eventfd.rs:55`: macOS libc has no `eventfd`. The
repository standard `make rust-check JOBS=2` excludes the optional AFS workspace
members by default and passed. The unrestricted gate is not claimed as passed.

These checks do not establish a production capacity limit. The process test
uses a synthetic SSE upstream on one host; it does not exercise a real LLM,
multi-host Gateway routing, deployed sandboxd, or a production cluster upgrade.
Use the combined request rate and stream duration across all Environments when
validating the shared SDK host and upstream service capacity.

## Recovery and compatibility validation: 2026-12-07

Recovery lives in the Python SDK's `TunnelClient`. The fix moves response replay
out of the WebSocket receive loop, retires credits when a connection ends, and
releases response state when an upstream stream fails. A heartbeat failure now
cancels the receive task even if it is waiting on a full request queue. Replay
and new response data share a per-response lock; waiting for one response's
credits does not hold the shared WebSocket send lock.

The failing regression tests exercise insufficient replay credits, accumulated
credits after reconnect, cancellation of a replay on disconnect, and failed
stream cleanup. Additional tests cover progress of another stream and heartbeat
termination of a blocked receiver. Before the fix the first four contracts
failed; after the fix all six pass.

The compatibility baseline is unmodified commit
`f76215c1fcde1357efced313c5ae0aa9df4451cc`. Its tunnel source matches the
implementation base above. The matrix uses real Execd processes and
`platform/runtime/execd/tests/tunnel_interop.py` with default settings:

| SDK | Execd | Result |
| --- | --- | --- |
| Updated | Baseline | 11 interoperability checks passed |
| Baseline | Updated | 11 interoperability checks passed |
| Updated | Updated | 11 interoperability checks passed |

The recovery fix introduces no new wire frames or required business API
arguments. An older SDK remains subject to its original connection pool and
recovery bugs even when paired with the updated Execd. Deploy the updated SDK
to obtain the fix. Explicit `tunnel_max_inflight` requires an API Server with
`tunnel-concurrency-v1`; a server without that capability is rejected before
creation. An omitted option remains supported. The supported configuration
range is now 1–64, so prior standalone values above 64 intentionally fail
validation. This is not an assertion of compatibility with every historical
release or custom configuration.

Evidence is in `out/tunnel-recovery/`: `red.log`, `r2-green-focused.log`,
`final2-python-precheck.log`, `full-sdk.log`, the three `*-sdk-*-execd.log` files,
and `real-stream-cleanup.log`. The complete SDK suite passed with 649 tests,
12 skips and 238 subtests. Real upstream truncation left zero retained response
states after 20 failures and still zero after reconnect; the pre-fix test
retained 20 states. This establishes a state-lifetime defect, not an OOM cause.

`platform/runtime/execd/tests/tunnel_recovery.py` additionally runs two real
16 MiB responses with paused downstream readers. It verifies exhausted credits
and retained unacknowledged data before disconnect, reconnects three times,
and checks that health requests still progress. After releasing the readers,
both complete bodies match SHA-256
`85cad0cf56f03a14395039bf91fb0e3a2857ba3f627703a5ca07a6f1ee3ebba8`;
only two upstream stream requests were issued. Twenty subsequent truncated
responses leave zero response states, HTTP tasks and in-flight requests.
Evidence: `out/tunnel-recovery/process-r2.log` and `process-r2/recovery-execd.log`.

After the recovery changes, the complete concurrency acceptance was repeated:
16/32/64 streams and three processes with 32 streams each all held for 60 seconds;
excess 429 rejection, cancellation recovery, asymmetric negotiation and invalid
configuration rejection passed. Evidence: `out/tunnel-recovery/concurrency.log`.
Python precheck and documentation checks, including strict OpenAPI YAML
validation, passed (`final2-python-precheck.log`, `final-docs-check.log`).

```bash
PYTHONPATH=platform/sdk/environment/python \
EXECD_RUNTIME="$PWD/out/tunnel-concurrency/adx-execd" \
uv run --python 3.12 --with httpx==0.28.1 --with websockets==15.0.1 \
  python platform/runtime/execd/tests/tunnel_recovery.py \
  --output out/tunnel-recovery/process \
  > out/tunnel-recovery/process.log 2>&1
```

The supplied AKernel incident is not a reproduction against ADX. These checks
establish ADX defects and their repairs; they do not establish the initial
disconnect cause in that incident or verify recovery through its production
Gateway and routing path.

## Independent review and CI follow-up

Review of PR #538 at `e231fe62493837242cde979a64b93b9fb01ad9d9` identified
one additional upload recovery defect: an EOF marker waiting for room in a full
request queue could be cancelled after `ended` was recorded. The retained
upload then had no marker to consume after reconnect. The receive loop now
records the end without blocking, and the upload consumer finishes after
draining an ended queue. A regression exercises both JSON and binary end
markers, complete upload bytes after reconnect, and a single upstream request.

The initial remote CI passed Execd, Platform, Gateway and source-gate UT, but
failed `corrupt_ready_cache_is_removed_and_refetched` in AFS. That test could
corrupt the installed file before the worker published its Ready state; a
subsequent Pending read used verified memory and never examined the corrupted
file. The test now waits for Ready publication before clearing resident bytes
and corrupting the file. Linux ARM64 validation passed all 104 external-chunk
tests and 20 consecutive runs of the failing case. No AFS production behavior
was changed. Evidence: `out/pr538-ci/afs-linux-tests.log`.

CodeCheck findings in the Python fixtures were addressed by using a WSGI
upstream, retaining the original request headers for duplicate-header checks,
using URL joining, and keeping protocol fault injection and observations in
test-owned client subclasses. Production APIs were not expanded for testing.
The real two-stream recovery and twenty-truncation acceptance passed again
after these changes (`out/pr538-ci/process.log`).

The completed follow-up SDK suite passed 650 tests, with 12 skips and 240
subtests (`out/pr538-ci/python-tests2.log`). Both upload-end branches failed
against the original PR source (`upload-red2.log`) and passed with the fix.
Python precheck, Linux Rust format check and documentation checks including
strict YAML passed (`python-precheck2.log`, `rust-format.log`, `docs-check.log`).

PyPI contained both wheel and sdist for `adx-environment==0.1.0rc20` when checked
on 2026-12-07; `0.1.0rc21` was not published. The SDK package version is therefore
updated to `0.1.0rc21`. This PR does not publish the package.

## Default-32 validation: 2026-12-08

The Environment API, Python SDK (including older-server fallback), upstream
HTTP pool and Execd now default to 32 concurrent requests. The upper bound
remains 64. Persisted Environment limits are reused; an existing value of 16
stays 16. A peer advertising 16 still negotiates 16 with a default-32 peer.
The existing outbound queue budget limits the per-stream window to 15 frames
when 32 requests are negotiated; the response-window assertions cover that
wire behavior. Fixtures exercising a 16-frame window explicitly advertise
a 16-request peer.

The protocol and omitted-create-option tests failed against the previous
default-16 implementation, then passed with the new default. Evidence directory:
`out/tunnel-default32/`. Tested Execd SHA-256:
`97282162720eea876ee2ecb7ac2bfbac93f71919e821bd779845c85c6904c963`.

| Check | Result | Evidence |
| --- | --- | --- |
| Complete SDK suite | 650 passed, 12 skipped, 240 subtests passed | `python-tests.log` |
| Focused Rust tunnel tests | 53 passed | `rust-tunnel2.log` |
| Repository standard Rust gate | Passed | `rust-check2.log` |
| Unconfigured default 32, explicit 16 and 64 SSE streams | Each held for 60 seconds; passed | `acceptance.log` |
| Three Execd processes with 32 streams each | 96 streams held for 60 seconds; passed | `acceptance.log` |
| Default-32 peer paired with a 16-request peer | Both directions negotiated 16; passed | `acceptance.log` |
| Excess requests, cancellation and invalid configuration | 429, slot reuse and bounded validation passed | `acceptance.log` |
| Updated SDK / baseline Execd, baseline SDK / updated Execd, updated / updated | 11 interoperability checks passed in each pairing | `*-sdk-*-execd.log` |

The compatibility baseline remains `f76215c1fcde1357efced313c5ae0aa9df4451cc`.
PyPI still had no `0.1.0rc21` release when checked on 2026-12-08, so this update
retains that package version.

## Standalone startup review follow-up: 2026-12-08

Standalone Execd previously logged tunnel listener bind errors but exited with
status zero. `run_servers` now returns the bind error through `run_standalone`
to the process entrypoint. Both listeners still have to bind before serving;
the managed-runtime startup path already propagated bind errors.

The new `platform/runtime/execd/tests/tunnel_startup.rs` integration tests hold
the WS or HTTP listener address open and start the real Execd binary. They
check both the specific bind error and a nonzero exit status, with a bounded
wait and child cleanup. Both failed against `d382372c` because Execd exited
successfully despite the bind error (`out/pr538-startup-review/startup-red.log`).

The SDK README now explains how to migrate standalone concurrency settings:
replace values above 64 with a value in 1–64 on both peers, or remove the
variable to use 32. Earlier Execd versions also replaced malformed or
non-positive values with the default; the Python client already rejected
those values. Strict validation is retained, and persisted Environment limits
are unchanged.

After the fix, both startup tests and all 38 Execd tunnel unit tests passed.
The existing real-process invalid-configuration check also passed for `0`,
`65`, `1024` and `invalid`. Logs are retained in `out/pr538-startup-review/`:
`startup-green.log`, `tunnel-tests.log` and `invalid-config.log`.

```bash
eval "$(python3 build/cache/cargo_cache.py env --mode shared)"
cargo test --locked -j 2 -p adx-execd --test tunnel_startup -- --test-threads=2
cargo test --locked -j 2 -p adx-execd --lib tunnel -- --test-threads=2
```

These tests exercise local Execd processes and tunnel units. The 60-second
streaming and cross-version acceptance results above precede this startup-only
fix; they were not rerun for this follow-up.
