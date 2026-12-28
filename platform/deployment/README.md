# Deployment upgrades

Ordinary deployment settings and generated service configuration accept optional extensions. Typed readers ignore unknown keys and rate-limit warnings by safe field path. Known invalid values, mixed profile and service modes, authorization constraints and artifact manifests remain subject to validation. The top-level keys `service_overrides`, `internal_security`, `ingress_http_listen` and `unauthenticated_tenant` require a `profile`. Already shipped binaries can still require their matching configuration on rollback.

When a profile sets `logging` or `tracing` to null, it inherits the profile
default. Missing environment variables in ignored settings do not prevent
startup. This includes the Redis and AFS service settings that `adxctl`
parses itself. Variables in settings passed through to other binaries still
need to resolve. Use `adxctl config dump` to inspect the effective configuration.

`adxctl run` renders and supervises the services in the resolved Deployment
using its configured executables and ordinary restart policy. An optional
`artifacts_file: /etc/adx-iac/artifacts.yaml` selects downloaded executables for
configured adxlet and Relay services at startup. The file is read once before
starting services; acquisition failure fails startup for the existing process
or Kubernetes restart policy to handle. `artifacts_file` must be an absolute path;
unknown manifest fields are rejected. Startup downloads honor SIGTERM/SIGINT,
and the control socket opens after executable preparation completes.

For Kubernetes Pod upgrades, prepare the `adx-node` StatefulSet template through
existing deployment tooling, with an `OnDelete` strategy and a digest-pinned
runtime image. `build/release/node_rollout.py apply-pod` orchestrates evacuation,
Pod replacement and readiness against that template. Kubernetes creates the
replacement Pod from its deployment configuration.
The rollout waits for a newly created Pod to acquire status and register with
Coordinator. Image-pull/configuration failures stop the plan with the container's
waiting reason. Resuming preserves uncertain migration operation IDs; a definitive
404/409/429 rejection is discarded only when the Coordinator task confirms that
the operation was not admitted. Source revision changes and recovered capacity
then permit a fresh operation. Local Kubernetes proxy startup is bounded and
its loopback requests bypass outbound HTTP proxies.

## Adxlet process upgrades

Publish the executable through your existing release process, for example by
uploading it to OBS. The IaC ConfigMap supplies the target in `artifacts.yaml`:

```yaml
components:
  adxlet:
    url: https://artifacts.example/adxlet
    sha256: "<64 hex digits>"
```

The optional `components.relay` entry uses the same URL/SHA fields for normal
startup. Service configuration and environment come from the Deployment.
Helm validates HTTP(S) URLs and 64-digit hexadecimal SHA-256 values.
The [Core Helm Chart](../../deploy/helm/README.md#node-upgrades) exposes these
entries through `node.artifacts`, with standalone Node mode and `OnDelete` for
controlled upgrades. Its resolved runtime config is `/work/deployment.yaml`.

`node_rollout.py apply-adxlet` reads the ConfigMap mounted at `/etc/adx-iac` in
the target StatefulSet template and freezes the adxlet URL/SHA into its plan.
Reading YAML requires PyYAML, pinned in `build/docs/requirements.txt`. Resuming
a plan uses its saved target. Explicit `--binary` or `--binary-url`, together
with `--sha256`, can select a target for a new plan instead.
Validation leaves frozen plan fields unchanged. Pod abort can retry restoration
against a restarted session in the same original Pod; Coordinator remains
responsible for proving isolation and safe restoration.

For a direct local operation, pass a URL and SHA-256 or an existing local file
to the running supervisor:

```sh
adxctl --config /etc/adx/deployment.yaml upgrade-adxlet apply \
  --task-id release --attempt node-1 --binary-url https://artifacts.example/adxlet \
  --sha256 '<64 hex digits>'
adxctl --config /etc/adx/deployment.yaml upgrade-adxlet query --task-id release
```

Apply requires exactly one of `--binary` and `--binary-url`, with standalone
adxlet and Relay processes. Roll out the release that introduces runtime
admission with matched adxlet and Relay binaries. Subsequent adxlet-only
replacements require a Relay that advertises runtime admission support. A
rollback to an adxlet without that support requires a paired node rollout when
live bindings still have closed runtime admission gates.
Fetch and rollback pinning finish before stopping the old adxlet. Apply is asynchronous; reuse the same task and attempt when
recovering a lost response or unknown outcome. A process upgrade changes the
running adxlet. With a nonempty `ADX_POD_UID`, the successful version is also
recorded in `upgrade-adxlet/task.json` for supervisor restarts within that Pod.
Startup verifies and selects that cached executable before selecting the
manifest's adxlet; a missing or corrupt committed artifact fails startup.
After the old adxlet exits successfully, a candidate startup failure (including
failure to create its process) attempts one rollback to the pinned original.
An existing candidate must be reaped before rollback starts. Successful rollback
records the restored version. Later failed attempts retain
the last committed version. Readiness is recorded first; the replacement must
still be alive before the supervisor writes the successful version selection.
After that durable success record, ordinary supervision handles subsequent exits.
Old task results still report `unknown` after a
supervisor restart; the startup selection does not replay an old task.
A journal containing invalid JSON is preserved as `task.corrupt-<uuid>.json`; startup
uses the deployment configuration, since the previous selection cannot be recovered.
Journal I/O failures still require recovery. Upgrade state-machine failures pause
the attempt without shutting down unrelated managed services. A validation failure
before the old process begins exiting permits a new attempt after correction.

A new Pod uses its deployment configuration, even when old state survives on a
volume. Publish the target URL/SHA in that configuration before process rollout
to retain the version across Pod recreation. Local binary overrides do not
update it. Without `ADX_POD_UID`, apply retains its existing behavior within the
current supervisor run; no restart selection is restored.

`node_rollout.py apply-adxlet` coordinates maintenance and batches across nodes.
Plans store the binary source and target SHA once at plan level. Node journals
contain task/attempt and Pod/supervisor identities; maintenance uses the node
task ID as its owner. Use the same script version to create and resume a plan.
Use `node_rollout.py abort-adxlet --plan <path>` to close an unfinished plan
when its original adxlet is still healthy and has not begun exiting. A rejected
apply with `begin_exit_started:false` uses the same maintenance abort path.
An uncertain or already exiting process retains maintenance for recovery;
resume the original plan to query its outcome. An aborted plan cannot resume.
Once the original binary is healthy and maintenance release is confirmed,
a rollback stops the batch with exit code 1 and records `journal.phase` as
`rolled_back`. Reopening the plan reports the same failure. Start a new plan
to retry with a corrected binary.
Maintenance expires after 30 minutes; expiry restores allocation only after a
fresh, reconciled heartbeat and preserves an administrator's scheduling pause.
See [process maintenance](../api/http/node-upgrades.md#process-maintenance).

During adxlet takeover, the recovered route directory is committed before
controllers perform runtime cleanup or reopen individual routes. Failed
controller recovery retries through the normal reconciliation cycle without
restarting recovery for the whole node. Timer handoff is consumed once after
the first recovery phase; a further Preserve exit before consumption retains
the predecessor's snapshot and elapsed-time reference.

## Upgrade files

Candidate and rollback executables are kept under
`<state_dir>/artifacts/<sha256>/adxlet` (or `adx-relay` for startup). SHA-256 hex is accepted and
normalized to lowercase. The fetcher streams raw bytes, accepts HTTP 200 only,
disables redirects and decompression, connects within 10 seconds, allows
120 seconds total, and limits actual bytes to 512 MiB.
HTTPS uses the system trust store, including installed private CAs.
`ADX_ARTIFACT_TOKEN_FILE` supplies an optional trimmed Bearer token; an empty
path or empty token disables authentication.
authenticated requests require HTTPS. URLs cannot contain userinfo. Errors
omit URLs, query strings, authentication and response bodies.

Publication uses private no-follow staging files, content verification, mode
0755, file and directory synchronization, and atomic rename. Cached executables
are verified; a corrupt entry stops the upgrade and requires operator recovery.
ELF rollback originals and actual identities come from `/proc/<pid>/exe`, opened
while the supervisor still owns the unreaped child. Admin RPCs verify that child
through Unix peer credentials; queries observe children without reaping them.
Shutdown cancels downloads and waits for artifact writers before reporting
`stopped: true`. Cancelled downloads remove their staging files.
Manual cleanup protects configured running binaries, the current Pod's committed
version, and the latest attempt's target and rollback copy. An active upgrade,
writer, or journal persistence failure returns Busy. Historical failed attempts
do not prevent collection. GC removes recognized unreferenced cached executables
and abandoned UUID staging files;
foreign entries and symlinks are retained.

```sh
adxctl --config /etc/adx/deployment.yaml artifacts gc --dry-run
adxctl --config /etc/adx/deployment.yaml artifacts gc
```

Local verification uses `cargo test -p adx-deployment` and
`cargo clippy -p adx-deployment --all-targets --all-features -- -D warnings`.
Script fixtures use their source to distinguish versions executed through the
same interpreter. These fixtures do not establish real ELF or Kubernetes
acceptance; deployed upgrades require separate runtime validation.
