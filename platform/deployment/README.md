# Deployment artifacts

`adxctl run` supervises the services in the resolved Deployment. Without
`artifacts_file`, it uses the image's executables and the usual restart policy.
Both expanded deployments and profile references accept an optional manifest:

```yaml
schema_version: 1
profile: node
artifacts_file: /etc/adx-iac/artifacts.yaml
service_overrides:
  adxlet:
    config:
      node_id: "${ADX_NODE_ID}"
```

The external manifest contains independently interpreted `components` and
optional `ready` bundles. Replace the digest placeholders with the SHA-256 of
each raw executable. Uppercase hex is accepted and normalized to lowercase.

```yaml
components:
  adxlet:
    url: https://artifacts.example/adxlet
    sha256: "<64 hex digits>"
    config: {report_interval_seconds: 3}
  relay:
    url: https://artifacts.example/adx-relay
    sha256: "<64 hex digits>"
ready:
  adxlet:
    url: https://artifacts.example/previous/adxlet
    sha256: "<64 hex digits>"
    config: {report_interval_seconds: 5}
  relay:
    url: https://artifacts.example/previous/adx-relay
    sha256: "<64 hex digits>"
    env: {ADX_DATA_PLANE_RELAY_HEALTH_BIND: "0.0.0.0:19443"}
```

Unknown manifest fields and components are ignored. Known entries require
string `url` and `sha256` fields; `env` contains string values. `config` is an
optional object merged recursively using the existing Deployment merge rules:
objects merge, arrays and scalars replace, and null is a value. Relay uses env
configuration, so declaring `relay.config` is an error. Declaring a component
does not add a service that is absent from the Deployment.

Omitted `components` means image defaults. A component omitted within either
bundle uses its image executable and base configuration. Omitted `ready`
authorizes no fallback; explicit `ready: {}` authorizes a whole-bundle fallback
to image defaults. Each attempt renders from a clean Deployment into a new
`config-<uuid>` directory. A valid `ready` bundle can recover an invalid target
entry when the YAML document itself is readable.

During external boot selection, Relay starts before adxlet and ordinary bundle
restarts are suppressed. Readiness verifies the owned children's UDS peer PIDs,
node and Pod identity, sessions, local recovery, standalone Relay binding, and
available executable hashes for every managed bundle child at its current PID
and generation. Boot stays `starting` until these checks pass.
Bootstrap isolation is allowed. A failed target is terminated and reaped before
the single authorized fallback attempt. Failed selection leaves the supervisor
serving status with bundle restarts suppressed. Successful fallback is sticky
for the run, including subsequent ordinary restarts and hot upgrades.

```sh
adxctl --config /etc/adx/deployment.yaml status
adxctl --config /etc/adx/deployment.yaml upgrade-adxlet apply \
  --task-id release --attempt node-1 --binary-url https://artifacts.example/adxlet \
  --sha256 '<64 hex digits>'
adxctl --config /etc/adx/deployment.yaml upgrade-relay apply \
  --task-id release --attempt relay-1 --binary /opt/candidates/adx-relay \
  --sha256 '<64 hex digits>'
adxctl --config /etc/adx/deployment.yaml artifacts gc --dry-run
```

Each apply requires exactly one of `--binary` and `--binary-url`. Fetch and
rollback pinning run in background validation before stopping an old process.
Relay apply waits for its terminal result with a budget of
`fetch + drain + 10 + 2*ready + 60` seconds, at least 120 seconds; HTTP adds a
120-second fetch budget. Adxlet apply remains asynchronous. Query responses
include `boot_fallback_active`; callers must retain the same task and attempt
when recovering a lost response or unknown outcome.

All entries share `<state_dir>/artifacts/<sha256>/adxlet` and `adx-relay`.
The fetcher streams raw bytes, accepts HTTP 200 only, disables redirects and
decompression, connects within 10 seconds, allows 120 seconds total, and counts
actual bytes against a 512 MiB limit. `ADX_ARTIFACT_TOKEN_FILE` supplies an
optional trimmed Bearer token; authenticated HTTP requests require HTTPS.
URLs cannot contain userinfo. Artifact errors and status do not expose source
URLs, queries, authentication, response bodies, config, or env values.

Publication uses private no-follow staging files, content verification, mode
0755, file and directory synchronization, and atomic rename. Cache hits are
verified. Corrupted regular entries can be replaced once only when no live or
unknown reference protects them; the old inode is never overwritten in place.
ELF rollback originals and actual identities come from `/proc/<pid>/exe`.
Script fixtures use the script source to distinguish versions executed through
the same interpreter; they do not establish real ELF or cluster acceptance.

Status preserves the existing service fields and adds `pod_uid`, a shared
`supervisor_instance`, and `artifacts` with `external_declared`,
`starting|ready|failed` state, sticky `fallback_active`, redacted `target_error`,
and per-component `actual_sha256`/`target_sha256`. Image mode reports ready with
null targets and live actual identities. Hashing is asynchronous and tied to
the owned child PID and generation; an unavailable identity is null, and status
withholds `ready` while a managed bundle child's identity is unavailable,
including after an ordinary restart.

For external `apply-pod` rollouts, `build/release/node_rollout.py` checks status
before Coordinator inspection during replacement, after verification while
waiting for Pod readiness, and at the batch recheck. Every observation requires
the same nonempty `supervisor_instance`, the frozen target hashes, and no active
fallback. The replacement binding persists the supervisor instance. Pending
hashes wait within the persisted 900-second startup budget, which starts when
the replacement Pod is first observed and ends at its first successful Pod
readiness observation. External status and Coordinator inspect calls use at
most five seconds, capped by the remaining startup budget. Image-only rollouts
do not acquire this startup deadline. Pending identities at later rechecks can
wait only within the original startup budget. Artifact discovery reads only
the IaC ConfigMap mounted at `/etc/adx-iac` or identified by an `adx-iac*` volume or
ConfigMap name; unrelated ConfigMaps do not require reads.

GC runs after successful external selection, after successful hot replacement
or confirmed rollback, and on the explicit command. It protects complete SHA
directories for live children, the latest rollback originals, known unresolved
candidates/originals, and both manifest bundles. Unknown identities or unreadable
manifests/journals skip the sweep. Active selection, upgrades, or writer jobs
return Busy to explicit GC. Apply requests wait behind an active sweep.

GC returns `dry_run`, `skipped`, `skip_reason`, `kept_sha256`, `removed_sha256`,
and `errors`. It scans only the shared store, warns and leaves symlinks and
foreign entries alone, unlinks known executable files, and removes empty SHA
directories without recursion. Only the locked supervisor startup safe-point
cleans its stale UUID `.part` files. Configs, logs, old private upgrade caches,
images, Secrets, and runtime data are outside this collection scope.

Local verification uses `cargo test -p adx-deployment` and
`cargo clippy -p adx-deployment --all-targets -- -D warnings`. Local HTTP and
managed-process fixtures cover these contracts; deployment across VMs or
Kubernetes requires separate runtime acceptance.
