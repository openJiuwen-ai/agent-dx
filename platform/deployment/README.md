# Deployment upgrades

`adxctl run` renders and supervises the services in the resolved Deployment
using its configured executables and ordinary restart policy. An optional
`artifacts_file: /etc/adx-iac/artifacts.yaml` selects downloaded executables for
configured adxlet and Relay services at startup. The file is read once before
starting services; acquisition failure fails startup for the existing process
or Kubernetes restart policy to handle.

For Kubernetes Pod upgrades, prepare the `adx-node` StatefulSet template through
existing deployment tooling, with an `OnDelete` strategy and a digest-pinned
runtime image. `build/release/node_rollout.py apply-pod` orchestrates evacuation,
Pod replacement and readiness against that template. Kubernetes creates the
replacement Pod from its deployment configuration.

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
The [Core Helm Chart](../../deploy/helm/README.md#node-upgrades) exposes these
entries through `node.artifacts`, with standalone Node mode and `OnDelete` for
controlled upgrades. Its resolved runtime config is `/work/deployment.yaml`.

`node_rollout.py apply-adxlet` reads the ConfigMap mounted at `/etc/adx-iac` in
the target StatefulSet template and freezes the adxlet URL/SHA into its plan.
Reading YAML requires PyYAML, pinned in `build/docs/requirements.txt`. Resuming
a plan uses its saved target. Explicit `--binary` or `--binary-url`, together
with `--sha256`, can select a target for a new plan instead.

For a direct local operation, pass a URL and SHA-256 or an existing local file
to the running supervisor:

```sh
adxctl --config /etc/adx/deployment.yaml upgrade-adxlet apply \
  --task-id release --attempt node-1 --binary-url https://artifacts.example/adxlet \
  --sha256 '<64 hex digits>'
adxctl --config /etc/adx/deployment.yaml upgrade-adxlet query --task-id release
```

Apply requires exactly one of `--binary` and `--binary-url`, with standalone
adxlet and Relay processes. Fetch and rollback pinning finish before stopping
the old adxlet. Apply is asynchronous; reuse the same task and attempt when
recovering a lost response or unknown outcome. A process upgrade changes the
running adxlet. With a nonempty `ADX_POD_UID`, the successful version is also
recorded in `upgrade-adxlet/task.json` for supervisor restarts within that Pod.
Startup verifies and selects that cached executable before selecting the
manifest's adxlet; a missing or corrupt committed artifact fails startup.
After the old adxlet exits successfully, a candidate startup failure (including
failure to create its process) attempts one rollback to the pinned original.
An existing candidate must be reaped before rollback starts. Successful rollback
records the restored version. Later failed attempts retain
the last committed version. Old task results still report `unknown` after a
supervisor restart; the startup selection does not replay an old task.

A new Pod uses its deployment configuration, even when old state survives on a
volume. Publish the target URL/SHA in that configuration before process rollout
to retain the version across Pod recreation. Local binary overrides do not
update it. Without `ADX_POD_UID`, apply retains its existing behavior within the
current supervisor run; no restart selection is restored.

`node_rollout.py apply-adxlet` coordinates maintenance and batches across nodes.
Plans store the binary source and target SHA once at plan level. Node journals
contain task/attempt and Pod/supervisor identities; maintenance uses the node
task ID as its owner. Use the same script version to create and resume a plan.

## Upgrade files

Candidate and rollback executables are kept under
`<state_dir>/artifacts/<sha256>/adxlet` (or `adx-relay` for startup). SHA-256 hex is accepted and
normalized to lowercase. The fetcher streams raw bytes, accepts HTTP 200 only,
disables redirects and decompression, connects within 10 seconds, allows
120 seconds total, and limits actual bytes to 512 MiB.
`ADX_ARTIFACT_TOKEN_FILE` supplies an optional trimmed Bearer token;
authenticated requests require HTTPS. URLs cannot contain userinfo. Errors
omit URLs, query strings, authentication and response bodies.

Publication uses private no-follow staging files, content verification, mode
0755, file and directory synchronization, and atomic rename. Cached executables
are verified; a corrupt entry stops the upgrade and requires operator recovery.
ELF rollback originals and actual identities come from `/proc/<pid>/exe`.
Manual cleanup protects configured running binaries, the current Pod's committed
version, and the latest rollback copy. An active upgrade or writer returns Busy; an uncertain upgrade journal
skips collection. Only recognized, unreferenced cached executables are removed;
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
