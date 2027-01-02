# ADX Buildkite pipelines

The repository defines the following Buildkite pipelines:

| Buildkite display name | URL slug | Configuration | Responsibility |
|---|---|---|---|
| Agent DX | `agent-dx` | `pipeline-package.yml` | Platform/Execd/SDK/adxadmin UT and packages, install smoke, real Kubernetes L0, default OBS upload and optional PyPI publication |
| Agent DX Environment SDK | `agent-dx-python-sdk` | `pipeline-sdk.yml` | Environment SDK tests, wheel/sdist, clean install smoke and optional OBS/PyPI publication |
| agent-dx-admin | `agent-dx-admin` | `pipeline-admin.yml` | Standalone adxadmin UT, wheel/sdist, install smoke and optional PyPI publication |
| Agent DX Environment Full Test | `agent-dx-full-test` | `pipeline-full.yml` | Compose exact base/SDK candidates and run the eleven-group Kubernetes Full gate |
| Agent DX Runtime | `agent-dx-runtime` | `pipeline-runtime.yml` | Build sandboxd and gVisor from pinned source for both Linux architectures and optionally publish to OBS |

SDK step labels use `Environment SDK` for testing/packaging, OBS upload, PyPI
publication and Kubernetes acceptance. URL slugs and `sdk-*` step keys remain
stable so existing dispatch, build links and historical candidate downloads
continue to resolve. Online bootstrap steps load the matching release,
Environment SDK or Environment Full pipeline from this repository.

`.buildkite/pipeline.yml` only dispatches by `BUILDKITE_PIPELINE_SLUG`; it does
not contain product build or test jobs. Collector mirroring and target-node
preparation are isolated in `pipeline-maintenance.yml`. The Full E2E job uses a
mounted target kubeconfig to create a unique `adx-e2e-*` namespace and deletes
that namespace when the run finishes.

The recorded three-pipeline validation used commit
`a4798032e96a602bd58cc13c1312cd01e67effb3` across all three pipelines:
[base package #68](https://buildkite.com/agent-dx/agent-dx/builds/68),
[Python SDK #4](https://buildkite.com/agent-dx/agent-dx-python-sdk/builds/4), and
[Full Test #4](https://buildkite.com/agent-dx/agent-dx-full-test/builds/4).
The optimized base build completed in 3 minutes 30 seconds, compared with
7 minutes 11 seconds for the previous serial #65 build. Full passed all ten
groups on two physical workers with no missing checks or cleanup errors.
Supervisor process tests use real child fixtures. A successful supervisor status
request confirms process spawn; graceful-stop tests separately wait for the child
to report that its TERM handler is installed before sending Stop. This keeps the
fixture startup race separate from the production termination contract.

## Independent runtime releases

Configure a private, manually triggered pipeline with slug `agent-dx-runtime` and
the same checkout and `buildkite-agent pipeline upload .buildkite/pipeline.yml`
bootstrap as Base. Use a trusted ADX revision containing the runtime scripts.
Do not enable pull request or push triggers. The pipeline requires no ADX build,
Kubernetes deployment or PyPI credentials.

| Build environment variable | Default | Accepted values |
|---|---|---|
| `ADX_RUNTIME_COMPONENT` | `both` | `sandboxd`, `gvisor`, `both` |
| `ADX_SANDBOXD_REPOSITORY` | `sandboxd_repository` in `third_party/sandboxd/artifacts.json` | Public GitHub HTTPS repository URL |
| `ADX_SANDBOXD_REVISION` | `sandboxd_revision` | Full lowercase commit SHA |
| `ADX_GVISOR_REPOSITORY` | `gvisor.repository` | Public GitHub HTTPS repository URL |
| `ADX_GVISOR_REVISION` | `gvisor.revision` | Full lowercase commit SHA |
| `ADX_OBS_UPLOAD` | `0` | `0` verifies only, `1` publishes to the ADX release bucket |

Set the following environment variables on a new Buildkite build to verify both
components. The Buildkite branch and commit select the ADX pipeline code.
Each omitted repository or commit defaults independently to the checked-in
manifest. To build a fork, use its HTTPS URL and the exact commit to fetch.
Only use trusted commits. Repository URLs are logged and must contain no credentials.

```sh
ADX_RUNTIME_COMPONENT=both
ADX_SANDBOXD_REPOSITORY=https://github.com/openJiuwen-ant/sandboxd.git
ADX_SANDBOXD_REVISION=69e38e113025fd88722c758c70da8d9c6ab5015e
ADX_GVISOR_REPOSITORY=https://github.com/openJiuwen-ant/gvisor.git
ADX_GVISOR_REVISION=49590af731d7893e6c7cb33632068e5d4e4cf7fe
ADX_OBS_UPLOAD=0
```

To publish, start a build with the same source inputs and `ADX_OBS_UPLOAD=1`.

The sandboxd workers build on native AMD64 and ARM64 with Go 1.25.5, glibc 2.31,
static libseccomp 2.5.5, the source-selected runc and Redis CLI 7.2.5. They
transfer the two archives via Buildkite. Both native gVisor jobs use Bazel 8.8.1
to build the optimized `//debian:gvisor-release-tar-bz2` target. They install
clang, libbpf headers and the opposite architecture's GCC toolchain in a
disposable Ubuntu 22.04 worker for BPF and systrap helpers. Each runs the
upstream archive verifier and `runsc --version`, then transfers the archive
with its SHA512 and `.source` files through Buildkite. Verification checks
each architecture's repository and commit against the requested inputs using
the sandboxd archive manifest and the gVisor `.source` file before OBS upload.
The workers fetch source commits from GitHub directly. For public GitHub
dependency archives, CI tries gh-proxy.com and keeps the upstream URL as a
fallback. The pinned runc and libseccomp digests and Bazel integrity checks
apply to either download path.
Only the upload job mounts `obs-credentials`. It checks every selected archive,
including file sets and ELF architectures, before writing to
`agent-dx.obs.cn-southwest-2.myhuaweicloud.com/adx/release/`. Each object key
includes its SHA256. Existing objects are reused after public download and
digest verification. If interrupted, some objects can already exist. Retry
with the same inputs. No rolling pointer is updated.

After verified OBS publication, download `out/buildkite/runtime/artifacts.json`.
It uses the format of [the checked-in runtime pins](../third_party/sandboxd/artifacts.json).
The top-level `sandboxd_repository`, `sandboxd_revision` and `artifacts` select sandboxd.
The `gvisor` section contains its `repository`, `revision` and both target archives.
New OBS keys use the full commit in place of the original release tag.
A single-component build retains the other component from the ADX checkout.
Sandboxd builds also produce `source.json`, preserving the separate client protocol pin.
Dry runs put the files under `out/buildkite/runtime/preview/` with proposed URLs only.

Review the generated files against the latest `third_party/sandboxd/` before adoption.
Apply only the selected component's changes, keeping the sandboxd source repository, revision
and file hashes in sync and checking vendored license and protocol changes.
Publishing leaves Base and nightly builds on their checked-in versions.

## Pipeline controls

Base builds publish verified candidates to OBS by default. PyPI publication remains opt-in.
Set these variables on a Buildkite build or in that pipeline's environment settings.

Both architecture Execd components use the checksum-pinned openEuler 24.03 LTS
base in `third_party/runtime-rootfs/source.json`. The builder downloads its base
filesystem archive from OBS, or reads `ADX_RUNTIME_ROOTFS_ARCHIVE` for an offline
copy with the same checksum. The component records the RootFS provenance.
Unified packaging verifies the base and RootFS digests in `adx-runtime-rootfs.json`.
The release ships Execd separately with a static init and an independent
`adx-bootstrap.img` for backends that require an EROFS drive. Deployment uses
the packaged Local rootfs and does not pull the openEuler image.

Both architecture Execd components include the pinned upstream envd in
`adx-runtime-rootfs.img`. The Linux builder downloads the source archive pinned in
`third_party/e2b/source.json` from OBS, verifies its size and SHA-256 and the
selected source hashes, and builds with its pinned Go toolchain. A download, checksum or build failure
fails the component. The component and unified release retain envd LICENSE and
manifest; the latter records the binary SHA256, revision, version and toolchain.
`ADX_ENVD_SOURCE` optionally supplies an existing clean checkout of that same
revision visible inside the selected Linux builder.
Without an override, both architectures download the same pinned archive inside
their Linux builder. The archive contains upstream public source and is identified
by both the upstream revision and archive digest; updating the revision requires
publishing and verifying a new archive and updating the pin.
The standalone `build/release/build.sh` remains opt-in through `ADX_ENVD_SOURCE`.

OBS-enabled Execd builds read `adx/rootfs-reuse/linux/<arch>/manifest.json` using
the existing OBS credentials. The manifest records one published archive URL and
SHA-256 per architecture. A successful `master` daily publish updates it after
uploading the versioned artifacts. Publish jobs serialize updates per architecture
and reject overwrites from earlier build numbers. The OBS credentials need read
and write access to this prefix. An HTTP 404 permits initial creation. Unreadable
records are left alone. If the update fails or exceeds its 30-second budget, the
job logs a warning and keeps the successful publication result.

On the default bucket, the first AMD64 lookup with no record tries the pinned
`4104c42e7783` archive. It predates reuse fingerprints, so the build creates a
fresh image. Unavailable or incompatible candidates also trigger a fresh build.
Downloading a previous archive has a separate two-minute total budget.
The Execd build verifies the archive, the embedded envd and its permissions.
It reuses the root filesystem when the layout, envd, base and recipe match.
An Execd-only change does not invalidate the root filesystem.
Both release archives are packaged and verified against the current ADX commit.
Set `ADX_ROOTFS_REUSE_URL_AMD64` and `ADX_ROOTFS_REUSE_SHA256_AMD64` together to
override the automatic lookup, or use the corresponding `_ARM64` variables.
An incomplete override logs a warning and falls back to automatic selection.

| Variable | Default | Applies to / responsibility |
|---|---|---|
| `ADX_OBS_UPLOAD` | base `1`, SDK `0` | `0` disables OBS upload for the selected pipeline |
| `ADX_ASCEND_ADAPTER_VERSION` | `devel+<commit>` | Optional explicit version for the independent Ascend plugin bundle; does not use the ADX root version |
| `ADX_PLUGINS_ONLY` | `0` | `1` selects only optional plugin packaging; normal Base/daily builds do not load plugin jobs |
| `ADX_WITH_AFS` | Base/Full `1`, others `0` | Base builds AFS in each enabled architecture, adds AFS lint/UT and runs the required component/SDK smoke after public L0/auth. Full matches its candidate mode and adds the same AFS smoke after its existing public profile. Explicit `0` selects OFF packages/bundles. |
| `ADX_ARM_BUILD` | `1` | Base: `0` defers all ARM compile, assembly, publication and index steps; x86 and shared gates still run |
| `ADX_ARM_TESTS` | `0` | Base: `1` runs Rust component tests and install smoke on ARM, as on x86 |
| `ADX_ARM_OBS_UPLOAD` | inherits `ADX_OBS_UPLOAD` | Base: override only ARM final OBS publication; ARM diagnostics remain available |
| `ADX_OBS_UPLOAD_CHANNEL` | `daily` | Base/SDK: `daily` or `release` |
| `ADX_RELEASE_VERSION` | tag-derived | OBS release path version |
| `ADX_OBS_BUCKET` / `ADX_OBS_ENDPOINT` | `agent-dx` / `obs.cn-southwest-2.myhuaweicloud.com` | OBS intermediate transport and final publication destination |
| `ADX_ARTIFACT_TRANSPORT` | `obs` | Base components: `obs` staging or explicit `buildkite` transport |
| `ADX_ADMIN_PYPI_UPLOAD` | `0` | Base/admin: `1` enables adxadmin publication on a repository release tag |
| `ADX_ADMIN_PYPI_REPOSITORY` | `pypi` | Base/admin: `pypi` or `testpypi` |
| `ADX_SDK_PYPI_UPLOAD` | `0` | Base/SDK: `1` enables Environment SDK publication on a repository release tag |
| `ADX_SDK_PYPI_REPOSITORY` | `pypi` | Base/SDK: `pypi` or `testpypi` |
| `ADX_BASE_PACKAGE_BUILD_ID` / `ADX_SDK_BUILD_ID` | required | Full: exact input candidates; Full never publishes Python packages |

Boolean controls accept only `0` or `1`. Component transport is independent of
final publication: `ADX_OBS_UPLOAD=0` still permits intermediate OBS transfers
when `ADX_ARTIFACT_TRANSPORT=obs`. To build without OBS, select `buildkite` and
set `ADX_OBS_UPLOAD=0`. Missing OBS credentials or corrupt files fail the job;
there is no silent transport fallback. Temporary artifacts use
`adx/ci/<build UUID>/<commit>/<group>/`; AMD64 uses component names and ARM64
adds `-arm64` to component and release groups. Commit/build/group and SHA256 are
checked before extraction. Nightly requires an enabled OBS lifecycle rule that
expires exactly this temporary prefix within **3 days**. Final `adx/daily/` and
`adx/release/` artifacts are outside this rule. Full tests consuming OBS staging
must use a candidate that is still retained; after expiration, select a fresh
Base build. Published release archives remain available independently of staging.

An operator configures retention once with the existing OBS credentials:

```sh
# Preview the exact rules without writing bucket configuration.
python3 build/release/ci_retention.py
# Apply the 3-day temporary-prefix rule and verify the readback.
python3 build/release/ci_retention.py --apply
```

The tool preserves unrelated lifecycle rules, rejects a rule-ID collision on
another prefix and requires disabled or suspended bucket versioning. It needs
`GetLifecycleConfiguration`, `PutLifecycleConfiguration` and
`GetBucketVersioning` permissions; build jobs only need to read the rule.
Expiration also applies to existing temporary objects older than 3 days and is
processed asynchronously by OBS. Preview the affected `adx/ci/` inventory before
applying the rule. Keep bucket-policy configuration separate from build jobs.

Both architecture publication jobs honor the same transport choice: with `obs` they consume
the verified staged release and the exact Execd component from this build. Small
SDK/admin candidates still come from Buildkite artifacts. Explicit `buildkite`
retains the complete Buildkite handoff. A failed OBS transfer or identity/hash
check stops publication without falling back to another transport.

With explicit `buildkite` transport, ARM64 assembly splits the two release
archives into 8 MiB Buildkite artifacts.
The publication job downloads these parts in parallel through the agent, rebuilds
the original archives and checks both SHA256 sidecars before OBS upload. This
avoids one long download stream per large archive. Missing or corrupt parts fail
publication; the final OBS filenames, bytes and nightly paths are unchanged.

## Parallel Linux ARM64 packages

The base pipeline defaults to two symmetric, independent Linux architecture flows.
Set `ADX_ARM_BUILD=0` for explicit x86-only validation; this records ARM as excluded,
not passed. `ADX_ARM_TESTS=0` alone still compiles and packages ARM.

| Stage | x86_64 | ARM64 |
|---|---|---|
| Compile components | `build-platform`, `build-gateway`, `build-execd` | `build-platform-arm64`, `build-gateway-arm64`, `build-execd-arm64` |
| Optional AFS compile | `build-afs` | `build-afs-arm64` |
| Assemble release | `platform-build` | `platform-build-arm64` |
| Publish to OBS | `publish-amd64` | `publish-arm64` |
| Artifact index | `artifact-manifest` | `artifact-manifest-arm64` |

Both use `build-component.sh` and `package-components.sh`. All component compile
steps start without cross-architecture dependencies; assembly waits for its own
components and the shared source gate, SDK and adxadmin candidates. x86 runs the
Rust component tests and release install smoke. ARM defaults to compilation and
package integrity checks; `ADX_ARM_TESTS=1` enables the same tests on ARM.
With `ADX_WITH_AFS=1`, source-gate adds AFS lint and each architecture also
waits for its AFS component; component manifests, package assembly and
publication verification use the same `--with-afs` contract. Base resolves this
mode once in `pipeline-package.yml` using `${ADX_WITH_AFS:-1}`, so an omitted
parameter enables AFS and an explicit `0` preserves the OFF package. Full uses
the same default in `pipeline-full.yml` so it accepts the new Base candidate;
consuming an older OFF package/bundle requires explicit `ADX_WITH_AFS=0`. The
selector currently has no changed-path component routing. The normal Base
profile stays `l0`: public L0/auth, five AFS component cases and OwnerFs/DFS SDK
smoke; it does not select AFS Full, specials or soak. This does not change ARM
backend policy (`backend: null`), standalone Makefile/release defaults, the
SDK/admin/maintenance defaults, repository triggers, shared default
branches or merge protection. Existing trigger callers that explicitly pass
`ADX_WITH_AFS=0` still opt out and must be reviewed separately.
AFS durability regressions require `strace` and child-process tracing in the
public Rust build image; the image verifier checks this before compilation.
The CodeArts AFS UT task probes child-process tracing before running tests. If
the container forbids ptrace, it logs and excludes the four OwnerFs syscall
trace/injection cases; Buildkite continues to run those cases with tracing
required. The remaining AFS tests still run and report their actual failures.
ARM uses the existing Kubernetes agent pool tagged
`os=linux, arch=arm64, linux_arch=arm64`. Job Pods select native ARM64 nodes
and run the digest-pinned ARM builder directly. The cluster's `swr-pull-secret`
provides image pull access and `obs-credentials` provides intermediate artifact
transport. Each component has its own concurrency group and architecture-specific
Cargo target cache; no Mac worker or Docker daemon is needed for package jobs.
`build/images/build-environment-arm64.json` pins the ARM source and ADX builder.
For build-image maintenance on networks that cannot reach GitHub,
`ADX_EROFS_SOURCE_ARCHIVE` can point to a downloaded EROFS source archive.
The build mounts it temporarily and verifies the same pinned SHA256 before use.
`ADX_REDIS_SOURCE_ARCHIVE` provides the equivalent option for Redis sources.
The builder supplies Rust 1.95.0, Go 1.25.5, Redis 7.2.5, musl and EROFS 1.8.10.
Cargo source configuration remains USTC sparse. Host caches under
`/mnt/paas/build-cache/adx/` use component-specific `*-arm64-rust1950` target
directories and `go-build/arm64`, separate from AMD64 compiler outputs.

ARM artifacts are stored under `out/buildkite/arm64/`, and published to OBS
`linux/arm64/`; `artifact-manifest-arm64` produces `index-arm64.html` with links
and checksums. The `publish-arm64` job runs architecture-independent package
verification and upload on the existing Linux Kubernetes worker, using its
`obs-credentials` Secret. Set
`ADX_ARM_OBS_UPLOAD=0` to validate ARM packaging without final OBS publication;
this leaves AMD64 publication unchanged.

The ARM product packages are `adx-release.tar.gz` and `adx-execd.tar.gz`, with
SHA256 and identity manifests. They use an external ARM sandboxd deployment;
this job does not copy an AMD64 backend bundle or compile sandboxd. Its build
manifest explicitly records `backend: null`. Kubernetes L0 continues to verify
AMD64 in `platform-e2e`; an ARM packaging pass is not ARM Kubernetes E2E.

## Python test environment

The base pipeline's `admin-package` uses the same outer Docker runner as the SDK
pipeline, with the digest-pinned Python 3.12 image. It runs UT, builds wheel/sdist,
checks them with Twine and performs a clean installation smoke test. The outer
runner verifies the exact clean Git checkout. The Python image does not need Git.
Rust build tooling uses Python 3.9 from the pinned Guiyang AMD64 builder. The
separately pinned ARM builder retains its existing interpreter.

## Base package deployment mode

The base package ships `adxctl`, `adx-coordinator`, `adxlet`, `adx-apiserver`,
`adx-ingress`, `adx-relay` and Redis. Ingress runs inside API Server and Relay
inside adxlet by default; the two standalone binaries support explicit split
process deployments. The debug forwarder remains source-built. Execd and the
SDK remain in the unified release archive.
By default, `publish-amd64` uploads verified outputs from `platform-build`, including
adxadmin candidates. It publishes
`out/buildkite/obs/manifest.json` and URLs after verifying the downloaded archives.
The independent `artifact-manifest` step reads this manifest and uploads
`out/buildkite/index.html` to Buildkite Artifacts with links, sizes and SHA256
for every OBS object. Set `ADX_OBS_UPLOAD=0` to skip final OBS publication;
the index then links to the Buildkite artifact list.

## Base artifact set and L0 gate

The base pipeline retains all these downloadable outputs:

- `adx-release.tar.gz`: installable package, including the tested SDK wheel.
- `adx-execd.tar.gz`: Execd, static init, runtime RootFS, bootstrap drive and component manifest; a separate SHA256 file is provided.
- `backend.tar.gz`: pinned sandboxd/runc dependency bundle, distinct from Execd.
- `sdk/`: Environment SDK wheel, sdist, candidate and test evidence.
- `admin/`: adxadmin wheel, sdist, candidate and install evidence.

Execd also remains in the unified installer bundle. Its independent archive is
published as a final artifact, not just an intermediate component transfer.
OBS upload includes the independent Execd archive and both Python distributions.

After assembly, `platform-images` reuses the Full image composition code and
`platform-e2e` runs **`l0`** against a real isolated Kubernetes deployment:
create/query, command stdout/stderr/exit code, binary file roundtrip, deletion,
authentication/tenant boundaries, and namespace cleanup. Fault/restart suites
remain in the independent Full pipeline. Base PyPI steps depend on the successful
L0 job. OBS uploads are candidate publication during assembly: an uploaded URL
alone does not establish a passed L0 build. Check the final Buildkite verdict.
L0 cleanup stops services, verifies an empty backend and deletes the test namespace.
Collector outage/restart, complete trace and log rotation assertions remain in
the broader profiles; L0 does not require their fault-injection evidence.

L0 and Full image composition download the base candidate through OBS staging
by default. Full keeps explicit base/SDK build IDs and uses the recorded product
commit when it differs from the harness. Select a Base candidate within the
3-day staging window. Set `ADX_BASE_ARTIFACT_TRANSPORT=buildkite` explicitly to
consume a candidate produced with Buildkite transport.

The independent SDK and admin pipelines are convenient ways to build just one
Python package. They share exactly the same package/test scripts with the base
pipeline; they are not prerequisites for a base build. For `agent-dx-admin`, use
this repository and `.buildkite/pipeline.yml` as the configuration entrypoint.

## Redis system tests

The ten Redis-backed lease and standby tests are opt-in system tests. Ordinary
`cargo test` and `make rust-test` skip them and keep the input-validation tests
enabled. The Platform component runs the lease and standby groups explicitly
with `--ignored --test-threads=1`, using the pinned Redis binary in its build
image. Evidence is saved under `out/buildkite/logs/redis-lease-standby`.

The shared fixture defaults to `redis-server` on `PATH`; setting
`ADX_TEST_REDIS_SERVER` overrides that path, and a real Redis binary is still
required.

The complete Redis storage suite is available through
`ADX_TEST_REDIS_SERVER=/path/to/redis-server python3 build/ci/run.py storage`.
Buildkite retains the timing exclusions listed below.

## Temporarily deferred Redis timing regressions

The Platform component explicitly skips the operation-budget regression and four
fault-proxy regressions below while intermittent Redis operation failures in
shared CI are investigated under
[Issue71](https://gitcode.com/openJiuwen/agent-dx/issues/71):

- `counter_compaction::configured_operation_budget_outlives_driver_default_and_remains_bounded`
- `transport_recovery::transport_recovery_replaces_a_response_stalled_connection`
- `transport_recovery::transport_recovery_repairs_an_applied_write_with_a_lost_response`
- `transport_recovery::transport_recovery_fences_a_delayed_write_before_publishing_absence`
- `transport_recovery::transport_recovery_fences_a_cancelled_write_without_waiting_for_its_timeout`

The four transport-recovery cases share a fault-proxy fixture with a 250 ms
operation budget. Defer that fixture group together; the two discovery recovery
cases in the same module still run.

The Platform Redis ST group skips these lease cases after intermittent
failures in [build #326](https://buildkite.com/agent-dx/agent-dx/builds/326):

- `lease::supervision_renews_until_stopped_and_keeps_the_lease_alive`
- `lease::the_crash_window_between_acquire_and_begin_needs_no_manual_cleanup`
- `standby::standby_promotes_only_when_the_lease_is_free`

These cases use 100–150 ms lease windows or 300 ms Redis operation budgets
against a real Redis process with `appendfsync always`.

`component-tests.sh` prints each case as `SKIP` and passes its full name through
libtest's `--skip` option. The remaining counter-compaction, publication-catalog,
transport and node-retirement tests still run. These eight cases are excluded
from the CI verdict; a passed pipeline does not validate their recovery contracts.
The Rust tests and their assertions remain available for isolated manual runs:

```sh
ADX_TEST_REDIS_SERVER=/path/to/pinned/redis-server \
cargo test --locked -p adx-coordinator --test storage \
  counter_compaction::configured_operation_budget_outlives_driver_default_and_remains_bounded \
  -- --ignored --exact --test-threads=1
```

Replace the filter with any transport-recovery case above to run it directly.
The lease and standby cases are opt-in Redis tests; run them directly with
`--ignored`, for example:

```sh
ADX_TEST_REDIS_SERVER=/path/to/pinned/redis-server \
cargo test --locked -p adx-coordinator --test storage \
  lease::the_crash_window_between_acquire_and_begin_needs_no_manual_cleanup \
  -- --ignored --exact --test-threads=1
```

## Optional PyPI publication

`admin-package` always runs the `adxadmin` unit and release tests, builds one
wheel and one sdist with `python -m build`, checks both with Twine, installs the
wheel in a source-free virtual environment and writes `admin-candidate.json`.
The candidate records the exact commit, Buildkite build ID and SHA256 of both
files.

`admin-pypi` is omitted unless the build explicitly sets
`ADX_ADMIN_PYPI_UPLOAD=1`. It accepts `ADX_ADMIN_PYPI_REPOSITORY=pypi` (the
default) or `testpypi`, and only publishes a build carrying the repository's
release tag, such as `v0.1.0rc1`. The step consumes the candidate from
`admin-package`, never rebuilds it, and does not use `--skip-existing`. After
upload, it reads the selected index JSON API and verifies the exact filenames
and SHA256 values before writing `out/buildkite/admin-publish/publish.json`.

The existing `sdk-package` step follows the same candidate contract for
`adx-environment`. `sdk-pypi` is omitted unless `ADX_SDK_PYPI_UPLOAD=1` on a
repository release tag. `ADX_SDK_PYPI_REPOSITORY` selects `pypi` (the
default) or `testpypi`; successful readback is written to
`out/buildkite/sdk-publish/publish.json`. OBS upload remains independent and is
still controlled by `ADX_OBS_UPLOAD`.

The Environment SDK declares its version in `pyproject.toml`. For example,
`0.1.0rc23` produces `adx_environment-0.1.0rc23-py3-none-any.whl`. One repository
release tag can publish both Python packages when their respective upload
flags are enabled. Each package keeps the version declared in its own
`pyproject.toml`; a repository tag does not overwrite that version. Wheel
filenames use normalized Python package versions, which omit the optional
leading `v`.

The Kubernetes execution namespace must contain this Secret:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: adx-pypi-credentials
type: Opaque
stringData:
  admin-pypi-token: pypi-...
  admin-testpypi-token: pypi-...
  environment-pypi-token: pypi-...
  environment-testpypi-token: pypi-...
```

The four entries are optional independently; a selected package and repository
fails closed when its token is absent. Buildkite passes the selected token as
`TWINE_PASSWORD`, with username `__token__`; credentials do not enter argv or
artifacts. Because PyPI does not currently list Buildkite as a Trusted
Publishing provider, this pipeline uses a project-scoped API token. The first
upload of a previously nonexistent project may require an account-scoped token;
rotate it immediately to a project-scoped token after the project exists.

Create or update the Secret from protected local files, avoiding token values
in shell history or command arguments:

```sh
umask 077
# Write each token to the corresponding file without committing the files.
kubectl -n <buildkite-agent-namespace> create secret generic adx-pypi-credentials \
  --from-file=admin-pypi-token=/secure/adxadmin-pypi.token \
  --from-file=admin-testpypi-token=/secure/adxadmin-testpypi.token \
  --from-file=environment-pypi-token=/secure/adx-environment-pypi.token \
  --from-file=environment-testpypi-token=/secure/adx-environment-testpypi.token \
  --dry-run=client -o yaml | kubectl apply -f -
```

## Deployment

| Resource in the test namespace | Processes |
|---|---|
| `node1` Pod | Redis, Coordinator with embedded Shard, Environment API, Ingress, Adxlet, Relay, independently hosted sandboxd |
| `node2` Pod | Adxlet, Relay, independently hosted sandboxd |
| `coordinator` / `node2` Services | Service addresses for Redis, Coordinator and Ingress; nodes advertise their Pod IPs for RPC/forwarding |
| `adx-test-credentials` Secret | Short-lived test certificates and API/Redis keys |
| `adx-test-registry` Secret, when configured | Pod image pulls and sandboxd EXECD image pulls |

Each node Pod runs the unified package through `adxctl`. sandboxd is started by
the test fixture, outside the product supervisor. Node containers are privileged
for nested runc/network/cgroup operations. They have private Pod networking,
3 CPU / 4 GiB limits, and emptyDir volumes for runtime state and evidence; the
image work directory uses a memory-backed emptyDir. Host PID/network namespaces,
hostPath volumes and host Docker sockets are not part of this deployment.
Preferred Pod anti-affinity spreads the two nodes when the cluster has capacity;
this does not establish physical-host fault isolation.

Kubernetes Pod Ready is only the first deployment check. Acceptance waits for
both ADX nodes to register, reconcile and become available/routable. Public SDK
requests from node1 enter Ingress over TLS and traverse the real control/data paths.

## Existing CI infrastructure

These are Buildkite execution-cluster resources. They are independent of the
two-worker target-cluster requirements documented in the
[Kubernetes E2E README](../build/e2e/kubernetes/README.md). The current Agent
Stack requests/limits are: each Platform/Gateway/EXECD/source-gate compiler
`4/8 CPU` and `8/16 GiB`, package assembly and OBS publication `1/2 CPU` and
`2/4 GiB`, image publish `8 CPU / 16 GiB`, and the E2E deployer `2/4 CPU` and
`4/8 GiB`. The target
kubeconfig selects a second cluster where the ADX Pods are deployed.

All product steps use the existing `default` queue with `os=linux`, `arch=amd64`
and the Kubernetes plugin. Worker images follow the existing CI profiles:

| Step | Reused worker image |
|---|---|
| `build-platform` / `build-gateway` / `build-execd` / `source-gate` | immutable `ci_image` digest in `build/images/build-environment.json` |
| `platform-build` | same immutable ADX build image |
| `admin-package` / `sdk-package` / `platform-images` | `swr.cn-southwest-2.myhuaweicloud.com/yuanrong-dev/sandbox-packager:v20260506_kubectl` |
| `platform-e2e` | `swr.cn-southwest-2.myhuaweicloud.com/yuanrong-dev/sandbox-deployer@sha256:6cf47d937f48c089030c7f936c6bdd9b389bdea13de6f93fcefcae5d95cb2fb1` |

The deployer reference uses the published CI infrastructure repository and an
immutable digest verified against SWR. Its registry repository and target
kubeconfig Secret are existing Agent Stack resources.

The builder reuses `/mnt/paas` with ADX cache subdirectories. The packager uses
its privileged Docker setup and an emptyDir at `/var/lib/docker`, starting only
its own daemon when required. The deployer uses the existing Agent Stack patch:
Secret `sandbox-target-kubeconfig` is mounted at
`/var/run/yr-k8s/target/kubeconfig` on `container-0`. Container names are left to
the controller so this patch continues to apply. `ADX_KUBE_CONTEXT` may select
a context from that file. The target kubeconfig needs permission to manage the
run's namespace, Pods, Services and Secrets and to exec/copy/read diagnostics.

Registry integration reuses `swr-pull-secret` and `swr-credentials` with the same
`SWR_DOCKER_CONFIG_JSON`, `SWR_USERNAME`, `SWR_PASSWORD` injection. The wrapper
`.buildkite/with_registry.py` writes a private temporary Docker config, passes it
to the packager/deployer, and removes it on exit. It forwards cancellation to
the child so namespace cleanup can finish. No credential values enter argv or
uploaded artifacts. ADX images default to the existing SWR organization under
`swr.cn-southwest-2.myhuaweicloud.com/yuanrong-dev/adx-e2e`.

ADX build inputs remain explicit: the root Rust toolchain, Go/protobuf/Python
build tools, matching `ADX_REDIS_SERVER` / `ADX_REDIS_CLI` 7.2.5 binaries, and
`ADX_E2E_RUNTIME_BASE` / `ADX_E2E_EXECD_BASE` digest-pinned runtime bases. Reusing
worker images does not change the product's toolchain or dependency pins. The
digest-pinned ADX build image already contains Rust 1.95.0, Go 1.25.5, Redis
7.2.5, musl, erofs-utils 1.8.10 and the Python build dependencies. Bootstrap
verifies these pins and fails instead of downloading or compiling missing tools.
`GOROOT` is set together with `PATH` so the worker's preinstalled Go cannot mix
standard libraries with the selected compiler. The bundled Redis uses the same
libc/plain transport build as local acceptance, avoiding a host OpenSSL ABI
dependency in the Ubuntu runtime image.

## Artifact handoff and acceptance

`build-platform`, `build-gateway` and `build-execd` each run their tests before
compiling and packaging. Platform owns shared platform/common crate tests;
Gateway owns API Server, routing and Agent crate tests; Execd owns runtime tests.
The test partition is checked against Cargo workspace membership. Explicitly
ignored integration tests still require their dedicated environments; this is
not the Full E2E gate. `source-gate` owns fmt/Clippy, public OpenAPI coverage,
schema/example validation, document links and CI/release tooling checks. The
contract checks use an isolated Python environment with the pinned dependencies
in `build/docs/requirements.txt`; logs and JSON verdicts are saved under
`out/buildkite/`. This gate does not replace runtime E2E acceptance.
Plugin packaging is disabled by default, including daily Base builds. The dedicated
[Ascend adapter pipeline](https://buildkite.com/agent-dx/agent-dx-ascend-adapter)
loads `.buildkite/pipeline-plugins.yml`, independently of the core release
pipeline. The existing `ADX_PLUGINS_ONLY=1` switch on `agent-dx` remains supported. Its `ascend-adapter-package` job initializes the pinned
`third_party/mind-cluster` submodule from Ascend's GitCode mirror at the same
upstream commit and runs format, unit test, vet and build
checks for [`plugins/ascend-oci-adapter`](../plugins/ascend-oci-adapter/README.md).
It builds a Linux/amd64 release bundle, verifies its SHA-256 and runs the packaged
binary's version command. NPU hardware is not required. CI versions use
`devel+<commit>` with the first twelve characters of `BUILDKITE_COMMIT`; the
plugin does not use the ADX root `VERSION`. Set `ADX_ASCEND_ADAPTER_VERSION`
to an explicit plugin version; malformed values are rejected before bootstrap.
See the [plugin trigger instructions](../plugins/ascend-oci-adapter/README.md#adx-ownership-and-provenance)
for UI/CLI triggering and artifact download.

The optional submodule has `update = none`; core checkouts skip it, and the
plugin job initializes it explicitly with `--checkout --depth=1`.
Set `ADX_PLUGINS_ONLY=1` on the `agent-dx` pipeline to run only plugin packaging.
The `.tar.gz` and `.sha256` are uploaded as Buildkite artifacts from
`out/ascend-oci-adapter/dist/`; logs are under `out/buildkite/logs/`.
Plugin archives remain separate from the default core release and OBS publication.
Manual release bundles use `make ascend-adapter-release VERSION=<version>`.

`admin-package` and `sdk-package` produce tested Python artifacts in parallel.

The base SDK step reuses the independent SDK pipeline command and produces a
tested wheel/sdist candidate. After the shared gates and x86 component jobs pass, `platform-build` downloads each component archive once
through the selected transport, validates the component manifest, assembles the
release, and runs installation/help smoke checks in a temporary directory.
The architecture-specific publication job downloads these immutable outputs for OBS upload. Buildkite still
retains final base/backend archives for downstream Full runs and manual downloads;
intermediate component archives use OBS by default. `build-manifest.json` binds
the commit, component manifests, base archive, backend bundle and tested SDK
copy. `admin-candidate.json` independently binds the same commit/build and Python artifacts.

The assembly step downloads the checksum-pinned OBS sandboxd bundle recorded in
[`third_party/sandboxd/artifacts.json`](../third_party/sandboxd/artifacts.json).
It verifies archive size/SHA256, sandboxd revision, target, the complete file set,
every file digest and actual ELF architecture before publishing the backend directory. `sdk-package` independently tests the public SDK on Python 3.12, creates
one wheel and one sdist, installs the wheel in a source-free virtual environment,
and publishes `sdk-candidate.json` with commit, version and SHA256 values.

The base archive includes the tested SDK wheel produced by its `sdk-package`
step. Full uses the explicitly selected SDK build candidate and installs only
the wheel named and hashed by the
independent `sdk-package` candidate.

The Full pipeline requires `ADX_BASE_PACKAGE_BUILD_ID` and `ADX_SDK_BUILD_ID`.
Its default AFS ON mode matches the new Base default; consuming an OFF candidate
requires `ADX_WITH_AFS=0`. The image handoff checks the selected mode against
both manifests and rejects a mismatch.
Base L0 forwards its build mode through the same verification path.

With AFS ON, `prepare.py` also copies the runtime Python files from `afs/tests/`
into the node test image at `/opt/adx/e2e/afs-tests/`. It emits
`out/buildkite/bundle/afs-tests.json`; `bundle.json` binds its SHA256. Existing
bundle JSON artifact rules carry this sidecar, without adding test files to the
product release. The manifest records product commit/target, an independent
harness commit and file hashes. Generated `inputs/artifact-identity.json`
maps the verified release's AFS binary digests to the existing runner contract.
During node-image preparation, `afs_handoff.py materialize` checks both actual
Linux ELF files, architecture, executable modes and hashes before linking them
into `inputs/`; it never starts AFS or changes the release directory.

Before cluster execution, `run-e2e.sh` checks the downloaded sidecar and candidate
mode against `ADX_WITH_AFS`. An older ON bundle without the sidecar fails this
check: reprepare test images from the verified product/SDK inputs with current
tooling. OFF bundles require no AFS assets or FUSE support. When reusing a
product image with newer tests, `sync_harness()` transfers the current
`afs/tests/` assets, replaces only `/opt/adx/e2e/afs-tests/`, verifies both
identities and actual binary bytes in each test Pod, and records the effective
AFS manifest beside `harness.json` in acceptance evidence.

Full #72 verified this handoff in the real image build; #73 verified the
current harness with those images in Kubernetes. The explicit K8s target `afs-component` now reuses the same AFS runner
for five component assertions, described below. Base #223 / Full #76 later verified the fixed AFS component candidate and normal
cleanup. SDK storage variants and required AFS ON smoke wiring are now implemented:
normal ON `run-e2e.sh` calls `afs_gate.py` for the public profile, five component
cases and both SDK variants. Explicit targets remain diagnostics. The reserved
`ADX_E2E_TARGET_CASE=afs-required-smoke` replays L0 through the existing Full
pipeline; #85 passed with runtime test commit `6660ffc1` and fixed Base #223
products. It is not a new Base build or a public eleven-group Full result.
See the [canonical five-step specification](../docs/testing/test-strategy.html)
for evidence, prerequisites and remaining CI4 work.
OwnerFs native policy repair is delivered in MR !126; this test change
does not duplicate the production fix.
A selected Rust contract still needs a separately
identified, matching `fuse_contract` test ELF; the handoff does not fabricate one.

For CI1, select the existing Full pipeline with `ADX_WITH_AFS=1`, exact
`ADX_BASE_PACKAGE_BUILD_ID` / `ADX_SDK_BUILD_ID`, the product's full
`ADX_E2E_ARTIFACT_COMMIT`, and `ADX_E2E_TARGET_CASE=afs-component`. This is a
targeted component run, not the default eleven-group product Full. It creates
three owned M/A/B Pods and runs OwnerFs cross-node read/write and permissions,
DFS cross-node read/write and visibility, plus topology/normal cleanup. The
targeted entry uses `afs/tests/run.py`; no business assertions are duplicated.
Full #77 revalidated publication commit `817078f4` with newly prepared images
and fixed product/SDK #223: 62 tool contracts, all five component cases and
normal AFS/Kubernetes cleanup passed.
The hashed ON test payload includes suite tools and runner contract tests. Those
contracts run in the synchronized M Pod with Python 3.12, while orchestration
remains compatible with the existing Python 3.8 deployer.
AFS ON test images install FUSE tools; OFF images do not. Eligible workers must
already provide `/dev/fuse` and ext4-backed Pod state. The driver does not load
host modules, create VMs or modify host-wide state. Full-profile A/B placement
requires two distinct workers. Component and Kubernetes cleanup results remain
separate; deleting Pods cannot turn missing normal unmount/exit evidence green.

`platform-images` downloads both immutable candidates by Buildkite build UUID,
verifies their commits and digests, restores the base package tree and injects
the independently built SDK wheel into the test image. It then publishes the
node, EXECD and entrypoint-fixture images. `registry-images.json` records immutable digest
references, source image IDs and the checksum of `bundle.json`.

`platform-e2e` downloads only those JSON manifests and invokes
`build/e2e/kubernetes/run.py`. It verifies their relationship, commit, architecture
and immutable references. The target cluster pulls the build's images; neither
the deployer nor test Pods compile or substitute product binaries.

The independent Full pipeline always selects the `full` profile. It runs SDK
create/query/command/file/delete, API-key and tenant isolation, capacity,
two-node placement, local-first atomic ownership, the broad data-plane surface,
idle lifecycle reclamation, heartbeat expiry with returning-node cleanup, Node
Manager restart, and supervisor stop with physical runtime cleanup. Missing
selected scenarios, diagnostic or cleanup failures
prevent a pass. `result.json`, JUnit, Kubernetes resource/events and per-Pod logs
are uploaded. Secret bodies travel on stdin and are excluded from manifests and
evidence; generated API/Redis keys are redacted from collected component logs.

For a bounded follow-up on one case, reuse an exact `ADX_E2E_ARTIFACT_BUILD`
and set `ADX_E2E_TARGET_CASE` to a case in the `full` profile. The case runner
still deploys and cleans up two physical workers but reports `profile: targeted`
with `source_profile` and `selected_case`. This result is diagnostic evidence,
not a Full gate pass. The normal pipeline leaves `ADX_E2E_TARGET_CASE` unset.

For a failure-collecting campaign, set `ADX_E2E_TARGET_CASES` to distinct Full
case names separated by commas, and reuse one immutable bundle with
`ADX_E2E_ARTIFACT_BUILD` and `ADX_E2E_ARTIFACT_COMMIT`. Each case gets its own
Kubernetes namespace, `case.log`, `result.json`, JUnit and cleanup check under
`out/buildkite/acceptance/<case>/`. The aggregate `result.json` and JUnit at
`out/buildkite/acceptance/` show passed, failed and unrun cases. A product
failure with verified cleanup does not hide later cases; missing evidence,
cleanup failure or timeout stops the campaign before another namespace starts.
The Buildkite campaign defaults to 7200 seconds and accepts 660–7800 seconds
via `ADX_E2E_BUDGET_SECONDS`; the E2E job has a 135-minute timeout. Together
with the preceding image job's 40-minute limit, the CI execution budget is at
most 175 minutes. The direct `targeted_suite.py` runner accepts at most three
hours. Both reserve ten minutes for interrupted-driver cleanup. A targeted
campaign is diagnostic and does not replace the ordinary Full gate.

The Full pipeline sets `ADX_E2E_PROFILE=full`. Direct local driver runs may still
select `l0` or `k8s-basic` for bounded diagnosis. Full fails after scheduling
when both platform Pods land on the same
worker. `ADX_E2E_NODE_NAMES` may restrict eligible workers, but the recorded
actual placement remains the acceptance evidence.

To rerun acceptance against an already published immutable image bundle, set
both `ADX_E2E_ARTIFACT_BUILD` to the source Buildkite build UUID and
`ADX_E2E_ARTIFACT_COMMIT` to that bundle's 40-character product commit. The
release and image jobs are skipped; the E2E job downloads the source build's
`platform-images` manifests, verifies their bundle digest and product commit,
and deploys the recorded image digests. After the Pods become ready, the driver
copies the current checkout's E2E harness into both Pods and verifies every file
digest before preflight or service startup. This keeps the product binaries and
images fixed at the selected artifact commit while allowing a newer test commit
to repair or extend acceptance logic. `result.json` and `harness.json` record
both identities. A build number or an unpaired commit is rejected.
The build summary records the current Full pipeline checkout as `commit`, the
bundle's verified package commit as `product_commit`, and, when reusing images
from another build, that image build's checkout as `image_build_commit`. The
E2E report must identify the current harness and the same product commit as
the downloaded image bundle.

CI worker prerequisites are changed only by the explicit maintenance mode
`ADX_K8S_NODE_PREPARE_ONLY=1`. It also requires the exact comma-separated
`ADX_K8S_PREPARE_NODE_NAMES` and an immutable source image build through
`ADX_E2E_ARTIFACT_BUILD`. The maintenance Pod is pinned to each named node,
loads `br_netfilter`, writes the modules-load and sysctl configuration under the
host `/etc`, verifies `net.bridge.bridge-nf-call-iptables=1`, and then removes
its isolated namespace. Ordinary builds and E2E runs never mutate host settings.

Capacity checks also save Coordinator/Node resource scrapes at allocated, queued and
released points. The unified supervisor runs with log rotation enabled in both
Pods. Stop checks decompress the closed gzip files, reject unfinished compression
and reported log I/O failures, and save `logging-node1.json` / `logging-node2.json`.
The E2E log includes `[METRICS PASS]` and `[LOGGING PASS]` evidence.

Cleanup validates namespace ownership label and UID, stops nodes in reverse
order while Coordinator is still present, deletes the namespace and confirms absence.
A replaced/unowned namespace is never deleted. A host/job SIGKILL can interrupt
cleanup; the recorded run ID and namespace label identify only that run's
resources for recovery, and a missing result cannot count as passed.

Kubernetes deployment has contract tests; real-cluster execution requires the
existing CI target access and a committed ADX revision. Prior Docker-based local E2E
results remain local evidence, not Kubernetes acceptance. The local driver is
available separately for development reproduction in [build/e2e](../build/e2e/README.md).

Buildkite syntax follows the official [Agent Stack execution](https://buildkite.com/docs/agent/self-hosted/agent-stack-k8s/running-builds)
and [PodSpec configuration](https://buildkite.com/docs/agent/self-hosted/agent-stack-k8s/podspec).

Builds use version- and SHA256-pinned Go 1.25.5 and Redis 7.2.5 on reusable
workers. The base pipeline downloads the sandboxd backend archive pinned by
`third_party/sandboxd/artifacts.json` from OBS and verifies the complete package,
commit, file digests, and actual ELF architecture. `build/e2e/build_backend.py`
is the maintenance entrypoint for source rebuilds; regular packaging does not
fall back to it automatically. When no base image is supplied, packaging builds
and publishes the test base images from the repository Dockerfiles, then uses
their registry digests to build the node and EXECD images. Explicit overrides
are available through `ADX_REDIS_SERVER` / `ADX_REDIS_CLI` and
`ADX_E2E_RUNTIME_BASE` / `ADX_E2E_EXECD_BASE`.

## ADX build image and Cargo cache

`build/images/build-environment.json` is the source of truth for the immutable
Linux AMD64 build-image digest. Package jobs use the published Guiyang
`yuanrong-dev/adx-build` image. The maintenance recipe bootstraps Rust, Protobuf,
Python and the remaining tools from digest-pinned official Ubuntu 20.04 while
preserving the focal GNU ABI. The recipe installs Node.js 22.24.0 and its bundled
npm 10.9.9 for the adx-run Console frontend. It checks the Linux x64 or ARM64
archive against its architecture-specific SHA256 and verifies both tool versions.
For offline staging, place the corresponding `node-v22.24.0-linux-x64.tar.xz` or
`node-v22.24.0-linux-arm64.tar.xz` in `build/images/source-cache/` before building.
The recipe includes Clang/libclang, libibverbs
development files and a SHA256-pinned Linux v6.6 zoned-block UAPI header for AFS
all-feature compilation. The header is selected through
`BINDGEN_EXTRA_CLANG_ARGS`; image verification checks its ABI before Rust builds.
Published image digests must be refreshed through maintenance before jobs receive
these recipe changes. ARM, Python, packager and acceptance jobs retain
their separately pinned image profiles. Regular package jobs run through
`.buildkite/run-build-container.sh` and never install build dependencies at job
time. Set `ADX_BUILD_IMAGE_SYNC_ONLY=1` on the base pipeline to dispatch the
maintenance job that builds the Ubuntu 20.04 recipe, pushes the immutable image,
verifies it by digest and records `out/buildkite/build-image/result.json`. The maintenance job checks the `org.openjiuwen.adx.dockerfile-sha256` image label against the local Dockerfile before pushing and after pulling back by digest. It writes the verified digest and recipe hash together only after both checks pass. A
mutable `buildcache` tag may seed BuildKit cache only; product jobs always use
the recorded digest. Set
`ADX_BUILD_IMAGE_CONFIG=build/images/build-environment-arm64.json` for ARM image
maintenance on the existing native ARM worker, using the same recipe and
verification script. The host uses Docker; build commands execute in Linux ARM64.
The default AMD64 maintenance route remains unchanged. This explicit ARM image
maintenance route retains its Mac Docker worker, `adx/native-arm64` concurrency
slot and registry-secret handling; normal ARM package jobs use Linux Kubernetes.
Update the pinned ARM `ci_image` only after the pushed digest has
passed pull-back verification. Before image compilation the maintenance job
checks Docker, Buildx/BuildKit, the native daemon platform, storage and access
to the pinned source image; a failed prerequisite stops that job before build
or push.

`.buildkite/setup-cargo.sh` restores the USTC sparse source settings in
the persistent ADX Cargo home, including Git dependency caching.
It exports `CARGO_HOME` from `ADX_CARGO_HOME` inside the build process so image
profile initialization cannot silently redirect downloads back to `/root/.cargo`.
Registry and Git downloads survive job Pods under `/mnt/paas`. Platform,
Gateway, EXECD and source-gate use separate target directories by architecture and
toolchain, so they can run concurrently without copying another job's outputs.
Package assembly consumes only uploaded component archives; it does not read a
compiler job's Cargo target directory.
An existing sccache from the shared worker cache is reused when available, and
Cargo cache locations/source selection are recorded in `bootstrap.log`.
Bootstrap checks the cache daemon before enabling `RUSTC_WRAPPER`, starting it
when needed. If startup or the health check fails, the job logs the failure and
compiles directly with the same Cargo target/registry caches.

The external backend is selected by the target-specific OBS archive pin in
`third_party/sandboxd/artifacts.json`. `build/e2e/download_backend.py` downloads
one archive with bounded HTTPS retries and installs it only after all integrity
and architecture checks pass. Updating the dependency requires updating the
source revision, archive URL, byte count and SHA256 together. ADX product binaries
and SDK are built from the current commit. The backend pins cover AMD64 and ARM64.
ARM package jobs keep external-runtime acceptance disabled. Explicit maintenance
rebuilds use `build/e2e/build_backend.py`.

The image stage caches the pinned Ubuntu amd64 base in SWR. On a cache miss it
pulls the identical manifest from a configurable regional mirror and checks its
config/image digest before publishing. The runtime tools image is cached by its
Dockerfile/bootstrap recipe; all final image inputs use SWR digest references.

## Build page logs and artifact summary

Every stage streams stdout/stderr to the Buildkite job log and retains the same
output as `out/buildkite/logs/step-<stage>.log`. Compiler and image-build output
is grouped by phase. `pipefail` preserves command failures through `tee`.
Toolchain setup stays in the current shell so exported cache paths reach builds.

Package and Full stages update the `adx-build-summary` annotation and upload
their Markdown/JSON summaries. The package summary links the build manifest as
well as the release and backend artifacts. The SDK pipeline publishes its candidate,
JUnit and install-smoke evidence as independent artifacts. Full summaries link
image provenance, result JSON and JUnit, record actual Pod/host placement and
distinguish same-host runs.
Failures still publish a summary and retain their original exit status.

## OBS artifact publication

The base publication jobs publish final artifacts by default. Set
`ADX_OBS_UPLOAD=0` to disable this publication for a build.
The local release archive, package manifest, build manifest, admin candidate and
sandboxd backend bundle are verified before upload. No product binary is rebuilt.

Workers read `AK` and `SK` from the `obs-credentials` Secret into
`OBS_ACCESS_KEY_ID` and `OBS_SECRET_ACCESS_KEY`. The secret is optional at Pod
creation so Buildkite-only builds can run; selecting OBS without credentials fails
explicitly. Credentials are never passed on argv or written to artifacts.
`ADX_OBS_BUCKET` and `ADX_OBS_ENDPOINT` override the documented defaults.
The base and Environment SDK pipeline bootstraps explicitly select the `agent-dx`
bucket in `cn-southwest-2`. Published `adx/daily/` and `adx/release/` objects allow
anonymous downloads; `adx/ci/` intermediate objects require authentication.

The default channel is `daily`:

```text
adx/daily/<UTC timestamp>-<commit12>/linux/amd64/<artifact>
```

Set `ADX_OBS_UPLOAD_CHANNEL=release` and either `ADX_RELEASE_VERSION` or a
Buildkite tag to publish under:

```text
adx/release/<version>/linux/amd64/<artifact>
```

### Master nightly schedule

`.buildkite/master-nightly.json` defines a native Buildkite schedule for master
HEAD at 02:00 Asia/Shanghai every day. It builds Linux AMD64 and ARM64 with AFS
and uses `ADX_OBS_UPLOAD_CHANNEL=nightly`. Create the schedule through the
pipeline schedules API after this configuration is merged into master, then
enable it; the checked-in definition starts disabled for that setup step.
Buildkite may start scheduled builds within ten minutes of the configured time.

Nightly uploads overwrite a bounded set of objects under:

```text
https://agent-dx.obs.cn-southwest-2.myhuaweicloud.com/adx/daily/master/linux/amd64/
https://agent-dx.obs.cn-southwest-2.myhuaweicloud.com/adx/daily/master/linux/arm64/
```

Each directory contains `adx-release.tar.gz`, `adx-execd.tar.gz`, their SHA256
files, `release-manifest.json`, `build-manifest.json`, and `manifest.json`.
`adx-extras.tar.gz` and its SHA256 file contain the SDK, adxadmin candidates and
optional runtime artifacts with their original versioned filenames. This keeps
the public object set bounded when package versions or runtime commits change.
The final `manifest.json` records the actual commit, timestamp, build ID and
SHA256 values and is uploaded after all artifacts. Consumers should verify
those hashes and retry if a download overlaps publication; updating several
objects is not an atomic operation. These URLs track the current nightly
publication and do not identify a permanent release.

Nightly selects `ADX_ARTIFACT_TRANSPORT=obs`: component and assembled archives
use OBS staging with the 3-day retention rule above. Both architecture flows
retain small manifests, candidates and diagnostics on Buildkite; assembly and
publication do not upload duplicate release/backend/Execd/runtime archives to
Buildkite's S3 storage. Staged objects require the existing OBS credentials;
the x86 release summary links to the final artifact index once publication
finishes, and that index links to the published OBS artifacts.
Explicit `buildkite` transport still uploads the required x86 archives inside
the command, so an upload error fails assembly before a successful summary.
The uploader checks bucket versioning before writing: disabled
or suspended versioning permits replacement; enabled versioning or a failed
versioning query stops publication. It does not change bucket settings or
remove existing objects or historical versions. OBS lifecycle handles temporary
staging expiration; final nightly files continue to overwrite the bounded set.
The CI OBS identity needs `GetBucketVersioning` permission for this check in
addition to its artifact upload permissions.

Each upload publishes `manifest.json` with the source commit, Buildkite build
ID, object URL, size and SHA256 for every file. The uploader reads object
metadata back and rejects an absent object or a size mismatch. The same manifest
and a compact `urls.txt` are retained under `out/buildkite/obs/`; the manifest
URL is also stored as Buildkite metadata `obs-manifest-url`.
The following `artifact-manifest` step validates the manifest's commit and
Buildkite build ID before generating `out/buildkite/index.html`. Its HTML is a
Buildkite artifact, with OBS links for each file and the manifest itself.

The base pipeline uploads the release archive, release manifest and verified
runc Runtime Pack. The SDK pipeline's `sdk-obs` step separately verifies and
uploads its wheel, sdist and `sdk-candidate.json`. The standalone SDK pipeline
still requires `ADX_OBS_UPLOAD=1`. Neither upload result is a Full deployment
acceptance verdict; Full consumes the two exact Buildkite build UUIDs.

## Firecracker checkpoint profile

`ADX_E2E_CHECKPOINT=1` adds the independent `platform-fc-e2e` job. It requires a
checksummed native Firecracker kit and an explicitly selected KVM-capable target
worker. The image step combines that kit with the same verified ADX release;
the test step runs the public SDK checkpoint, snapshot and node-fault cases inside
an isolated Kubernetes Pod and publishes deployment, per-case, JUnit and cleanup
evidence. See [runtime kit and invocation](../build/e2e/firecracker/README.md).
The existing basic E2E result alone does not count as this profile passing.

Component log-collection acceptance reuses the Ingress/Relay metrics endpoints
and receives structured component logs through a real OpenTelemetry Collector.
The stop group covers backend HTTP 503 responses, file rotation, and Collector
restart. It prints `[METRICS PASS]` / `[COLLECTION PASS]` and saves
`gateway-metrics-node*.json`, `collection-node*.json`, `collected-logs.jsonl`,
and `collector-process.log`. See the [log-collection contract](../docs/testing/log-collection.md)
for deployment and guarantee boundaries. Trace acceptance prints `[TRACE PASS]`,
saves `traces-node*.json` and `collected-traces.jsonl`, and checks the complete
creation chain and parent-child relationships in the Environment queue. See
[distributed tracing](../docs/testing/distributed-traces.md) for configuration.

### Collector image synchronization

Set `ADX_COLLECTOR_SYNC_ONLY=1` to trigger the independent `collector-sync` step,
skipping compilation, product images, and Kubernetes acceptance. It reuses the
existing SWR Secret to mirror the Linux AMD64 manifest pinned by
`build/observability/source.json` into `ADX_E2E_IMAGE_REPOSITORY`. GHCR is the
default source; `ADX_COLLECTOR_SYNC_SOURCE` selects another repository while
preserving the digest.

The step logs download, push, and pull-back verification against the original
digest. Artifacts under `out/buildkite/collector-sync/` include `result.json`
and the image reference. Update the regular build's default Collector reference
only after synchronization succeeds. A successful synchronization step does
not establish Kubernetes acceptance.

Regular image builds default to `ci_image` in `source.json`: the digest-pinned
Linux AMD64 image in the cn-southwest-2 SWR registry, whose push and pull-back
verification was recorded in [Buildkite #20](https://buildkite.com/agent-dx/agent-dx/builds/20).
`ADX_COLLECTOR_IMAGE` overrides the complete reference. `ADX_COLLECTOR_MIRROR`
selects a mirror hosting the upstream multi-architecture index. Local builds
still default to the upstream multi-architecture image.

The OBS backend pin selects an archive for the target architecture. A download
or verification failure fails assembly; CI does not switch sources or rebuild
sandboxd. ADX product components are built from the selected commit on every run.

The basic acceptance driver also runs an independent `local-first` case: restart API Server with `create_mode=local_first`, verify concurrent public SDK creation, real commands and deletion, require confirmed-claim evidence, then restore central mode. The default `k8s-basic` profile contains five bounded cases. The eleven-case `full` and local `standalone` profiles carry installed-SDK `data-plane`, `lifecycle` and fault/restart/stop coverage. [Buildkite #30](https://buildkite.com/agent-dx/agent-dx/builds/30) passed the previous eight-case OCI profile; the current profile split requires fresh formal evidence.

### Local runtime payload tools

The immutable Ubuntu 20.04 ADX build image provides erofs-utils 1.8.10 built
from pinned commit `51b5939b5f783221310d25146e6a2019ba8129b6`.
Both `mkfs.erofs` and `fsck.erofs` are required; the distribution's 1.0 package
lacks the checker. The runtime payload stays uncompressed and disables inline
data; the tools are build dependencies and are not included in the release.
EROFS deployments preflight the packaged payload through a read-only loop
mount. Listing `erofs` in `/proc/filesystems` alone is insufficient because
some worker kernels register the driver but reject block-backed mounts. The
Kubernetes acceptance profile uses the digest-pinned OCI EXECD image instead and
therefore checks bridge networking without requiring EROFS; standalone tests
continue to exercise the packaged EROFS source.

## Python dependency image

`ADX_PYTHON_IMAGE_SYNC_ONLY=1` selects the maintenance job that builds
`build/images/Dockerfile.python`. Its base image and SWR repository are recorded
in `build/images/python-environment.json`. The recipe downloads the pinned tools
and runtime dependencies from `python-requirements.txt` into an offline wheelhouse,
then verifies a clean, network-free installation before and after registry push.
The package and publish jobs use the verified digest recorded as `ci_image` in
that JSON. Update it and the pipeline pins together after rebuilding the image.

Pin every direct build and runtime dependency of the Environment SDK and
adxadmin in `python-requirements.txt`, even if another package also installs it.
The `source-gate` tests check these versions against both packages' `pyproject.toml`
requirements. In a Python environment with the builder's `build` and `PyYAML`
dependencies, run
`python3 -m unittest discover -s build/e2e/tests -p test_python_image.py`.

When the wheelhouse is present, `python-env.sh` checks its recipe against the
checkout and sets `PIP_NO_INDEX=1` and `PIP_FIND_LINKS`; a stale recipe fails with a
rebuild instruction. Package and install-smoke virtualenvs remain isolated.
The Docker runner mounts the same persistent pip directory that it passes as
`PIP_CACHE_DIR`; `PIP_INDEX_URL`, `PIP_EXTRA_INDEX_URL` and `PIP_DEFAULT_TIMEOUT`
are forwarded when configured, for runs using an image without a wheelhouse.

E2E node-image SDK installation honors `PIP_INDEX_URL`, `PIP_EXTRA_INDEX_URL`
and `PIP_DEFAULT_TIMEOUT`, like the SDK package job. The image builder forwards
these settings through a temporary BuildKit secret, outside its build context;
index credentials are not stored in Docker build arguments or image layers.
When no overrides are set, the runtime base image keeps its pip configuration.

## AFS CI4 functional Full (validated candidate, MR130 pending merge)

With AFS ON, the normal Full profile keeps all eleven public groups and then requires
`afs-component-full` (the registered 24 functional cases) and `afs-sdk-full`
(OwnerFs/DFS, eight assertions each). Base L0 keeps the existing five component
cases and six SDK assertions per mode. Specials, performance, hour/day soak and
power-loss/HA are separate scopes. The candidate passed normal Full90 with public11 + component24 + SDK16; MR130 is still open.

The x86 AFS Base build freezes the `fuse_contract` test ELF using
Cargo `test --no-run`'s exact artifact record, strips debug sections and verifies four exact
selectors without running them. It publishes `out/buildkite/afs-contracts/*`
separately from the product component/package. Image preparation verifies the
source/target/product-binary/ELF/archive hashes, stages the ELF in
`/opt/adx/e2e/afs-contracts/`, and binds `afs-contracts.json` in the bundle.
Normal Full rejects missing/foreign assets before deployment. Old candidates
remain usable for explicit smoke diagnostics; a CI4 Full candidate must be built
with the new asset tooling. No product is rebuilt inside a test Pod.

Components use one M Pod for local kernel/two-mount contracts and M/A/B/C Pods
for cluster contracts; A/B must occupy different workers, while C may share a
worker but has its own Pod/mount identity. SDK Full adds old-FD namespace identity
and exact growth/truncation/EOF readback. Same-directory restart is process
recovery on emptyDir, not Pod/VM persistence. Full includes all mandatory smoke
assertions and normal cleanup; targeted success is not a complete Full result.

CI4 targets use `ADX_E2E_TARGET_CASE=afs-component-full` or `afs-sdk-full`;
AFS targets are not part of the existing public `ADX_E2E_TARGET_CASES` campaign.
Only the Full local M Pod binds `/sys/devices/virtual/bdi` writable. Cache probes
adjust and restore only their own FUSE mount's BDI, not a host disk or global
sysctl. Base resources are unchanged. Full86/87 failures are retained.
Base231 passed after two public Platform Redis
failures and unchanged retries; issue71 remains open. Targeted component Full89
passed all 24 cases and four exact kernel tests using the new frozen ELF.
Normal Full90 (harness27d6a65e, product4954413e/images231, no selectors/profile
bypass) passed public11 + component24 + SDK16, required receipts and normal
cleanup. The candidate is validated; upstream integration awaits MR130 review.
See the single `docs/testing/test-strategy.html` for dated evidence and scope.

## Pinned envd acquisition

The Execd component job downloads the pinned OBS source archive and verifies its
size, SHA-256 and selected source checksums before compiling. An explicit
`ADX_ENVD_SOURCE` checkout is verified without modification. Other callers can
still fetch the pinned Git revision using `build/e2b/build_envd.py`.

See the [single testing specification](../docs/testing/test-strategy.md) for
Base232 failures, the isolated diagnostics, and the fresh candidate acceptance
records. Diagnostic fetch success alone does not establish a verified build or
product acceptance.
