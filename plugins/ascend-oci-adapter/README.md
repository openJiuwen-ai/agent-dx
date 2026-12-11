# ascend-oci-adapter

`ascend-oci-adapter` is a standalone Linux CLI for physical Ascend devices. It
uses MindCluster to discover devices and to produce OCI device, mount, and
environment candidates over a versioned JSON protocol.

The adapter does not own scheduling, resource leases, runtime lifecycle, or
deployment policy. Callers remain responsible for validating and applying the
returned OCI candidates.

## MindCluster dependency

ADX pins the official MindCluster `v26.2.0.beta.1` tag at commit
`2bd0a6e86d3c37925d3c000b0ff1ae59e8989456`. This is the first published
MindCluster tag that contains the `ascend-common/cdi` API used by the adapter.
The dependency is immutable, although the upstream tag is a beta release.
The submodule uses Ascend's GitCode mirror, whose tag resolves to the same
commit as the GitHub upstream. It has `update = none` so ordinary core
checkouts skip this optional dependency; the explicit `--checkout` below
initializes it when building the plugin.

## Build

The adapter requires Linux, CGO, and a C compiler. It loads the host's
`libdcmi.so` at runtime through `dlopen`.

```bash
# From the ADX repository root:
git submodule update --init --checkout --depth=1 third_party/mind-cluster
make ascend-adapter-build
```

`make ascend-adapter-build VERSION=v0.1.0` embeds the adapter version in the protocol response.

## CLI

```text
ascend-oci-adapter version  --output=json
ascend-oci-adapter discover --output=json
ascend-oci-adapter edits    --input=- --output=json
```

Requests are read from stdin and responses are written to stdout. Diagnostics
are written to stderr. MindCluster logs default to
`/var/log/ascend-oci-adapter/ascend-oci-adapter.log`; set the absolute path in
`ASCEND_OCI_ADAPTER_LOG_PATH` to override it.

Protocol schema 1 is preserved. The provider version identifies both the
adapter build and pinned MindCluster dependency, for example
`v0.1.0+mindcluster-v26.2.0.beta.1`.

For supported physical devices, `discover` reports the `device_node_id`
used in `/dev/davinciN`, separately from the scheduling and logical IDs.
Pass these discovered node IDs as `device_node_ids`, in the same order as
`logic_ids`. CDI uses the node IDs for the device paths, while the
visibility environment continues to use the logical IDs. Omitting
`device_node_ids` retains the original schema-v1 behavior for legacy callers.

## Release bundle

```bash
make ascend-adapter-release VERSION=v0.1.0
```

The bundle contains the standalone binary and the licenses required for
redistribution. Callers can pin a release asset and its generated SHA-256 file.

## ADX ownership and provenance

This optional plugin lives under `plugins/` and is invoked by sandboxd to
translate physical Ascend devices into OCI candidates. ADX owns
scheduling and node admission; sandboxd owns device leases, runtime lifecycle,
and validation/application of the candidates. The CLI name and schema remain
compatible with existing sandboxd callers. The Go module path is retained from
the source repository; it is an independently built executable, not a Rust
workspace dependency.

[Source provenance](source.json) records the imported adapter revision and
MindCluster submodule pin. Original copyright headers and [license](LICENSE)
are preserved. The standalone repository's GitHub workflows are replaced by
ADX's dedicated Buildkite `ascend-adapter-package` job, which runs
`make ascend-adapter-check` (format, unit tests, vet, build) on Linux without
NPU hardware, then builds and smoke-checks a release bundle. Plugin packaging
is disabled by default, including daily Base builds. Set `ADX_PLUGINS_ONLY=1`
on the `agent-dx` pipeline to load only plugin packaging. Download the `.tar.gz` and `.sha256` from the job's
Buildkite artifacts under `out/ascend-oci-adapter/dist/`. CI versions use
`devel+<commit>` with the first twelve characters of the checked-out commit,
independently of the ADX root `VERSION`. Use `VERSION=<plugin-version>` with the
manual release command to select a plugin release version.

Build output defaults to `out/ascend-oci-adapter/bin/ascend-oci-adapter`;
release archives and SHA-256 files go to `out/ascend-oci-adapter/dist/`.
`GOARCH` defaults to `amd64`. For native ARM64 Linux, pass `GOARCH=arm64`;
cross-compiling CGO also requires a matching `CC`. Release bundles preserve
the adapter and MindCluster licenses and MindCluster's third-party notice.
These optional artifacts are built separately from the ADX core release.

## sandboxd integration

Use a sandboxd build with [PR #39](https://github.com/inclusionAI/sandboxd/pull/39)
and its trusted read-only `configs/ascend/mounts.json` profile. Install the
binary and profile at root-owned paths and configure sandboxd, for example:

```toml
[plugin.xpu.ascend]
enabled = true
adapter = "/usr/local/libexec/adx/ascend-oci-adapter"
mount_profile = "/etc/adx/ascend/mounts.json"
```

The host also needs a compatible Ascend driver/DCMI library, CANN in the guest,
and sandboxd's runc runtime. ADX forwards allocated NPU IDs through
`StartRequest.xpu_allocations`; sandboxd invokes this adapter for discovery
and OCI edits. Sandboxd PR #39 currently admits physical Ascend 310P3
(`ascend310p3`) for runc; broader adapter discovery does not imply admission
of other models.

This source migration does not update ADX's sandboxd pin, install host drivers,
or qualify a new hardware/deployment combination. Unit tests and a successful
build do not prove physical NPU execution; that requires a separately pinned
ADX/sandboxd/adapter run on a supported host.
