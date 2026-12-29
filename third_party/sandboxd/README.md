# sandboxd protocol

- Repository: https://github.com/openJiuwen-ant/sandboxd
- Pinned backend bundle: `69e38e113025fd88722c758c70da8d9c6ab5015e`
- ADX builds this revision without downstream source patches. Rootfs defaults,
  bootstrap mounts and managed-file paths are adapted by the control plane to
  the published sandboxd protocol.
- Source path: `api/runtime/v1/sandbox-api.proto`
- License: Apache-2.0. The license is copied verbatim.

Adxlet generates its client from the additive protocol pinned in
`source.json.client_protocol` (inclusionAI/sandboxd at `60d51bea62e5`).
The client adds runsc digests to select a version at start, report it in status and metadata, and list installed versions. `upstream_sha256` identifies the original protocol and `sha256` covers this client copy. Publish a matching sandboxd and gVisor through the runtime build before deploying the new chart. Keep historical gVisor bundles in `runsc-history.json` for existing checkpoints.

The client also reads `RuntimeInfo.checkpoint_input_policy` to negotiate the [capture dependency contract](../../docs/testing/snapshot-storage.md). An older inventory cannot opt a snapshot into deferred reclamation. Drain older dual-view executions before deploying the new contract.
An advertised `RuntimeInfo.supports_host_path_creation` delegates Local bind
creation on start and restore. Older servers keep the Adxlet leaf-only path.
See [worker storage setup](../../docs/deployment/standalone.md#hostpath).
The top-level revision and files still verify the existing backend bundle.
That bundle supports ordinary ACLs, not selective delivery. For Access,
use a sandboxd build supporting the requested runtime and backend, enable network ACLs, and set
`selective_egress_port` to the Relay listener port. Only runtimes reporting
`selective_egress_v1` can accept Access. Drop the separate client pin when
the corresponding backend bundles are published.

## CI binary bundle

[`artifacts.json`](artifacts.json) pins OBS bundles for
`x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, using the same sandboxd
repository and revision as `source.json`. The same manifest's `gvisor` section records the
source repository, commit, optional upstream release tag, OBS URLs, sizes, SHA256 and SHA512 for both architectures.
The [independent runtime pipeline](../../.buildkite/README.md#independent-runtime-releases)
generates an updated manifest for review without changing the other component's
pins when only one is selected.
The archive contains sandboxd, sbox, runc, runc-shim, sandbox-logger, redis-cli
and their backend manifest. It contains no ADX platform or Execd binaries.

The AMD64 and ARM64 bundles are built with Go 1.25.5 against Ubuntu 20.04 glibc 2.31, with libseccomp 2.5.5 linked statically. Both architectures are loader-tested on glibc 2.31; no backend executable requires a newer GLIBC symbol version. Firecracker uses
`mount_setattr` for recursive virtiofs export protection, requiring Linux 5.12
or a kernel with that feature backported. An available `/dev/kvm` alone does
not establish host compatibility.

`build/e2e/download_backend.py` checks the archive byte count and SHA256, then
validates the pinned sandboxd revision, declared target, complete file set,
per-file SHA256 and each executable's ELF machine. It rejects unsafe or duplicate
tar entries and installs the directory only after verification. Download or
verification failure stops package assembly.

Both bundles use the clean pinned sandboxd revision and the four Make targets in
`build/e2e/build_backend.py`, with the pinned runc and Redis 7.2.5 CLI. Updating this dependency requires matching source
and verified archive pins. To include the backend in the ADX release, build with
`ADX_WITH_SANDBOXD=1 make platform-release`. This adds the backend to
`runtime/sandboxd/`, includes the complete architecture-pinned AKernel gVisor `release-20261012.0-akernel.4` bundles (runsc, containerd shim, and adjacent `gvisor-bin` helpers),
and ships the systemd unit and example configuration described
in the [standalone deployment guide](../../docs/deployment/standalone.md#使用随包的-sandboxd).

For native cleanup qualification, point `ADX_SANDBOXD_TEST_SOCKET` at a dedicated,
empty backend and set `ADX_SANDBOXD_TEST_IMAGE` to a reachable image. Optional
`ADX_SANDBOXD_TEST_RUNTIME` selects runsc instead of runc;
`ADX_SANDBOXD_TEST_ROOTFS` selects a backend-local rootfs. Run
`cargo test -p adxlet --test sandboxd_main_reconciliation -- --ignored --nocapture`.
The fixture injects lost responses and late delivery through a gRPC proxy,
reconstructs the node/driver to lose caller state, verifies periodic reclamation
and preservation of an unrelated sandbox, then checks an empty backend.
