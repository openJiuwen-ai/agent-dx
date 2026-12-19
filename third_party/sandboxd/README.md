# sandboxd protocol

- Repository: https://github.com/openJiuwen-ant/sandboxd
- Pinned `adx-develop` head: `69e38e113025fd88722c758c70da8d9c6ab5015e`
- ADX builds this revision without downstream source patches. Rootfs defaults,
  bootstrap mounts and managed-file paths are adapted by the control plane to
  the published sandboxd protocol.
- Source path: `api/runtime/v1/sandbox-api.proto`
- License Apache-2.0. The client adds optional runsc digests to Start, runtime discovery and sandbox metadata/status. The upstream and local protocol hashes are recorded separately in the manifest.
- Multi-version deployment requires the matching sandboxd extension. The Linux amd64 and arm64 release pin includes this extension. The CI backend remains unchanged.

The pinned protocol supplies `StartResponse.sandbox_ip` as field 4 and the
Checkpoint RPC. Unknown Start outcomes converge through periodic inventory
and physical-ID Delete, including instances that appear after an empty scan. Adxlet generates its sandboxd client from this file.
The E2E build and its OBS bundles use this same revision.

## CI binary bundle

[`artifacts.json`](artifacts.json) pins OBS bundles for
`x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, using the same sandboxd
revision as `source.json`.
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

## Platform release

`ADX_WITH_SANDBOXD=1 make platform-release` includes the backend under
`runtime/sandboxd/` alongside runsc, the containerd shim and all gVisor helpers.
The [gVisor download pins](../../build/release/download_runsc.py) depend on the
target architecture.

- Linux amd64 and arm64 bundle [sandboxd #134](https://github.com/inclusionAI/sandboxd/pull/134)
  plus the [runsc history patch](https://gitcode.com/zhouyuhw/agent-dx/releases/download/adx-node-runsc-history-amd64.1/runsc-history.patch)
  with [gVisor demand-restore.2](https://github.com/openJiuwen-ant/gvisor/commit/e1f0bf5d9171d6cf8867bbb73bbce35c492c3c3f).
  The [release pin](release.json) records the source and verified
  archives for both architectures. The package carries it as
  `third_party/sandboxd/source.json`.
- Historical runtimes remain available for restoring existing checkpoints:
  Linux amd64 includes AKernel `akernel.3` and `akernel.4`, and Linux arm64
  includes AKernel `akernel.4`. Retain the required binaries and matching
  EROFS files during upgrades and use the matching architecture history values
  file.

The base client protocol and the OBS bundles used by CI remain pinned
to the revision at the top of this page. Installation instructions are in
the [standalone deployment guide](../../docs/deployment/standalone.md#使用随包的-sandboxd).

For native cleanup qualification, point `ADX_SANDBOXD_TEST_SOCKET` at a dedicated,
empty backend and set `ADX_SANDBOXD_TEST_IMAGE` to a reachable image. Optional
`ADX_SANDBOXD_TEST_RUNTIME` selects runsc instead of runc;
`ADX_SANDBOXD_TEST_ROOTFS` selects a backend-local rootfs. Run
`cargo test -p adxlet --test sandboxd_main_reconciliation -- --ignored --nocapture`.
The fixture injects lost responses and late delivery through a gRPC proxy,
reconstructs the node/driver to lose caller state, verifies periodic reclamation
and preservation of an unrelated sandbox, then checks an empty backend.
