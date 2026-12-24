#!/usr/bin/env bash
set -euo pipefail
root=out/buildkite/runtime
if [[ ${ADX_RUNTIME_COMPONENT:-both} != gvisor ]]; then
  for arch in amd64 arm64; do
    buildkite-agent artifact download "$root/backend-*-linux-$arch.tar.gz" . --step "sandboxd-$arch"
  done
fi
if [[ ${ADX_RUNTIME_COMPONENT:-both} != sandboxd ]]; then
  for arch in amd64 arm64; do
    buildkite-agent artifact download "$root/*/gvisor-$arch.tar.bz2*" . --step "gvisor-$arch"
  done
fi
set --
if [[ ${ADX_OBS_UPLOAD:-0} == 1 ]]; then
  source .buildkite/obs-python.sh
  set -- --upload
fi
"${OBS_PYTHON:-python3}" build/release/runtime_publish.py --directory "$root" "$@"
