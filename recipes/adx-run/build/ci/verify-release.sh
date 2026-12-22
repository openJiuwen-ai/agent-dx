#!/usr/bin/env bash
set -euo pipefail

recipe_root=$(cd "$(dirname "$0")/../.." && pwd)
cd "${ADX_RUN_RELEASE_OUTPUT:-$recipe_root/out/release}"
[[ $(awk 'END { print NR }' SHA256SUMS) == 4 ]] || { echo "Expected exactly four release checksums" >&2; exit 1; }
for binary in adx-activator adx-run-ingress adx adx-agent-console; do
  test -x "bin/$binary" || { echo "Missing executable: bin/$binary" >&2; exit 1; }
  grep -Eq "^[0-9a-f]{64}  bin/$binary$" SHA256SUMS || { echo "Missing checksum: bin/$binary" >&2; exit 1; }
done
sha256sum -c SHA256SUMS
