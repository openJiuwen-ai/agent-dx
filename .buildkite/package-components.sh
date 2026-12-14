#!/usr/bin/env bash
set -euo pipefail

for legacy_flag in ADX_WITH_DFS ADX_DFS_ALL_FEATURES; do
  if [[ ${!legacy_flag+x} ]]; then
    echo "$legacy_flag was replaced by ${legacy_flag/DFS/AFS}; update the caller" >&2
    exit 2
  fi
done

: "${BUILDKITE_COMMIT:?Buildkite revision required}"
[[ -z $(git status --porcelain) ]] || { echo 'clean checkout required'; exit 1; }
[[ $(git rev-parse HEAD) == "$BUILDKITE_COMMIT" ]]

source .buildkite/build-architecture.sh
export ADX_RELEASE_OUTPUT="$PWD/out/buildkite/package"
ADX_WITH_AFS=${ADX_WITH_AFS:-0}
case "$ADX_WITH_AFS" in
  0|1) ;;
  *) echo 'ADX_WITH_AFS must be 0 or 1' >&2; exit 2 ;;
esac
components=(platform gateway execd)
package_args=()
if [[ "$ADX_WITH_AFS" == "1" ]]; then
  components+=(afs)
  package_args+=(--with-afs)
fi
source .buildkite/bootstrap-build.sh
rm -rf "$ADX_RELEASE_OUTPUT" out/buildkite/backend
if [[ ${ADX_COMPONENT_LOCAL:-0} != 1 ]]; then rm -rf out/buildkite/components; fi
if [[ ${ADX_CANDIDATE_LOCAL:-0} != 1 ]]; then rm -rf out/buildkite/sdk out/buildkite/admin; fi
mkdir -p out/buildkite/logs out/buildkite/sdk out/buildkite/components

echo "--- :arrow_down: Download and verify component artifacts"
download_component() {
  local component=$1
  bash .buildkite/component-transfer.sh download "$component"
}
pids=()
if [[ ${ADX_COMPONENT_LOCAL:-0} != 1 ]]; then
  for component in "${components[@]}"; do
    download_component "$component" &
    pids+=("$!")
  done
  for pid in "${pids[@]}"; do
    wait "$pid"
  done
fi
for component in "${components[@]}"; do
  mkdir "out/buildkite/components/$component"
  tar -xzf "out/buildkite/components/$component.tar.gz" \
    -C "out/buildkite/components/$component"
  python3 build/release/component.py verify \
    --component "$component" \
    --directory "out/buildkite/components/$component" \
    --commit "$BUILDKITE_COMMIT" \
    --target "$ADX_RELEASE_TARGET"
  find "out/buildkite/components/$component" -maxdepth 1 -type f \
    ! -name manifest.json -exec chmod 0755 {} \;
  if [[ $component == execd ]]; then
    cp "out/buildkite/components/$component.tar.gz" out/buildkite/adx-execd.tar.gz
    (cd out/buildkite && sha256sum adx-execd.tar.gz > adx-execd.tar.gz.sha256)
  fi
  rm "out/buildkite/components/$component.tar.gz"
done

stage=$(mktemp -d "${TMPDIR:-/tmp}/adx-components.XXXXXX")
trap 'rm -rf "$stage"' EXIT
for component in "${components[@]}"; do
  find "out/buildkite/components/$component" -maxdepth 1 -type f \
    ! -name manifest.json -exec cp {} "$stage/" \;
done

python3 build/release/component.py rootfs-metadata \
  --directory out/buildkite/components/execd --output "$stage/adx-runtime-rootfs.json"

# Compose the standalone mount from the verified guest binaries without
# repacking the full rootfs or changing the reusable Execd component archive.
bootstrap_args=(--binary "$stage/adx-execd" --output-dir "$stage" --target "$ADX_RELEASE_TARGET")
if [[ -f "$stage/envd-manifest.json" ]]; then
  dump.erofs --cat --path=/usr/local/bin/envd "$stage/adx-runtime-rootfs.img" > "$stage/bootstrap-envd"
  bootstrap_args+=(--envd-binary "$stage/bootstrap-envd")
fi
python3 build/runtime/bootstrap.py "${bootstrap_args[@]}"

echo "--- :python: Consume tested Environment SDK candidate"
if [[ ${ADX_CANDIDATE_LOCAL:-0} != 1 ]]; then
  buildkite-agent artifact download 'out/buildkite/sdk/*' . --step sdk-package
fi
python3 build/sdk/candidate.py --verify --directory out/buildkite/sdk
python3 - <<'CHECK'
import json, os
from pathlib import Path
candidate = json.loads(Path('out/buildkite/sdk/sdk-candidate.json').read_text())
if candidate['commit'] != os.environ['BUILDKITE_COMMIT'] or candidate['build_id'] != os.environ['BUILDKITE_BUILD_ID']:
    raise SystemExit('SDK candidate belongs to another build')
CHECK
wheel=(out/buildkite/sdk/adx_environment-*.whl)
[[ ${#wheel[@]} == 1 && -f ${wheel[0]} ]]

echo "--- :package: Assemble unified ADX release"
python3 build/release/package.py assemble \
  --binary-dir "$stage" \
  --redis "$ADX_REDIS_SERVER" \
  --redis-cli "$ADX_REDIS_CLI" \
  --wheel "${wheel[0]}" \
  --target "$ADX_RELEASE_TARGET" \
  --profile release \
  --output "$ADX_RELEASE_OUTPUT" \
  "${package_args[@]}"
python3 build/release/package.py verify "$ADX_RELEASE_OUTPUT"
case "$ADX_BUILD_ARCH" in
  amd64) machine='Advanced Micro Devices X86-64' ;;
  arm64) machine='AArch64' ;;
esac
for binary in "$ADX_RELEASE_OUTPUT"/bin/* "$ADX_RELEASE_OUTPUT"/runtime/adx-execd; do
  readelf -h "$binary" | grep -F "$machine"
done
! readelf -l "$ADX_RELEASE_OUTPUT/runtime/adx-execd" | grep -F INTERP
fsck.erofs "$ADX_RELEASE_OUTPUT/runtime/adx-runtime-rootfs.img"
case "${ADX_PACKAGE_TESTS:-1}" in
  1)
    echo "--- Install release in an isolated prefix"
    install_root=$(mktemp -d "$stage/install.XXXXXX")
    bash "$ADX_RELEASE_OUTPUT/install.sh" --prefix "$install_root/adx" --bin-dir "$install_root/bin"
    "$install_root/bin/adxctl" --help > out/buildkite/logs/install-smoke.log
    "$install_root/adx/current/bin/adx-inspect" --help >> out/buildkite/logs/install-smoke.log
    ;;
  0) ;;
  *) echo 'ADX_PACKAGE_TESTS must be 0 or 1' >&2; exit 2 ;;
esac
tar -czf out/buildkite/adx-release.tar.gz -C "$ADX_RELEASE_OUTPUT" .
(cd out/buildkite && sha256sum adx-release.tar.gz > adx-release.tar.gz.sha256)
cp "$ADX_RELEASE_OUTPUT/manifest.json" out/buildkite/release-manifest.json


backend_args=()
if [[ ${ADX_EXTERNAL_BACKEND:-1} == 1 ]]; then
  echo "--- :package: Verify pinned sandboxd backend artifacts"
  python3 build/e2e/download_backend.py \
    --directory out/buildkite/backend \
    --target "$ADX_RELEASE_TARGET" \
    2>&1 | tee out/buildkite/logs/backend.log
  tar -czf out/buildkite/backend.tar.gz -C out/buildkite/backend .
  backend_args=(--backend-manifest out/buildkite/backend/manifest.json --backend-archive out/buildkite/backend.tar.gz)
fi

wheel=(out/buildkite/sdk/adx_environment-*.whl)
[[ ${#wheel[@]} == 1 && -f ${wheel[0]} ]]
python3 build/release/component.py aggregate \
  --component-root out/buildkite/components \
  --commit "$BUILDKITE_COMMIT" \
  --target "$ADX_RELEASE_TARGET" \
  --package-manifest out/buildkite/release-manifest.json \
  --release-archive out/buildkite/adx-release.tar.gz \
  --wheel "${wheel[0]}" \
  "${backend_args[@]}" \
  --output out/buildkite/build-manifest.json \
  "${package_args[@]}"

# adxadmin is an independent Python artifact produced by this base build.
if [[ ${ADX_CANDIDATE_LOCAL:-0} != 1 ]]; then
  buildkite-agent artifact download 'out/buildkite/admin/*' . --step admin-package
fi
python3 build/admin/candidate.py --verify --directory out/buildkite/admin
python3 - <<'CHECK'
import json, os
from pathlib import Path
candidate = json.loads(Path('out/buildkite/admin/admin-candidate.json').read_text())
assert candidate['commit'] == os.environ['BUILDKITE_COMMIT'], 'admin commit mismatch'
assert candidate['build_id'] == os.environ['BUILDKITE_BUILD_ID'], 'admin build mismatch'
CHECK

# Upload these local bytes; never re-download the assembled archives.
if [[ ${ADX_DEFER_PUBLICATION:-0} != 1 ]]; then bash .buildkite/upload-obs.sh; fi

if [[ ${ADX_COMPONENT_LOCAL:-0} != 1 && ${ADX_ARTIFACT_TRANSPORT:-obs} == obs ]]; then
  source .buildkite/obs-python.sh
  release_group=release
  if [[ $ADX_BUILD_ARCH == arm64 ]]; then release_group=release-arm64; fi
  release_files=(out/buildkite/adx-release.tar.gz out/buildkite/adx-release.tar.gz.sha256 out/buildkite/build-manifest.json)
  if [[ ${#backend_args[@]} != 0 ]]; then release_files+=(out/buildkite/backend.tar.gz); fi
  "$OBS_PYTHON" build/release/ci_transfer.py upload "$release_group" "${release_files[@]}"
elif [[ ${ADX_COMPONENT_LOCAL:-0} != 1 && $ADX_BUILD_ARCH == amd64 ]]; then
  # Required archives belong to the command result, before publishing a successful summary.
  buildkite_archives=(out/buildkite/adx-release.tar.gz out/buildkite/adx-execd.tar.gz)
  if [[ ${#backend_args[@]} != 0 ]]; then buildkite_archives+=(out/buildkite/backend.tar.gz); fi
  buildkite-agent artifact upload "$(IFS=';'; printf '%s' "${buildkite_archives[*]}")"
fi
