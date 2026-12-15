#!/usr/bin/env bash
set -euo pipefail

for legacy_flag in ADX_WITH_DFS ADX_DFS_ALL_FEATURES; do
  if [[ ${!legacy_flag+x} ]]; then
    echo "$legacy_flag was replaced by ${legacy_flag/DFS/AFS}; update the caller" >&2
    exit 2
  fi
done

component=${1:?component is required}
: "${BUILDKITE_COMMIT:?Buildkite revision required}"
[[ -z $(git status --porcelain) ]] || { echo 'clean checkout required'; exit 1; }
[[ $(git rev-parse HEAD) == "$BUILDKITE_COMMIT" ]]

source .buildkite/build-architecture.sh
ADX_WITH_AFS=${ADX_WITH_AFS:-0}
case "$ADX_WITH_AFS" in
  0|1) ;;
  *) echo 'ADX_WITH_AFS must be 0 or 1' >&2; exit 2 ;;
esac
source .buildkite/bootstrap-build.sh
host=$(rustc -vV | sed -n 's/^host: //p')
[[ $host == "$ADX_RELEASE_TARGET" ]] || { echo "builder target mismatch: $host" >&2; exit 1; }

output="out/buildkite/components/$component"
rm -rf "$output"
mkdir -p "$output"
jobs=${JOBS:-4}
component_args=()
rootfs_metadata=""
trap '[[ -z "$rootfs_metadata" ]] || rm -f "$rootfs_metadata"' EXIT

case "${ADX_COMPONENT_TESTS:-1}" in
  1) bash .buildkite/component-tests.sh "$component" ;;
  0) echo "Component tests disabled: $component" ;;
  *) echo 'ADX_COMPONENT_TESTS must be 0 or 1' >&2; exit 2 ;;
esac

case "$component" in
  platform)
    echo "--- :rust: Compile Platform"
    cargo build --locked --release -j "$jobs" \
      -p adx-deployment -p adx-coordinator -p adxlet --bins
    for binary in adxctl adx-inspect adx-coordinator adxlet; do
      cp "$CARGO_TARGET_DIR/release/$binary" "$output/$binary"
    done
    ;;
  gateway)
    echo "--- :rust: Compile Gateway"
    cargo build --locked --release -j "$jobs" \
      -p adx-apiserver --bin adx-apiserver
    cargo build --locked --release -j "$jobs" \
      -p data-plane-gateway --bin adx-ingress --bin adx-relay
    for binary in adx-apiserver adx-ingress adx-relay; do
      cp "$CARGO_TARGET_DIR/release/$binary" "$output/$binary"
    done
    ;;
  execd)
    echo "--- :rust: Compile static EXECD and runtime filesystem"
    musl_target=$ADX_MUSL_TARGET
    cargo build --locked --release --target "$musl_target" -j "$jobs" \
      -p adx-execd --bin adx-execd
    cp "$CARGO_TARGET_DIR/$musl_target/release/adx-execd" "$output/adx-execd"
    rootfs_args=(--binary "$output/adx-execd" --target "$ADX_RELEASE_TARGET")
    if [[ -n "${ADX_RUNTIME_ROOTFS_ARCHIVE:-}" ]]; then
      rootfs_args+=(--base-archive "$ADX_RUNTIME_ROOTFS_ARCHIVE")
    fi
    split_args=("${rootfs_args[@]}")
    reuse_url_var=ADX_ROOTFS_REUSE_URL_${ADX_BUILD_ARCH^^}
    reuse_sha256_var=ADX_ROOTFS_REUSE_SHA256_${ADX_BUILD_ARCH^^}
    reuse_url=${!reuse_url_var:-}
    reuse_sha256=${!reuse_sha256_var:-}
    if [[ ( -n $reuse_url || -n $reuse_sha256 ) && ( -z $reuse_url || -z $reuse_sha256 ) ]]; then
      echo "Ignoring incomplete EROFS reuse override; set $reuse_url_var and $reuse_sha256_var together" >&2
    fi
    obs_upload=${ADX_OBS_UPLOAD:-1}
    if [[ $ADX_BUILD_ARCH == arm64 ]]; then obs_upload=${ADX_ARM_OBS_UPLOAD:-$obs_upload}; fi
    if [[ -n $reuse_url && -n $reuse_sha256 ]]; then
      rootfs_args+=(--reuse-url "$reuse_url" --reuse-sha256 "$reuse_sha256")
    elif [[ $obs_upload == 1 && -n ${OBS_ACCESS_KEY_ID:-} && -n ${OBS_SECRET_ACCESS_KEY:-} ]]; then
      obs_python=${OBS_PYTHON:-/opt/buildtools/python3.9/bin/python3}
      if [[ ! -x $obs_python ]]; then obs_python=${PYTHON:-python3}; fi
      if ! candidate=$(timeout 20s "$obs_python" build/release/obs_upload.py rootfs-candidate --arch "$ADX_BUILD_ARCH"); then
        echo 'EROFS reuse candidate lookup failed; building a fresh image' >&2
      elif [[ -n $candidate ]]; then
        mapfile -t candidate_fields <<< "$candidate"
        if [[ ${#candidate_fields[@]} == 2 && -n ${candidate_fields[0]} && -n ${candidate_fields[1]} ]]; then
          rootfs_args+=(--reuse-url "${candidate_fields[0]}" --reuse-sha256 "${candidate_fields[1]}")
        else
          echo 'Invalid EROFS reuse candidate output; building a fresh image' >&2
        fi
      fi
    fi
    echo "--- :package: Build pinned envd"
    envd_args=(--output "$output/envd-build" --jobs "$jobs")
    if [[ -n "${ADX_ENVD_SOURCE:-}" ]]; then envd_args+=(--source "$ADX_ENVD_SOURCE"); else envd_args+=(--obs-source); fi
    python3 build/e2b/build_envd.py "${envd_args[@]}"
    cp "$output/envd-build/manifest.json" "$output/envd-manifest.json"
    cp "$output/envd-build/LICENSE" "$output/envd-LICENSE"
    rootfs_args+=(--envd-binary "$output/envd-build/envd")
    python3 build/runtime/rootfs.py "${rootfs_args[@]}" --output "$output/adx-runtime-rootfs.img"
    if [[ ${ADX_SPLIT_EXECD:-0} == 1 ]]; then
      bash build/runtime/build-split.sh "$output" "${split_args[@]}" --envd-binary "$output/envd-build/envd"
    fi
    rootfs_metadata=$(mktemp "${TMPDIR:-/tmp}/adx-rootfs-metadata.XXXXXX")
    mv "$output/adx-runtime-rootfs.json" "$rootfs_metadata"
    component_args+=(--rootfs-metadata "$rootfs_metadata")
    rm -rf "$output/envd-build"
    ;;
  afs)
    [[ "$ADX_WITH_AFS" == "1" ]] || { echo 'AFS component requires ADX_WITH_AFS=1' >&2; exit 2; }
    echo "--- :file_folder: Compile Agent FS (AFS)"
    cargo build --locked --release -j "$jobs" -p afs --bins
    for binary in afs-meta afs-node; do
      cp "$CARGO_TARGET_DIR/release/$binary" "$output/$binary"
    done
    if [[ $ADX_RELEASE_TARGET == x86_64-unknown-linux-gnu ]]; then
      echo '--- :package: Freeze FUSE contract test assets (not product payload)'
      rm -rf out/buildkite/afs-contracts
      python3 build/e2e/afs_contracts.py --commit "$BUILDKITE_COMMIT" --target "$ADX_RELEASE_TARGET" \
        --meta "$output/afs-meta" --node "$output/afs-node" --output out/buildkite/afs-contracts
    fi
    ;;
  *)
    echo "unknown build component: $component" >&2
    exit 2
    ;;
esac

python3 build/release/component.py create \
  --component "$component" \
  --directory "$output" \
  --commit "$BUILDKITE_COMMIT" \
  --target "$ADX_RELEASE_TARGET" "${component_args[@]}"
tar -czf "out/buildkite/components/$component.tar.gz" -C "$output" .

if [[ ${ADX_COMPONENT_LOCAL:-0} != 1 ]]; then
  bash .buildkite/component-transfer.sh upload "$component"
fi
