#!/usr/bin/env bash
# Split only the Buildkite handoff; final OBS archives keep their original format.
set -euo pipefail
action=${1:?pack or restore}
root=${2:?archive directory}
case "$action" in
  pack)
    rm -rf "$root/transfer"
    mkdir -p "$root/transfer"
    for archive in adx-release.tar.gz adx-execd.tar.gz; do
      split -b 8m -d -a 6 "$root/$archive" "$root/transfer/$archive.part-"
    done
    ;;
  restore)
    for archive in adx-release.tar.gz adx-execd.tar.gz; do
      cat "$root/transfer/$archive.part-"* > "$root/$archive"
    done
    (cd "$root" && sha256sum --check adx-release.tar.gz.sha256 adx-execd.tar.gz.sha256)
    ;;
  *) echo 'expected pack or restore' >&2; exit 2 ;;
esac
