#!/usr/bin/env bash
# Called by the native and component builders with their pinned rootfs inputs.
set -euo pipefail
umask 022
output=${1:?runtime output directory}
musl-gcc -Os -static -s -Wall -Wextra -Werror platform/runtime/execd/adx-init.c -o "$output/adx-init"
# Backends without directory bind support consume the same binaries as a read-only drive.
tree=$(mktemp -d)
trap 'rm -rf "$tree"' EXIT
chmod 0755 "$tree"
install -D -m 0755 "$output/adx-execd" "$tree/usr/local/bin/adx-execd"
if [[ -f ${2:-} ]]; then install -m 0755 "$2" "$tree/usr/local/bin/envd"; fi
mkfs.erofs -T 0 -U 00000000-0000-0000-0000-000000000000 -E noinline_data "$output/adx-bootstrap.img" "$tree"
fsck.erofs "$output/adx-bootstrap.img"
