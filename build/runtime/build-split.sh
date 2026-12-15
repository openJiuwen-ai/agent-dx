#!/usr/bin/env bash
# Called by the native and component builders with their pinned rootfs inputs.
set -euo pipefail
output=${1:?runtime output directory}
shift
musl-gcc -Os -static -s -Wall -Wextra -Werror platform/runtime/execd/adx-init.c -o "$output/adx-init"
"${PYTHON:-python3}" build/runtime/rootfs.py "$@" --split-execd --output "$output/adx-split-rootfs.img"
