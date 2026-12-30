#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"

target=${1:?musl target}
jobs=${2:?jobs}
output=${3:?output binary}
if [[ $target == aarch64-unknown-linux-musl ]]; then
  flags=(-C relocation-model=pic -C relro-level=full
         -C "linker=$root/build/runtime/execd-linker.sh" -C linker-flavor=gcc)
  cargo rustc --locked --release --target "$target" -j "$jobs" -p adx-execd --bin adx-execd -- "${flags[@]}"
else
  # x86_64-unknown-linux-musl already defaults to static PIE; keep its build unchanged.
  cargo build --locked --release --target "$target" -j "$jobs" -p adx-execd --bin adx-execd
fi
binary="$CARGO_TARGET_DIR/$target/release/adx-execd"
elf=$(LC_ALL=C readelf -hldW "$binary")
if ! grep -Eq 'Type:[[:space:]]+DYN' <<<"$elf" ||
   ! grep -q GNU_RELRO <<<"$elf" ||
   ! grep -q BIND_NOW <<<"$elf" ||
   ! grep -Eq 'Flags:.*PIE' <<<"$elf" ||
   grep -Eq 'INTERP|\(NEEDED\)' <<<"$elf"; then
  echo "Expected static PIE with RELRO and BIND_NOW and no dynamic loader for $target" >&2
  exit 1
fi
cp "$binary" "$output"
