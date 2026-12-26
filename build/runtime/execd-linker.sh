#!/usr/bin/env bash
# Rust's aarch64 musl target can select crt1 even with PIC code.
# Static PIE must relocate itself before entering libc.
set -euo pipefail
args=()
startup=false
for arg in "$@"; do
  case "$arg" in
    */crt1.o|*/rcrt1.o)
      arg="${arg%/*}/rcrt1.o"
      [[ -f "$arg" ]] || arg=/usr/lib/aarch64-linux-musl/rcrt1.o
      [[ -f "$arg" ]] || { echo "Missing musl rcrt1.o" >&2; exit 1; }
      startup=true ;;
    -static|-no-pie|-pie|-static-pie) continue ;;
  esac
  args+=("$arg")
done
if [[ $startup != true ]]; then
  echo "Expected explicit musl startup object" >&2
  exit 1
fi
exec cc "${args[@]}" -static-pie
