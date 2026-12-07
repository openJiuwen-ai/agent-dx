#!/usr/bin/env bash
set -euo pipefail

recipe_root=$(cd "$(dirname "$0")/.." && pwd)

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$recipe_root/target}"
export CARGO_TARGET_DIR
JOBS=${JOBS:-2}
OUTPUT=${ADX_RUN_RELEASE_OUTPUT:-$recipe_root/out/release}

rm -rf "$OUTPUT"
mkdir -p "$OUTPUT/bin"

echo "--- Build adx-run recipe binaries"
cargo build --locked --manifest-path "$recipe_root/Cargo.toml" --target-dir "$CARGO_TARGET_DIR" --release -j "$JOBS" \
  -p adx-activator --bin adx-activator \
  -p adx-agent-gateway --bin adx-run-ingress \
  -p adx-cli --bin adx

target_release="$CARGO_TARGET_DIR/release"
for binary in adx-activator adx-run-ingress adx; do
  cp "$target_release/$binary" "$OUTPUT/bin/$binary"
  chmod 0755 "$OUTPUT/bin/$binary"
done

(
  cd "$OUTPUT"
  sha256sum bin/adx-activator bin/adx-run-ingress bin/adx > SHA256SUMS
)
echo "adx-run release assembled at $OUTPUT"
