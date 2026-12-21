#!/usr/bin/env bash
set -euo pipefail

recipe_root=$(cd "$(dirname "$0")/.." && pwd)

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$recipe_root/target}"
export CARGO_TARGET_DIR
JOBS=${JOBS:-2}
OUTPUT=${ADX_RUN_RELEASE_OUTPUT:-$recipe_root/out/release}

# Accept empty or previously assembled release directories only. Never remove an output tree.
binaries=(adx-activator adx-run-ingress adx adx-agent-console)
refuse_output() { printf 'Use a dedicated release directory: %s\n' "$OUTPUT" >&2; exit 1; }
[[ ! -L $OUTPUT ]] || refuse_output
mkdir -p -- "$OUTPUT"
OUTPUT=$(cd -- "$OUTPUT" && pwd -P)
[[ $OUTPUT != / && $OUTPUT != "$recipe_root" && $OUTPUT != "${HOME:-}" ]] || refuse_output
shopt -s nullglob dotglob
for entry in "$OUTPUT"/* "$OUTPUT"/bin/*; do
  [[ ! -L $entry ]] || refuse_output
  case "$entry" in
    "$OUTPUT"/bin) [[ -d $entry ]] || refuse_output ;;
    "$OUTPUT"/.stage.????????)
      # A killed or concurrent build may own this directory. Never reuse or delete it.
      [[ -d $entry && ${entry##*/} =~ ^\.stage\.[a-zA-Z0-9]{8}$ ]] || refuse_output
      for partial in "$entry"/*; do
        [[ -f $partial && ! -L $partial ]] || refuse_output
        case "${partial##*/}" in
          adx|adx-activator|adx-run-ingress|adx-agent-console|SHA256SUMS) ;;
          *) refuse_output ;;
        esac
      done ;;
    "$OUTPUT"/SHA256SUMS|"$OUTPUT"/bin/adx|"$OUTPUT"/bin/adx-activator|"$OUTPUT"/bin/adx-run-ingress|"$OUTPUT"/bin/adx-agent-console)
      [[ -f $entry ]] || refuse_output ;;
    *) refuse_output ;;
  esac
done
shopt -u nullglob dotglob

# CI can invoke this script directly. Rebuild the embedded assets even with a cached dist/.
make -C "$recipe_root" -B console-frontend


echo "--- Build adx-run recipe binaries"
cargo build --locked --manifest-path "$recipe_root/Cargo.toml" --target-dir "$CARGO_TARGET_DIR" --release -j "$JOBS" \
  -p adx-activator --bin adx-activator \
  -p adx-agent-gateway --bin adx-run-ingress \
  -p adx-cli --bin adx \
  -p adx-agent-console --bin adx-agent-console

target_release="$CARGO_TARGET_DIR/release"
mkdir -p "$OUTPUT/bin"
stage=$(mktemp -d "$OUTPUT/.stage.XXXXXXXX")
trap 'rm -f -- "$stage"/{adx,adx-run-ingress,adx-activator,adx-agent-console,SHA256SUMS}; rmdir "$stage"' EXIT
for binary in "${binaries[@]}"; do
  install -m 0755 "$target_release/$binary" "$stage/$binary"
done
for binary in "${binaries[@]}"; do
  mv -T "$stage/$binary" "$OUTPUT/bin/$binary"
done
(
  cd "$OUTPUT"
  sha256sum "${binaries[@]/#/bin/}" > "$stage/SHA256SUMS"
  mv -T "$stage/SHA256SUMS" SHA256SUMS
)
echo "adx-run release assembled at $OUTPUT"
