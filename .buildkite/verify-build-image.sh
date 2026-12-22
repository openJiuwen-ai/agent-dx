#!/usr/bin/env bash
set -euo pipefail

source /etc/os-release
[[ $ID == ubuntu && $VERSION_ID == 20.04 ]]

for command in autoconf automake libtoolize pkg-config musl-gcc readelf curl busybox clang \
  rustc cargo rustup rustfmt clippy-driver go protoc protoc-gen-go protoc-gen-go-grpc \
  mkfs.erofs fsck.erofs redis-server redis-cli python3 strace make node npm; do
  command -v "$command" >/dev/null || { echo "missing build command: $command" >&2; exit 1; }
done

node --version | grep -Fx 'v22.24.0'
npm --version | grep -Fx '10.9.9'

pkg-config --exists libibverbs
# Use the same single include argument as bindgen in this image. Check the
# zoned-block ABI before a long all-feature build reaches libublk-rs-sys.
clang "$BINDGEN_EXTRA_CLANG_ARGS" -x c -fsyntax-only - <<'C'
#include <stddef.h>
#include <linux/blkzoned.h>
_Static_assert(sizeof(struct blk_zone) == 64, "blk_zone ABI size");
_Static_assert(offsetof(struct blk_zone, capacity) == 32, "blk_zone capacity ABI");
_Static_assert(sizeof(((struct blk_zone *)0)->reserved) == 24, "blk_zone Serde array size");
C

# Durability regression tests trace child syscalls and inject sync failures.
strace -qq -o /dev/null /bin/true

rustc --version | grep -F 'rustc 1.95.0 '
host=$(rustc -vV | sed -n 's/^host: //p')
case "$host" in
  x86_64-unknown-linux-gnu) arch=amd64 ;;
  aarch64-unknown-linux-gnu) arch=arm64 ;;
  *) echo "unsupported builder host: $host" >&2; exit 1 ;;
esac
go version | grep -F "go1.25.5 linux/$arch"
[[ $(go env GOROOT) == /usr/local/go ]]
rustup target list --installed | grep -Fx "${host%-gnu}-musl"
redis-server --version | grep -F 'v=7.2.5'
mkfs.erofs --version | grep -F '1.8.10'
fsck.erofs --version | grep -F '1.8.10'
python3 -c 'import build, yaml'
[[ $(python3 -c 'import sys; print(sys.prefix)') == /opt/adx-build-tools/python ]]
