#!/usr/bin/env bash
# Use the native release target without mounting Docker or any publishing credentials.
set -euo pipefail
arch=${1:?expected native architecture}
case "$arch:$(uname -m)" in
  amd64:x86_64)
    cross=arm64
    platform=x86_64
    bazel_arch=x86_64
    headers_sha=0100eea9fdf5cc925b9073b47684bba85b531657610e634be8bf90264a32b552
    digest=5b5bab2095065817d3416ca9a0678bd39c10c9ede432dbe8187bfe74de285160 ;;
  arm64:aarch64)
    cross=amd64
    platform=aarch64
    bazel_arch=arm64
    headers_sha=969bbddd6e39ba0bedc404a51c7800c134ee8fdcecc8a93b4513a73fde32f149
    digest=41ad5f9e833fcaee7398111343570cb155ca14985abb084b1f0ad2d29eaaec6d ;;
  *) echo "native Linux $arch worker required" >&2; exit 2 ;;
esac
revision=${ADX_GVISOR_REVISION:-$(python3 -c 'import json; print(json.load(open("third_party/sandboxd/artifacts.json"))["gvisor"]["revision"])')}
[[ $revision =~ ^[a-f0-9]{40}$ ]] || { echo 'Expected a full gVisor commit SHA' >&2; exit 2; }
out="$PWD/out/buildkite/runtime/$revision"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/home" "$out"
# The release target compiles two BPF objects with host clang. Supply only
# the pinned headers from libbpf-dev, without installing Debian libraries.
# arch_genrule builds systrap helpers for both CPUs even on a native worker.
# Install the missing toolchain inside this job only.
if ! command -v clang >/dev/null || ! command -v bzip2 >/dev/null ||
   ! command -v aarch64-linux-gnu-gcc >/dev/null || ! command -v x86_64-linux-gnu-gcc >/dev/null; then
  repo=ubuntu
  if [[ $arch == arm64 ]]; then repo=ubuntu-ports; fi
  for suite in focal focal-updates; do
    echo "deb https://mirrors.aliyun.com/$repo $suite main universe"
  done > "$work/build.list"
  apt_options=(-o "Dir::Etc::sourcelist=$work/build.list" -o Dir::Etc::sourceparts=-
    -o Acquire::Retries=3 -o Acquire::ForceIPv4=true -o Acquire::https::Timeout=30)
  apt-get "${apt_options[@]}" update
  DEBIAN_FRONTEND=noninteractive apt-get "${apt_options[@]}" install -y --no-install-recommends \
    clang bzip2 "crossbuild-essential-$cross"
fi
aarch64-linux-gnu-gcc -dumpmachine
x86_64-linux-gnu-gcc -dumpmachine
clang --version
curl -fsSL --proto '=https' --retry 3 --max-time 180 \
  "https://deb.debian.org/debian/pool/main/libb/libbpf/libbpf-dev_1.1.2-0+deb12u1_${arch}.deb" -o "$work/libbpf.deb"
echo "$headers_sha  $work/libbpf.deb" | sha256sum -c -
dpkg-deb -x "$work/libbpf.deb" "$work/headers"
include="$work/headers/usr/include"
test -s "$include/bpf/bpf_helpers.h"
PYTHONPATH=build/e2e python3 - "$work/source" "$revision" <<'PY'
from pathlib import Path
import sys
from build_backend import fetch_pinned_source
fetch_pinned_source(Path(sys.argv[1]), 'https://github.com/openJiuwen-ant/gvisor.git', sys.argv[2])
PY
cd "$work/source"
[[ $(git rev-parse HEAD) == "$revision" && -z $(git status --porcelain) ]]
echo "Building openJiuwen-ant/gvisor@$revision for $arch"
version=$(cat .bazelversion)
[[ $version == 8.8.1 ]] || { echo "Unpinned Bazel version $version" >&2; exit 1; }
curl --fail --location --proto '=https' --retry 3 --max-time 600 \
  "https://releases.bazel.build/$version/release/bazel-$version-linux-$bazel_arch" -o "$work/bazel"
echo "$digest  $work/bazel" | sha256sum -c -
chmod +x "$work/bazel"
# Bazel verifies the BCR integrity or module SHA256 after fetching public archives.
cat > "$work/downloads.cfg" <<'RULES'
rewrite (github\.com/[^/]+/[^/]+/(?:archive|releases/download)/.*) gh-proxy.com/https://$1
rewrite (github\.com/[^/]+/[^/]+/(?:archive|releases/download)/.*) $1
RULES
# Same optimized bz2 target as make release-tarball. Only this archive is shipped by ADX.
env -i HOME="$work/home" PATH="$PATH" GOMAXPROCS=4 GOPROXY='https://goproxy.cn|https://proxy.golang.org|direct' \
  "$work/bazel" --batch --host_jvm_args=-Xmx4096m --host_jvm_args=-XX:ActiveProcessorCount=4 \
  build --downloader_config="$work/downloads.cfg" --jobs=4 --config="$platform" -c opt --color=no --curses=no \
  --action_env=PATH --action_env=CPATH="$include" \
  --repo_env=GOPROXY --repo_env=GOMAXPROCS --action_env=GOMAXPROCS //debian:gvisor-release-tar-bz2
archive="gvisor-$arch.tar.bz2"
cp bazel-bin/debian/gvisor.tar.bz2 "$out/$archive"
env -i HOME="$work/home" PATH="$PATH" bash tools/akernel-release-archive.sh verify "$arch" "$out/$archive" --run
(cd "$out" && sha512sum "$archive" > "$archive.sha512")
