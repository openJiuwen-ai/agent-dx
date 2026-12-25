#!/usr/bin/env bash
# Use the native release target without mounting Docker or any publishing credentials.
set -euo pipefail
arch=${1:?expected native architecture}
case "$arch:$(uname -m)" in
  amd64:x86_64)
    cross=arm64
    platform=x86_64
    bazel_arch=x86_64
    digest=5b5bab2095065817d3416ca9a0678bd39c10c9ede432dbe8187bfe74de285160 ;;
  arm64:aarch64)
    cross=amd64
    platform=aarch64
    bazel_arch=arm64
    digest=41ad5f9e833fcaee7398111343570cb155ca14985abb084b1f0ad2d29eaaec6d ;;
  *) echo "native Linux $arch worker required" >&2; exit 2 ;;
esac
# Match gVisor's Ubuntu 22.04 toolchain. arch_genrule builds systrap helpers
# for both CPUs even on a native worker. APT verifies signed Ubuntu indexes.
repo=ubuntu
if [[ $arch == arm64 ]]; then repo=ubuntu-ports; fi
for suite in jammy jammy-updates jammy-security; do
  echo "deb http://repo.huaweicloud.com/$repo $suite main universe"
done > /etc/apt/sources.list
apt_options=(-o Acquire::Retries=3 -o Acquire::ForceIPv4=true -o Acquire::http::Timeout=30)
apt-get "${apt_options[@]}" update
DEBIAN_FRONTEND=noninteractive apt-get "${apt_options[@]}" install -y --no-install-recommends \
  ca-certificates curl git python-is-python3 python3 python3-setuptools build-essential \
  "crossbuild-essential-$cross" clang libbpf-dev libnuma-dev bzip2 zip unzip pkg-config patch
aarch64-linux-gnu-gcc -dumpmachine
x86_64-linux-gnu-gcc -dumpmachine
clang --version
test -s /usr/include/bpf/bpf_helpers.h

revision=${ADX_GVISOR_REVISION:-$(python3 -c 'import json; print(json.load(open("third_party/sandboxd/artifacts.json"))["gvisor"]["revision"])')}
[[ $revision =~ ^[a-f0-9]{40}$ ]] || { echo 'Expected a full gVisor commit SHA' >&2; exit 2; }
out="$PWD/out/buildkite/runtime/$revision"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/home" "$out"
PYTHONPATH=build/e2e python3 - "$work/source" "$revision" <<'PY'
from pathlib import Path
import sys
from build_backend import fetch_pinned_source, runtime_repository
fetch_pinned_source(Path(sys.argv[1]), runtime_repository('gvisor'), sys.argv[2])
PY
cd "$work/source"
[[ $(git rev-parse HEAD) == "$revision" && -z $(git status --porcelain) ]]
repository=$(git remote get-url origin)
echo "Building $repository@$revision for $arch"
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
  --action_env=PATH \
  --repo_env=GOPROXY --repo_env=GOMAXPROCS --action_env=GOMAXPROCS //debian:gvisor-release-tar-bz2
archive="gvisor-$arch.tar.bz2"
cp bazel-bin/debian/gvisor.tar.bz2 "$out/$archive"
env -i HOME="$work/home" PATH="$PATH" bash tools/akernel-release-archive.sh verify "$arch" "$out/$archive" --run
(cd "$out" && sha512sum "$archive" > "$archive.sha512")
printf '%s@%s\n' "$repository" "$revision" > "$out/$archive.source"
