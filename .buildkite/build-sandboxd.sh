#!/usr/bin/env bash
# Build only the external backend on the native focal worker, without OBS credentials.
set -euo pipefail
arch=${1:?expected native architecture}
[[ $(uname -s) == Linux && $(go env GOARCH) == "$arch" ]]
go version | grep -F "go1.25.5 linux/$arch"
[[ $(getconf GNU_LIBC_VERSION) == 'glibc 2.31' ]]
revision=${ADX_SANDBOXD_REVISION:-$(python3 -c 'import json; print(json.load(open("third_party/sandboxd/artifacts.json"))["sandboxd_revision"])')}
[[ $revision =~ ^[a-f0-9]{40}$ ]] || { echo 'Expected a full sandboxd commit SHA' >&2; exit 2; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
prefix=$work/tools
export PATH="$prefix/bin:$PATH"

build_static_tool() {
  local name=$1 url=$2 digest=$3
  shift 3
  (
    cd "$work"
    if [[ $url != https://github.com/* ]] ||
       ! curl -fsSL --proto '=https' --connect-timeout 15 --max-time 120 "https://gh-proxy.com/$url" -o "$name.tar.gz"; then
      curl -fsSL --proto '=https' --retry 3 --max-time 300 "$url" -o "$name.tar.gz"
    fi
    echo "$digest  $name.tar.gz" | sha256sum -c -
    tar -xzf "$name.tar.gz"
    cd "$name"
    ./configure --prefix="$prefix" "$@"
    make -j4
    make install
  )
}

if ! command -v gperf >/dev/null; then
  build_static_tool gperf-3.1 https://mirrors.aliyun.com/gnu/gperf/gperf-3.1.tar.gz \
    588546b945bba4b70b6a3a616e80b4ab466e3f33024a352fc2198112cdbb3ae2
fi
build_static_tool libseccomp-2.5.5 \
  https://github.com/seccomp/libseccomp/releases/download/v2.5.5/libseccomp-2.5.5.tar.gz \
  248a2c8a4d9b9858aa6baf52712c34afefcf9c9e94b76dce02c1c9aa25fb3375 \
  --disable-shared --enable-static --disable-python

# Keep the upstream build outside the Buildkite agent environment and shared host caches.
mkdir "$work/home"
env -i HOME="$work/home" PATH="$PATH" GOROOT=/usr/local/go GOTOOLCHAIN=local \
  GOPROXY='https://goproxy.cn|https://proxy.golang.org|direct' \
  ADX_SANDBOXD_REPOSITORY="${ADX_SANDBOXD_REPOSITORY:-}" \
  PKG_CONFIG_LIBDIR="$prefix/lib/pkgconfig" CGO_CFLAGS="-I$prefix/include" CGO_LDFLAGS="-L$prefix/lib" \
  python3 build/e2e/build_backend.py --candidate-revision "$revision" --jobs 4 \
  --redis-cli /usr/local/bin/redis-cli --output "$work/backend"

for binary in "$work"/backend/*; do
  [[ $binary == */manifest.json ]] && continue
  needed=$(readelf --dynamic "$binary")
  [[ $needed != *libseccomp.so* ]] || { echo "dynamic seccomp in $binary" >&2; exit 1; }
  if [[ $needed == *NEEDED* ]]; then
    case "$arch" in
      amd64) /lib64/ld-linux-x86-64.so.2 --list "$binary" ;;
      arm64) /lib/ld-linux-aarch64.so.1 --list "$binary" ;;
    esac
  fi
done
mkdir -p out/buildkite/runtime
tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -C "$work/backend" -cf - . |
  gzip -n > "out/buildkite/runtime/backend-${revision:0:12}-linux-$arch.tar.gz"
