#!/usr/bin/env bash
# Build the optional plugin independently of the core release.
set -euo pipefail
: "${BUILDKITE_COMMIT:?Buildkite revision required}"
[[ $(git rev-parse HEAD) == "$BUILDKITE_COMMIT" ]]
[[ -z $(git status --porcelain) ]] || { echo 'clean checkout required'; exit 1; }
source .buildkite/bootstrap-build.sh

git submodule sync -- third_party/mind-cluster
git submodule update --init --checkout --depth=1 third_party/mind-cluster
make ascend-adapter-check GOARCH=amd64
version="devel+${BUILDKITE_COMMIT:0:12}"
make ascend-adapter-release GOARCH=amd64 VERSION="$version"

dist="$PWD/out/ascend-oci-adapter/dist"
name="ascend-oci-adapter_${version}_linux_amd64"
(cd "$dist"; sha256sum -c "$name.tar.gz.sha256")
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
tar -xzf "$dist/$name.tar.gz" -C "$stage"
"$stage/$name/bin/ascend-oci-adapter" version --output=json |   python3 -c 'import json, sys; v=json.load(sys.stdin); assert v["schema_version"] == 1; assert v["provider_version"].startswith(sys.argv[1] + "+")' "$version"
