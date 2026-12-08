#!/usr/bin/env bash
# Build the optional plugin independently of the core release.
set -euo pipefail
: "${BUILDKITE_COMMIT:?Buildkite revision required}"
version="${ADX_ASCEND_ADAPTER_VERSION:-devel+${BUILDKITE_COMMIT:0:12}}"
if [[ ! $version =~ ^[A-Za-z0-9][A-Za-z0-9._+-]*$ ]]; then
  echo 'invalid ADX_ASCEND_ADAPTER_VERSION: use letters, digits, dot, underscore, plus or hyphen' >&2
  exit 2
fi
[[ $(git rev-parse HEAD) == "$BUILDKITE_COMMIT" ]]
[[ -z $(git status --porcelain) ]] || { echo 'clean checkout required'; exit 1; }
source .buildkite/bootstrap-build.sh
python3 build/docs/check.py

PYTHONPATH="build/e2e/tests${PYTHONPATH:+:$PYTHONPATH}" python3 -m unittest -v \
  test_ci_pipelines.IndependentPipelineTests.test_plugin_packages_are_selected_without_core_jobs \
  test_ci_pipelines.IndependentPipelineTests.test_plugin_version_is_validated_before_build_bootstrap \
  test_ci_pipelines.IndependentPipelineTests.test_optional_plugin_dependency_skips_default_checkout \
  test_ci_pipelines.IndependentPipelineTests.test_plugin_release_is_available_as_buildkite_artifacts

git submodule sync -- third_party/mind-cluster
git submodule update --init --checkout --depth=1 third_party/mind-cluster
make ascend-adapter-check GOARCH=amd64
make ascend-adapter-release GOARCH=amd64 VERSION="$version"

dist="$PWD/out/ascend-oci-adapter/dist"
name="ascend-oci-adapter_${version}_linux_amd64"
(cd "$dist"; sha256sum -c "$name.tar.gz.sha256")
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
tar -xzf "$dist/$name.tar.gz" -C "$stage"
"$stage/$name/bin/ascend-oci-adapter" version --output=json |
  python3 -c 'import json, sys; v=json.load(sys.stdin); assert v["schema_version"] == 1; assert v["provider_version"].startswith(sys.argv[1] + "+")' "$version"
