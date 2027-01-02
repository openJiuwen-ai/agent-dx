#!/usr/bin/env bash
# CodeArts component UT step. Selected through CI_SUITE.
set -euo pipefail
set +x

suite="${CI_SUITE:?CI_SUITE is required}"
case "$suite" in execd|platform|gateway|afs|source-gate) ;; *) echo "unknown suite: $suite" >&2; exit 2 ;; esac
# The launcher provides a read-only gate tree outside the PR checkout.
GATE_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
# Upload and callback credentials belong only in the separate trusted jobs.
unset OBS_AK OBS_SK AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN gitcode_token
unset CI_COMMIT_SHA
BASE_DIR="${WORKSPACE:-$PWD}"
cd "$BASE_DIR"
BASE_DIR=$(pwd -P)
if [[ "$GATE_DIR/" == "$BASE_DIR/"* ]]; then
  echo "Load gate scripts from a trusted revision outside WORKSPACE" >&2
  exit 2
fi
OUT="$BASE_DIR/out/codearts/$suite"
mkdir -p "$OUT"
HTML="$OUT/python_test_report.html"
JUNIT="$OUT/junit.xml"
LOG="$OUT/ut.log"
JSON="$OUT/ut.json"
RESULT="$OUT/ut_result.json"
: > "$LOG"
rm -f "$HTML" "$JUNIT" "$JSON" "$RESULT" "$OUT/unit_test_report.html"

PYTHON_BIN="${PYTHON_BIN:-python3}"
# The image's Python does not locate the system CA bundle automatically.
export SSL_CERT_FILE="${SSL_CERT_FILE:-/etc/ssl/certs/ca-certificates.crt}"
phase=preflight
started=$SECONDS
finish() {
  local rc=$?
  trap - EXIT
  set +e
  # A cancelled shell can enter EXIT with status 0 before tests complete.
  [[ "$rc" -ne 0 || "$phase" == complete ]] || rc=1
  timeout 10s sccache --show-stats 2>&1 | tee -a "$LOG"
  echo ">>> UT exit=$rc phase=$phase elapsed=$((SECONDS-started))s" | tee -a "$LOG"
  # Record even on failure. The pipeline transfers the artifacts after the worker stops.
  timeout --kill-after=10s 120s "$PYTHON_BIN" "$GATE_DIR/record.py" \
    "$OUT" "$rc" "$phase" "$((SECONDS-started))" "$suite" "${CI_COMMIT_SHA:-unknown}"
  local report_rc=$?
  [[ "$rc" -ne 0 ]] || rc=$report_rc
  exit "$rc"
}
trap finish EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
trap 'exit 129' HUP

# Every command keeps its exit status through tee. A timeout returns nonzero
# and terminates the command's process group, including its test children.
run() {
  phase=$1
  local limit=$2
  shift 2
  echo ">>> $phase (timeout=${limit}s)" | tee -a "$LOG"
  timeout --kill-after=10s "${limit}s" "$@" 2>&1 | tee -a "$LOG"
}

for tool in "$PYTHON_BIN" make cargo rustc timeout tee git uv sccache; do
  command -v "$tool" >/dev/null || { echo "missing tool: $tool" >&2; exit 1; }
done
# CodeArts checks out the repository as a different user from the build image.
run workspace-preflight 10 git config --global --add safe.directory "$BASE_DIR"

# Test the exact PR revision, independently of the trusted gate revision.
phase=checkout
: "${PR_COMMIT:?Parent PR commit is required}"
[[ "$PR_COMMIT" =~ ^[0-9a-f]{40}$ ]] || { echo "Invalid PR_COMMIT" >&2; exit 2; }
run checkout-fetch 240 git fetch --no-tags https://gitcode.com/openJiuwen/agent-dx.git "$PR_COMMIT"
run checkout 30 git checkout --detach "$PR_COMMIT"
export CI_COMMIT_SHA
CI_COMMIT_SHA=$(git rev-parse HEAD)
[[ "$CI_COMMIT_SHA" == "$PR_COMMIT" ]] || { echo "Checkout commit mismatch" >&2; exit 2; }
echo "Suite=$suite commit=$CI_COMMIT_SHA run=${CI_RUN_ID:-missing}" | tee -a "$LOG"
phase=cargo-cache
export CARGO_HOME="${CARGO_HOME:-/opt/adx-cargo}"
export ADX_CARGO_HOME="$CARGO_HOME"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/opt/adx-release-target}"
export CARGO_INCREMENTAL=0
export CARGO_NET_GIT_FETCH_WITH_CLI=true
: "${PR_ID:?}" "${CI_RUN_ID:?}"
export RUSTC_WRAPPER
RUSTC_WRAPPER=$(command -v sccache)
# Use the builder's local cache or a separately provisioned cache service.
run cargo-cache 30 sccache --show-stats
echo "CARGO_HOME=$CARGO_HOME" | tee -a "$LOG"
echo "CARGO_TARGET_DIR=$CARGO_TARGET_DIR" | tee -a "$LOG"

export JOBS="${JOBS:-2}"
export RUST_TEST_THREADS="${RUST_TEST_THREADS:-$JOBS}"
# Keep the AFS test build within the 2U8G runner budget.
if [[ "$suite" == afs ]]; then
  export JOBS=1
  export CARGO_PROFILE_TEST_DEBUG=0
fi
if [[ "$suite" == platform || "$suite" == source-gate ]]; then
  VENV="$BASE_DIR/.venv-ci"
  export UV_DEFAULT_INDEX=https://repo.huaweicloud.com/repository/pypi/simple
  export UV_LINK_MODE=copy
  if [[ ! -x "$VENV/bin/python" ]]; then
    run python-venv 60 uv venv --no-python-downloads --python "$PYTHON_BIN" "$VENV"
  fi
  PYBIN="$VENV/bin/python"
  run python-dependencies "${UT_SETUP_TIMEOUT:-600}" uv pip install --python "$PYBIN" \
    -r build/images/python-requirements.txt -r build/docs/requirements.txt pytest-html 'typing-extensions>=4,<5'
fi
if [[ "$suite" == platform ]]; then
  run python-tests "${UT_PYTHON_TIMEOUT:-900}" make python-test "PYTHON=$PYBIN" \
    "PYTEST_ARGS=-x --html='$HTML' --self-contained-html --junitxml='$JUNIT'"
fi
if [[ "$suite" == source-gate ]]; then
  run api-contract "${UT_SOURCE_TIMEOUT:-3600}" make docs-check "PYTHON=$PYBIN"
  for test_dir in build/e2e/tests build/release/tests build/runtime/tests build/e2b; do
    run "source-tests-$test_dir" "${UT_PYTHON_TIMEOUT:-900}" env PYTHONPATH="$BASE_DIR/build" \
      "$PYBIN" -u -m unittest discover -s "$test_dir" -p 'test_*.py' -v
  done
  run rust-check "${UT_SOURCE_TIMEOUT:-3600}" make rust-check JOBS="$JOBS" PYTHON="$PYBIN" ADX_WITH_AFS=1
else
  case "$suite" in
    execd)
      packages=(adx-execd)
      export RUST_TEST_THREADS=1 ;;
    platform)
      packages=(
        adx-deployment adx-coordinator adxlet adx-core adx-checkpoint-storage adx-scheduling
        adx-protocol adx-discovery adx-error adx-observability adx-process adx-transport
      )
      export RUST_TEST_THREADS=1 ;;
    gateway)
      packages=(adx-apiserver data-plane-gateway)
      # Before the adx-run extraction these packages belong to the root workspace.
      if [[ -d agent/crates ]]; then
        packages+=(adx-agent-core adx-agent-store adx-agent-api adx-activator adx-cli)
      fi ;;
    afs)
      packages=(afs afs-client afs-error afs-logging afs-metrics afs-protocol afs-tracing afs-transport afs-tools) ;;
  esac
  args=()
  for package in "${packages[@]}"; do args+=(-p "$package"); done
  if [[ "$suite" == gateway && -d agent/crates ]]; then
    args+=(--features adx-agent-store/test-memory)
  fi
  if [[ "$suite" == platform ]]; then
    # These real-Redis suites remain in Buildkite ST, including on older PR branches.
    args+=(-- --skip lease:: --skip standby::)
  fi
  if [[ "$suite" == afs ]] && ! timeout 10s strace -qq -o /dev/null /bin/true 2>>"$LOG"; then
    args+=(--)
    for test in local_flush_after_write_reaches_file_data_sync \
      local_fdatasync_eio_poison_blocks_later_barriers_and_mutations \
      local_odsync_write_reaches_file_data_sync_before_return \
      local_osync_eio_poison_is_reported_by_followup_flush; do
      echo "SKIP $test: ptrace unavailable; covered in Buildkite" | tee -a "$LOG"
      args+=(--skip "node::vfs::ownerfs::tests::$test")
    done
  fi
  run "$suite-tests" "${UT_RUST_TIMEOUT:-3600}" cargo test --locked -j "$JOBS" "${args[@]}"
fi
phase=complete
