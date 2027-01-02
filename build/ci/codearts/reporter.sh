#!/usr/bin/env bash
# Run in a clean checkout of the shared openjiuwen-ci backend, never the PR workspace.
set -eu
set +x
gate_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
export gitcode_token
timeout 120 python "$gate_dir/gate.py" "$number" "${CI_RUN_ID:?missing CI_RUN_ID}" "$owner" "$repo"
python ci/check_v2.py "$number" "$gitcode_token" "$owner" "$repo"
exit "$(cat out/codearts/gate/exit-status)"
