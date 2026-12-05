#!/usr/bin/env bash
set -euo pipefail

recipe_root=$(cd "$(dirname "$0")/../.." && pwd)
make -C "$recipe_root" check JOBS="${JOBS:-4}" PYTHON="${PYTHON:-python3}" CARGO="${CARGO:-cargo}"
make -C "$recipe_root" e2e-test PYTHON="${PYTHON:-python3}"
