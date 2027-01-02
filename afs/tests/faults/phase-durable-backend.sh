#!/usr/bin/env bash
# The existing harness owns the daemons, network namespaces, and the private stores.
set -euo pipefail
cd "${ROOT:?}"
python3 "$FAULTS/durable_backend.py"
