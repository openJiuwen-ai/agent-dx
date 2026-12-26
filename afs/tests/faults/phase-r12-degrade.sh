#!/usr/bin/env bash
# LF15/16: kill or suspend B across fsyncs, repair, then verify B with A offline.
set -euo pipefail
exec python3 "$FAULTS/repair_replicas.py" degrade
