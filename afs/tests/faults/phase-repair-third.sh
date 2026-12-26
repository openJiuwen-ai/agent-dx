#!/usr/bin/env bash
# LF05: A+B are durable before B is killed. Read every byte from C after A stops.
set -euo pipefail
exec python3 "$FAULTS/repair_replicas.py" third
