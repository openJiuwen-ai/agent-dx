#!/usr/bin/env bash
# LF21: keep one remote reader across sixty commits and check reclamation on release.
set -euo pipefail
exec python3 "$FAULTS/pinned_reader_gc.py"
