#!/usr/bin/env bash
set -euo pipefail
for mount in "$ROOT/mnt" "$ROOT/mnt-b"; do
  findmnt -rn -M "$mount" -o FSTYPE | grep -E '^fuse(\.|$)'
done
exec python3 "$FAULTS/proxy_writer_owner_crash.py"
