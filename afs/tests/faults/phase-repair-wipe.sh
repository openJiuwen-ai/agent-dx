#!/usr/bin/env bash
# R61: prove that the wiped B disk can serve the original files without A.
set -euo pipefail
cd "${ROOT:?}"
stop_node() {
  local pid
  pid=$(cat "$1.pid")
  kill "-$2" "$pid"
  for _ in $(seq 1 120); do
    if ! kill -0 "$pid" 2>/dev/null; then rm "$1.pid"; return; fi
    sleep 0.25
  done
  echo "$1 did not exit" >&2
  return 1
}
require_fuse() {
  findmnt -rn -M "$1" -o FSTYPE | grep -E '^fuse(\.|$)'
}

require_fuse "$ROOT/mnt"
python3 "$FAULTS/repair_wipe.py" seed
stop_node node-b KILL
if findmnt -rn -M "$ROOT/mnt-b" >/dev/null; then fusermount3 -u -z "$ROOT/mnt-b"; fi
sleep 60  # Let the lost session expire as in the original fault scenario.
find node-b/state -mindepth 1 -delete
test -z "$(find node-b/state -mindepth 1 -print -quit)"
echo "B stopped and its state directory emptied"

"$BIN/afs-node" --config node-b.toml >>"$OUT/node-b.log" 2>&1 &
echo $! > node-b.pid
python3 "$FAULTS/repair_wipe.py" repaired
require_fuse "$ROOT/mnt-b"
stop_node node TERM
echo "A stopped before first application read on the new B mount"
python3 "$FAULTS/repair_wipe.py" readback
