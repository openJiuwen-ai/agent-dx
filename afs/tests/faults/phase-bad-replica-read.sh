#!/usr/bin/env bash
# LF06: C starts after the write so it has no initial copy of either file.
set -euo pipefail
cd "${ROOT:?}"
findmnt -rn -M "$ROOT/mnt" -o FSTYPE | grep -E '^fuse(\.|$)'
python3 "$FAULTS/bad_replica_read.py" seed
sed -e "s#$NODE_B_ID#$NODE_C_ID#g" -e "/^cluster_nodes =/!s#$NODE_B_IP#$NODE_C_IP#g" \
  -e 's/7510/7520/g' -e 's/7511/7521/g' -e 's/node-b/node-c/g' -e 's/mnt-b/mnt-c/g' node-b.toml > node-c.toml
"$BIN/afs-node" --config node-c.toml >"$OUT/node-c.log" 2>&1 &
reader=$!
echo "$reader" > node-c.pid
deadline=$((SECONDS + 60))
until findmnt -rn -M "$ROOT/mnt-c" -o FSTYPE | grep -E '^fuse(\.|$)'; do
  kill -0 "$reader"
  if (( SECONDS >= deadline )); then echo "C mount unavailable" >&2; exit 1; fi
  sleep 0.25
done

python3 "$FAULTS/bad_replica_read.py" both-up
writer=$(cat node.pid)
kill -TERM "$writer"
deadline=$((SECONDS + 30))
while kill -0 "$writer" 2>/dev/null; do
  if (( SECONDS >= deadline )); then echo "A did not stop" >&2; exit 1; fi
  sleep 0.25
done
mv node.pid node.pid.stopped
echo "A stopped"
python3 "$FAULTS/bad_replica_read.py" a-down
