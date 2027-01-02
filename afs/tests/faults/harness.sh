#!/usr/bin/env bash
# AFS DFS fault-scenario harness (suite local-fault, see suites/dfs/test_faults.py). One Meta and up to two
# DFS Nodes in isolated network namespaces (node-a FUSE at $ROOT/mnt, node-b at $ROOT/mnt-b), MinIO for MODE=s3, an optional
# Redis or etcd Meta log; then PHASES (a phase script from this directory) runs against the live cluster with
# ROOT, OUT, BIN and FAULTS in its environment. Certificates for node-c are issued too: phases that need a
# third Node derive node-c.toml from node-b.toml and start it themselves.
#
# Env: BIN (afs-meta, afs-node, afs-bench), OUT (evidence, created), ROOT (new working directory on a native
#   Linux filesystem), PHASES; MODE native|r2|s3 (r2 = two Nodes; COPIES_R2 replicas, default 2);
#   NODE_EXTRA / META_EXTRA (extra TOML lines), S3_TWO=1 (node-b in s3 mode too), NODE_A_S3_PORT (node-a dials
#   S3 through another port), FREEZE_PROXY=1 (a TCP proxy 9100 -> 9000 that stalls while $ROOT/freeze exists),
#   META_BACKEND redis|etcd (needs REDIS_SERVER / REDIS_CLI or ETCD), MINIO (for MODE=s3).
# AFS ports use per-process network namespaces on 198.18.0.0/24. Shared test services stay on the host. Runs as root.
# Stops services gracefully
# (SIGTERM) and unmounts normally; never lazy-unmounts. Exit status is the phase script's.
set -euo pipefail
MODE=${MODE:-native}
REAL_BIN=${BIN:?BIN}
OUT=${OUT:?OUT}
ROOT=${ROOT:?ROOT}
PHASES=${PHASES:?PHASES}
META_IP=198.18.0.10
NODE_A_IP=198.18.0.20
NODE_B_IP=198.18.0.30
NODE_C_IP=198.18.0.40
BRIDGE_IP=198.18.0.1
META_ID=node-198-18-0-10
NODE_A_ID=node-198-18-0-20
NODE_B_ID=node-198-18-0-30
NODE_C_ID=node-198-18-0-40
CLUSTER_NODES="[\"$META_IP\", \"$NODE_A_IP\", \"$NODE_B_IP\", \"$NODE_C_IP\"]"
NET_SUFFIX=$$
BRIDGE=afbr${NET_SUFFIX}
META_NS=afn${NET_SUFFIX}meta
NODE_A_NS=afn${NET_SUFFIX}nodea
NODE_B_NS=afn${NET_SUFFIX}nodeb
NODE_C_NS=afn${NET_SUFFIX}nodec
WRAP_BIN=$ROOT/wrap-bin
export META_IP NODE_A_IP NODE_B_IP NODE_C_IP BRIDGE_IP
export META_ID NODE_A_ID NODE_B_ID NODE_C_ID META_NS NODE_A_NS NODE_B_NS NODE_C_NS
export FAULTS=${FAULTS:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}
unset HTTP_PROXY HTTPS_PROXY ALL_PROXY http_proxy https_proxy all_proxy

[ -e "$ROOT" ] && { echo "refusing to reuse existing $ROOT" >&2; exit 2; }
stop() { [ -f "$1.pid" ] || return 0; local p; p=$(cat "$1.pid"); kill -TERM "$p" 2>/dev/null || true; for _ in $(seq 1 120); do kill -0 "$p" 2>/dev/null || { rm -f "$1.pid"; return 0; }; sleep 0.25; done; echo "$1 did not exit" >&2; return 1; }
# Whatever fails, stop what this run started (pid files under $ROOT) and unmount normally.
cleanup() {
  cd "$ROOT" 2>/dev/null || return 0
  for n in node node-b node-c; do
    stop "$n" || true
    m=mnt; [ "$n" != node ] && m=mnt-${n#node-}
    findmnt -n "$ROOT/$m" >/dev/null 2>&1 && fusermount3 -u "$ROOT/$m" 2>/dev/null
  done
  stop meta || true; stop minio || true; stop backend || true
  rm -f "$ROOT/freeze"; stop freeze-proxy || true
  for ns in "$NODE_C_NS" "$NODE_B_NS" "$NODE_A_NS" "$META_NS"; do
    ip netns del "$ns" 2>/dev/null || true
  done
  iptables -w 5 -D FORWARD -i "$BRIDGE" -o "$BRIDGE" -j ACCEPT 2>/dev/null || true
  ip link del "$BRIDGE" 2>/dev/null || true
}
trap cleanup EXIT
if ss -ltn 2>/dev/null | grep -qE '127.0.0.1:(9000|9001)\b'; then
  echo "ports 9000/9001 busy; a previous run is still alive" >&2; exit 2
fi
command -v ip >/dev/null
command -v nsenter >/dev/null
command -v iptables >/dev/null
ip link show "$BRIDGE" >/dev/null 2>&1 && { echo "bridge $BRIDGE already exists" >&2; exit 2; }
ip -4 addr show | grep -q "inet $BRIDGE_IP/" && { echo "$BRIDGE_IP is already assigned" >&2; exit 2; }
mkdir -p "$ROOT"/{tls,meta/state,node/state,node/run,mnt,minio,node-b/state,node-b/run,mnt-b,node-c/state,node-c/run,mnt-c} "$OUT"
cd "$ROOT"

ip link add "$BRIDGE" type bridge
ip addr add "$BRIDGE_IP/24" dev "$BRIDGE"
ip link set "$BRIDGE" up
iptables -w 5 -I FORWARD 1 -i "$BRIDGE" -o "$BRIDGE" -j ACCEPT
netns_add() {
  local name=$1 ip=$2 host_if=veth${NET_SUFFIX}${3}
  ip netns add "$name"
  ip link add "$host_if" type veth peer name eth0 netns "$name"
  ip link set "$host_if" master "$BRIDGE"
  ip link set "$host_if" up
  ip netns exec "$name" ip link set lo up
  ip netns exec "$name" ip addr add "$ip/24" dev eth0
  ip netns exec "$name" ip link set eth0 up
}
netns_add "$META_NS" "$META_IP" m
netns_add "$NODE_A_NS" "$NODE_A_IP" a
netns_add "$NODE_B_NS" "$NODE_B_IP" b
netns_add "$NODE_C_NS" "$NODE_C_IP" c

# --- mTLS identities (required whenever DFS is enabled) ---
ossl() { openssl "$@" >/dev/null 2>&1; }
ossl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=afs-test-ca -keyout tls/ca.key -out tls/ca.pem
for n in meta node-a node-b node-c; do
  case "$n" in
    meta) cn=afs-meta; sans="IP:$META_IP,IP:$BRIDGE_IP";;
    node-a) cn=node-a; sans="IP:$NODE_A_IP";;
    node-b) cn=node-b; sans="IP:$NODE_B_IP";;
    node-c) cn=node-c; sans="IP:$NODE_C_IP";;
  esac
  ossl req -newkey rsa:2048 -nodes -subj "/CN=$cn" -keyout tls/$n.key -out tls/$n.csr
  printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$sans" > tls/ext
  ossl x509 -req -in tls/$n.csr -CA tls/ca.pem -CAkey tls/ca.key -CAcreateserial -days 2 -extfile tls/ext -out tls/$n.pem
done
chmod 600 tls/*.key

common() {
  cat <<EOF
data_dir = "$ROOT/$1/state"
log_level = "info"
trace_enabled = false
cluster_nodes = $CLUSTER_NODES
auth_mode = "mtls"
tls_encryption_enabled = true
tls_ca_certificate = "$ROOT/tls/ca.pem"
tls_identity_certificate = "$ROOT/tls/$2.pem"
tls_identity_private_key = "$ROOT/tls/$2.key"
EOF
}

s3_table=""
COPIES=${COPIES:-1}; [ "$MODE" = r2 ] && COPIES=${COPIES_R2:-2}
if [ "$MODE" = s3 ]; then
  MINIO=${MINIO:?MINIO is required for MODE=s3}
  export MINIO_ROOT_USER=s0bench MINIO_ROOT_PASSWORD=s0bench-secret-key
  "$MINIO" server "$ROOT/minio" --address "$BRIDGE_IP:9000" --console-address "$BRIDGE_IP:9001" >"$OUT/minio.log" 2>&1 &
  echo $! > minio.pid
  for _ in $(seq 1 60); do curl -fsS "http://$BRIDGE_IP:9000/minio/health/ready" >/dev/null 2>&1 && break; sleep 0.5; done
  python3 - <<'PY'
import datetime, hashlib, hmac, os, urllib.request
host, region, key, secret = os.environ["BRIDGE_IP"] + ":9000", "us-east-1", "s0bench", "s0bench-secret-key"
now = datetime.datetime.now(datetime.timezone.utc)
amz, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
payload = hashlib.sha256(b"").hexdigest()
canon = f"PUT\n/afs-chunks\n\nhost:{host}\nx-amz-content-sha256:{payload}\nx-amz-date:{amz}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload}"
scope = f"{day}/{region}/s3/aws4_request"
sts = f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n" + hashlib.sha256(canon.encode()).hexdigest()
k = ("AWS4" + secret).encode()
for part in (day, region, "s3", "aws4_request"):
    k = hmac.new(k, part.encode(), hashlib.sha256).digest()
sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
req = urllib.request.Request(f"http://{host}/afs-chunks", method="PUT", headers={
    "x-amz-date": amz, "x-amz-content-sha256": payload,
    "Authorization": f"AWS4-HMAC-SHA256 Credential={key}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}"})
urllib.request.urlopen(req, timeout=10)
PY
  printf '{"access_key_id":"s0bench","secret_access_key":"s0bench-secret-key"}' > s3-cred.json; chmod 600 s3-cred.json
  s3_table=$(cat <<EOF

[dfs_external_backend]
store_id = "s0bench"
generation = "g1"
endpoint = "http://$BRIDGE_IP:9000"
bucket = "afs-chunks"
region = "us-east-1"
allow_http = true
credentials_file = "$ROOT/s3-cred.json"
EOF
)
fi

backend_toml='meta_store = "local-file"'
case "${META_BACKEND:-}" in
  redis)
    mkdir -p "$ROOT/backend"; : "${REDIS_SERVER:?}" "${REDIS_CLI:?}"
    # Redis and its only client run in Meta's private network namespace.
    echo "exec nsenter --net=/var/run/netns/$META_NS -- $REDIS_SERVER --port 6380 --bind 127.0.0.1 --dir $ROOT/backend --appendonly yes --appendfsync always --no-appendfsync-on-rewrite no --maxmemory-policy noeviction --save '' --daemonize no >>$OUT/redis.log 2>&1" > backend.cmd
    bash backend.cmd &
    echo $! > backend.pid
    deadline=$((SECONDS + 15))
    until ip netns exec "$META_NS" "$REDIS_CLI" -p 6380 ping 2>/dev/null | grep -q PONG; do
      kill -0 "$(cat backend.pid)"
      if (( SECONDS >= deadline )); then echo "Redis failed to start" >&2; exit 1; fi
      sleep 0.25
    done
    backend_toml=$(printf 'meta_store = "redis"\nmeta_redis_url = "redis://127.0.0.1:6380/"\nmeta_store_prefix = "afs/fault"');;
  etcd)
    mkdir -p "$ROOT/backend"; : "${ETCD:?}"
    echo "exec $ETCD --data-dir $ROOT/backend/etcd --listen-client-urls https://$BRIDGE_IP:2389 --advertise-client-urls https://$BRIDGE_IP:2389 --listen-peer-urls http://127.0.0.1:2390 --initial-advertise-peer-urls http://127.0.0.1:2390 --initial-cluster default=http://127.0.0.1:2390 --cert-file $ROOT/tls/meta.pem --key-file $ROOT/tls/meta.key --trusted-ca-file $ROOT/tls/ca.pem --client-cert-auth=true --auto-compaction-mode periodic --auto-compaction-retention 5m --quota-backend-bytes 8589934592 ${ETCD_EXTRA:-} >>$OUT/etcd.log 2>&1" > backend.cmd
    bash backend.cmd &
    echo $! > backend.pid
    for _ in $(seq 1 40); do curl -fsS --cacert "$ROOT/tls/ca.pem" --cert "$ROOT/tls/meta.pem" --key "$ROOT/tls/meta.key" "https://$BRIDGE_IP:2389/health" >/dev/null 2>&1 && break; sleep 0.25; done
    backend_toml=$(printf 'meta_store = "etcd"\nmeta_etcd_endpoints = ["https://%s:2389"]\nmeta_store_prefix = "afs/fault"' "$BRIDGE_IP");;
esac
{ cat <<EOF
id = "$META_ID"
fs = "dfs"
$backend_toml
grpc_listen = "$META_IP:7400"
rest_listen = "127.0.0.1:7401"
dfs_desired_copies = $COPIES
dfs_sync_required_copies = $COPIES
dfs_min_distinct_nodes = $COPIES
dfs_min_distinct_failure_domains = 1
dfs_local_copy = "required"
${META_EXTRA:-}
EOF
  common meta meta; echo "$s3_table"; } > meta.toml

{ cat <<EOF
id = "$NODE_A_ID"
fs = "dfs"
grpc_listen = "$NODE_A_IP:7500"
rest_listen = "127.0.0.1:7501"
meta_endpoint = "https://$META_IP:7400"
advertise_endpoint = "https://$NODE_A_IP:7500"
data_mode = "grpc"
uds_path = "$ROOT/node/run/node.sock"
dfs_mount = "$ROOT/mnt"
EOF
  common node node-a; echo "$s3_table" | sed "s#$BRIDGE_IP:9000#$BRIDGE_IP:${NODE_A_S3_PORT:-9000}#"; printf "%b" "${NODE_EXTRA:-}"; } > node.toml

"$REAL_BIN/afs-meta" --config meta.toml --print-config > "$OUT/meta-effective.json"
"$REAL_BIN/afs-node" --config node.toml --print-config > "$OUT/node-effective.json"
if [ "$MODE" = r2 ] || [ -n "${S3_TWO:-}" ]; then
  { cat <<EOF
id = "$NODE_B_ID"
fs = "dfs"
grpc_listen = "$NODE_B_IP:7510"
rest_listen = "127.0.0.1:7511"
meta_endpoint = "https://$META_IP:7400"
advertise_endpoint = "https://$NODE_B_IP:7510"
data_mode = "grpc"
uds_path = "$ROOT/node-b/run/node.sock"
dfs_mount = "$ROOT/mnt-b"
EOF
    common node-b node-b; echo "$s3_table"; printf "%b" "${NODE_EXTRA:-}"; } > node-b.toml
  "$REAL_BIN/afs-node" --config node-b.toml --print-config > "$OUT/node-b-effective.json"
  cp node-b.toml "$OUT/"
fi
cp meta.toml node.toml "$OUT/"

mkdir -p "$WRAP_BIN"
cat > "$WRAP_BIN/afs-node" <<'EOF'
#!/usr/bin/env bash
case "$*" in
  *node-c.toml*) namespace=$NODE_C_NS;;
  *node-b.toml*) namespace=$NODE_B_NS;;
  *node.toml*) namespace=$NODE_A_NS;;
  *) echo "cannot map afs-node config to a fault namespace: $*" >&2; exit 2;;
esac
exec nsenter --net="/var/run/netns/$namespace" -- "$REAL_BIN/afs-node" "$@"
EOF
cat > "$WRAP_BIN/afs-meta" <<'EOF'
#!/usr/bin/env bash
exec nsenter --net="/var/run/netns/$META_NS" -- "$REAL_BIN/afs-meta" "$@"
EOF
REAL_CURL=$(command -v curl)
export REAL_CURL
cat > "$WRAP_BIN/curl" <<'EOF'
#!/usr/bin/env bash
namespace=""
for arg in "$@"; do
  case "$arg" in
    http://127.0.0.1:7401/*|https://127.0.0.1:7401/*|127.0.0.1:7401/*|\
    http://127.0.0.1:7402/*|https://127.0.0.1:7402/*|127.0.0.1:7402/*|\
    http://127.0.0.1:7403/*|https://127.0.0.1:7403/*|127.0.0.1:7403/*)
      namespace=$META_NS ;;
    http://127.0.0.1:7501/*|https://127.0.0.1:7501/*|127.0.0.1:7501/*)
      namespace=$NODE_A_NS ;;
    http://127.0.0.1:7511/*|https://127.0.0.1:7511/*|127.0.0.1:7511/*)
      namespace=$NODE_B_NS ;;
    http://127.0.0.1:7521/*|https://127.0.0.1:7521/*|127.0.0.1:7521/*)
      namespace=$NODE_C_NS ;;
  esac
  [ -z "$namespace" ] || break
done
if [ -z "$namespace" ]; then
  exec "$REAL_CURL" "$@"
fi
exec nsenter --net="/var/run/netns/$namespace" -- "$REAL_CURL" "$@"
EOF
chmod 755 "$WRAP_BIN/afs-node" "$WRAP_BIN/afs-meta" "$WRAP_BIN/curl"
if [ -x "$REAL_BIN/afs-bench" ]; then ln -s "$REAL_BIN/afs-bench" "$WRAP_BIN/afs-bench"; fi
export REAL_BIN
BIN=$WRAP_BIN
export BIN
export PATH="$WRAP_BIN:$PATH"
export META_HTTP_URL="http://127.0.0.1:7401"
export NODE_A_HTTP_URL="http://127.0.0.1:7501"
export NODE_B_HTTP_URL="http://127.0.0.1:7511"
export NODE_C_HTTP_URL="http://127.0.0.1:7521"

if [ -n "${FREEZE_PROXY:-}" ]; then
  FREEZE_LISTEN_IP=$BRIDGE_IP python3 "$FAULTS/freeze_proxy.py" 9100 9000 "$ROOT/freeze" >"$OUT/freeze-proxy.log" 2>&1 &
  echo $! > freeze-proxy.pid
fi
"$BIN/afs-meta" --config meta.toml >"$OUT/meta.log" 2>&1 &
echo $! > meta.pid
deadline=$((SECONDS + 30))
until curl -fsS "$META_HTTP_URL/health" >/dev/null 2>&1; do
  if ! kill -0 "$(cat meta.pid)" 2>/dev/null || (( SECONDS >= deadline )); then
    echo "Meta failed to become ready; see meta.log" >&2
    exit 1
  fi
  sleep 0.25
done
if [ "$MODE" = r2 ] || [ -n "${S3_TWO:-}" ]; then
  "$BIN/afs-node" --config node-b.toml >"$OUT/node-b.log" 2>&1 &
  echo $! > node-b.pid
  for _ in $(seq 1 240); do findmnt -n "$ROOT/mnt-b" >/dev/null 2>&1 && break; sleep 0.25; done
fi
"$BIN/afs-node" --config node.toml >"$OUT/node.log" 2>&1 &
echo $! > node.pid
for _ in $(seq 1 240); do findmnt -n "$ROOT/mnt" >/dev/null 2>&1 && break; sleep 0.25; done
findmnt -n -o SOURCE,FSTYPE,OPTIONS "$ROOT/mnt" | tee "$OUT/mount.txt"

set +e
ROOT=$ROOT OUT=$OUT bash "$PHASES" >"$OUT/phases.txt" 2>&1
rc=$?
set -e
echo "phases rc=$rc" | tee "$OUT/bench.rc"
du -sk "$ROOT/node/state" "$ROOT/node-b/state" "$ROOT/meta/state" "$ROOT/minio" > "$OUT/du.txt" 2>/dev/null || true

# --- graceful stop (also from the EXIT trap) ---
exit $rc
