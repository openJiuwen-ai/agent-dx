#!/usr/bin/env bash
set -euo pipefail
umask 077

server=${1:-redis-server}
client=${2:-redis-cli}
temporary=$(mktemp -d)
server_pid=''
cleanup() {
  status=$?
  if [[ -n $server_pid ]]; then
    kill -TERM "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  if [[ $status != 0 && -f $temporary/server.log ]]; then
    cat "$temporary/server.log" >&2
  fi
  rm -rf "$temporary"
}
trap cleanup EXIT

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -keyout "$temporary/key.pem" -out "$temporary/cert.pem" >/dev/null 2>&1
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
"$server" --bind 127.0.0.1 --port 0 --tls-port "$port" \
  --tls-cert-file "$temporary/cert.pem" --tls-key-file "$temporary/key.pem" \
  --tls-ca-cert-file "$temporary/cert.pem" --tls-auth-clients yes \
  --save '' --appendonly no --dir "$temporary" >"$temporary/server.log" 2>&1 &
server_pid=$!
arguments=(--raw -h 127.0.0.1 -p "$port" --tls --sni localhost --cacert "$temporary/cert.pem")
ready=0
for _ in $(seq 1 50); do
  if [[ $(timeout 2 "$client" "${arguments[@]}" --cert "$temporary/cert.pem" --key "$temporary/key.pem" PING 2>/dev/null) == PONG ]]; then
    ready=1
    break
  fi
  kill -0 "$server_pid" 2>/dev/null || break
  sleep 0.1
done
[[ $ready == 1 ]] || { echo 'Redis server/client must support mutual TLS' >&2; exit 1; }
[[ $(timeout 2 "$client" "${arguments[@]}" PING 2>/dev/null || true) != PONG ]]
[[ $(timeout 2 "$client" --raw -h 127.0.0.1 -p "$port" PING 2>/dev/null || true) != PONG ]]
echo 'Redis mutual TLS verified'
