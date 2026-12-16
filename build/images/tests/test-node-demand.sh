#!/usr/bin/env bash
# Exercise the opt-in Make target without network access or a Docker daemon.
set -euo pipefail
cd "$(dirname "$0")/../../.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PATH="$tmp:$PATH" LOG="$tmp/log"
unset GVISOR_URL SANDBOXD_URL NODE_KIT_URL BAD_HASH

cat > "$tmp/curl" <<'EOF'
#!/usr/bin/env bash
echo "fetch ${!#}" >> "$LOG"
EOF
cat > "$tmp/sha256sum" <<'EOF'
#!/usr/bin/env bash
echo "check $2" >> "$LOG"
[[ "$2" != "${BAD_HASH:-}" ]]
EOF
cat > "$tmp/python3" <<'EOF'
#!/usr/bin/env bash
if [[ "$1" == -m && "$2" == zipfile ]]; then echo extract >> "$LOG"; fi
EOF
cat > "$tmp/docker" <<'EOF'
#!/usr/bin/env bash
echo "docker $*" >> "$LOG"
EOF
chmod +x "$tmp"/{curl,sha256sum,python3,docker}

build() {
    make --silent node-demand-image NODE_IMAGE=node:base OUTPUT_IMAGE=node:test "$@"
}

build
grep -qF 'adx-demand-pr24-test3-sb134-amd64/gvisor-amd64.tar.bz2' "$LOG"
grep -qF 'backend-b8beedcc0eca-linux-amd64.tar.gz' "$LOG"

: > "$LOG"
build NODE_KIT_URL=https://mirror.test/kit GVISOR_URL=https://mirror.test/gvisor \
    SANDBOXD_URL=https://mirror.test/backend
diff -u - "$LOG" <<'EOF'
fetch https://mirror.test/kit
check -
extract
fetch https://mirror.test/gvisor
fetch https://mirror.test/backend
check SHA256SUMS
docker build --platform linux/amd64 --build-arg NODE_IMAGE=node:base -t node:test .
EOF

for arg in NODE_IMAGE= OUTPUT_IMAGE= OUTPUT_IMAGE=node:base GVISOR_URL=http://mirror.test/gvisor \
    BAD_HASH=- BAD_HASH=SHA256SUMS; do
    : > "$LOG"
    if build "$arg" 2>"$tmp/err" || grep -qF 'docker build' "$LOG"; then
        echo "Expected build to stop before Docker for $arg" >&2
        exit 1
    fi
    if [[ "$arg" == BAD_HASH=- ]] && grep -qF extract "$LOG"; then
        echo 'Unverified kit was extracted' >&2
        exit 1
    fi
done
