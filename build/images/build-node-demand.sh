#!/usr/bin/env bash
# Build a test image for Core Helm without changing the default release pins.
set -euo pipefail

: "${NODE_IMAGE:?Set NODE_IMAGE to an existing Linux amd64 ADX Node image}"
: "${OUTPUT_IMAGE:?Set OUTPUT_IMAGE to a new image tag}"
if [[ "$NODE_IMAGE" == "$OUTPUT_IMAGE" ]]; then
    echo 'NODE_IMAGE and OUTPUT_IMAGE must differ' >&2
    exit 2
fi

base=https://gitcode.com/zhouyuhw/agent-dx/releases/download/adx-demand-pr24-test3-sb134-amd64
kit_sha256=ad6a46a3537fde9520eab4d8ee5b2c4d5efdfac543a6d7ab3fad9364a0358cf5

fetch() {
    local name=$1 url=${2:-$base/$1}
    [[ "$url" == https://* ]] || { echo "HTTPS required for $name" >&2; exit 2; }
    curl -q --fail --silent --show-error --location --globoff --proto '=https' --proto-redir '=https' \
        --connect-timeout 15 --max-time 600 --retry 3 --output "$name" -- "$url"
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(
    cd "$work"
    # The pinned kit supplies the Dockerfile, both archive hashes and the per-binary checks.
    kit=adx-pr24-node-kit.zip
    fetch "$kit" "${NODE_KIT_URL:-}"
    printf '%s  %s\n' "$kit_sha256" "$kit" | sha256sum -c -
    python3 -m zipfile -e "$kit" .
    fetch gvisor-amd64.tar.bz2 "${GVISOR_URL:-}"
    fetch backend-b8beedcc0eca-linux-amd64.tar.gz "${SANDBOXD_URL:-}"
    sha256sum -c SHA256SUMS
    docker build --platform linux/amd64 --build-arg NODE_IMAGE="$NODE_IMAGE" -t "$OUTPUT_IMAGE" .
)
