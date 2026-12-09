#!/usr/bin/env bash
# Prints the interpreter the SDK tests run on: a venv installed from the
# pinned set in sdk-requirements.txt — offline from a wheelhouse directory
# when ADX_SDK_WHEELHOUSE points at one (python-env.sh does the same for the
# package jobs), from the configured index otherwise (obs-python.sh does the
# same for the OBS SDK).
#
# The venv is reused only behind a stamp carrying the requirements' digest,
# and only after the imports verify: a half-installed venv (a failed first
# run) or a stale one is rebuilt, never silently returned.
set -euo pipefail

recipe_root=$(cd "$(dirname "$0")/../.." && pwd)
python=${PYTHON:-python3}
requirements=$recipe_root/build/ci/sdk-requirements.txt
venv=${ADX_SDK_VENV:-$recipe_root/out/sdk-venv}
stamp=$venv/.sdk-deps-stamp
owned=$venv/.sdk-deps-owned
lock=$venv.lock

# Only a directory this script created is ever removed: ADX_SDK_VENV is
# caller-supplied, and a typo must error out, not delete real data.
remove_venv() {
  if [[ -d $venv && ! -e $owned && ! -e $stamp ]]; then
    echo "refusing to remove $venv: not a venv created by sdk-deps.sh" >&2
    exit 1
  fi
  rm -rf "$venv"
}

interpreter_for() {
  for candidate in "$venv/bin/python" "$venv/Scripts/python.exe"; do
    [[ -x $candidate ]] && { printf '%s\n' "$candidate"; return 0; }
  done
  return 1
}

requirements_digest() {
  sha256sum "$requirements" | cut -d' ' -f1
}

mkdir -p "$(dirname "$venv")"
# One builder at a time: concurrent makes share out/sdk-venv.
locked=0
for _ in $(seq 1 120); do
  if mkdir "$lock" 2>/dev/null; then locked=1; break; fi
  sleep 1
done
if [[ $locked != 1 ]]; then
  echo "timed out waiting for $lock (remove it if no build is running)" >&2
  exit 1
fi
trap 'rmdir "$lock" 2>/dev/null || true' EXIT

if [[ -f $stamp ]] && interpreter_for >/dev/null; then
  if [[ $(requirements_digest) == $(cat "$stamp") ]]; then
    interpreter_for
    exit 0
  fi
  remove_venv  # the pinned set changed: rebuild from scratch
fi
[[ -d $venv ]] && remove_venv  # a half-installed venv is never reused

"$python" -c 'import sys; assert sys.version_info >= (3, 10), "the SDK tests need Python 3.10+"'
"$python" -m venv "$venv"
touch "$owned"
interpreter=$(interpreter_for)
install=(--disable-pip-version-check --timeout 60 --retries 4 -r "$requirements")
# pip's install progress goes to stderr: stdout carries the interpreter path.
if [[ -n ${ADX_SDK_WHEELHOUSE:-} ]]; then
  if [[ ! -d $ADX_SDK_WHEELHOUSE ]]; then
    echo "ADX_SDK_WHEELHOUSE is not a directory: $ADX_SDK_WHEELHOUSE" >&2
    exit 1
  fi
  "$interpreter" -m pip install "${install[@]}" --no-index --find-links "$ADX_SDK_WHEELHOUSE" 1>&2
else
  "$interpreter" -m pip install "${install[@]}" 1>&2
fi
"$interpreter" -c 'import certifi, httpx, websockets' 1>&2
requirements_digest > "$stamp"
printf '%s\n' "$interpreter"
