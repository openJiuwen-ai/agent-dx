#!/usr/bin/env bash
# sdk-deps.sh deletion safety: a venv directory this script did not create is
# refused with an error, never rm -rf'd; an owned one is rebuilt.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
deps=$here/sdk-deps.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# A stand-in python: enough of venv/pip for the script's rebuild path, with
# no network and no real interpreter.
fake=$work/fake-python
cat >"$fake" <<'STUB'
#!/usr/bin/env bash
case "$1" in
-c) exit 0 ;;
-m)
  if [[ $2 == venv ]]; then
    mkdir -p "$3/bin"
    printf '#!/usr/bin/env bash\nexit 0\n' >"$3/bin/python"
    chmod +x "$3/bin/python"
  fi
  exit 0 ;;
esac
exit 0
STUB
chmod +x "$fake"

# A directory that is not a sdk-deps.sh venv is refused, not deleted.
victim=$work/not-ours
mkdir "$victim"
echo keep-me >"$victim/keep-me.txt"
if ADX_SDK_VENV="$victim" bash "$deps" >/dev/null 2>"$work/refuse.err"; then
  echo "FAIL: an unowned ADX_SDK_VENV was accepted" >&2
  exit 1
fi
[[ -f $victim/keep-me.txt ]] || { echo "FAIL: keep-me.txt was deleted" >&2; exit 1; }
grep -q "refusing to remove" "$work/refuse.err"

# An owned venv with a stale stamp is rebuilt, not refused.
venv=$work/sdk-venv
PYTHON=$fake ADX_SDK_VENV="$venv" bash "$deps" >"$work/first.out" 2>/dev/null
[[ -x $venv/bin/python ]] || { echo "FAIL: the venv was not built" >&2; exit 1; }
echo stale >"$venv/.sdk-deps-stamp"
PYTHON=$fake ADX_SDK_VENV="$venv" bash "$deps" >"$work/second.out" 2>/dev/null
[[ -x $venv/bin/python ]] || { echo "FAIL: the owned venv was not rebuilt" >&2; exit 1; }
diff -q "$work/first.out" "$work/second.out" >/dev/null

echo "sdk-deps.sh deletion safety: OK"
