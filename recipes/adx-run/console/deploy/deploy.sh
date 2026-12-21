#!/usr/bin/env bash
# Deploy a published image containing the adx-run Console binary.
set -Eeuo pipefail
umask 077
CHART=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
WORK=${WORK:-$HOME/adx-console-cluster}
KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
CONTEXT=${CONTEXT:-}
NAMESPACE=${NAMESPACE:-}
TENANT_ID=${TENANT_ID:-}
SHARED_CLAIM=${SHARED_CLAIM:-}
RELEASE=${RELEASE:-adx-console}
PROXY_IMAGE=${PROXY_IMAGE:-}
CREDENTIALS_DIR=${CREDENTIALS_DIR:-$WORK/source}
PUBLIC_ORIGIN=${PUBLIC_ORIGIN:-https://localhost:28443}
MODE=deploy
for arg in "$@"; do
  case "$arg" in
    --help|-h)
      printf '%s\n' 'Usage: bash deploy.sh [--prepare-only | --check-only]' \
        'First deployment: set TENANT_ID, CREDENTIALS_DIR, GATEWAY_URL, PLATFORM_URL (HTTPS, verified certificate SAN).' \
        'IMAGE_REPOSITORY and IMAGE_TAG: published image, required except with --prepare-only.' \
        'WORK: private configuration directory; existing config and credentials are preserved.' \
        'Deploy: set CONTEXT, NAMESPACE, KUBECONFIG, CONFIRM_SERVER (API server URL) and CONFIRM_TARGET=context/namespace/release. Set SHARED_CLAIM for shared storage.' \
        'Optional: MAPPINGS_FILE, TERMINAL_PROFILES_FILE, VALUES_FILE, IMAGE_PULL_SECRET.' \
        'Optional: TLS_CERT_FILE + TLS_KEY_FILE for browser HTTPS; otherwise localhost test certificate.' \
        '--prepare-only: create local configuration; no cluster changes/build/push.' \
        '--check-only: validate existing files and Helm render; no writes or cluster changes.'
      exit 0 ;;
    --prepare-only) MODE=prepare ;;
    --check-only) MODE=check ;;
    *) printf 'Unknown argument: %s\n' "$arg" >&2; exit 2 ;;
  esac
done
export CHART WORK CREDENTIALS_DIR PUBLIC_ORIGIN TENANT_ID
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
if [[ $MODE == deploy ]]; then
  [[ -n $CONTEXT && -n $NAMESPACE ]] || die 'Specify CONTEXT and NAMESPACE'
  [[ ${CONFIRM_TARGET:-} == "$CONTEXT/$NAMESPACE/$RELEASE" ]] || die "Confirm target with CONFIRM_TARGET=$CONTEXT/$NAMESPACE/$RELEASE"
  [[ $RELEASE =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]] || die 'Invalid release name'
  command -v kubectl >/dev/null || die "Missing tool: kubectl"
  k() { kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" -n "$NAMESPACE" "$@"; }
  server=$(k config view --minify -o jsonpath='{.clusters[0].cluster.server}')
  [[ -n $server && $server == "${CONFIRM_SERVER:-}" ]] || die 'CONFIRM_SERVER must match the selected kubeconfig API server URL'
  cluster=(--kubeconfig "$KUBECONFIG" --kube-context "$CONTEXT" -n "$NAMESPACE")
fi
if [[ $MODE != prepare ]]; then
  [[ -n ${IMAGE_REPOSITORY:-} && -n ${IMAGE_TAG:-} ]] || die 'Set IMAGE_REPOSITORY and IMAGE_TAG to a published image'
  [[ $IMAGE_TAG =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || die 'Invalid IMAGE_TAG'
  [[ $IMAGE_REPOSITORY =~ ^[a-z0-9][a-z0-9.:/_-]*$ ]] || die 'Invalid IMAGE_REPOSITORY'
  [[ -z $PROXY_IMAGE || $PROXY_IMAGE =~ ^[a-z0-9][A-Za-z0-9.:/@_-]*$ ]] || die 'Invalid PROXY_IMAGE'
  for name in "$SHARED_CLAIM" "${IMAGE_PULL_SECRET:-}" "$RELEASE"; do
    [[ -z $name || $name =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]] || die 'Invalid resource name'
  done
  [[ $IMAGE_TAG != *REPLACE* ]] || die 'Replace placeholder IMAGE_TAG'
fi
for tool in python3 helm openssl; do command -v "$tool" >/dev/null || die "Missing tool: $tool"; done
if [[ -f $WORK/config/config.json ]]; then
  python3 - <<'PYCONFIG'
import json
import os
from pathlib import Path

config = json.loads((Path(os.environ['WORK']) / 'config/config.json').read_text())
example = json.loads((Path(os.environ['CHART']).parent / 'config.example.json').read_text())
example.update(shared_files={'mappings_file': '', 'directory_entries_limit': 0},
               terminal_profiles_file=None, platform_admins=[{'admin_id': '', 'display_name': '', 'token_sha256': ''}])

def check_fields(value, model, path=''):
    if isinstance(model, dict) and isinstance(value, dict):
        for key, child in value.items():
            if key not in model:
                raise SystemExit(f'Unknown config.json field: {path}{key}')
            check_fields(child, model[key], f'{path}{key}.')
    elif isinstance(model, list) and isinstance(value, list):
        for index, child in enumerate(value):
            check_fields(child, model[0], f'{path[:-1]}[{index}].')

check_fields(config, example)
if not config.get('platform_admins') and not config.get('tenants'):
    raise SystemExit('At least one login identity is required')
PYCONFIG
fi
if [[ $MODE != check ]]; then
  mkdir -p "$WORK/config" "$WORK/credentials" "$WORK/tls"
  chmod 700 "$WORK" "$WORK/config" "$WORK/credentials" "$WORK/tls"
  python3 - <<'PY'
import getpass
import hashlib
import json
import os
import secrets
from pathlib import Path

root = Path(os.environ['WORK'])
path = root / 'config/config.json'
def save(path, data):
    if path.exists():
        path.chmod(0o600)
    with path.open('wb') as file:
        path.chmod(0o600)
        file.write(data)

if not path.exists():
    for key in ('GATEWAY_URL', 'PLATFORM_URL'):
        if not os.environ.get(key):
            raise SystemExit(f'First initialization requires {key}; verify upstream certificate SAN first')
    config = json.loads((Path(os.environ['CHART']).parent / 'config.example.json').read_text())
    tokens = {}
    tenant = os.environ['TENANT_ID']
    if not tenant.strip() or not tenant.isprintable() or len(tenant.encode()) > 512:
        raise SystemExit('Set a valid TENANT_ID')
    for identity in ('operator', 'tenant'):
        token = getpass.getpass(f'Set {identity} Console login token: ')
        if len(token.strip()) < 32 or len(set(token)) < 12 or token != getpass.getpass('Confirm token: '):
            raise SystemExit('Use matching random tokens with at least 32 characters and 12 distinct characters')
        tokens[identity] = hashlib.sha256(token.encode()).hexdigest()
    gateway = os.environ['GATEWAY_URL'].rstrip('/')
    config.update(listen='127.0.0.1:8088', public_origin=os.environ['PUBLIC_ORIGIN'],
                  upstream_ca_file='/run/secrets/ca.pem', shared_files=None,
                  terminal_profiles_file=None)
    config['agent_api']['base_url'] = gateway + '/api/agent/v2'
    config['apiserver']['base_url'] = os.environ['PLATFORM_URL'].rstrip('/')
    config['ingress']['base_url'] = gateway
    config['platform_admins'] = [{'admin_id': 'operator', 'display_name': 'Operator', 'token_sha256': tokens['operator']}]
    config['tenants'] = [{
        'tenant_id': tenant, 'display_name': os.environ.get('TENANT_DISPLAY_NAME', tenant),
        'admin_token_sha256': tokens['tenant'],
        'upstream_token_file': '/run/secrets/tenant-key',
    }]
    # Check all source credentials before writing configuration.
    source = Path(os.environ['CREDENTIALS_DIR'])
    credentials = {name: (source / name).read_bytes() for name in ('ca.pem', 'tenant-key')}
    if any(not data.strip() for data in credentials.values()):
        raise SystemExit('Empty upstream credential')
    for name, data in credentials.items():
        save(root / 'credentials' / name, data)
    session = root / 'credentials/console-session'
    if not session.exists():
        save(session, secrets.token_bytes(32))
    save(path, json.dumps(config, ensure_ascii=False, indent=2).encode())
else:
    config = json.loads(path.read_text())
    print('Preserving existing config, login hashes and credentials; edit WORK files to change them.')
for variable, filename, field in (
        ('MAPPINGS_FILE', 'storage-mappings.json', 'shared_files'),
        ('TERMINAL_PROFILES_FILE', 'terminal-profiles.json', 'terminal_profiles_file')):
    if os.environ.get(variable):
        data = Path(os.environ[variable]).read_bytes()
        json.loads(data)
        save(root / 'config' / filename, data)
        config[field] = ({'mappings_file': '/etc/adx-console/' + filename, 'directory_entries_limit': 1000}
                         if field == 'shared_files' else '/etc/adx-console/' + filename)
        save(path, json.dumps(config, ensure_ascii=False, indent=2).encode())
print('Local configuration prepared; login tokens are not printed.')
PY
  if [[ -n ${TLS_CERT_FILE:-} || -n ${TLS_KEY_FILE:-} ]]; then
    [[ -f ${TLS_CERT_FILE:-} && -f ${TLS_KEY_FILE:-} ]] || die 'Provide both TLS_CERT_FILE and TLS_KEY_FILE'
    install -m 600 "$TLS_CERT_FILE" "$WORK/tls/tls.crt"
    install -m 600 "$TLS_KEY_FILE" "$WORK/tls/tls.key"
  elif [[ ! -f $WORK/tls/tls.crt && ! -f $WORK/tls/tls.key ]]; then
    [[ $PUBLIC_ORIGIN == https://localhost:* ]] || die 'Non-localhost origin requires TLS_CERT_FILE and TLS_KEY_FILE'
    openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 7 \
      -keyout "$WORK/tls/tls.key" -out "$WORK/tls/tls.crt" \
      -subj '/CN=localhost' -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1'
  fi
fi
# Validate local input without printing credentials. This is not the Rust config validator.
export RELEASE IMAGE_REPOSITORY PROXY_IMAGE
python3 - <<'PY'
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
root = Path(os.environ['WORK'])
c = json.loads((root / 'config/config.json').read_text())
if c['listen'] != '127.0.0.1:8088':
    raise SystemExit('Chart requires listen=127.0.0.1:8088')
for url in (c['public_origin'], c['agent_api']['base_url'], c['apiserver']['base_url'], c['ingress']['base_url']):
    p = urlsplit(url)
    if p.scheme != 'https' or not p.hostname or p.username or p.password or p.query or p.fragment:
        raise SystemExit('Invalid HTTPS endpoint')
if len((root / 'credentials/console-session').read_bytes()) < 32:
    raise SystemExit('Session secret must contain at least 32 bytes')
for name in ('ca.pem', 'tenant-key'):
    if not (root / 'credentials' / name).read_bytes().strip():
        raise SystemExit('Empty credential: ' + name)
for field in ('shared_files', 'terminal_profiles_file'):
    if c.get(field):
        filename = c[field]['mappings_file'] if field == 'shared_files' else c[field]
        prefix = '/etc/adx-console/'
        if not filename.startswith(prefix) or '/' in filename[len(prefix):]:
            raise SystemExit('Optional configuration must be a direct file under /etc/adx-console')
        data = json.loads((root / 'config' / filename[len(prefix):]).read_text())
        if field == 'shared_files':
            if not data['revision'] or not data['domains']:
                raise SystemExit('Empty storage mapping')
            for domain in data['domains']:
                if domain['read_only_root'] != '/srv/adx-shared' or not domain.get('mount_source'):
                    raise SystemExit('Expected /srv/adx-shared and verified mount_source')
                if '<' in json.dumps(domain):
                    raise SystemExit('Replace storage mapping placeholders')
print('Local input checks passed; SAN/Volume/permissions require deployed verification.')
PY
openssl x509 -in "$WORK/credentials/ca.pem" -noout >/dev/null
openssl x509 -in "$WORK/tls/tls.crt" -checkend 0 -noout >/dev/null || die 'Browser certificate missing or expired'
cert_key=$(openssl x509 -in "$WORK/tls/tls.crt" -pubkey -noout)
private_key=$(openssl pkey -in "$WORK/tls/tls.key" -pubout)
[[ $cert_key == "$private_key" ]] || die 'Browser certificate/private key mismatch'
if [[ $MODE == prepare ]]; then
  printf 'Prepared: %s\nNext: edit config/optional profiles/mappings and run this script to deploy.\n' "$WORK"
  exit 0
fi
args=(-f "$CHART/values.yaml")
[[ -z ${VALUES_FILE:-} ]] || args+=(-f "$VALUES_FILE")
args+=(--set-literal "image.repository=$IMAGE_REPOSITORY" --set-literal "image.tag=$IMAGE_TAG")
[[ -z $PROXY_IMAGE ]] || args+=(--set-literal "proxyImage=$PROXY_IMAGE")
[[ -z ${IMAGE_PULL_SECRET:-} ]] || args+=(--set-literal "imagePullSecrets[0].name=$IMAGE_PULL_SECRET")
shared=$(python3 -c 'import json,os;from pathlib import Path;print(str(bool(json.loads((Path(os.environ["WORK"])/"config/config.json").read_text()).get("shared_files"))).lower())')
if [[ $shared == true ]]; then
  [[ -n $SHARED_CLAIM ]] || die 'Set SHARED_CLAIM for shared storage'
  args+=(--set-literal "sharedStorage.claimName=$SHARED_CLAIM")
fi
prefix="$RELEASE-$(openssl rand -hex 8)"
args+=(--set "sharedStorage.enabled=$shared" --set-literal sharedStorage.mountPath=/srv/adx-shared
  --set-literal "secretPrefix=$prefix")
helm lint "$CHART" "${args[@]}"
if [[ $MODE == check ]]; then
  helm template "$RELEASE" "$CHART" -n "${NAMESPACE:-default}" "${args[@]}" >/dev/null
  printf '%s\n' 'Check passed; no build, cluster writes or file changes performed.'
  exit 0
fi
k get namespace "$NAMESPACE" >/dev/null
[[ $shared != true ]] || k get pvc "$SHARED_CLAIM" >/dev/null
# Explicit file allowlist prevents uploading unrelated backups from WORK.
config_args=(--from-file="config.json=$WORK/config/config.json")
for name in storage-mappings.json terminal-profiles.json; do
  [[ ! -f $WORK/config/$name ]] || config_args+=(--from-file="$name=$WORK/config/$name")
done
helm template "$RELEASE" "$CHART" -n "$NAMESPACE" "${args[@]}" > "$WORK/rendered.yaml"
k apply --dry-run=server -f "$WORK/rendered.yaml" >/dev/null
# Versioned names allow Helm to roll back to the previous credentials on failure.
printf 'Creating Secrets with prefix %s in %s/%s\n' "$prefix" "$CONTEXT" "$NAMESPACE"
k create secret generic "$prefix-config" "${config_args[@]}"
k create secret generic "$prefix-credentials" \
  --from-file="ca.pem=$WORK/credentials/ca.pem" --from-file="tenant-key=$WORK/credentials/tenant-key" \
  --from-file="console-session=$WORK/credentials/console-session"
k create secret tls "$prefix-tls" --cert="$WORK/tls/tls.crt" --key="$WORK/tls/tls.key"
helm upgrade --install "$RELEASE" "$CHART" \
  "${cluster[@]}" \
  "${args[@]}" --atomic --wait --timeout 5m
k rollout status "deployment/$RELEASE" --timeout=180s
k get pods -l "app.kubernetes.io/name=$RELEASE" -o wide
printf '\nDeployed image: %s:%s\n' "$IMAGE_REPOSITORY" "$IMAGE_TAG"
printf 'Access (leave running):\nkubectl --kubeconfig %q --context %q -n %q port-forward service/%q 28443:8443 --address=127.0.0.1\n' "$KUBECONFIG" "$CONTEXT" "$NAMESPACE" "$RELEASE"
printf '%s\n' 'Open configured public_origin + /console/. Verify login, templates, files, PTY separately.'
