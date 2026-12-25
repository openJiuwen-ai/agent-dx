#!/usr/bin/env python3
"""Build the pinned external backend independently of the ADX product package."""

import argparse
import hashlib
import json
import logging
import os
import platform
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path


def _executable(name, environment=None, cwd=None):
    """Resolve an external command using the child's execution environment."""
    directory = os.getcwd() if cwd is None else os.path.abspath(cwd)
    search_path = os.pathsep.join(
        os.path.abspath(os.path.join(directory, entry)) for entry in os.get_exec_path(environment)
    )
    executable = shutil.which(name, path=search_path)
    if executable is None:
        raise FileNotFoundError(f"required executable not found: {name}")
    return os.path.abspath(executable)


ROOT = Path(__file__).resolve().parents[2]
SANDBOXD_BUILD_TARGETS = (
    'release-binary',
    'release-cli',
    'runc-shim',
    'sandbox-logger',
)
SANDBOXD_OUTPUTS = {
    'sandboxd': 'sandboxd',
    'sbox': 'sbox',
    'runc-shim': 'runc-shim',
    'sandbox-logger': 'sandbox-logger',
}


def run(args, **kw):
    return subprocess.check_output(list(map(str, args)), text=True, **kw).strip()


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def release_checksum(manifest, filename):
    matches = []
    for line in manifest.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].lstrip('*') == filename:
            if not re.fullmatch(r'[0-9a-fA-F]{64}', parts[0]):
                raise ValueError('invalid release checksum for ' + filename)
            matches.append(parts[0].lower())
    if len(matches) != 1:
        raise ValueError('expected one release checksum for ' + filename)
    return matches[0]


def download(url, output):
    subprocess.run(
        [
            _executable('curl'),
            '--fail',
            '--location',
            '--retry',
            '3',
            '--connect-timeout',
            '20',
            '--max-time',
            '900',
            url,
            '-o',
            str(output),
        ],
        check=True,
    )


def runtime_repository(component):
    """Resolve release inputs before passing a remote URL to git or logging it."""
    key = f'ADX_{component.upper()}_REPOSITORY'
    repository = os.getenv(key)
    if not repository:
        pins = json.loads((ROOT / 'third_party/sandboxd/artifacts.json').read_text())
        repository = pins['sandboxd_repository'] if component == 'sandboxd' else pins['gvisor']['repository']
    if not re.fullmatch(r'https://github\.com/[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_-][A-Za-z0-9_.-]*', repository):
        raise ValueError(f'{key} must be a GitHub HTTPS repository URL without credentials')
    return repository


def fetch_pinned_source(source, repository, revision, *, attempts=3, command=run, sleeper=time.sleep):
    if attempts < 1:
        raise ValueError('positive fetch attempts required')
    for attempt in range(1, attempts + 1):
        shutil.rmtree(source, ignore_errors=True)
        try:
            command(['git', 'init', source])
            command(['git', '-C', source, 'remote', 'add', 'origin', repository])
            command(['git', '-C', source, 'fetch', '--depth=1', 'origin', revision])
            command(['git', '-C', source, 'checkout', '--detach', 'FETCH_HEAD'])
            return
        except subprocess.CalledProcessError:
            if attempt == attempts:
                raise
            delay = 2 ** (attempt - 1)
            logging.warning("%s fetch attempt %d/%d failed; retrying in %ds", repository, attempt, attempts, delay)
            sleeper(delay)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--source', type=Path)
    p.add_argument('--redis-cli', type=Path, required=True)
    p.add_argument('--jobs', type=int, default=2)
    p.add_argument('--candidate-revision', help='Build an explicit sandboxd commit for independent OBS publication')
    a = p.parse_args()
    if platform.system() != 'Linux' or a.jobs < 1:
        raise ValueError('native Linux builder and positive jobs required')
    arch = {'x86_64': 'amd64', 'aarch64': 'arm64'}.get(platform.machine())
    if not arch:
        raise ValueError('unsupported architecture')
    target = {'amd64': 'x86_64-unknown-linux-gnu', 'arm64': 'aarch64-unknown-linux-gnu'}[arch]
    pinned = json.loads((ROOT / 'third_party/sandboxd/source.json').read_text())
    updating = a.candidate_revision and a.candidate_revision != pinned['revision']
    if a.candidate_revision:
        pinned['repository'] = runtime_repository('sandboxd')
        if not re.fullmatch(r'[0-9a-f]{40}', a.candidate_revision):
            raise ValueError('expected a full sandboxd commit SHA')
        pinned['revision'] = a.candidate_revision
    a.output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(prefix='adx-sandboxd-build-') as tmp:
        source = a.source.resolve() if a.source else Path(tmp) / 'source'
        if a.source is None:
            fetch_pinned_source(source, pinned['repository'], pinned['revision'])
        if run(['git', '-C', source, 'rev-parse', 'HEAD']) != pinned['revision'] or run(
            ['git', '-C', source, 'status', '--porcelain']
        ):
            raise ValueError('sandboxd source must match the clean pinned revision')
        if a.candidate_revision:
            if run(['git', '-C', source, 'remote', 'get-url', 'origin']) != pinned['repository']:
                raise ValueError('sandboxd repository mismatch')
            logging.info("Building %s@%s", pinned['repository'], pinned['revision'])
        for file in pinned['files']:
            checksum = sha(source / file['source'])
            if updating:
                file['sha256'] = checksum
            elif checksum != file['sha256']:
                raise ValueError('sandboxd source integrity mismatch')
        env = {**os.environ, 'GOFLAGS': '-p=' + str(a.jobs), 'GOMAXPROCS': str(a.jobs)}
        if a.candidate_revision:
            env['GOFLAGS'] += ' -trimpath -buildvcs=false'
        subprocess.run(
            [_executable('make', cwd=source, environment=env), 'RELEASE_GOARCH=' + arch, *SANDBOXD_BUILD_TARGETS],
            cwd=source,
            env=env,
            check=True,
        )
        for destination, source_name in SANDBOXD_OUTPUTS.items():
            shutil.copy2(source / 'output' / source_name, a.output / destination)
        versions = dict(
            line.split('=', 1)
            for line in (source / 'third_party/runtime-versions.env').read_text().splitlines()
            if line and not line.startswith('#') and '=' in line
        )
        url = versions['RUNC_RELEASE_BASE_URL'] + '/v' + versions['RUNC_VERSION'] + '/'
        expected = versions.get(f'RUNC_{arch.upper()}_SHA256')
        if not expected and (arch == 'amd64' or a.candidate_revision):
            raise ValueError('missing pinned runc checksum for ' + arch)
        if not expected:
            checksums = Path(tmp) / 'runc.sha256sum'
            download(url + 'runc.sha256sum', checksums)
            expected = release_checksum(checksums.read_text(), 'runc.' + arch)
        binary_url = url + 'runc.' + arch
        if a.candidate_revision and binary_url.startswith('https://github.com/opencontainers/runc/releases/download/'):
            try:
                download('https://gh-proxy.com/' + binary_url, a.output / 'runc')
            except subprocess.CalledProcessError:
                download(binary_url, a.output / 'runc')
        else:
            download(binary_url, a.output / 'runc')
        if sha(a.output / 'runc') != expected:
            raise ValueError('runc checksum mismatch')
        (a.output / 'runc').chmod(0o755)
        if '7.2.5' not in run([a.redis_cli.resolve(), '--version']):
            raise ValueError('Redis CLI version mismatch')
        shutil.copy2(a.redis_cli, a.output / 'redis-cli')
        files = {p.name: sha(p) for p in a.output.iterdir() if p.is_file()}
        (a.output / 'manifest.json').write_text(
            json.dumps(
                {
                    'sandboxd_repository': pinned['repository'],
                    'sandboxd_revision': pinned['revision'],
                    'target': target,
                    'runc_version': versions['RUNC_VERSION'],
                    'files': dict(sorted(files.items())),
                    **({'source_files': pinned['files']} if a.candidate_revision else {}),
                },
                indent=2,
            )
            + '\n'
        )


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(message)s')
    main()
