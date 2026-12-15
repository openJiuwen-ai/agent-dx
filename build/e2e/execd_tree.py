"""Guest probe for the original distributed-dedup permission scan and Execd bind."""

import errno
import hashlib
import json
import os
import stat
import sys
from pathlib import Path


def scan(root):
    hits = []
    paths = [root, *root.rglob('*')]
    for path in paths:
        info = path.lstat()
        mode = info.st_mode
        if not (stat.S_ISREG(mode) or stat.S_ISDIR(mode)):
            continue
        if info.st_uid >= 10000 or info.st_gid >= 10000 or mode & 0o022:
            hits.append([str(path), stat.filemode(mode), info.st_uid, info.st_gid, oct(stat.S_IMODE(mode))])
    return paths, hits


def readonly(operation, *, require_erofs=False):
    try:
        operation()
    except OSError as error:
        if error.errno == errno.EROFS or (not require_erofs and error.errno in (errno.EACCES, errno.EPERM)):
            sys.stdout.write(errno.errorcode[error.errno] + "\n")
            return
        raise
    raise AssertionError('write to read-only platform tree succeeded')


def check(layout, digest):
    root = Path('/__adx')
    binary = root / 'usr/local/bin/adx-execd'
    mounts = [line for line in Path('/proc/self/mountinfo').read_text().splitlines() if line.split()[4] == str(root)]
    if len(mounts) != 1 or 'ro' not in mounts[0].split()[5].split(','):
        raise AssertionError(mounts)
    if (not binary.is_file() or not os.access(binary, os.X_OK)
            or hashlib.sha256(binary.read_bytes()).hexdigest() != digest):
        raise AssertionError('missing or unexpected Execd')
    paths, hits = scan(root)
    sys.stdout.write(json.dumps({'layout': layout, 'mount': mounts, 'sha256': digest, 'hits': hits}) + '\n')
    filesystem = mounts[0].split(' - ')[1].split()[0]
    if filesystem != {'erofs': 'erofs', 'bind': '9p'}[layout]:
        raise AssertionError(f'unexpected runsc mount type: {filesystem}')
    if layout == 'erofs':
        if not any(entry[0] == '/__adx/tmp' and entry[-1] == '0o1777' for entry in hits):
            raise AssertionError('missing sticky tmp control')
        readonly(lambda: os.chown(root / 'tmp', 10000, 10000), require_erofs=True)
        return
    expected = {binary, binary.parent, binary.parents[1], binary.parents[2], root}
    if layout != 'bind' or hits or set(paths) != expected:
        raise AssertionError('unexpected bind layout')
    for path in paths:
        info = path.lstat()
        if (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) != (0, 0, 0o555) or path.is_symlink():
            raise AssertionError(str(path))
    readonly(lambda: (root / 'probe').touch())
    readonly(lambda: os.chown(binary, 10000, 10000))
    readonly(binary.unlink)


if __name__ == '__main__':
    check(sys.argv[1], sys.argv[2])
