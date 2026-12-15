"""Check the read-only Execd tree from inside a runsc guest."""

import errno
import hashlib
import json
import logging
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


def readonly(operation):
    try:
        operation()
    except OSError as error:
        if error.errno in (errno.EROFS, errno.EACCES, errno.EPERM):
            logging.info(errno.errorcode[error.errno])
            return
        raise
    raise AssertionError('write to read-only platform tree succeeded')


def check(digest):
    root = Path('/__adx')
    binary = root / 'usr/local/bin/adx-execd'
    mounts = [line for line in Path('/proc/self/mountinfo').read_text().splitlines() if line.split()[4] == str(root)]
    if len(mounts) != 1 or 'ro' not in mounts[0].split()[5].split(','):
        raise AssertionError(mounts)
    if (not binary.is_file() or not os.access(binary, os.X_OK)
            or hashlib.sha256(binary.read_bytes()).hexdigest() != digest):
        raise AssertionError('missing or unexpected Execd')
    paths, hits = scan(root)
    logging.info(json.dumps({'layout': 'bind', 'mount': mounts, 'sha256': digest, 'hits': hits}))
    filesystem = mounts[0].split(' - ')[1].split()[0]
    if filesystem != '9p':
        raise AssertionError(f'unexpected runsc mount type: {filesystem}')
    expected = {binary, binary.parent, binary.parents[1], binary.parents[2], root}
    if hits or set(paths) != expected:
        raise AssertionError('unexpected bind layout')
    for path in paths:
        info = path.lstat()
        if (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) != (0, 0, 0o555) or path.is_symlink():
            raise AssertionError(str(path))
    readonly(lambda: (root / 'probe').touch())
    readonly(lambda: os.chown(binary, 10000, 10000))
    readonly(binary.unlink)


if __name__ == '__main__':
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format='%(message)s')
    check(sys.argv[1])
