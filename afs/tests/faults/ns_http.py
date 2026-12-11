"""Fetch AFS loopback REST endpoints inside their process network namespace."""

import os
import shutil
import subprocess
import sys
from urllib.parse import urlparse


def _executable(name: str) -> str:
    path = shutil.which(name)
    if path is None:
        raise OSError(f"required executable not found: {name}")
    return path


def get_text(url: str, timeout: float = 5) -> str:
    port = urlparse(url).port
    namespace = {
        7401: os.environ["META_NS"],
        7402: os.environ["META_NS"],
        7403: os.environ["META_NS"],
        7501: os.environ["NODE_A_NS"],
        7511: os.environ["NODE_B_NS"],
        7521: os.environ["NODE_C_NS"],
    }.get(port)
    if namespace is None:
        raise ValueError(f"no AFS fault namespace is mapped to REST port {port}: {url}")
    code = (
        "import sys, urllib.request;"
        "sys.stdout.buffer.write(urllib.request.urlopen(sys.argv[1], timeout=float(sys.argv[2])).read())"
    )
    result = subprocess.run(
        [
            _executable("nsenter"),
            f"--net=/var/run/netns/{namespace}",
            "--",
            sys.executable,
            "-c",
            code,
            url,
            str(timeout),
        ],
        capture_output=True,
        check=False,
        timeout=timeout + 2,
    )
    if result.returncode:
        raise OSError(result.stderr.decode("utf-8", "replace").strip())
    return result.stdout.decode("utf-8")
