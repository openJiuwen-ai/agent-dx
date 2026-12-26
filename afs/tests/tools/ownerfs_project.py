"""Time a generated dependency tree and editor saves beside a busy sibling directory."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import logging
import math
import os
from pathlib import Path
import resource
import shutil
import sys
from threading import Event
import time
import zipfile


METRICS = ("unpack_ns", "scan_ns", "delete_ns", "rebuild_ns",
           "save_before_p95_ns", "save_loaded_p95_ns", "save_after_p95_ns")
BACKGROUND_BYTES = 4 * 1024**2
SAVE_INTERVAL_NS = 10_000_000


def package():
    """Build one deterministic, in-memory archive before starting the timers."""
    expected = {}
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for module in range(4):
            for index in range(8):
                name = f"dependency-{module}/source-{index}.py"
                data = hashlib.sha256(name.encode()).digest() * 128
                expected[name] = data
                archive.writestr(zipfile.ZipInfo(name), data, compress_type=zipfile.ZIP_DEFLATED)
    return buffer.getvalue(), expected


def unpack(tree, archive):
    tree.mkdir()
    with zipfile.ZipFile(io.BytesIO(archive)) as items:
        for name in items.namelist():
            relative = Path(name)
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("invalid dependency path")
            path = tree / relative
            path.parent.mkdir(exist_ok=True)
            with path.open("xb") as stream:
                stream.write(items.read(name))


def scan(tree, expected):
    directories = list(tree.iterdir())
    if {p.name for p in directories} != {Path(name).parent.name for name in expected}:
        raise ValueError("project directory entries differ")
    files = []
    for directory in directories:
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError(f"unexpected project entries: {directory}")
        files.extend(directory.iterdir())
    if sorted(path.relative_to(tree).as_posix() for path in files) != sorted(expected):
        raise ValueError("project entries differ")
    digest = hashlib.sha256()
    for path in sorted(files):
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"unexpected project entry: {path}")
        data = path.read_bytes()
        if data != expected[path.relative_to(tree).as_posix()]:
            raise ValueError(f"wrong dependency content: {path}")
        digest.update(data)
    return digest.hexdigest()


def project_tree(tree):
    archive, expected = package()
    start = time.monotonic_ns()
    unpack(tree, archive)
    extracted = time.monotonic_ns()
    digest = scan(tree, expected)
    scanned = time.monotonic_ns()
    shutil.rmtree(tree)
    deleted = time.monotonic_ns()
    unpack(tree, archive)
    rebuilt = time.monotonic_ns()
    if scan(tree, expected) != digest:
        raise ValueError("rebuilt project differs")
    return {"files": len(expected), "sha256": digest, "archive_sha256": hashlib.sha256(archive).hexdigest(),
            "unpack_ns": extracted - start, "scan_ns": scanned - extracted, "delete_ns": deleted - scanned,
            "rebuild_ns": rebuilt - deleted}


def save(path, data):
    pending = path.with_suffix(".tmp")
    with pending.open("xb", buffering=0) as stream:
        count = stream.write(data)
        if count != len(data):
            raise ValueError(f"short write to {pending}: {count}")
        os.fsync(stream.fileno())
    pending.replace(path)
    if path.read_bytes() != data:
        raise ValueError(f"wrong readback from {path}")


def resources():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return {"user_s": usage.ru_utime, "system_s": usage.ru_stime,
            "peak_rss_kib": usage.ru_maxrss // 1024 if sys.platform == "darwin" else usage.ru_maxrss,
            "open_fds": len(os.listdir("/proc/self/fd")) if sys.platform == "linux" else None}


def background(path, ready, stop):
    """Rotate a single large file. Report only fully verified completions."""
    completions = []
    started = last = time.monotonic_ns()
    longest = 0
    while not stop.is_set():
        block = hashlib.sha256(str(len(completions)).encode()).digest()
        save(path, block * (BACKGROUND_BYTES // len(block)))
        now = time.monotonic_ns()
        longest = max(longest, now - last)
        completions.append(now)
        last = now
        ready.set()
    return completions, {"count": len(completions), "bytes_per_save": BACKGROUND_BYTES,
                         "elapsed_ns": last - started, "max_no_progress_ns": longest}


def foreground(path, phase, seconds=0, worker=None):
    """At most 100 saves/s. Pacing is outside latency, but inside completion gaps."""
    durations = []
    start = last = time.monotonic_ns()
    deadline = start + seconds * 10**9
    longest = 0
    while True:
        if worker is not None and worker.done():
            worker.result()
            raise RuntimeError("neighbor stopped before the loaded phase ended")
        body = hashlib.sha256(f"{phase}/{len(durations)}".encode()).digest() * 128
        begin = time.monotonic_ns()
        save(path, body)
        now = time.monotonic_ns()
        durations.append(now - begin)
        longest = max(longest, now - last)
        last = now
        if seconds and now >= deadline:
            break
        if not seconds and len(durations) == 24:
            break
        remaining = begin + SAVE_INTERVAL_NS - now
        if remaining > 0:
            time.sleep(remaining / 10**9)
    durations.sort()
    return {"count": len(durations), "elapsed_ns": last - start, "start_ns": start, "end_ns": last,
            "p95_ns": durations[math.ceil(len(durations) * 0.95) - 1],
            "p99_ns": durations[math.ceil(len(durations) * 0.99) - 1], "max_no_progress_ns": longest}


def run(root, duration_seconds):
    if not isinstance(duration_seconds, int) or isinstance(duration_seconds, bool) or not 1 <= duration_seconds <= 600:
        raise ValueError("duration must be 1..600 seconds")
    root.mkdir(mode=0o700)
    try:
        project = project_tree(root / "vendor")
        editor, neighbor = root / "editor", root / "neighbor"
        editor.mkdir()
        neighbor.mkdir()
        current = editor / "current"
        usage = {"before": resources()}
        phases = {"before": foreground(current, "before")}
        ready, stop = Event(), Event()
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="afs-neighbor") as pool:
            worker = pool.submit(background, neighbor / "large", ready, stop)
            worker.add_done_callback(lambda _: ready.set())
            try:
                if not ready.wait(timeout=60):
                    raise TimeoutError("no verified neighbor write")
                usage["loaded"] = resources()
                loaded = foreground(current, "loaded", duration_seconds, worker)
            finally:
                stop.set()
            completions, neighbor_stats = worker.result()
        overlap = sum(loaded["start_ns"] <= end <= loaded["end_ns"] for end in completions)
        if not overlap:
            raise ValueError("no verified neighbor progress during foreground load")
        neighbor_stats["overlap_count"] = overlap
        phases["loaded"] = loaded
        phases["after"] = foreground(current, "after")
        usage["after"] = resources()
        metrics = {key: project[key] for key in METRICS[:4]}
        for name, stats in phases.items():
            metrics[f"save_{name}_p95_ns"] = stats["p95_ns"]
        if min(metrics.values()) <= 0:
            raise ValueError("invalid timing")
        return {"metrics": metrics, "project": project, "foreground": phases, "background": neighbor_stats,
                "duration_seconds": duration_seconds, "resources": usage,
                "scope": "one client process, sibling directories on the same mount"}
    finally:
        shutil.rmtree(root)


if __name__ == "__main__":
    output = logging.Logger(__name__, level=logging.INFO)
    output.addHandler(logging.StreamHandler(sys.stdout))
    output.info("%s", json.dumps(run(Path(sys.argv[1]), int(sys.argv[2])), allow_nan=False))
