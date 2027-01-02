"""Client-side timings. Control traffic and inter-host clock offsets never enter a sample."""

import hashlib
import json
from pathlib import Path
from posixpath import join

from tools import benchlib, ownerfs_project

HERE = Path(__file__).resolve().parent
SMALL = (HERE / "ownerfs_workload.py").read_text()
PROJECT = (HERE / "ownerfs_project.py").read_text()
SEQUENTIAL = (HERE / "io_workload.py").read_text()
PHASES = {"publish": ("create_write", "fsync", "close", "rename"),
          "first": ("stat", "open", "read_close"),
          "repeat": ("stat", "open", "read_close"), "remove": ("unlink",)}
COUNTERS = r"^afs_(ownerfiles_rpc_duration_seconds_count|fuse_callbacks_total)"


def routes(path):
    if path in ("remote-fuse", "nfs"):
        return ((path + ".from-home", "bind", path), (path + ".to-home", path, "bind"))
    return ((path, path, path),)


def probe(cluster, endpoint, source, *args, timeout=300):
    role, _ = endpoint
    code = 'if not __debug__: raise RuntimeError("optimized Python is unsupported")\n' + source
    result = cluster.python(role, code, *args, timeout=timeout)
    return json.loads(result["stdout"])


def run_route(cluster, run, writer, reader, route, params):
    for workers in params["workers"]:
        label = f"{route}.w{workers}"
        for phase in PHASES:
            action = phase if phase in ("publish", "remove") else "verify"
            endpoint = reader if action == "verify" else writer
            run[label + "." + phase] = probe(cluster, endpoint, SMALL, action, join(endpoint[1], label),
                                             label, params["files"], workers)
    name = route + ".large"
    for phase in ("write", "first", "repeat"):
        endpoint = writer if phase == "write" else reader
        run[name + "." + phase] = probe(
            cluster, endpoint, SEQUENTIAL, "write" if phase == "write" else "read", join(endpoint[1], name),
            "--bytes", params["size"], "--request-bytes", params["request"], "--measure", timeout=900)
    cluster.python(writer[0], "os.unlink(sys.argv[1])", join(writer[1], name))


def measure(cluster, paths, params, raw):
    for path in params["paths"]:
        before = {role: cluster.health(role, "/metrics") for role in ("A", "B")}
        for route, sender, receiver in routes(path):
            run_route(cluster, raw, paths[sender], paths[receiver], route, params)
        seconds = params["extended_seconds"]
        if seconds:
            endpoint = paths[path]
            raw[path + ".project"] = probe(cluster, endpoint, PROJECT, join(endpoint[1], "project-" + path),
                                           seconds, timeout=seconds + 300)
        for role in before:
            after = cluster.health(role, "/metrics")
            delta = benchlib.metrics_delta(before[role], after, COUNTERS)
            cluster.record(f"rpc.{path}.{role}", delta)
        cluster.record("measured." + path, list(raw))


def small_digest(label, count):
    expected = hashlib.sha256()
    for index in range(count):
        relative = join(f"shard-{index % 16:02d}", f"item-{index:08d}")
        expected.update(hashlib.sha256(join(label, relative).encode()).digest() * 128)
    return expected.hexdigest()


def small_metrics(raw, label, workers, count):
    expected = small_digest(label, count)
    timings = {}
    for phase, operations in PHASES.items():
        key = label + "." + phase
        item = raw[key]
        action = phase if phase in ("publish", "remove") else "verify"
        if (item["action"], item["generation"], item["workers"], item["files"]) != (action, label, workers, count):
            raise ValueError(f"wrong workload at {key}")
        if item["sha256"] != expected or item["operations"].keys() != set(operations):
            raise ValueError(f"wrong data or operations at {key}")
        timings[key + ".total_ns"] = item["total_ns"]
        if action == "verify":
            timings[key + ".list_ns"] = item["list_ns"]
        for operation in operations:
            values = item["operations"][operation]
            if values["count"] != count or not 0 < values["p50_ns"] <= values["p95_ns"] <= values["p99_ns"]:
                raise ValueError(f"invalid {operation} samples at {key}")
            for percentile in ("p95_ns", "p99_ns"):
                timings[f"{key}.{operation}.{percentile}"] = values[percentile]
    return timings


def large_metrics(raw, route, size, request, expected):
    timings = {}
    for phase in ("write", "first", "repeat"):
        key = route + ".large." + phase
        item = raw[key]
        action = "write" if phase == "write" else "read"
        if (item["operation"], item["bytes"], item["request_bytes"]) != (action, size, request):
            raise ValueError(f"wrong sequential input at {key}")
        if item["sha256"] != expected or item["payload_calls"] != (size + request - 1) // request:
            raise ValueError(f"incomplete large file at {key}")
        if item["validation_read_bytes_outside_timing"] != (size if action == "write" else 0):
            raise ValueError(f"unverified payload at {key}")
        clock = item["measurement"]
        if not 0 < clock["delivery_ns"] <= clock["data_sync_or_read_verified_ns"] <= clock["complete_ns"]:
            raise ValueError(f"invalid sequential clock at {key}")
        timings[key + ".complete_ns"] = clock["complete_ns"]
        timings[key + ".delivery_ns"] = clock["delivery_ns"]
        if action == "write":
            timings[key + ".synced_ns"] = clock["data_sync_or_read_verified_ns"]
    return timings


def verify_project(item, seconds):
    project = item["project"]
    _, expected = ownerfs_project.package()
    digest = hashlib.sha256()
    for name in sorted(expected):
        digest.update(expected[name])
    if project["files"] != len(expected) or project["sha256"] != digest.hexdigest():
        raise ValueError("wrong extracted project")
    for name in ownerfs_project.METRICS[:4]:
        if project[name] != item["metrics"][name]:
            raise ValueError("project timing mismatch")
    for phase in ("before", "loaded", "after"):
        stats = item["foreground"][phase]
        if stats["count"] < 1 or stats["p95_ns"] != item["metrics"][f"save_{phase}_p95_ns"]:
            raise ValueError("missing or incorrect foreground observations")
    background = item["background"]
    if item["duration_seconds"] != seconds or not 0 < background["overlap_count"] <= background["count"]:
        raise ValueError("project sample has no concurrent background progress")
    if item["foreground"]["loaded"]["elapsed_ns"] < seconds * 10**9:
        raise ValueError("short background load window")


def timings_from(raw, params):
    """Enumerate required operations from requested inputs, independently of observed metrics."""
    metrics = {}
    expected = hashlib.sha256()
    block = b"w" * params["request"]
    for offset in range(0, params["size"], len(block)):
        expected.update(block[:params["size"] - offset])
    for path in params["paths"]:
        for route, _, _ in routes(path):
            for workers in params["workers"]:
                metrics.update(small_metrics(raw, f"{route}.w{workers}", workers, params["files"]))
            metrics.update(large_metrics(raw, route, params["size"], params["request"], expected.hexdigest()))
        if params["extended_seconds"]:
            item = raw[path + ".project"]
            verify_project(item, params["extended_seconds"])
            for name in ownerfs_project.METRICS:
                metrics[f"{path}.project.{name}"] = item["metrics"][name]
    return metrics


def expected_metrics(params):
    """Names known before collecting either arm, including all requested directions."""
    names = set()
    for path in params["paths"]:
        for route, _, _ in routes(path):
            for workers in params["workers"]:
                for phase, operations in PHASES.items():
                    prefix = f"{route}.w{workers}.{phase}."
                    names.add(prefix + "total_ns")
                    if phase in ("first", "repeat"):
                        names.add(prefix + "list_ns")
                    for operation in operations:
                        names.add(prefix + operation + ".p95_ns")
                        names.add(prefix + operation + ".p99_ns")
            for phase in ("write", "first", "repeat"):
                names.add(f"{route}.large.{phase}.complete_ns")
                names.add(f"{route}.large.{phase}.delivery_ns")
            names.add(route + ".large.write.synced_ns")
        if params["extended_seconds"]:
            names.update(f"{path}.project.{name}" for name in ownerfs_project.METRICS)
    return names
