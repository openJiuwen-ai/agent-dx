"""Run an opt-in, paired OwnerFs benchmark through the standard AFS cluster fixture."""

import argparse
from copy import deepcopy
import json
import logging
import math
from pathlib import Path
import re
import signal
import sys
import traceback
import uuid

if __name__ == "__main__":
    sys.path.append(str(Path(__file__).resolve().parents[1]))

from fixtures.common import Blocked, Case, is_integer, performance_parameters, sha256, write_json
from fixtures.multivm import Cluster, validate
from tools import ownerfs_paths as access
from tools import ownerfs_samples as samples
from tools.ownerfs_report import render
from tools.ownerfs_compare import compare
from tools.version_switch import artifact_pair, running_identity

CASE = Case("ownerfs.performance.compare", ("cluster-performance",), "ownerfs", (), None, purpose="performance")
LOG = logging.getLogger(__name__)


def options(*, pairs=3, files=128, workers=(1, 4), size=16777216, request=1048576, budget_pct=None,
            spread_pct=10, extended_seconds=0, paths=access.DEFAULT_PATHS, watch=()):
    for name, value, minimum, maximum in (("pairs", pairs, 3, 10), ("files", files, 32, 4096),
                                          ("extended_seconds", extended_seconds, 0, 600)):
        if not is_integer(value) or not minimum <= value <= maximum:
            raise ValueError(f"{name} must be in {minimum}..{maximum}")
    if not workers or len(workers) != len(set(workers)) or set(workers) - {1, 4, 16, 32}:
        raise ValueError("choose distinct concurrency levels from 1,4,16,32")
    if not all(is_integer(worker) for worker in workers):
        raise ValueError("workers must be integers")
    if not paths or len(paths) != len(set(paths)) or set(paths) - set(access.ALL_PATHS):
        raise ValueError(f"choose distinct paths from {access.ALL_PATHS}")
    for value in (spread_pct,) if budget_pct is None else (budget_pct, spread_pct):
        if isinstance(value, bool) or not math.isfinite(value) or value < 0:
            raise ValueError("percentages must be finite and nonnegative")
    performance_parameters({"performance": {"bytes": size, "request_bytes": request}})
    params = dict(pairs=pairs, files=files, workers=list(workers), size=size, request=request, budget_pct=budget_pct,
                  spread_pct=spread_pct, extended_seconds=extended_seconds, paths=list(paths), watch=list(watch))
    if watch and (budget_pct is None or len(set(watch)) != len(watch)):
        raise ValueError("watch requires distinct metrics and an explicit budget")
    unknown = set(watch) - samples.expected_metrics(params)
    if unknown:
        raise ValueError(f"metrics outside the requested workloads: {sorted(unknown)}")
    return params


def versions(old, new):
    for identity in (old, new):
        if not re.fullmatch("[0-9a-f]{40}", identity["commit"]) or identity.get("dirty", False) is not False:
            raise ValueError("pin each build to a clean commit")
        profile = identity.get("profile")
        if not isinstance(profile, str) or not profile.strip():
            raise ValueError("declare the build profile of each frozen artifact")
        for name in ("afs-meta", "afs-node"):
            if not re.fullmatch("[0-9a-f]{64}", identity["binaries"][name]):
                raise ValueError(f"missing {name} digest")
    if old["commit"] == new["commit"] or old["binaries"]["afs-node"] == new["binaries"]["afs-node"]:
        raise ValueError("select different commits and distinct afs-node binaries")
    if not old["target"] or old["target"] != new["target"] or old.get("profile") != new.get("profile"):
        raise ValueError("target or build profile differs")
    return {"old": old, "new": new}


def arm_config(config, arm, params):
    cfg = deepcopy(config)
    cfg["performance"] = {"bytes": params["size"], "request_bytes": params["request"]}
    for host in cfg["hosts"].values():
        if "ownerfs_artifact_dirs" in host:
            host["artifact_dir"] = host["ownerfs_artifact_dirs"][arm]
    validate(cfg, [CASE])
    if "nfs" in params["paths"]:
        access.nfs_site(cfg)
    return cfg


def processes(cluster, identity):
    running = {}
    for role in cluster.roles:
        running_identity(cluster, role, identity)
        running[role] = cluster.evidence[-1]["value"]
    return running


def collect(cluster, identity, params, row):
    if cluster.meta_store_toml != 'meta_store = "local-file"\n':
        raise Blocked("use a distinct local-file store per sample")
    cluster.prepare()
    row["hosts"] = {}
    for role in cluster.roles:
        host = cluster.infos[cluster.config["roles"][role]["host"]]
        row["hosts"][role] = {key: host.get(key) for key in ("machine", "kernel", "boot_id", "pod_uid")}
        if host["machine"] != identity["target"].split("-")[0]:
            raise ValueError("running platform differs from the manifest target")
    row["running"] = processes(cluster, identity)
    paths = access.endpoints(cluster, params["paths"])
    row["paths"] = access.inspect_paths(cluster, paths)
    row["challenge"] = access.prove_home(cluster, paths)
    row["samples"] = {}
    samples.measure(cluster, paths, params, row["samples"])
    row["metrics"] = samples.timings_from(row["samples"], params)
    if processes(cluster, identity) != row["running"] or access.inspect_paths(cluster, paths) != row["paths"]:
        raise ValueError("process or mount changed during the measurement")
    row["verified"] = True


def verify_row(row, identity, params, site):
    if not row.get("verified") or row.get("cleanup") != "PASS" or not row.get("challenge"):
        raise ValueError("missing Home challenge, verification or cleanup")
    if row["paths"].keys() != set(params["paths"]) | {"bind"}:
        raise ValueError("missing path evidence")
    for name, endpoint in row["paths"].items():
        role = "B" if name in ("nfs", "remote-fuse") else "A"
        if endpoint["role"] != role:
            raise ValueError("access path on the wrong role: " + name)
        access.check_mount(name, endpoint["path"], endpoint["mount"], site)
    for role, binary in (("M", "afs-meta"), ("A", "afs-node"), ("B", "afs-node")):
        proc = row["running"][role]
        if proc["commit"] != identity["commit"] or proc["sha256"] != identity["binaries"][binary]:
            raise ValueError(f"wrong {role} executable")
    if row["metrics"] != samples.timings_from(row["samples"], params):
        raise ValueError("measurements do not match raw workload receipts")


def summarize(report):
    params = report["parameters"]
    rows = report["rows"]
    tokens = set()
    for row in rows:
        verify_row(row, report["versions"][row["arm"]], params, report.get("nfs"))
        if row["hosts"] != rows[0]["hosts"]:
            raise ValueError("the compared products did not run on the same hosts")
        if "nfs" in params["paths"]:
            current = row["paths"]["nfs"]["mount"]
            first = rows[0]["paths"]["nfs"]["mount"]
            # The worker creates a fresh private mount namespace, so its mount ID is per sample.
            if any(current[key] != first[key] for key in ("target", "source", "options", "fstype")):
                raise ValueError("NFS mount identity or options changed between samples")
        tokens.add(row["challenge"])
    if not rows or len(tokens) != len(rows):
        raise ValueError("expected fresh, independent workspaces")
    comparison = compare(rows, samples.expected_metrics(params), pairs=params["pairs"], spread_pct=params["spread_pct"])
    if params["budget_pct"] is None:
        return comparison, None
    selection = params["watch"] or list(comparison["metrics"])
    watched = []
    for row in rows:
        metrics = {key: row["metrics"][key] for key in selection}
        watched.append(dict(pair=row["pair"], arm=row["arm"], metrics=metrics))
    gate = compare(watched, selection, pairs=params["pairs"], budget_pct=params["budget_pct"],
                   spread_pct=params["spread_pct"])
    return comparison, gate


def validate_report(report, old, new, **kwargs):
    if report.get("case") != CASE.id or report.get("parameters") != options(**kwargs):
        raise ValueError("wrong scenario or benchmark inputs")
    if report.get("versions") != versions(old, new) or report.get("cleanup_errors") != []:
        raise ValueError("artifact or cleanup evidence mismatch")
    summary, gate = summarize(report)
    if report.get("status") != (gate or summary)["status"] or report.get("gate") != gate:
        raise ValueError("incorrect performance verdict or watched metrics")
    if report.get("comparison") != summary:
        raise ValueError("comparison does not match the requested samples")


def execute(report, directories, configs, output):
    params = report["parameters"]
    rows = report["rows"]
    for pair in range(1, params["pairs"] + 1):
        for arm in (("old", "new") if pair % 2 else ("new", "old")):
            path = output / f"{pair}-{arm}"
            path.mkdir()
            row = {"pair": pair, "arm": arm}
            rows.append(row)
            LOG.info("OwnerFs pair %d/%d %s", pair, params["pairs"], arm)
            cluster = Cluster(configs[arm], directories[arm], path, CASE, "afs-test-" + uuid.uuid4().hex)
            try:
                collect(cluster, report["versions"][arm], params, row)
            finally:
                # Defer an interrupt until mounts, processes and per-arm receipts have been accounted for.
                previous = signal.pthread_sigmask(signal.SIG_BLOCK, (signal.SIGTERM, signal.SIGINT))
                try:
                    cleanup = cluster.cleanup(discard_sample=row.get("verified", False))
                    row["cleanup"] = cleanup["status"]
                    report["cleanup_errors"].extend(cleanup["errors"])
                    write_json(output / "result.json", report)
                finally:
                    signal.pthread_sigmask(signal.SIG_SETMASK, previous)
            if row["cleanup"] != "PASS" or report["cleanup_errors"]:
                raise ValueError(f"cleanup failed in {path.name}")
    report["comparison"], report["gate"] = summarize(report)
    report["status"] = (report["gate"] or report["comparison"])["status"]


def exercise(config, old_inputs, new_inputs, output, **kwargs):
    output.mkdir()
    report = {"case": CASE.id, "rows": [], "cleanup_errors": [], "status": "FAILED"}
    try:
        params = options(**kwargs)
        report["parameters"] = params
        old, new = artifact_pair(old_inputs, new_inputs)
        report["versions"] = versions(old, new)
        tools = Path(__file__).parent
        sources = [tools / "io_workload.py", tools / "benchlib.py", *tools.glob("ownerfs_*.py")]
        report["test_sha256"] = {p.name: sha256(p) for p in sources}
        report["topology"] = config["kind"]
        report["user"] = {"uid": config["uid"], "gid": config["gid"]}
        configs = {arm: arm_config(config, arm, params) for arm in ("old", "new")}
        if "nfs" in params["paths"]:
            report["nfs"] = access.nfs_site(config)
        execute(report, {"old": old_inputs, "new": new_inputs}, configs, output)
        validate_report(report, old, new, **kwargs)
        (output / "report.md").write_text(render(report), encoding="utf-8")
    except Exception as error:
        report["status"] = "BLOCKED" if isinstance(error, Blocked) else "FAILED"
        report["error"] = traceback.format_exc()
        raise error
    finally:
        errors = report["cleanup_errors"]
        if any(row.get("cleanup") != "PASS" for row in report["rows"]):
            errors.append("at least one sample lacks clean teardown")
        write_json(output / "cleanup.json", {"status": "FAIL" if errors else "PASS", "errors": errors})
        write_json(output / "result.json", report)
    return report


def interrupted(signum, _frame):
    raise InterruptedError(f"OwnerFs benchmark interrupted by signal {signum}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("env", "old", "new", "work-root"):
        parser.add_argument("--" + option, type=Path, required=True)
    parser.add_argument("--allow-performance", required=True, action="store_true")
    parser.add_argument("--paths", default=",".join(access.DEFAULT_PATHS))
    parser.add_argument("--pairs", type=int, default=3)
    parser.add_argument("--files", type=int, default=128)
    parser.add_argument("--workers", default="1,4")
    parser.add_argument("--bytes", type=int, default=16777216)
    parser.add_argument("--request-bytes", type=int, default=1048576)
    parser.add_argument("--extended-seconds", type=int, default=0)
    parser.add_argument("--watch", help="comma-separated exact timing keys for an explicit budget")
    parser.add_argument("--budget-pct", type=float)
    parser.add_argument("--spread-pct", type=float, default=10)
    args = parser.parse_args()
    result = exercise(json.loads(args.env.read_text()), args.old, args.new, args.work_root,
                      paths=args.paths.split(","), pairs=args.pairs, files=args.files,
                      workers=tuple(map(int, args.workers.split(","))), size=args.bytes, request=args.request_bytes,
                      extended_seconds=args.extended_seconds, budget_pct=args.budget_pct, spread_pct=args.spread_pct,
                      watch=() if args.watch is None else tuple(args.watch.split(",")))
    LOG.info("OwnerFs %s, %s", result["status"], args.work_root / "result.json")
    if result["status"] not in ("MEASURED", "WITHIN_BUDGET"):
        raise RuntimeError(f"OwnerFs {result['status']}, see {args.work_root / 'report.md'}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, interrupted)
    main()
