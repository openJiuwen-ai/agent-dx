"""Opt-in application-shaped samples, using ordinary workload credentials on A and B."""

import json
from pathlib import Path
from posixpath import join

from fixtures.common import Case, performance_parameters
from suites.dfs.test_performance_assets import TOOL
from tools.benchlib import metrics_delta

WORKLOAD = (Path(__file__).resolve().parents[2] / "tools/workspace_workload.py").read_text()


def sample(c):
    size, request = performance_parameters(c.config)
    before = {role: c.health(role, "/metrics") for role in ("A", "B")}
    for writer, reader in (("A", "B"), ("B", "A")):
        name = "workspace-files-" + writer
        generation = c.token + "-" + writer
        for action, role in (("publish", writer), ("verify", reader), ("remove", writer)):
            output = c.python(role, WORKLOAD, action, join(c.workspace(role), name), generation, timeout=180)
            value = json.loads(output["stdout"])
            assert value["files"] == 128 and value["action"] == action and value["generation"] == generation
            c.record(f"workspace.{writer}.{action}", value)
    for operation, role, label in (("write", "A", "publish"), ("read", "B", "first"), ("read", "B", "repeat")):
        output = c.python(role, TOOL, operation, join(c.workspace(role), "dataset"), "--bytes", size,
                          "--request-bytes", request, "--measure", timeout=900)
        value = json.loads(output["stdout"])
        assert value["bytes"] == size and value["operation"] == operation, value
        c.record("dataset." + label, value)
    for role in before:
        delta = metrics_delta(before[role], c.health(role, "/metrics"), r"^afs_(ownerfiles_rpc_duration_seconds_count|"
                              r"dfs_read_rpc_calls_total|fuse_callbacks_total)")
        c.record("workspace.rpc." + role, delta)
    c.record("measurement.scope", {"reader_first_open": "writer-hot", "performance_acceptance": "NOT_EVALUATED"})


CASES = tuple(Case(f"{mode}.performance.workspace", ("cluster-performance",), mode, (), sample, purpose="performance")
              for mode in ("ownerfs", "dfs"))
