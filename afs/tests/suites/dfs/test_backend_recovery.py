"""Cross the real Meta log backends with replicated and external DFS stores."""

from functools import partial

from fixtures.common import Blocked, Case
from suites.dfs.test_faults import run_fault


def recover(c, backend, storage):
    tools = ("etcd",) if backend == "etcd" else ("redis_server", "redis_cli")
    env = {"META_BACKEND": backend, "MODE": storage}
    if storage == "s3":
        if c.python("M", "import boto3", owner=False, check=False)["returncode"]:
            raise Blocked("S3 recovery uses boto3 against the test-owned MinIO bucket")
        tools += ("minio",)
        env["S3_TWO"] = "1"
    else:
        env["COPIES_R2"] = "2"
    run_fault(c, f"recover-{backend}-{storage}", "phase-durable-backend.sh",
              mode=storage, tools=tools, env=env)


CASES = tuple(
    Case(f"dfs.fault.recover_{backend}_{storage}", ("local-fault",), "dfs", (),
         partial(recover, backend=backend, storage=storage))
    for backend in ("redis", "etcd")
    for storage in ("r2", "s3")
)
