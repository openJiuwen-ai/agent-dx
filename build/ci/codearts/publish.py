"""Upload only the completed job's isolated artifact directory, with its marker last."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import sys

from report import BUCKET, ENDPOINT, SUITES

ARTIFACTS = ("ut.log", "python_test_report.html", "junit.xml", "ut.json", "unit_test_report.html", "ut_result.json")


@contextmanager
def obs_client():
    from obs import ObsClient

    client = ObsClient(access_key_id=os.environ["OBS_AK"], secret_access_key=os.environ["OBS_SK"],
                       server=f"https://{ENDPOINT}")
    try:
        yield client
    finally:
        client.close()


def upload(client, bucket, key, path):
    response = client.putFile(bucket, key, str(path))
    if response.status >= 300:
        raise RuntimeError(f"OBS upload failed: {path.name}, HTTP {response.status}")


def upload_component(client, bucket, root, number, expected):
    # Never follow links from a test artifact into the credentialed worker.
    if root.is_symlink() or any((root / name).is_symlink() for name in ARTIFACTS):
        raise ValueError("Expected regular component artifacts")
    marker = root / "ut_result.json"
    if not marker.is_file():
        raise ValueError("Missing component marker")
    actual = json.loads(marker.read_text())
    # Checkout failures must retain the observed (possibly unknown) commit for diagnosis.
    # A passing job always requires the exact PR revision.
    if expected["status"] != "0":
        expected = dict(expected, commit=actual.get("commit"))
    if actual != expected:
        raise ValueError("Component identity or exit code differs from the pipeline")
    prefix = f"agent-dx/debug-ut/{number}/{expected['run_id']}/{expected['suite']}/"
    for name in ARTIFACTS:
        path = root / name
        if path.is_file():
            upload(client, bucket, prefix + name, path)


def main():
    suite = os.environ["CI_SUITE"]
    if suite not in SUITES:
        raise ValueError("Unknown CI_SUITE")
    code = os.environ["COMPONENT_EXIT"]
    expected = dict(status=code, run_id=os.environ["CI_RUN_ID"], suite=suite, commit=os.environ["PR_COMMIT"])
    with obs_client() as client:
        upload_component(client, os.getenv("OBS_BUCKET", BUCKET), Path(sys.argv[1]), os.environ["PR_ID"], expected)


if __name__ == "__main__":
    main()
