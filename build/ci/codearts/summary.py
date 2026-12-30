"""Collect the five component markers for one CodeArts run."""
import json
import logging
import os
from pathlib import Path
import sys

from publish import obs_client, upload
from report import BUCKET, ENDPOINT, SUITES, enrich_rows, fetch_report_text, log_failures, render_report


def component_row(client, bucket, root, suite, run_id, expected_commit):
    response = client.getObject(bucket, root + suite + "/ut_result.json", loadStreamInMemory=True)
    row = dict(suite=suite, status="FAILED", detail="Missing result", commit="")
    if response.status == 404:
        return row
    if response.status >= 300:
        raise RuntimeError(f"Cannot read {suite} result: HTTP {response.status}")
    result = json.loads(response.body.buffer)
    commit = result.get("commit", "")
    row["commit"] = commit
    if commit != expected_commit:
        row["detail"] = f"Commit mismatch: expected {expected_commit}, got {commit or 'missing'}"
    elif result.get("run_id") != run_id or result.get("suite") != suite:
        row["detail"] = "Result identity mismatch"
    else:
        row["detail"] = "exit=" + str(result.get("status"))
        if result.get("status") == "0":
            row["status"] = "PASS"
    return row


def collect(client, bucket, number, run_id, commit, output, fetch=fetch_report_text):
    if not number or not run_id or not commit:
        raise ValueError("Missing PR number, run ID or expected commit")
    base = f"agent-dx/debug-ut/{number}/"
    root = f"{base}{run_id}/"
    url = f"https://{bucket}.{ENDPOINT}/"
    rows = [component_row(client, bucket, root, suite, run_id, commit) for suite in SUITES]
    for row in rows:
        logging.info("%s %s %s %s", row["suite"], row["status"], row["detail"], row["commit"])
    same_commit = all(row["commit"] == commit for row in rows)
    failures = [row["suite"] for row in rows if row["status"] != "PASS"]
    reason = "失败组件：" + ", ".join(failures) if failures else "全部五项通过"
    if not same_commit:
        reason += "；组件 commit 不一致或结果缺失"
    enrich_rows(rows, url + root, run_id, fetch)
    log_failures(rows)
    output.mkdir(parents=True, exist_ok=True)
    page = output / "unit_test_report.html"
    page.write_text(render_report(number, run_id, commit, rows, not failures, reason))
    marker = output / "ut_result.json"
    code = int(bool(failures))
    marker.write_text(json.dumps(dict(status=str(code), run_id=run_id, same_commit=same_commit,
                                      commit=commit, results=rows)))
    # The parent reads the run-specific result. Keep the latest link for humans.
    for prefix in (root, base):
        for path in (page, marker):
            upload(client, bucket, prefix + path.name, path)
    logging.info("UT summary: %s", url + root + page.name)
    return code


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stdout, format="%(message)s", level=logging.INFO)
    with obs_client() as storage:
        sys.exit(collect(storage, os.getenv("OBS_BUCKET", BUCKET), os.environ["PR_ID"],
                         os.environ["CI_RUN_ID"], os.environ["PR_COMMIT"], Path("out/codearts/summary")))
