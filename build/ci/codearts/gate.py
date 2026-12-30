"""Publish a run-specific summary for the shared openJiuwen GitCode callback."""
import json
import logging
import os
from pathlib import Path
import sys

from publish import upload
from report import BUCKET, ENDPOINT, SUITES, enrich_rows, log_failures, render_report


def verdict(result, run_id, head):
    rows = result.get("results", [])
    identity = result.get("run_id") == run_id and result.get("commit") == head and result.get("same_commit") is True
    complete = len(rows) == len(SUITES) and {row.get("suite") for row in rows} == set(SUITES)
    if not identity or not complete or any(row.get("commit") != head for row in rows):
        return False, "结果缺失或运行编号 / commit 不匹配"
    failures = [row["suite"] for row in rows if row.get("status") != "PASS"]
    if result.get("status") != "0" or failures:
        return False, "失败组件：" + ", ".join(failures)
    return True, "全部五项通过"


def upload_gate(client, prefix, output, content, payload):
    output.mkdir(parents=True, exist_ok=True)
    page = output / "unit_test_report.html"
    marker = output / "ut_result.json"
    page.write_text(content)
    # Invalidate any preceding PASS before replacing the page.
    marker.write_text(json.dumps(dict(payload, status="1", reason="Publishing current run")))
    upload(client, BUCKET, prefix + marker.name, marker)
    upload(client, BUCKET, prefix + page.name, page)
    marker.write_text(json.dumps(payload))
    upload(client, BUCKET, prefix + marker.name, marker)
    (output / "exit-status").write_text(payload["status"] + "\n")


def main():
    # reporter.sh runs in the separately provisioned, trusted openjiuwen-ci checkout.
    sys.path.append(str(Path.cwd() / "ci"))
    from gitcode_helper import GitCodeHelper
    from obs_helper import ObsHelper, read_json_from_obs

    number, run_id, owner, repo = sys.argv[1:]
    head = GitCodeHelper(owner, repo, number, os.environ["gitcode_token"]).get_pr()["head"]["sha"]
    root = f"{repo}/debug-ut/{number}/{run_id}/"
    url = f"https://{BUCKET}.{ENDPOINT}/"
    by_suite = {}
    try:
        result = read_json_from_obs(BUCKET, root + "ut_result.json")
        passed, reason = verdict(result, run_id, head)
        by_suite = {row["suite"]: dict(row) for row in result.get("results", [])}
    except Exception as exc:
        # The shared callback still needs an explicit failing report on a missing summary.
        passed, reason = False, "UT summary unavailable: " + type(exc).__name__

    rows = []
    for suite in SUITES:
        row = by_suite.get(suite, dict(suite=suite, status="FAILED", detail="Missing result", commit=""))
        if row.get("commit") != head:
            actual = row.get("commit") or "missing"
            row.update(status="FAILED", detail=f"Commit mismatch: expected {head}, got {actual}")
        rows.append(row)
    enrich_rows(rows, url + root, run_id)
    log_failures(rows)
    content = render_report(number, run_id, head, rows, passed, reason)
    payload = dict(status="0" if passed else "1", run_id=run_id, commit=head, reason=reason,
                   source_summary=root + "ut_result.json")
    prefix = f"{repo}/ut/{number}/"
    with ObsHelper() as obs:
        upload_gate(obs.obs_client, prefix, Path("out/codearts/gate"), content, payload)
    logging.info("UT gate: %s %s", "PASS" if passed else "FAILED", reason)
    logging.info("UT report: %s", url + prefix + "unit_test_report.html")


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stdout, format="%(message)s", level=logging.INFO)
    main()
