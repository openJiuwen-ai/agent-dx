"""Record a component's verdict locally, including failed and interrupted commands."""
import html
import json
import os
from pathlib import Path
import sys

from report import BUCKET, ENDPOINT


def record(root, code, phase, duration, suite, commit):
    marker = dict(status=code, run_id=os.getenv("CI_RUN_ID", ""), suite=suite, commit=commit)
    bucket = os.getenv("OBS_BUCKET", BUCKET)
    prefix = f"agent-dx/debug-ut/{os.getenv('PR_ID', '0')}/{os.getenv('CI_RUN_ID', 'missing-run')}/{suite}/"
    status = "PASS" if code == "0" else "FAILED"
    link = f"https://{bucket}.{ENDPOINT}/{prefix}unit_test_report.html"
    result = dict(suite=suite, commit=commit, run_id=marker["run_id"], status=status, exit_code=int(code),
                  phase=phase, duration_seconds=int(duration), link=link)
    (root / "ut.json").write_text(json.dumps(result))
    page = root / "unit_test_report.html"
    if not page.exists():
        failed = 0 if code == "0" else 1
        page.write_text(
            '<!doctype html><meta charset="utf-8">'
            f'<h1>ADX {html.escape(suite)}: {status}</h1><span class="failed">{failed} Failed</span>'
            f'<p>Phase: {html.escape(phase)}; exit: {code}; commit: {html.escape(commit)}</p><a href="ut.log">Log</a>'
        )
    (root / "ut_result.json").write_text(json.dumps(marker))


if __name__ == "__main__":
    record(Path(sys.argv[1]), *sys.argv[2:])
