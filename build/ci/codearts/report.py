"""Self-contained UT overview shared by the ADX collector and publisher."""
import html
from http.client import HTTPException
import json
import logging
import re
import urllib.request
from concurrent.futures import ThreadPoolExecutor


SUITES = ('execd', 'platform', 'gateway', 'afs', 'source-gate')
BUCKET = 'openjiuwen-ci'
ENDPOINT = 'obs.cn-north-4.myhuaweicloud.com'


def fetch_report_text(url, tail=False):
    # Error excerpts use the end of the log; full logs remain linked on the page.
    headers = {'Range': 'bytes=-262144'} if tail else {}
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=15) as response:
        return response.read().decode('utf-8', errors='replace')


def summarize_log(text):
    lines = re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]', '', text).splitlines()
    tests, starts = [], []
    for index, line in enumerate(lines):
        match = re.match(r'^test (.+?) \.\.\. FAILED\s*$', line)
        if not match:
            match = re.match(r'^(?:FAIL|ERROR): (.+)', line)
        if not match:
            match = re.match(r'^FAILED (\S+::\S+)', line)
        if match and match.group(1) not in tests:
            tests.append(match.group(1))
        if re.match(r"^thread .+ panicked at |^(?:FAIL|ERROR): |^error(?:\[[^]]+\])?:|^E\s{3,}|^_{3,} .+ _{3,}$", line):
            starts.append(index)
    selected = set()
    for start in starts:
        end = min(start + 40, len(lines))
        for index in range(start + 1, end):
            if lines[index].startswith(('Compile requests ', '>>> UT exit=', 'test result:')):
                end = index
                break
        selected.update(range(max(0, start - 1), end))
    if not selected:
        end = next((i for i in range(len(lines) - 1, -1, -1) if lines[i].startswith('Compile requests ')), len(lines))
        selected.update(range(max(0, end - 50), end))
    excerpt = []
    previous = -2
    for index in sorted(selected)[:140]:
        if excerpt and index != previous + 1:
            excerpt.append('…')
        excerpt.append(lines[index])
        previous = index
    return dict(failed_tests=tests[:50], error_excerpt='\n'.join(excerpt).strip()[:16000])


def enrich_rows(rows, base_url, run_id, fetch=fetch_report_text):
    def enrich(row):
        prefix = base_url + row['suite'] + '/'
        row['log_url'] = prefix + 'ut.log'
        try:
            meta = json.loads(fetch(prefix + 'ut.json'))
            if (meta.get('run_id') == run_id and meta.get('commit') == row.get('commit')
                    and meta.get('suite') == row['suite']):
                row.update(phase=meta.get('phase', ''), duration_seconds=meta.get('duration_seconds'))
        except (HTTPException, OSError, ValueError, AttributeError, TypeError) as exc:
            logging.info('Optional metadata unavailable for %s (%s)', row['suite'], type(exc).__name__)
        if row['status'] != 'PASS' and not row.get('error_excerpt'):
            try:
                row.update(summarize_log(fetch(row['log_url'], tail=True)))
                if not row['error_excerpt']:
                    row['error_excerpt'] = '日志为空，请查看组件构建任务。'
            except (HTTPException, OSError, ValueError) as exc:
                row['error_excerpt'] = '日志暂时不可用（' + type(exc).__name__ + '），请查看组件构建任务。'

    with ThreadPoolExecutor(max_workers=len(SUITES)) as pool:
        list(pool.map(enrich, rows))


def render_report(number, run_id, commit, rows, passed, reason):
    def esc(value):
        return html.escape(str(value), quote=True)

    failed = sum(row['status'] != 'PASS' for row in rows)
    if not passed:
        failed = max(failed, 1)
    table, sections = [], []
    for row in rows:
        suite = esc(row['suite'])
        ok = row['status'] == 'PASS'
        status = '通过' if ok else '失败'
        duration = row.get('duration_seconds')
        duration = '—' if duration is None else str(duration) + 's'
        log_url = esc(row.get('log_url', ''))
        detail = esc(row.get('detail', ''))
        phase = esc(row.get('phase', '—'))
        table.append(f'<tr id="{suite}"><td>{suite}</td><td class="{"pass" if ok else "fail"}">{status}</td>'
                     f'<td>{phase}</td><td>{esc(duration)}</td><td>{detail}</td>'
                     f'<td><a href="{log_url}">完整日志</a></td></tr>')
        tests = ''.join('<li><code>' + esc(test) + '</code></li>' for test in row.get('failed_tests', []))
        errors = '' if ok else ('<h3>失败用例</h3><ul>' + tests + '</ul>' if tests else '')
        if not ok:
            excerpt = row.get('error_excerpt', row.get('detail', '未收到结果'))
            errors += '<h3>关键错误</h3><pre>' + esc(excerpt) + '</pre>'
            sections.append(f'<section class="card bad"><h2>{suite} · 失败</h2><p>{phase} · {detail}</p>{errors}'
                            f'<a href="{log_url}">查看完整日志</a></section>')
    return ('''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>Agent DX UT 汇总</title>
<style>
body{background:#f5f7fa;color:#172b4d;font:15px/1.6 system-ui}main{max-width:1120px;margin:32px auto;padding:0 20px}
.card{background:white;border-radius:10px;padding:24px;margin:18px 0;overflow:auto}.bad{border-left:5px solid #c42b35}
.pass{color:#12733a}.fail{color:#b4232c}.failed{font-weight:bold}table{width:100%;border-collapse:collapse}
th,td{text-align:left;border-bottom:1px solid #e5e9ef;padding:12px}a{color:#1959ba}
pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#172335;color:white;padding:18px;font:13px/1.6 monospace;'''
        '''max-height:620px;overflow:auto}
code,.meta{overflow-wrap:anywhere}.meta{color:#52637a}
</style></head><body><main>''' + (
        f'<h1>Agent DX UT 汇总 · PR !{esc(number)}</h1><p class="{"pass" if passed else "fail"}">'
        f'{"全部通过" if passed else "门禁失败"} · {esc(reason)}</p><span class="failed">{failed} Failed</span>'
        f'<p class="meta">Commit: <code>{esc(commit)}</code><br>运行编号: <code>{esc(run_id)}</code></p>'
        '<div class="card table-wrap"><table><thead><tr><th>组件</th><th>结果</th><th>阶段</th><th>耗时</th>'
        '<th>退出状态</th><th>日志</th></tr></thead><tbody>'
        + ''.join(table) + '</tbody></table></div>' + ''.join(sections)
        + '</main></body></html>'))


def log_failures(rows):
    for row in rows:
        if row['status'] != 'PASS':
            logging.info('\nFAILED: %s %s %s', row['suite'], row.get('phase', ''), row.get('detail', ''))
            if row.get('failed_tests'):
                logging.info('Failed tests: %s', ', '.join(row['failed_tests']))
            logging.info('%s', row.get('error_excerpt', 'No error log available'))
            logging.info('Full log: %s', row.get('log_url', ''))
