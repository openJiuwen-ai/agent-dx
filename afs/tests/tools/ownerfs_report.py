"""Compact Markdown view of an already validated paired OwnerFs comparison."""

from tools import ownerfs_project
from tools.ownerfs_samples import routes

SMALL = ("publish.total_ns", "first.total_ns", "repeat.total_ns", "first.open.p95_ns", "publish.fsync.p95_ns")
LARGE = ("write.synced_ns", "first.complete_ns", "repeat.complete_ns")


def _table(lines, titles):
    lines.extend(("", "| " + " | ".join(titles) + " |", "| " + " | ".join(["---"] * len(titles)) + " |"))


def _row(metrics, label, prefix, suffixes, size_mib=None):
    cells = [label]
    for suffix in suffixes:
        name = f"{prefix}.{suffix}"
        item = metrics.get(name)
        if item is None:
            raise ValueError(f"missing timing for {name}")
        old, new = item["old_median"] / 1e6, item["new_median"] / 1e6
        noise = "" if item["stable"] else " †"
        cell = f"{old:.4g} → {new:.4g} ({item['delta_pct']:+.1f}%){noise}"
        if size_mib is not None:
            cell += f"<br>{1000 * size_mib / old:.4g} → {1000 * size_mib / new:.4g} MiB/s"
        cells.append(cell)
    return "| " + " | ".join(cells) + " |"


def _highlight(title, metrics, names):
    for name in names:
        if name not in metrics:
            raise ValueError(f"missing timing for {name}")
    ranked = sorted(names, key=lambda name: metrics.get(name)["delta_pct"], reverse=True)
    shown = []
    for name in ranked[:4]:
        item = metrics.get(name)
        note = "" if item["stable"] else "，波动大"
        shown.append(f"`{name}` ({item['delta_pct']:+.1f}%{note})")
    return f"{title}共 {len(names)} 项，按耗时增幅列出前 {len(shown)} 项。 " + "、".join(shown)


def render(report):
    """Keep the measurement signals distinct from the explicitly selected release checks."""
    status = report["status"]
    lines = ["# OwnerFs 版本性能对照", "", f"**{status}**", "",
             "原始样本和完整指标见同目录 [result.json](result.json)。"]
    if status in ("FAILED", "BLOCKED"):
        lines.append(f"本次采集未完成，已记录 {len(report.get('rows', []))} 轮。")
        return "\n".join(lines) + "\n"

    params = report["parameters"]
    summary = report["comparison"]
    metrics = summary["metrics"]
    gate = report.get("gate")
    if gate is None:
        lines.append("仅测量耗时变化，未设回归预算。")
    else:
        scope = f"指定的 {len(gate['metrics'])} 项" if params.get("watch") else "全部指标"
        lines.append(f"预算为耗时增加 {gate['budget_pct']:g}%，范围为{scope}。")
        watched = params.get("watch")
        if watched and len(watched) <= 4:
            lines.append("预算指标为" + "、".join(f"`{name}`" for name in watched) + "。")
        over = [name for name, item in gate["metrics"].items() if item["status"] == "REGRESSION"]
        uncertain = sum(item["status"] == "INCONCLUSIVE" for item in gate["metrics"].values())
        if uncertain:
            lines.append(f"其中 {uncertain} 项波动大，预算结论待复测。")
        if over:
            lines.extend(("", _highlight("稳定超预算", metrics, over)))
    slower = summary["suspected_slowdowns"]
    if slower:
        lines.extend(("", _highlight("可疑慢项", metrics, slower),
                      "这些指标的新版本最小耗时高于旧版本最大耗时。波动大的指标需复测。"))

    lines.extend(("", "## 采集范围", ""))
    for arm, title in (("old", "旧版"), ("new", "新版")):
        version = report["versions"].get(arm)
        binaries = version["binaries"]
        lines.append(f"- {title} `{version['commit'][:12]}`，Node SHA-256 `{binaries['afs-node'][:12]}`，"
                     f"Meta SHA-256 `{binaries['afs-meta'][:12]}`（均为前 12 位）")
    target = report["versions"]["old"]["target"]
    lines.extend(("", f"`{target}`，{summary['pairs']} 对交错采集。表中为旧版 → 新版的耗时中位数（ms），正值表示变慢。"
                  f"任一版本的波动（最大值 / 最小值 − 1）超过 {summary['spread_pct']:g}% 时标 †，需复测。"))
    names = []
    for path in params["paths"]:
        names.extend(label for label, _, _ in routes(path))
    if "nfs" in params["paths"]:
        mount = report["rows"][0]["paths"]["nfs"]["mount"]
        version = next(option for option in mount["options"].split(",") if option.startswith("vers="))
        lines.append(f"NFS 客户端挂载协商结果为 `{version}`。")
    if any("." in name for name in names):
        lines.append("`from-home` 由 A 的 bind 写、B 远端读，`to-home` 由 B 远端写、A 的 bind 读。")
    lines.extend(("", f"## 小文件 · 每轮 {params['files']} 个 4 KiB 文件"))
    _table(lines, ("路径 / 并发", "发布", "首读", "复读", "首读 open P95", "发布 fsync P95"))
    for name in names:
        for worker in params["workers"]:
            lines.append(_row(metrics, f"{name} / {worker}", f"{name}.w{worker}", SMALL))

    size_mib = params["size"] / 1024**2
    lines.extend(("", f"## 大文件 · {size_mib:g} MiB，每次请求 {params['request'] / 1024:g} KiB", "",
                  "MiB/s 以文件 MiB 除以对应耗时中位数（秒）。写计至文件 fsync 返回，读含摘要校验和 close。"
                  "首读表示本轮第一次计时读取，未保证缓存为空。"))
    _table(lines, ("路径", "写至同步", "首读", "复读"))
    for name in names:
        lines.append(_row(metrics, name, name + ".large", LARGE, size_mib))
    if params["extended_seconds"]:
        lines.extend(("", f"## 扩展负载 · 同一挂载的邻目录并发写入 {params['extended_seconds']} 秒"))
        _table(lines, ("路径", "解包", "扫描", "删除", "重建", "负载前保存 P95", "负载中保存 P95", "负载后保存 P95"))
        for path in params["paths"]:
            lines.append(_row(metrics, path, path + ".project", ownerfs_project.METRICS))
    return "\n".join(lines) + "\n"
