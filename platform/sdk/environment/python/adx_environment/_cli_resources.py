"""Render the scheduler's capacity and allocation view from one response."""

import json
import math

from .types import NodeInfo


def _amounts(values):
    amounts = {}
    for name, entry in values.get("resources", values).items():
        if isinstance(entry, dict):
            if "scalar" in entry:
                entry = entry["scalar"]
                if isinstance(entry, dict):
                    entry = entry.get("value", 0)
            else:
                counts = entry.get("vectors", {}).get("values", {}).get("count", {}).get("vectors", {})
                if not counts:
                    continue
                entry = sum(float(n) for group in counts.values() for n in group.get("values", []))
        if isinstance(entry, bool) or not name.isprintable():
            raise ValueError("invalid resource entry")
        amount = float(entry)
        if not math.isfinite(amount):
            raise ValueError("non-finite resource amount")
        amounts[name] = amount
    return amounts


def _nodes(payload):
    units = payload.get("items")
    if units is None:
        aggregate = payload.get("resource", payload)
        fragments = aggregate.get("fragment")
        units = list(fragments.values()) if fragments else [aggregate]
    if not isinstance(units, list):
        raise ValueError("invalid resource items")
    for unit in units:
        node_id = unit.get("id", "-")
        labels = unit.get("nodeLabels", unit.get("labels", {}))
        if not isinstance(node_id, str) or not node_id.isprintable() or not isinstance(labels, dict):
            raise ValueError("invalid node identity or labels")
        yield NodeInfo(id=node_id, status=int(unit.get("status", 0)),
                       capacity=_amounts(unit.get("capacity", {})), allocatable=_amounts(unit.get("allocatable", {})),
                       labels=labels)


def _cpu(value):
    if value == 0:
        return "0"
    return f"{value:.0f}m" if value < 1000 else f"{value / 1000:.1f}"


def _memory(value):
    return f"{value / 1024:.1f}G"


def _devices(node):
    devices = []
    for name, total in sorted(node.capacity.items()):
        kind, sep, model = name.partition("/")
        if sep and kind.upper() in ("GPU", "NPU", "TPU"):
            devices.append(f"{kind.lower()}/{model} {node.allocatable.get(name, 0):g}/{total:g}")
    return ", ".join(devices) or "-"


def _host(node):
    hosts = node.labels.get("HOST_IP", [])
    if isinstance(hosts, dict):
        items = hosts.get("items")
        if not isinstance(items, dict):
            raise ValueError("invalid HOST_IP items")
        hosts = list(items)
    if isinstance(hosts, str):
        hosts = [hosts]
    if not isinstance(hosts, list) or any(not isinstance(host, str) or not host.isprintable() for host in hosts):
        raise ValueError("invalid HOST_IP")
    return hosts[0] if hosts else "-"


def _allocation(nodes, key):
    total = sum(node.capacity.get(key, 0) for node in nodes)
    used = total - sum(node.allocatable.get(key, 0) for node in nodes)
    return total, used, f"{100 * used / total if total else 0:.1f}%"


def _table(nodes):
    headers = ["ID", "STATUS", "CPU", "CPU USED", "CPU%", "MEM", "MEM USED", "MEM%",
               "DISK", "DISK ALLOC", "DISK%", "XPU", "HOST IP"]
    states = {0: "OK", 1: "EVICTING", 2: "RECOVERING", 3: "TO_BE_DELETED"}
    rows = []
    for node in nodes:
        cells = [node.id, states.get(node.status, str(node.status))]
        for key, formatter in (("CPU", _cpu), ("Memory", _memory), ("Disk", _memory)):
            if key == "Disk" and (key not in node.capacity or key not in node.allocatable):
                cells.extend(["-"] * 3)
            else:
                total, used, ratio = _allocation([node], key)
                cells.extend((formatter(total), formatter(used), ratio))
        rows.append([*cells, _devices(node), _host(node)])
    widths = [max(map(len, column)) for column in zip(headers, *rows)]
    yield "  ".join(text.ljust(width) for text, width in zip(headers, widths))
    yield "  ".join("-" * width for width in widths)
    for row in rows:
        yield "  ".join(text.rjust(width) for text, width in zip(row, widths))


def resource_report(payload, debug):
    """Show allocated (capacity minus allocatable) resources, not runtime utilization."""
    lines = []
    if debug:
        lines.extend(["=== Raw JSON Response ===", json.dumps(payload, indent=2, ensure_ascii=False), ""])
    try:
        all_nodes = list(_nodes(payload))
        nodes = [node for node in all_nodes if node.capacity.get("CPU", 0) >= 1000]
        table = list(_table(nodes))
    except (AttributeError, TypeError, ValueError, OverflowError) as error:
        raise ValueError("invalid node resource response") from error
    if not all_nodes:
        return "\n".join([*lines, "No resource data in response.\n"])
    cpu, allocated, ratio = _allocation(nodes, "CPU")
    memory, used, mem_ratio = _allocation(nodes, "Memory")
    lines.extend(["=== Cluster Resource Summary ===", f"  Nodes:       {len(nodes)}",
                  f"  CPU  total:  {cpu / 1000:.1f} cores", f"  CPU  used:   {allocated / 1000:.1f} cores ({ratio})",
                  f"  MEM  total:  {_memory(memory)}", f"  MEM  used:   {_memory(used)} ({mem_ratio})"])
    disks = [node for node in nodes if "Disk" in node.capacity and "Disk" in node.allocatable]
    if disks:
        disk, reserved, percent = _allocation(disks, "Disk")
        lines.extend([f"  DISK total:  {_memory(disk)}", f"  DISK alloc:  {_memory(reserved)} ({percent})"])
        if len(disks) != len(nodes):
            lines.append(f"  Disk data:   {len(disks)}/{len(nodes)} nodes")
    else:
        lines.extend(["  DISK total:  -", "  DISK alloc:  -"])
    return "\n".join([*lines, "", *table, ""])
