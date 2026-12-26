"""Compare interleaved, lower-is-better OwnerFs timing samples without choosing a release budget."""

from fractions import Fraction
import math
from statistics import median


def _number(value, label):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a number")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{label} must be finite")
    if value < 0:
        raise ValueError(f"{label} cannot be negative")
    # Report equality at a caller's decimal budget consistently (e.g. 110 vs 100 at 10%).
    return Fraction(str(value))


def _samples(rows, expected_metrics, pairs):
    if isinstance(pairs, bool) or not isinstance(pairs, int) or pairs < 3:
        raise ValueError("at least three integer pairs are required")
    if not isinstance(rows, list) or len(rows) != 2 * pairs:
        raise ValueError(f"expected exactly {2 * pairs} rows")
    if not isinstance(expected_metrics, (set, frozenset, tuple, list)) or not expected_metrics:
        raise ValueError("supply an independent, nonempty collection of expected metrics")
    for name in expected_metrics:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("each metric must have a nonempty name")
    names = set(expected_metrics)
    if len(names) != len(expected_metrics):
        raise ValueError("duplicate metric names in the expected set")

    old, new = [], []
    for pair in range(1, pairs + 1):
        arms = ("old", "new") if pair % 2 else ("new", "old")
        for index, arm in enumerate(arms, start=2 * (pair - 1)):
            row = rows[index]
            if not isinstance(row, dict):
                raise ValueError(f"invalid row {index + 1}")
            number = row.get("pair")
            if isinstance(number, bool) or not isinstance(number, int):
                raise ValueError(f"invalid pair index at row {index + 1}")
            if number != pair or row.get("arm") != arm:
                raise ValueError(f"row {index + 1} must be pair {pair}, arm {arm}")
            metrics = row.get("metrics")
            if not isinstance(metrics, dict) or metrics.keys() != names:
                raise ValueError(f"pair {pair} {arm} does not match the requested metric set")
            target = old if arm == "old" else new
            target.append(metrics)
    return old, new


def _summarize(values, name):
    samples = [_number(value, name) for value in values]
    minimum = min(samples)
    if minimum == 0:
        raise ValueError(f"{name} timings must be positive")
    return median(samples), (max(samples) / minimum - 1) * 100


def _metric(old, new, name, budget, spread_limit):
    old_values = [row.get(name) for row in old]
    new_values = [row.get(name) for row in new]
    old_median, old_spread = _summarize(old_values, name)
    new_median, new_spread = _summarize(new_values, name)
    delta = (new_median / old_median - 1) * 100
    stable = max(old_spread, new_spread) <= spread_limit
    if budget is None:
        status = "MEASURED"
    elif not stable:
        status = "INCONCLUSIVE"
    elif delta > budget:
        status = "REGRESSION"
    else:
        status = "WITHIN_BUDGET"
    try:
        return {
            "old_values": old_values, "new_values": new_values,
            "old_median": float(old_median), "new_median": float(new_median), "delta_pct": float(delta),
            "old_spread_pct": float(old_spread), "new_spread_pct": float(new_spread),
            "stable": stable, "suspected_slowdown": min(new_values) > max(old_values), "status": status,
        }
    except OverflowError as error:
        raise ValueError(f"{name} comparison exceeds the report's numeric range") from error


def compare(rows, expected_metrics, *, pairs, budget_pct=None, spread_pct=10):
    """Require old/new, new/old, ... in acquisition order. A positive median delta means slower."""
    old, new = _samples(rows, expected_metrics, pairs)
    budget = None if budget_pct is None else _number(budget_pct, "budget_pct")
    spread_limit = _number(spread_pct, "spread_pct")
    metrics = {}
    suspected = []
    statuses = set()
    for name in sorted(expected_metrics):
        result = _metric(old, new, name, budget, spread_limit)
        metrics[name] = result
        statuses.add(result.get("status"))
        if result.get("suspected_slowdown"):
            suspected.append(name)
    for status in ("REGRESSION", "INCONCLUSIVE", "WITHIN_BUDGET", "MEASURED"):
        if status in statuses:
            return {
                "status": status, "pairs": pairs, "budget_pct": budget_pct, "spread_pct": spread_pct,
                "metrics": metrics, "suspected_slowdowns": suspected,
            }
    raise ValueError("no comparable metrics")
