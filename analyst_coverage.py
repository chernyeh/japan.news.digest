"""
analyst_coverage.py — how many analysts stand behind a consensus figure, and how
far apart they are, in data/analyst_coverage.csv.

Yahoo sends the number of analysts and the lowest and highest estimate beside
the average that goes into consensus.csv. An average of two is not a consensus,
and a wide range is a disagreement the average hides.

A row is added only when one of the three changes, so the file is a dated
history: the latest row for a (code, metric, fy) is the current one. The app
does not load it.
"""

import csv
import os

PATH = "data/analyst_coverage.csv"
COLUMNS = ("code", "metric", "fy", "analysts", "low", "high", "as_of")
_VALUES = ("analysts", "low", "high")


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def merge(existing: list, fresh: list) -> list:
    rows = sorted(existing, key=lambda r: r["as_of"])
    last = {(r["code"], r["metric"], r["fy"]): r for r in rows}
    for r in fresh:
        key = (r["code"], r["metric"], r["fy"])
        old = last.get(key)
        if old and all(_num(old[c]) == _num(r[c]) for c in _VALUES):
            continue
        if old and old["as_of"] == r["as_of"]:
            rows.remove(old)            # a second run the same day replaces the first
        rows.append(r)
        last[key] = r
    return sorted(rows, key=lambda r: (r["code"], r["metric"], r["fy"], r["as_of"]))


def write_local(fresh: list, path: str = PATH) -> int:
    """Merge `fresh` into the file. Returns how many rows it now holds."""
    old = []
    if os.path.exists(path):
        with open(path, newline="", encoding="utf-8") as fh:
            old = list(csv.DictReader(fh))
    rows = merge(old, fresh)
    if rows:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=COLUMNS, lineterminator="\n")
            w.writeheader()
            w.writerows({c: "" if r.get(c) is None else r[c] for c in COLUMNS} for r in rows)
    return len(rows)
