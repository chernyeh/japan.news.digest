"""
guidance_screen.py — which companies look likely to beat their own guidance.

    python guidance_screen.py        # data/estimates_log/ -> data/guidance_screen.json

Two signals on operating profit, both from the companies' own filings:

  Habit   last year's reported profit was more than 5% above the first guidance
          on record for that year.
  Ahead   the share of this year's guidance already earned is more than two
          points above the share of last year's result earned by the same
          quarter. Guidance is what stood on the day that quarter was filed.

Together they have meant a beat far more often than either alone. How often is
worked out again on every run, for the latest year that has been reported
(track_record), and shown above the screen, so the claim is always the data's
own. What it is not: a forecast of the share price. When tested in December
2026, companies furthest ahead did not outperform over the next 4 to 12 weeks.

Companies that guide no operating profit (most banks and insurers) are left
out: the signal did not hold for them on net profit. So are the few whose
guidance is not for the full year (see History).

The app cannot read the 970-odd log files, so the weekly and daily jobs run this
and it reads the one result.
"""

import argparse
import csv
import glob
import json
import os
import statistics
from datetime import date

import estimates_log as EL
import fundamentals as F
import splits

PATH = "data/guidance_screen.json"
METRIC = "operating_profit"
QUARTERS = {"ytd_1q": "1Q", "ytd_2q": "2Q", "ytd_3q": "3Q"}
HABIT = 0.05            # beat last year's first guidance by more than this
AHEAD = 0.02            # progress ahead of last year by more than this
BEAT = 0.10             # what the track record counts as a clear beat
STALE_DAYS = 180        # a last quarter older than this is not a year in progress


def prev_fy(fy: str) -> str:
    return f"FY{int(fy[2:]) - 1}"


class History:
    """One company's operating profit: guidance by date, quarters, results."""

    def __init__(self, rows: list, metric: str = METRIC):
        self.guide, self.ytd, self.actual = {}, {}, {}
        for r in sorted(rows, key=lambda r: str(r.get("date") or "")):
            v, fy, basis = F.to_num(r.get("value")), r.get("fy") or "", r.get("basis")
            if r.get("metric") != metric or v is None or not fy.startswith("FY"):
                continue
            if basis == "company":
                self.guide.setdefault(fy, []).append((r["date"], v))
            elif basis == "actual":
                self.actual[fy] = v
            elif basis in QUARTERS:
                # A restatement replaces the figure, not the day it was first out.
                first = self.ytd.get((basis, fy), (r["date"],))[0]
                self.ytd[(basis, fy)] = (first, v)
        # "Guidance" that is exactly a quarter's own result is not for the year:
        # brokers that guide nothing file their preliminary quarter there, and
        # Disco guides one quarter ahead. The company has no full-year guidance.
        if any(v == y[1] for fy, gs in self.guide.items() for _, v in gs
               for (_, f), y in self.ytd.items() if f == fy):
            self.guide = {}

    def beat(self, fy: str):
        """Reported profit against the first guidance on record, as a fraction."""
        g, a = self.guide.get(fy), self.actual.get(fy)
        return a / g[0][1] - 1 if g and a is not None and g[0][1] > 0 else None

    def standing(self, fy: str, day: str):
        """The guidance in force at the end of `day`."""
        past = [v for d, v in self.guide.get(fy, ()) if d <= day]
        return past[-1] if past else None

    def progress(self, basis: str, fy: str):
        """{date, guidance, progress, last_year, gap}, or None if any part of it
        is missing or negative, where a share of the year means nothing."""
        now, then = self.ytd.get((basis, fy)), self.ytd.get((basis, prev_fy(fy)))
        base = self.actual.get(prev_fy(fy))
        if not now or not then or not base or base <= 0 or then[1] <= 0:
            return None
        g = self.standing(fy, now[0])
        if not g or g <= 0:
            return None
        p, p0 = now[1] / g, then[1] / base
        return {"date": now[0], "guidance": g, "progress": p, "last_year": p0, "gap": p - p0}

    def live_year(self) -> str:
        """The latest guided year not yet reported, '' if there is none."""
        return max((fy for fy in self.guide if fy not in self.actual), default="")


def track_record(histories, fy: str) -> list:
    """How `fy` turned out against the guidance standing at each quarter, for
    the four combinations of the two signals, using only what was known then."""
    groups = {}
    for h in histories:
        habit = h.beat(prev_fy(fy))
        for basis, q in QUARTERS.items():
            p = h.progress(basis, fy)
            if habit is None or p is None or fy not in h.actual:
                continue
            groups.setdefault((q, habit > HABIT, p["gap"] > AHEAD), []).append(
                h.actual[fy] / p["guidance"] - 1)
    return [{"quarter": q, "habit": a, "ahead": b, "companies": len(x),
             "median": round(statistics.median(x), 4),
             "beat": round(sum(v > BEAT for v in x) / len(x), 4),
             "missed": round(sum(v < 0 for v in x) / len(x), 4)}
            for (q, a, b), x in sorted(groups.items(), key=lambda kv: (kv[0][0], not kv[0][1], not kv[0][2]))]


def test_year(histories) -> str:
    """The latest year most companies have reported."""
    n = {}
    for h in histories:
        for fy in h.actual:
            n[fy] = n.get(fy, 0) + 1
    return max((fy for fy, k in n.items() if k >= max(n.values()) / 2), default="")


def street_gap(rows: list, fy: str, net_profit, shares, split_dates=()):
    """Street EPS over the company's own for `fy`, as a fraction. None across a
    share split, where the two are per different shares."""
    last = {}
    for r in sorted(rows, key=lambda r: str(r.get("date") or "")):
        if r.get("metric") == "eps" and r.get("fy") == fy and r.get("basis") in ("company", "consensus"):
            last[r["basis"]] = (r["date"], F.to_num(r.get("value")))
    co, st = last.get("company"), last.get("consensus")
    if not co or not st or not co[1] or st[1] is None or co[1] <= 0:
        return None
    if any(d > co[0] for d in split_dates) or F.detect_split(net_profit, co[1], shares):
        return None
    return st[1] / co[1] - 1


def screen_row(code: str, rows: list, h: History, shares=None, split_dates=()):
    """One company's line, or None without a year in progress to judge."""
    fy = h.live_year()
    done = [(b, h.progress(b, fy)) for b in QUARTERS if (b, fy) in h.ytd] if fy else []
    if not done or done[-1][1] is None:
        return None
    basis, p = done[-1]
    beat, before = h.beat(prev_fy(fy)), h.beat(prev_fy(prev_fy(fy)))
    if beat is None:
        return None
    guides = [v for _, v in h.guide[fy]]
    np_guide = History(rows, "net_profit").guide.get(fy)
    r4 = lambda v: None if v is None else round(v, 4)
    return {"code": code, "fy": fy, "quarter": QUARTERS[basis], "date": p["date"],
            "progress": r4(p["progress"]), "last_year": r4(p["last_year"]), "gap": r4(p["gap"]),
            "beat": r4(beat), "beat_before": r4(before),
            "revised": r4(guides[-1] / guides[0] - 1) if guides[0] > 0 else None,
            "street_gap": r4(street_gap(rows, fy, np_guide[-1][1] if np_guide else None,
                                        shares, split_dates)),
            "both": beat > HABIT and p["gap"] > AHEAD}


def build(logs: dict, shares: dict = None, split_dates: dict = None) -> dict:
    """The whole file from {code: estimates-log rows}."""
    hist = {c: History(rows) for c, rows in logs.items()}
    fy = test_year(hist.values())
    out = []
    for c in sorted(logs):
        r = screen_row(c, logs[c], hist[c], (shares or {}).get(c), (split_dates or {}).get(c, ()))
        if r:
            out.append(r)
    filed = [str(r.get("date") or "") for rows in logs.values() for r in rows
             if str(r.get("source") or "").startswith("jquants")]
    data_to = max(filed, default="")
    if data_to:
        newest = date.fromisoformat(data_to)
        out = [r for r in out if (newest - date.fromisoformat(r["date"])).days <= STALE_DAYS]
    return {"data_to": data_to, "test_year": fy,
            "record": track_record(hist.values(), fy) if fy else [], "rows": out}


# ── In the app ──────────────────────────────────────────────────────────────

def notices_since(filings: list, day: str) -> tuple:
    """(latest results date, latest forecast-revision date) among a company's
    TDnet filings after `day`, '' for none. Either means the line is out of date."""
    results = revision = ""
    for f in filings or ():
        when, title = (f.get("PubDateTime") or "")[:10], f.get("Title") or ""
        if when <= day or "訂正" in title:
            continue
        if "決算短信" in title:
            results = max(results, when)
        if "予想" in title and "修正" in title and not (
                "配当予想" in title and "業績" not in title):
            revision = max(revision, when)
    return results, revision


def table_rows(store: dict, names: dict, sectors: dict, liquidity: dict, perf: dict,
               tdnet: dict) -> list:
    """The screen's lines with what changes daily joined on: size, liquidity,
    price against TOPIX, and anything filed since."""
    out = []
    for r in store.get("rows") or ():
        c = r["code"]
        liq = liquidity.get(c) or {}
        results, revision = notices_since(tdnet.get(c), r["date"])
        out.append({**r, "name": names.get(c) or c, "sector": sectors.get(c) or "—",
                    "mcap_bn": F.to_num(liq.get("mcap_b")),
                    "days_to_exit": F.to_num(liq.get("days_to_exit_100m")),
                    "tier": liq.get("tier") or "",
                    "vs_topix_3m": F.to_num((perf.get(c) or {}).get("VsTopix3M")),
                    "results_since": results, "revision_since": revision})
    return out


def record_table(record: list) -> list:
    """[(label, {quarter: cell})] for the four combinations, best first."""
    label = {(True, True): "Both signals", (True, False): "Habit only",
             (False, True): "Ahead only", (False, False): "Neither"}
    out = []
    for key, text in label.items():
        cells = {r["quarter"]: r for r in record or () if (r["habit"], r["ahead"]) == key}
        if cells:
            out.append((text, cells))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log-dir", default=EL.LOG_DIR)
    ap.add_argument("--out", default=PATH)
    args = ap.parse_args()
    codes = sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(args.log_dir, "*.csv")))
    logs = {c: EL.read_local(c, args.log_dir) for c in codes}
    shares = {}
    if os.path.exists(F.FUNDAMENTALS_PATH):
        with open(F.FUNDAMENTALS_PATH, newline="", encoding="utf-8") as fh:
            shares = {r["code"]: F.to_num(r.get("shares")) for r in csv.DictReader(fh)}
    split_dates = {}
    if os.path.exists(splits.EVENTS_PATH):
        with open(splits.EVENTS_PATH, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                split_dates.setdefault(r["Code"], []).append(r["ExDate"])
    store = build(logs, shares, split_dates)
    with open(args.out, "w", encoding="utf-8") as fh:
        # One company per line, so a daily change is a small one in git.
        head = {k: v for k, v in store.items() if k != "rows"}
        fh.write(json.dumps(head, ensure_ascii=False)[:-1] + ', "rows": [\n'
                 + ",\n".join(json.dumps(r, ensure_ascii=False) for r in store["rows"]) + "\n]}\n")
    print(f"Guidance screen: {len(store['rows'])} companies, "
          f"{sum(r['both'] for r in store['rows'])} with both signals; J-Quants filings to "
          f"{store['data_to']} -> {args.out}")


if __name__ == "__main__":
    main()
