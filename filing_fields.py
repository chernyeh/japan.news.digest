"""
filing_fields.py — the rest of what J-Quants sends about each results filing.

collect_consensus.py asks /fins/summary for a company's filings and reads the
lines the forecast panel shows. The response carries about 110 fields; this
keeps the ones nothing else stores, one row per filing:

  * payout ratio, total dividends paid, each dividend instalment
  * diluted EPS, average shares, financing cash flow, book value per share,
    shareholders' equity, ROE
  * the accounting-change flags (new policy, changed estimate, restatement,
    change in subsidiaries) — whether two years are on the same basis
  * the parent-only (NC*) figures, filed beside the consolidated ones

Sales, profits, guidance and share counts are in data/estimates_log/, and the
balance sheet and cash flow in data/financials_history.csv.

Rows are only ever added or corrected, never dropped: J-Quants serves a rolling
window, so a filing that ages out of it exists only here. The app does not load
this file, so it costs no memory there.
"""

import csv
import os

PATH = "data/filing_fields.csv"

IDENTITY = ("DiscDate", "DiscTime", "DiscNo", "DocType", "CurPerType", "CurPerSt",
            "CurPerEn", "CurFYSt", "CurFYEn", "NxtFYSt", "NxtFYEn")

FIELDS = (
    # Per share, returns, cash flow
    "DEPS", "BPS", "AvgSh", "CFF", "EqAR", "ShEq", "ROE",
    # Dividends: actual, this year's forecast, next year's forecast
    "Div1Q", "Div2Q", "Div3Q", "DivFY", "DivAnn", "DivUnit", "DivTotalAnn", "PayoutRatioAnn",
    "FDiv1Q", "FDiv2Q", "FDiv3Q", "FDivFY", "FDivAnn", "FDivUnit", "FDivTotalAnn",
    "FPayoutRatioAnn",
    "NxFDiv1Q", "NxFDiv2Q", "NxFDiv3Q", "NxFDivFY", "NxFDivAnn", "NxFDivUnit",
    "NxFPayoutRatioAnn",
    # Accounting changes
    "MatChgSub", "SigChgInC", "ChgByASRev", "ChgNoASRev", "ChgAcEst", "RetroRst",
    # Parent-only
    "NCSales", "NCOP", "NCOdP", "NCNP", "NCEPS", "NCTA", "NCEq", "NCEqAR", "NCBPS",
    "NCShEq", "NCROE",
    "FNCSales2Q", "FNCOP2Q", "FNCOdP2Q", "FNCNP2Q", "FNCEPS2Q",
    "FNCSales", "FNCOP", "FNCOdP", "FNCNP", "FNCEPS",
    "NxFNCSales2Q", "NxFNCOP2Q", "NxFNCOdP2Q", "NxFNCNP2Q", "NxFNCEPS2Q",
    "NxFNCSales", "NxFNCOP", "NxFNCOdP", "NxFNCNP", "NxFNCEPS",
)

COLUMNS = ("code",) + IDENTITY + FIELDS

# Stored elsewhere (see the module docstring), so not repeated here.
STORED_ELSEWHERE = frozenset(
    ["Code", "ShOutFY", "TrShFY", "TA", "Eq", "CFO", "CFI", "CashEq"]
    + [p + m for p in ("", "F", "NxF") for m in ("Sales", "OP", "OdP", "NP", "EPS")]
    + [p + m + "2Q" for p in ("F", "NxF") for m in ("Sales", "OP", "OdP", "NP", "EPS")]
    + ["NxFNp", "NxFNp2Q"])         # the response really does use this casing


def rows_from_records(code: str, records: list) -> list:
    return [{"code": code, **{f: "" if r.get(f) is None else r[f] for f in IDENTITY + FIELDS}}
            for r in records or ()]


def unknown_fields(records: list) -> set:
    """Fields in the response that neither this file nor another store keeps,
    so a field J-Quants adds is noticed rather than dropped."""
    return {k for r in records or () for k in r} - STORED_ELSEWHERE - set(COLUMNS)


def _key(row: dict) -> tuple:
    return (row["code"], str(row.get("DiscNo") or "")
            or f"{row.get('DiscDate')} {row.get('DiscTime')} {row.get('DocType')}")


def merge(existing: list, fresh: list) -> list:
    out = {_key(r): r for r in existing}
    out.update((_key(r), r) for r in fresh)
    return sorted(out.values(), key=lambda r: (r["code"], str(r["DiscDate"]), str(r["DiscNo"])))


def write_local(fresh: list, path: str = PATH) -> int:
    """Merge `fresh` into the file. Returns how many filings it now holds."""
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
            w.writerows(rows)
    return len(rows)
