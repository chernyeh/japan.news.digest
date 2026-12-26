"""
filing_store.py — the EDINET and TDnet filing indexes on disk, one CSV per year.

    data/edinet_filings/2025.csv, 2026.csv, …      (year of SubmitDateTime)
    data/tdnet_filings/2026.csv, …                 (year of PubDateTime)

Each index used to be one file that dropped rows after 760 days. Nothing is
dropped now: a year that has closed stops changing and simply stays. No file
grows past one year of filings (about 22 MB for TDnet, 7 MB for EDINET), well
short of the 50 MB at which GitHub warns and the 100 MB at which it refuses the
push, and with it that day's collection.

The app loads the last WINDOW_DAYS, as before, and older years only when a
reader asks for them.

Everything here takes the old single-file path ("data/tdnet_filings.csv") as the
name of the index, and that file is still read if it is there: the first
collector run after this change splits it into years and removes it, so there
is no migration step to run.
"""

import csv
import glob
import os
from datetime import date, timedelta

WINDOW_DAYS = 760       # what the app holds in memory: about two years


def _folder(path: str) -> str:
    return path[:-4] if path.endswith(".csv") else path


def _read(path: str) -> list:
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def read_local(path: str) -> list:
    """Every row of the index on disk, newest year first. Rows of the old
    single file come last, so a caller keying them by id lets them win: until
    it is split, it is the file the collectors were writing."""
    rows = []
    for p in sorted(glob.glob(os.path.join(_folder(path), "*.csv")), reverse=True):
        rows += _read(p)
    if os.path.isfile(path):
        rows += _read(path)
    return rows


def write_local(path: str, rows: list, fields: list, date_field: str) -> list:
    """Write `rows` as one file per year, newest first within it, and remove the
    old single file. A year with no row here is left alone, never deleted, and
    one whose content is unchanged is not rewritten. Returns the years written."""
    by_year = {}
    for r in sorted(rows, key=lambda r: r.get(date_field) or "", reverse=True):
        by_year.setdefault((r.get(date_field) or "")[:4] or "undated", []).append(r)
    folder, written = _folder(path), []
    os.makedirs(folder, exist_ok=True)
    for year, yr_rows in by_year.items():
        p, tmp = os.path.join(folder, f"{year}.csv"), os.path.join(folder, f"{year}.tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore",
                               restval="", lineterminator="\n")
            w.writeheader()
            w.writerows(yr_rows)
        if os.path.exists(p) and _same_bytes(p, tmp):
            os.remove(tmp)
        else:
            os.replace(tmp, p)
            written.append(year)
    if os.path.isfile(path):
        os.remove(path)
    return written


def _same_bytes(a: str, b: str) -> bool:
    with open(a, "rb") as fa, open(b, "rb") as fb:
        return fa.read() == fb.read()


def _cutoff(today: date = None) -> date:
    return (today or date.today()) - timedelta(days=WINDOW_DAYS)


def _fetch(repo: str, path: str, token: str):
    """Rows of one file in the repo, or None if it is not there. Raises when it
    could not be read, so that a failed year is not mistaken for an empty one."""
    import gh_read
    status, text = gh_read.raw_get(repo, path, token, timeout=60)
    if status == 404:
        return None
    if status != 200:
        raise RuntimeError(f"{path}: could not be read (HTTP {status})")
    return list(csv.DictReader(text.splitlines()))


def load_recent(repo: str, path: str, date_field: str, token: str = None,
                today: date = None) -> list:
    """The rows of the last WINDOW_DAYS, from the repo."""
    today = today or date.today()
    cutoff = _cutoff(today)
    rows = []
    for year in range(today.year, cutoff.year - 1, -1):
        rows += _fetch(repo, f"{_folder(path)}/{year}.csv", token) or []
    rows += _fetch(repo, path, token) or []             # before the first split
    return [r for r in rows if (r.get(date_field) or "")[:10] >= cutoff.isoformat()]


def load_older(repo: str, path: str, date_field: str, keep, token: str = None,
               today: date = None) -> list:
    """The rows from before that window for which keep(row) is true, going back
    a year at a time until there is no file. Filtered as they are read, so the
    app holds one company's rows and not every company's."""
    cutoff = _cutoff(today)
    out, year = [], cutoff.year
    while True:
        rows = _fetch(repo, f"{_folder(path)}/{year}.csv", token)
        if rows is None:
            return out
        out += [r for r in rows
                if (r.get(date_field) or "")[:10] < cutoff.isoformat() and keep(r)]
        year -= 1
