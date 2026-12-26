"""One file per year, nothing dropped, and the old single file split on the
first run. No network."""

import csv
import os
import tempfile
from datetime import date

import filing_store as FS
import gh_read

FIELDS = ["id", "when", "code"]


def _row(i, when, code="7203"):
    return {"id": i, "when": when, "code": code}


def _legacy(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)


def test_the_old_file_is_split_by_year_and_nothing_is_dropped():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "idx.csv")
        # Rows recovered into a year file before the single file was split.
        FS.write_local(p, [_row("a", "2019-03-01 09:00")], FIELDS, "when")
        _legacy(p, [_row("c", "2026-12-25 09:00"), _row("b", "2019-12-30 09:00")])
        rows = FS.read_local(p)
        assert {r["id"] for r in rows} == {"a", "b", "c"}
        assert FS.write_local(p, rows, FIELDS, "when") == ["2026", "2019"]
        assert not os.path.exists(p)
        assert sorted(os.listdir(os.path.join(d, "idx"))) == ["2019.csv", "2026.csv"]
        assert [r["id"] for r in FS.read_local(p)] == ["c", "b", "a"]


def test_a_closed_year_is_not_rewritten_and_an_absent_one_is_not_deleted():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "idx.csv")
        old, new = _row("a", "2025-03-01 09:00"), _row("b", "2026-03-01 09:00")
        FS.write_local(p, [old, new], FIELDS, "when")
        assert FS.write_local(p, [old, new, _row("c", "2026-04-01 09:00")], FIELDS, "when") == ["2026"]
        assert FS.write_local(p, [new], FIELDS, "when") == ["2026"]
        assert [r["id"] for r in FS.read_local(p)] == ["b", "a"]


def _repo(files):
    """A gh_read.raw_get that serves `files` ({path: rows}) and records reads."""
    asked = []

    def get(repo, path, token=None, timeout=15):
        asked.append(path)
        if path not in files:
            return 404, ""
        if files[path] is None:
            return 500, ""
        return 200, "\n".join([",".join(FIELDS)] + [",".join(r[f] for f in FIELDS) for r in files[path]])
    return get, asked


def _with(files, fn):
    old = gh_read.raw_get
    gh_read.raw_get, asked = _repo(files)
    try:
        return fn(), asked
    finally:
        gh_read.raw_get = old


FILES = {"data/idx/2026.csv": [_row("e", "2026-12-01 09:00")],
         "data/idx/2025.csv": [_row("d", "2025-06-01 09:00")],
         "data/idx/2024.csv": [_row("c", "2024-12-20 09:00"), _row("b", "2024-02-01 09:00")],
         "data/idx/2023.csv": [_row("a", "2023-02-01 09:00"), _row("x", "2023-02-01 09:00", "6758")]}
TODAY = date(2026, 12, 26)


def test_the_app_loads_two_years_and_older_ones_only_on_request():
    rows, _ = _with(FILES, lambda: FS.load_recent("o/r", "data/idx.csv", "when", today=TODAY))
    assert [r["id"] for r in rows] == ["e", "d", "c"]
    rows, asked = _with(FILES, lambda: FS.load_older(
        "o/r", "data/idx.csv", "when", lambda r: r["code"] == "7203", today=TODAY))
    assert [r["id"] for r in rows] == ["b", "a"]
    assert asked == ["data/idx/2024.csv", "data/idx/2023.csv", "data/idx/2022.csv"]


def test_the_old_file_still_loads_before_the_first_split():
    rows, _ = _with({"data/idx.csv": [_row("e", "2026-12-01 09:00"), _row("b", "2024-02-01 09:00")]},
                    lambda: FS.load_recent("o/r", "data/idx.csv", "when", today=TODAY))
    assert [r["id"] for r in rows] == ["e"]


def test_a_year_that_could_not_be_read_is_an_error_not_an_empty_year():
    try:
        _with({**FILES, "data/idx/2025.csv": None},
              lambda: FS.load_recent("o/r", "data/idx.csv", "when", today=TODAY))
    except RuntimeError as exc:
        assert "2025.csv" in str(exc)
    else:
        raise AssertionError("a failed year was served as an empty one")


if __name__ == "__main__":
    for _n, _f in sorted(globals().items()):
        if _n.startswith("test_") and callable(_f):
            _f()
            print("  ok  ", _n)
