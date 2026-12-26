"""The J-Quants and Yahoo fields that used to be dropped are kept. No network."""

import csv
import os
import tempfile

import analyst_coverage as AC
import filing_fields as FF


def _rec(no, date, **kw):
    return {"DiscNo": no, "DiscDate": date, "Code": "72030", "DocType": "FY", "Sales": "1", **kw}


def test_a_filing_is_kept_once_and_survives_leaving_the_response():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "f.csv")
        assert FF.write_local(FF.rows_from_records("7203", [
            _rec("1", "2024-11-01", PayoutRatioAnn="0.30"), _rec("2", "2025-05-08", DEPS="9")]), p) == 2
        # The first has aged out of the response; the second is restated.
        assert FF.write_local(FF.rows_from_records("7203", [
            _rec("2", "2025-05-08", DEPS="10", RetroRst="true"), _rec("3", "2025-08-07")]), p) == 3
        assert FF.write_local([], p) == 3
        rows = list(csv.DictReader(open(p, encoding="utf-8")))
    assert [r["DiscNo"] for r in rows] == ["1", "2", "3"]
    assert rows[0]["PayoutRatioAnn"] == "0.30"
    assert (rows[1]["DEPS"], rows[1]["RetroRst"]) == ("10", "true")


def test_a_field_nothing_keeps_is_reported():
    assert FF.unknown_fields([_rec("1", "2025-05-08", CFF="1", NxFNp="2", FOP2Q="3")]) == set()
    assert FF.unknown_fields([_rec("1", "2025-05-08", BrandNew="1")]) == {"BrandNew"}


def _cov(analysts, low, high, as_of, fy="FY2027"):
    return {"code": "7203", "metric": "eps", "fy": fy, "analysts": analysts,
            "low": low, "high": high, "as_of": as_of}


def test_coverage_logs_changes_only():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "c.csv")
        assert AC.write_local([_cov(12, 200.0, 260.5, "2026-12-01")], p) == 1
        assert AC.write_local([_cov(12, 200.0, 260.5, "2026-12-08")], p) == 1     # unchanged
        assert AC.write_local([_cov(11, 200.0, None, "2026-12-15")], p) == 2
        assert AC.write_local([_cov(11, 200.0, None, "2026-12-16")], p) == 2
        assert AC.write_local([_cov(9, 200.0, None, "2026-12-15")], p) == 2       # same-day rerun
        rows = list(csv.DictReader(open(p, encoding="utf-8")))
    assert [(r["as_of"], r["analysts"], r["high"]) for r in rows] == [
        ("2026-12-01", "12", "260.5"), ("2026-12-15", "9", "")]


if __name__ == "__main__":
    for _n, _f in sorted(globals().items()):
        if _n.startswith("test_") and callable(_f):
            _f()
            print("  ok  ", _n)
