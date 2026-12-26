"""The two guidance signals, their track record, and what the tab adds."""

import guidance_screen as GS


def _r(date, basis, fy, value, metric="operating_profit", source="jquants"):
    return {"date": date, "basis": basis, "fy": fy, "value": str(value),
            "metric": metric, "source": source}


def _company(result26=130, q1_27=40, guide27=130):
    """FY2026: guided 100, earned 30 by 1Q. FY2027: guided 130, 1Q `q1_27`."""
    return [
        _r("2025-05-10", "company", "FY2026", 100), _r("2025-05-10", "actual", "FY2025", 90),
        _r("2024-08-08", "ytd_1q", "FY2025", 18), _r("2025-08-08", "ytd_1q", "FY2026", 30),
        _r("2025-11-08", "company", "FY2026", 120),
        _r("2026-05-10", "actual", "FY2026", result26), _r("2026-05-10", "company", "FY2027", guide27),
        _r("2026-08-07", "ytd_1q", "FY2027", q1_27),
    ]


def test_habit_is_against_the_first_guidance_and_progress_against_that_of_the_day():
    h = GS.History(_company())
    assert round(h.beat("FY2026"), 4) == 0.30                 # 130 on 100, not on the 120 raise
    p = h.progress("ytd_1q", "FY2026")
    assert p["guidance"] == 100                              # the November raise was not known in August
    assert round(p["gap"], 4) == round(30 / 100 - 18 / 90, 4)
    assert h.live_year() == "FY2027"


def test_a_line_needs_both_signals_to_pass():
    row = lambda **k: GS.screen_row("7203", _company(**k), GS.History(_company(**k)))
    good = row()
    assert good["both"] and good["quarter"] == "1Q" and good["fy"] == "FY2027"
    assert round(good["gap"], 4) == round(40 / 130 - 30 / 130, 4)
    assert not row(q1_27=31)["both"]                         # no further through than last year
    assert not row(result26=101)["both"]                     # no habit
    # A share of a loss says nothing, so there is no line rather than a wrong one.
    assert GS.screen_row("7203", _company(guide27=-5), GS.History(_company(guide27=-5))) is None


def test_a_raise_on_the_day_of_the_quarter_is_the_guidance_it_is_measured_on():
    rows = _company() + [_r("2026-08-07", "company", "FY2027", 200)]
    assert GS.History(rows).progress("ytd_1q", "FY2027")["guidance"] == 200


def test_a_preliminary_quarter_filed_as_guidance_is_not_guidance():
    # Marusan Securities guides nothing; its 1Q flash came through as FY guidance
    # and read as "100% of the year earned by June".
    rows = _company(guide27=40)
    assert GS.History(rows).guide == {}
    assert GS.screen_row("8613", rows, GS.History(rows)) is None


def test_the_track_record_counts_what_was_known_then():
    out = GS.build({"1": _company(), "2": _company(result26=80)})
    assert out["test_year"] == "FY2026" and out["data_to"] == "2026-08-07"
    # Habit going into FY2026 needs a FY2025 guidance, which neither has yet.
    assert out["record"] == []
    more = [_r("2024-05-10", "company", "FY2025", 80)]       # reported 90: a habit
    rec = GS.build({"1": _company() + more, "2": _company(result26=80) + more})["record"]
    assert rec == [{"quarter": "1Q", "habit": True, "ahead": True, "companies": 2,
                    "median": 0.05, "beat": 0.5, "missed": 0.5}]
    assert GS.record_table(rec)[0][0] == "Both signals"


def test_a_company_that_stopped_reporting_is_dropped():
    old = [{**r, "date": r["date"].replace("2026-08", "2026-01")} for r in _company()]
    assert [r["code"] for r in GS.build({"1": _company(), "2": old})["rows"]] == ["1"]


def test_street_gap_is_blank_across_a_split():
    rows = [_r("2026-05-10", "company", "FY2027", 100, "eps"), _r("2026-12-20", "consensus", "FY2027", 110, "eps")]
    assert round(GS.street_gap(rows, "FY2027", None, None), 4) == 0.1
    assert GS.street_gap(rows, "FY2027", None, None, ["2026-09-29"]) is None
    assert GS.street_gap(rows, "FY2027", 200_000, 1000) is None        # EPS already on a 2:1 basis


def test_later_filings_flag_a_line_as_out_of_date():
    f = lambda when, title: {"PubDateTime": when + " 15:00", "Title": title}
    filings = [f("2026-08-07", "2027年3月期 第1四半期決算短信"), f("2026-11-06", "2027年3月期 第2四半期決算短信"),
               f("2026-11-20", "（訂正）決算短信の一部訂正"), f("2026-10-01", "配当予想の修正に関するお知らせ"),
               f("2026-10-20", "業績予想及び配当予想の修正に関するお知らせ")]
    assert GS.notices_since(filings, "2026-08-07") == ("2026-11-06", "2026-10-20")
    assert GS.notices_since([], "2026-08-07") == ("", "")
    line = GS.table_rows(GS.build({"7203": _company()}), {"7203": "Toyota"}, {}, {"7203": {
        "mcap_b": "1200.5", "days_to_exit_100m": "0.02", "tier": "deep"}}, {}, {"7203": filings})[0]
    assert (line["name"], line["sector"], line["mcap_bn"], line["vs_topix_3m"]) == ("Toyota", "—", 1200.5, None)
    assert line["results_since"] == "2026-11-06"


if __name__ == "__main__":
    for _n, _f in sorted(globals().items()):
        if _n.startswith("test_") and callable(_f):
            _f()
            print("  ok  ", _n)
