"""Tests for shashi.py — `python test_shashi.py` (no network).

Every fixture here is invented. The社史's files prohibit redistribution and
this repository is public, so no reply from the API is ever copied into a
test: the shapes match the API (v6), the names and numbers do not.
"""

import shashi as SX


def _co(**sections):
    comp = {"company_name": "架空工業", "updated": "2026-12-01",
            "canonical_url": "https://the-shashi.com/tse/9999/",
            "pages": [{"key": "executives", "html_url": "https://the-shashi.com/tse/9999/executives/"}]}
    return dict({"company": comp}, **sections)


EXEC = {"board": [
    {"name": "山田 太郎", "romaji": "Yamada Taro", "role": "社長(代表取締役)", "role_board": "代表取締役",
     "role_exec": "社長", "role_rep": 1, "first_career": "架空工業", "specialty": "創業家・架空プロパー",
     "shares_held": 50000, "as_of": "2026-06-20"},
    {"name": "髙橋 花子", "romaji": "Takahashi Hanako", "role": "取締役", "role_board": "取締役",
     "first_career": "財務省", "specialty": "財務省出身・金融系", "as_of": "2026-06-20"},
    {"name": "鈴木一郎", "romaji": "", "role": "取締役（監査等委員・常勤）",
     "role_board": "取締役（監査等委員・常勤）", "first_career": "親会社電機",
     "specialty": "技術系", "as_of": "2026-06-20"}],
    "voting": [
    {"meeting_date": "2025-06-20", "name": "山田太郎", "for_ratio": 92.0},
    {"meeting_date": "2026-06-20", "name": "山田　太郎", "for_ratio": 78.5},
    {"meeting_date": "2026-06-20", "name": "高橋花子", "for_ratio": 97.1}]}

REM = {"individual": [
    {"FY": "FY24", "name": "山田太郎", "company": "提出会社", "total": 120, "fixed": 80, "bonus": 40},
    {"FY": "FY25", "name": "山田太郎", "company": "提出会社", "total": 150, "fixed": 90, "bonus": 30,
     "share_awards": 30},
    {"FY": "FY25", "name": "山田太郎", "company": "子会社", "total": 999, "fixed": 999}],
    "remuneration": []}

SH = {"categories": [
    {"FY": "FY21", "category_key": "foreign_corporation", "ratio": 20.0},
    {"FY": "FY21", "category_key": "foreign_individual", "ratio": 0.5},
    {"FY": "FY21", "category_key": "individual", "ratio": 10.0},
    {"FY": "FY22", "category_key": "foreign_corporation", "ratio": 21.0},
    {"FY": "FY22", "category_key": "individual", "ratio": 32.0},
    {"FY": "FY23", "category_key": "foreign_corporation", "ratio": 22.0},
    {"FY": "FY23", "category_key": "individual", "ratio": 11.0},
    {"FY": "FY23", "category_key": "total", "ratio": None}],
    "shareholders": [
    {"FY": "FY20", "rank": 1, "name": "親会社電機㈱", "holder_name": "親会社電機", "holder_type": "corporate",
     "shareholding_ratio": 40.0},
    {"FY": "FY20", "rank": 2, "name": "信託口", "holder_name": "信託口", "holder_type": "custody",
     "shareholding_ratio": 6.0},
    {"FY": "FY23", "rank": 1, "name": "新親会社㈱", "holder_name": "新親会社", "holder_type": "corporate",
     "shareholding_ratio": 39.0},
    {"FY": "FY23", "rank": 2, "name": "信託口", "holder_name": "信託口", "holder_type": "custody",
     "shareholding_ratio": 7.5}],
    "large_holdings": [
    {"submit_date": "2023-01-01", "filer": "古い保有者", "ratio": 6.0, "ratio_prev": None},
    {"submit_date": "2025-11-01", "filer": "親会社電機株式会社", "ratio": 5.5, "ratio_prev": 40.0},
    {"submit_date": "2026-01-10", "filer": "親会社電機株式会社", "ratio": 0.4, "ratio_prev": 5.5},
    {"submit_date": "2026-11-20", "filer": "エフィッシモ　キャピタル(Effissimo Capital Management Pte Ltd)",
     "ratio": 5.02, "ratio_prev": None}]}

SEG = {"segment": [
    {"FY": "FY20", "segment": "A事業", "unit": "百万円", "sales": 50000, "profit": 2000,
     "accounting_standard": "JGAAP"},
    {"FY": "FY20", "segment": "B事業", "unit": "百万円", "sales": 10000, "profit": 500,
     "accounting_standard": "JGAAP"},
    {"FY": "FY25", "segment": "A事業", "unit": "百万円", "sales": 80000, "profit": 4000,
     "accounting_standard": "IFRS"},
    {"FY": "FY25", "segment": "B事業", "unit": "百万円", "sales": 20000, "profit": 4000,
     "accounting_standard": "IFRS"},
    {"FY": "FY25", "segment": "調整額", "unit": "百万円", "sales": None, "profit": -1000,
     "accounting_standard": "IFRS"}],
    "region": [
    {"FY": "FY24", "region": "日本", "sales": 50}, {"FY": "FY24", "region": "北米", "sales": 30},
    {"FY": "FY24", "region": "欧州", "sales": 20},
    {"FY": "FY25", "region": "日本", "sales": 40}, {"FY": "FY25", "region": "米国", "sales": 35},
    {"FY": "FY25", "region": "その他", "sales": 25}]}


def test_names_match_across_width_spacing_and_old_forms():
    assert SX.norm("髙橋　花子") == SX.norm("高橋花子")
    assert SX.norm(" 山田 太郎 ") == "山田太郎"


def test_roles_and_tags():
    b = EXEC["board"]
    assert SX.role_en(b[0]) == "President · Rep. director" and SX.is_exec(b[0])
    assert SX.role_en(b[2]) == "Director · audit cttee · full-time" and not SX.is_exec(b[2])
    assert SX.tags(b[0], "架空工業", [])[:2] == ["career insider", "founder family"]
    assert "ex-government" in SX.tags(b[1], "架空工業", [])
    assert "ex-parent" in SX.tags(b[2], "架空工業", ["親会社電機"])


def test_board_rows_line_up_votes_and_pay_by_name():
    g = SX.board_rows(_co(executives=EXEC, remuneration=REM, shareholders=SH))
    assert g["meetings"] == ["2025-06-20", "2026-06-20"] and g["pay_fy"] == "FY25"
    yamada, takahashi, suzuki = g["rows"]
    assert yamada["votes"] == [92.0, 78.5] and yamada["pay"] == 150     # parent-company pay only
    assert takahashi["votes"] == [None, 97.1]                           # 髙 matched to 高
    assert suzuki["votes"] == [None, None] and "ex-parent" in suzuki["tags"]   # former 40% holder


def test_governance_points_flag_low_vote_and_drop():
    pts = SX.governance_points(SX.board_rows(_co(executives=EXEC, shareholders=SH)))
    assert pts[0].startswith("3 directors: 1 executive, 2 non-executive")
    assert any("Yamada Taro 78.5% — under 80%" in p for p in pts)
    assert any("Down 5+ points" in p and "92.0% → 78.5%" in p for p in pts)


def test_pay_series_named_then_per_head_fallback():
    ps = SX.pay_series(_co(remuneration=REM))
    assert ps["label"].startswith("山田太郎")
    assert {(r["fy"], r["part"], r["value"]) for r in ps["rows"] if r["fy"] == "FY25"} == {
        ("FY25", "fixed", 90), ("FY25", "bonus", 30), ("FY25", "share awards", 30)}
    pool = {"individual": [], "remuneration": [
        {"FY": "FY25", "category": "directors", "officers": 4, "total": 100, "fixed": 80, "bonus": 20},
        {"FY": "FY25", "category": "auditors", "officers": 2, "total": 30, "fixed": 30}]}
    ps = SX.pay_series(_co(remuneration=pool))
    assert ps["label"].startswith("Board pay per director")
    assert sorted((r["part"], r["value"]) for r in ps["rows"]) == [("bonus", 5.0), ("fixed", 20.0)]


def test_ownership_mix_merges_foreign_and_flags_reversing_swing():
    mix = SX.ownership_mix(_co(shareholders=SH))
    by = {(r["fy"], r["group"]): r["pct"] for r in mix}
    assert by[("FY21", "Foreign")] == 20.5
    flags = SX.mix_anomalies(mix)
    assert flags == [("FY22", "Individuals", 10.0, 32.0, 11.0)]
    # A real, lasting shift is not flagged.
    steady = [{"fy": f, "group": "Foreign", "pct": p} for f, p in (("FY21", 10), ("FY22", 30), ("FY23", 31))]
    assert SX.mix_anomalies(steady) == []


def test_top_holders_and_who_left():
    th = SX.top_holders(_co(shareholders=SH))
    assert th["fy"] == "FY23" and th["then"] == "FY20"
    assert [(r["name"], r["then"]) for r in th["rows"]] == [("新親会社", None), ("信託口", 6.0)]
    assert SX.left_top10(_co(shareholders=SH)) == [("親会社電機", 40.0, "FY20")]


def test_large_holdings_latest_per_filer_activists_first():
    rows = SX.large_holdings(_co(shareholders=SH), since="2025-01-01")
    assert [r["activist"] for r in rows] == [True, False]
    assert rows[1]["date"] == "2026-01-10" and rows[1]["pct"] == 0.4      # latest filing, not the first
    assert SX.short_filer(rows[0]["filer"]) == "Effissimo Capital Management Pte Ltd"
    assert SX.is_activist("シンプレクス・アセット・マネジメント株式会社")
    assert not SX.is_activist("野村アセットマネジメント株式会社")


def test_segment_table_shares_margins_growth_and_basis_change():
    sg = SX.segment_table(_co(segment=SEG))
    assert sg["fy"] == "FY25" and sg["base"] == "FY20" and sg["adj"] == -1000
    a, b = sg["rows"]
    assert a["segment"] == "A事業" and round(a["s_share"]) == 80 and round(a["p_share"]) == 50
    assert round(b["margin"]) == 20 and round(b["margin5"]) == 5
    assert round(b["cagr5"], 1) == 14.9                                   # 10,000 → 20,000 in 5 years
    assert sg["standards"] == [("FY20", "JGAAP"), ("FY25", "IFRS")]
    assert {r["segment"] for r in SX.segment_op_series(_co(segment=SEG))} == {"A事業", "B事業"}


def test_units_convert_to_bn_or_refuse():
    assert SX.to_bn(1500, "百万円") == 1.5 and SX.to_bn(15, "億円") == 1.5
    assert SX.to_bn(1_500_000, "千円") == 1.5 and SX.to_bn(1, "ドル") is None


def test_region_recut_collapses_to_common_buckets():
    rm = SX.region_mix(_co(segment=SEG))
    assert "FY25" in rm["note"]
    by = {(r["fy"], r["region"]): round(r["pct"]) for r in rm["rows"]}
    assert by == {("FY24", "日本"): 50, ("FY24", "北米"): 30, ("FY24", "その他"): 20,
                  ("FY25", "日本"): 40, ("FY25", "北米"): 35, ("FY25", "その他"): 25}


def test_empty_bundle_gives_empty_sections():
    b = _co()
    assert SX.board_rows(b)["rows"] == [] and SX.ownership_mix(b) == []
    assert SX.top_holders(b)["rows"] == [] and SX.large_holdings(b, "2000-01-01") == []
    assert SX.segment_table(b)["rows"] == [] and SX.region_mix(b)["rows"] == []


class _Resp:
    def __init__(self, code, body=None):
        self.status_code, self._body = code, body

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


def test_bundle_reads_index_skips_inactive_and_survives_a_failed_section():
    calls = []
    comp = {"company_name": "架空工業", "resources": {
        "executives": {"url": "/api/9999/executives.json", "is_active": True},
        "shareholders": {"url": "/api/9999/shareholders.json", "is_active": False},
        "remuneration": {"url": "/api/9999/remuneration.json", "is_active": True},
        "financials-segment": {"url": "/api/9999/financials/segment.json", "is_active": True}}}

    def fake_get(url, timeout=None, headers=None):
        calls.append(url)
        if url.endswith("company.json"):
            return _Resp(200, comp)
        if url.endswith("remuneration.json"):
            raise TimeoutError("slow")
        return _Resp(200, {"ok": url})

    real, SX.requests.get = SX.requests.get, fake_get
    try:
        b = SX.bundle("99990")
        assert b["shareholders"] is None and b["remuneration"] is None
        assert b["segment"] == {"ok": SX.BASE + "/api/9999/financials/segment.json"}
        assert not any("shareholders" in c for c in calls)
        SX.requests.get = lambda url, timeout=None, headers=None: _Resp(404)
        assert SX.bundle("0000") == {}
    finally:
        SX.requests.get = real


if __name__ == "__main__":
    import sys
    fails = 0
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn(); print(f"ok   {name}")
            except Exception as exc:
                fails += 1; print(f"FAIL {name}: {exc!r}")
    sys.exit(1 if fails else 0)
