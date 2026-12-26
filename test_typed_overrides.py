"""Tests for the forecast panel's number handling — `python test_typed_overrides.py`.

No test framework and no network: plan_typed_overrides is pure, and
save_manual_overrides is exercised against a stubbed GitHub contents API. The
two together are what stands between a typed number and the consensus panel,
and both have failure modes that are invisible in the UI — a save that quietly
rewrites every collected row as an override, or a delete that leaves a
value-less key behind — so they are checked here rather than by clicking.
"""

import base64
import functools
import json
import os
import sys
import types

import fundamentals as F

TODAY = "2026-08-27"

# What the panel shows for a typical name: collected EPS and net sales, company
# guidance for operating profit, and no street operating profit at all — Yahoo
# publishes only earnings and revenue estimate frames.
CURRENT = {
    ("eps", "FY2027", "consensus"):             {"value": 763.13, "source": "screenshot:IMG.png"},
    ("net_sales", "FY2027", "consensus"):       {"value": 1.3e12,  "source": "yfinance"},
    ("net_sales", "FY2027", "company"):         {"value": 1.29e12, "source": "jquants"},
    ("operating_profit", "FY2027", "company"):  {"value": 1.5e11,  "source": "jquants"},
}
SEED = list(CURRENT)
MANUAL = {"eps|FY2027|consensus": {"value": 763.13}}


def rows(*specs):
    return [{"metric": m, "fiscal_year": y, "basis": b, "value": v} for m, y, b, v in specs]


UNTOUCHED = rows(("eps", "FY2027", "consensus", 763.13),
                 ("net_sales", "FY2027", "consensus", 1300.0),
                 ("net_sales", "FY2027", "company", 1290.0),
                 ("operating_profit", "FY2027", "company", 150.0))


def plan(grid, seed=SEED):
    return F.plan_typed_overrides(grid, seed, CURRENT, MANUAL, TODAY)


def test_untouched_grid_writes_nothing():
    """The ¥bn round trip is lossy in the last bits. If that read as an edit,
    every save would freeze the whole panel against future collector runs."""
    assert plan(UNTOUCHED) == ({}, [], [])


def test_typed_street_operating_profit():
    """The case the feature exists for: a street number Yahoo cannot supply."""
    entries, remove, notes = plan(UNTOUCHED + rows(
        ("operating_profit", "FY2027", "consensus", 153.4)))
    assert (remove, notes) == ([], [])
    assert entries == {"operating_profit|FY2027|consensus": {
        "value": 153.4e9, "unit": "jpy_abs", "source": "typed", "as_of": TODAY}}


def test_units_follow_the_metric():
    """¥bn for absolute figures, yen per share for EPS and DPS — the grid prints
    them that way, so a value stored in the wrong one is out by a billion."""
    entries, _, _ = plan(rows(("eps", "FY2027", "consensus", 780.0),
                              ("dps", "FY2028", "company", 42.5),
                              ("net_profit", "FY2028", "consensus", 90.0)))
    assert entries["eps|FY2027|consensus"]["value"] == 780.0
    assert entries["eps|FY2027|consensus"]["unit"] == "jpy"
    assert entries["dps|FY2028|company"]["value"] == 42.5
    assert entries["net_profit|FY2028|consensus"]["value"] == 9e10
    assert entries["net_profit|FY2028|consensus"]["unit"] == "jpy_abs"


def test_deleting_an_override_clears_it():
    entries, remove, notes = plan(rows(("net_sales", "FY2027", "consensus", 1300.0),
                                       ("net_sales", "FY2027", "company", 1290.0)))
    assert remove == ["eps|FY2027|consensus"]
    # Two collected rows also went; that cannot be done and must not look done.
    assert len(notes) == 1 and "cannot be removed" in notes[0]


def test_bad_years_and_blanks_are_skipped_with_a_reason():
    """A mislabelled year lands a number in a column that looks right and is a
    year out, so it is refused rather than guessed at."""
    entries, _, notes = plan(rows(("eps", "2027", "consensus", 800.0),
                                  ("eps", "FY27", "consensus", 800.0),
                                  ("dps", "FY2027", "company", None),
                                  ("net_profit", "fy2028", "consensus", 90.0)), seed=[])
    assert list(entries) == ["net_profit|FY2028|consensus"]   # lowercase fy normalised
    assert sum("not a fiscal year" in n for n in notes) == 2
    assert sum("no value" in n for n in notes) == 1


def test_unmapped_rows_are_ignored():
    """A half-filled new row is a row in progress, not an instruction."""
    assert plan(rows(("", "FY2027", "consensus", 5.0),
                     ("eps", "FY2027", "", 5.0),
                     ("bogus", "FY2027", "consensus", 5.0)), seed=[]) == ({}, [], [])


def test_interim_guidance_is_editable():
    entries, _, _ = plan(rows(("net_sales", "FY2027", "company_h1", 600.0)), seed=[])
    assert entries["net_sales|FY2027|company_h1"]["value"] == 6e11


def test_override_reaches_the_panel_marked_typed():
    merged = F.apply_manual_overrides(CURRENT, {
        "operating_profit|FY2027|consensus": {"value": 1.534e11, "source": "typed"}})
    cell = merged[("operating_profit", "FY2027", "consensus")]
    assert cell["value"] == 1.534e11 and cell["source"] == "typed"


# ── save_manual_overrides, against a stubbed contents API ────────────────

class _Resp:
    """A stand-in for a requests response.

    `text` is derived from the payload when it is not given explicitly: reads
    go through gh_read now, which parses the body itself rather than calling
    .json() on the response, so a stub that only implemented .json() would
    look like an empty file. `headers` because a write failure is explained
    from them (a classic token's scopes come back in X-OAuth-Scopes)."""
    def __init__(self, status, payload=None, text="", headers=None):
        self.status_code, self._payload = status, payload
        self.text = text or ("" if payload is None else json.dumps(payload))
        self.headers = headers or {}

    def json(self):
        return self._payload


def _stub_github(store: dict) -> list:
    """Install a fake `requests` for fundamentals' lazy import. Returns the list
    the PUT bodies land in."""
    puts = []

    def get(url, headers=None, timeout=None):
        return _Resp(200, {"sha": "sha1", "content": base64.b64encode(
            json.dumps(store).encode()).decode()})

    def put(url, headers=None, json=None, timeout=None):
        puts.append({**json, "_url": url})
        return _Resp(200)

    module = types.ModuleType("requests")
    module.get, module.put = get, put
    sys.modules["requests"] = module
    return puts


def _written(puts):
    """The override store as last written — a save now also writes the
    company's estimates log, so the last PUT is not necessarily this one."""
    mine = [p for p in puts if p["_url"].endswith("consensus_manual.json")] or [
        p for p in puts if not p["_url"].endswith(".csv")]
    return json.loads(base64.b64decode(mine[-1]["content"]))


def test_a_save_is_also_appended_to_the_estimates_log():
    puts = _stub_github({})
    ok, _ = F.save_manual_overrides(
        "o/r", "tok", "6504",
        {"operating_profit|FY2027|consensus_q2": {"value": 9e11, "source": "typed:Koyfin",
                                                   "as_of": "2026-10-20"}})
    logs = [p for p in puts if p["_url"].endswith("estimates_log/6504.csv")]
    assert ok and logs, "the typed value must reach the history log"
    text = base64.b64decode(logs[-1]["content"]).decode()
    assert "consensus_q2" in text and "typed:Koyfin" in text and "2026-10-20" in text


def test_save_adds_and_removes_in_one_commit():
    puts = _stub_github({"6504": dict(MANUAL), "9999": {"dps|FY2027|company": {"value": 10.0}}})
    ok, msg = F.save_manual_overrides(
        "o/r", "tok", "6504",
        {"operating_profit|FY2027|consensus": {"value": 1.534e11, "source": "typed"}},
        remove=["eps|FY2027|consensus"])
    data = _written(puts)
    assert ok and "Saved 1" in msg and "Cleared 1" in msg
    assert sorted(data["6504"]) == ["operating_profit|FY2027|consensus"]
    assert "9999" in data, "another company's overrides must survive the write"


def test_clearing_the_last_override_leaves_no_empty_block():
    puts = _stub_github({"9999": {"dps|FY2027|company": {"value": 10.0}}})
    ok, _ = F.save_manual_overrides("o/r", "tok", "9999", {}, remove=["dps|FY2027|company"])
    assert ok and "9999" not in _written(puts)


def test_screenshot_flow_still_calls_it_without_remove():
    puts = _stub_github({})
    ok, msg = F.save_manual_overrides("o/r", "tok", "6504",
                                      {"eps|FY2028|consensus": {"value": 828.38}})
    assert ok and msg == "Saved 1 override(s)."
    assert "eps|FY2028|consensus" in _written(puts)["6504"]


def test_no_token_keeps_the_value_for_the_session_only():
    ok, msg = F.save_manual_overrides("o/r", None, "6504", {"eps|FY2028|consensus": {"value": 1}})
    assert not ok and "session only" in msg


# ── Implied 2H ───────────────────────────────────────────────────────────
# The one figure in the forecast table that no filing contains: the panel
# derives it from the two that do. A wrong one is indistinguishable from a
# filed one on screen, so the arithmetic is checked here rather than by eye.

def _near(expected, tol=1e-9):
    """Float equality for a subtraction of two decimals — 231.22 - 104.05 is
    not exactly 127.17 in binary."""
    class _Near:
        def __eq__(self, other):
            return abs(other - expected) <= tol
    return _Near()


def test_implied_h2_is_the_year_less_the_first_half():
    assert F.implied_h2(101e9, 45.5e9) == 55.5e9
    assert F.implied_h2(231.22, 104.05) == _near(127.17)


def test_implied_h2_is_none_unless_both_halves_are_filed():
    # A missing interim must not fall through to the full year — that would
    # print the whole year's guidance in the 2H column as if it were a half.
    assert F.implied_h2(101e9, None) is None
    assert F.implied_h2(None, 45.5e9) is None
    assert F.implied_h2(None, None) is None


def test_implied_h2_keeps_a_second_half_that_shrinks():
    # Guiding a first half above the full year is a real filing pattern —
    # a loss-making back half — and the negative must survive, not be zeroed.
    assert F.implied_h2(8e9, 10e9) == -2e9
    # A company guiding zero for the year still has an answer, not a blank.
    assert F.implied_h2(0.0, 4e9) == -4e9



# ── Financial-issuer presentation profiles ───────────────────────────────
# The forecast panel lays a bank's tanshin out differently from an
# industrial's, and every one of these decisions can be wrong in a way that is
# invisible on screen — a row labelled "Net sales" holding ordinary income, a
# P/E struck across a stock split, a capital ratio that is not a capital ratio.

BASE_ROWS = [("net_sales", "Net sales", 1e9, 1, "flow"),
             ("operating_profit", "Op. profit", 1e9, 1, "flow"),
             ("ordinary_profit", "Ord. profit", 1e9, 1, "flow"),
             ("net_profit", "Net profit", 1e9, 1, "flow"),
             ("eps", "EPS ¥", 1.0, 1, "flow"),
             ("dps", "DPS ¥", 1.0, 1, "flow")]


def labels(profile):
    return [lbl for _m, lbl, *_ in F.profile_rows(profile, BASE_ROWS)]


def test_bank_drops_operating_profit_and_renames_the_top_line():
    # MUFG files 経常収益 and no operating profit at all. Showing "Net sales"
    # over its ordinary income is the mislabelling this whole profile exists
    # to stop, and a permanently empty Op. profit row reads as missing data.
    assert labels("bank") == ["Ordinary income", "Ord. profit", "Profit attrib.",
                              "EPS ¥", "DPS ¥"]
    assert labels("financial")[0] == "Ordinary income"
    assert "Op. profit" not in labels("financial")


def test_securities_and_leasing_keep_their_operating_profit():
    # Daiwa Securities, ORIX and Credit Saison all file one. Hiding the row for
    # everything merely tagged "financial" would blank a real line.
    assert "Operating profit" in labels("securities") or "Op. profit" in labels("securities")
    assert labels("securities")[0] == "Operating revenue"
    assert labels("other_finance")[0] == "Operating revenue"


def test_ifrs_insurer_has_no_ordinary_profit_row():
    # Ordinary profit is a JGAAP concept. An IFRS insurer's equivalent line is
    # profit before tax, and its top line is insurance revenue.
    lab = labels("insurer_ifrs")
    assert "Ord. profit" not in lab
    assert lab[0] == "Insurance revenue"
    assert "Profit before tax" in lab


def test_general_profile_is_untouched():
    assert labels("general") == [lbl for _m, lbl, *_ in BASE_ROWS]


def test_profile_needs_both_a_sector_hint_and_the_data_shape():
    # J-Quants carries no operating profit for IFRS filers either, so the
    # shape test alone makes Mitsui & Co. and SoftBank look exactly like a
    # bank. Neither signal is trusted on its own.
    assert F.profile_for(has_operating_profit=False, has_ordinary_profit=True,
                         sector_hint="Industrials") == "general"
    assert F.profile_for(has_operating_profit=False, has_ordinary_profit=True,
                         sector_hint="Financial Services") == "financial"
    # A financial that does file an operating profit is on the general shape.
    assert F.profile_for(has_operating_profit=True, has_ordinary_profit=True,
                         sector_hint="Financial Services") == "general"


def test_financial_without_ordinary_profit_is_not_relabelled():
    # Sompo and Nomura file no ordinary profit, so they are not on the JGAAP
    # bank shape — the row set is trimmed, but the top line is not renamed to
    # "Ordinary income", which would be a guess dressed as a fact.
    prof = F.profile_for(has_operating_profit=False, has_ordinary_profit=False,
                         sector_hint="Financial Services")
    assert prof == "financial_other"
    assert labels(prof)[0] == "Revenue"
    assert "Ord. profit" not in labels(prof)


def test_sector33_code_beats_the_coarse_hint():
    assert F.profile_for(sector33="7050", sector_hint="Industrials") == "bank"
    assert F.profile_for(sector33="7150", sector_hint="") == "insurer"
    assert F.profile_for(sector33="7100") == "securities"
    assert F.profile_for(sector33="7200") == "other_finance"
    # The filing's own standard refines it: an IFRS insurer is not a JGAAP one.
    assert F.profile_for(sector33="7150",
                         doc_type="FYFinancialStatements_Consolidated_IFRS") == "insurer_ifrs"


def test_enterprise_value_is_not_computed_for_financials():
    # A bank's "debt" is its deposit and funding base; net debt against its
    # reserve balance is a number with no interpretation. MUFG's came out at
    # ¥18.3tn and sat in a tile beside the P/E.
    fundrow = {"bps": 1973.31, "debt": 108.4e12, "cash": 90.0e12, "ebitda": 1e12}
    bank = F.compute_valuations(3684.0, 11.87e9, 43.7e12, fundrow, {}, "bank")
    assert bank["net_debt"] is None
    assert bank["ev"] is None
    assert bank["ev_ebitda"] is None
    # An industrial keeps both.
    gen = F.compute_valuations(3684.0, 11.87e9, 43.7e12, fundrow, {}, "general")
    assert gen["net_debt"] == _near(18.4e12, 0.05)
    assert gen["ev_ebitda"] is not None


def test_roe_and_payout_replace_them():
    fundrow = {"bps": 1973.31}
    slots = {("eps", "fy1", "company"): 213.17, ("dps", "fy1", "company"): 86.0}
    v = F.compute_valuations(3684.0, 11.87e9, 43.7e12, fundrow, slots, "bank")
    assert v["roe_fy1_company"] == _near(0.10803, 0.01)
    assert v["payout_fy1_company"] == _near(0.40343, 0.01)


# ── Stock splits ─────────────────────────────────────────────────────────

def test_split_is_detected_from_guidance_against_the_filed_share_count():
    # SMFG, live: FY3/27 guidance of ¥1,700,000m and EPS ¥223.75 imply 7.598bn
    # shares against a filed 3.827bn. Its panel was showing P/E 31.2x for a
    # company on about 15.6x, and a +110% guidance-vs-street chip that was
    # nothing but the split.
    assert F.detect_split(1.70e12, 223.75, 3.8275e9) == 2.0


def test_no_split_is_reported_when_the_share_counts_agree():
    # MUFG: guidance net profit and EPS struck on the filed share count.
    assert F.detect_split(2.4272e12, 213.17, 11.3853e9) is None
    # And a company whose numbers are simply missing is not a split.
    assert F.detect_split(None, 223.75, 3.8e9) is None
    assert F.detect_split(1.7e12, None, 3.8e9) is None
    assert F.detect_split(1.7e12, 223.75, None) is None
    assert F.detect_split(1.7e12, 0.0, 3.8e9) is None


def test_a_detected_split_suppresses_every_per_share_multiple():
    # Wrong by exactly the split factor is the worst kind of wrong: it looks
    # like a number. Better to show nothing and say why.
    fundrow = {"bps": 4135.71}
    slots = {("eps", "fy1", "company"): 223.75, ("dps", "fy1", "company"): 135.0}
    v = F.compute_valuations(6971.0, 3.8275e9, 26.7e12, fundrow, slots, "financial", 2.0)
    assert v["pe_fy1_company"] is None
    assert v["yield_fy1_company"] is None
    assert v["roe_fy1_company"] is None
    assert v["split_factor"] == 2.0
    # Without the split flag the same inputs give the wrong 31.2x that was on
    # screen — which is what makes the suppression worth testing.
    unguarded = F.compute_valuations(6971.0, 3.8275e9, 26.7e12, fundrow, slots, "financial")
    assert unguarded["pe_fy1_company"] == _near(31.15, 0.01)


# ── Street revenue that is measuring something else ──────────────────────

def test_bank_street_revenue_is_flagged_as_a_different_measure():
    # Yahoo publishes net revenue for a bank; the tanshin files gross ordinary
    # income. MUFG 14.62tn against 6.63tn, SMFG 10.79 against 5.24.
    assert F.revenue_basis_mismatch(14.62e12, 6.63e12)
    assert F.revenue_basis_mismatch(10.79e12, 5.24e12)


def test_insurer_street_revenue_is_left_alone():
    # Insurers do not have the problem: Tokio Marine 8.87 against 8.77,
    # Dai-ichi Life 11.31 against 11.23. Nor does a growing industrial.
    assert not F.revenue_basis_mismatch(8.87e12, 8.77e12)
    assert not F.revenue_basis_mismatch(11.31e12, 11.23e12)
    assert not F.revenue_basis_mismatch(1.0e12, 0.86e12)
    assert not F.revenue_basis_mismatch(None, 5e12)
    assert not F.revenue_basis_mismatch(5e12, None)


# ── Capital ratios: the accounting one only, and only when it checks out ──

def test_equity_to_assets_resolves_the_filed_scale_against_the_balance_sheet():
    # J-Quants' encoding of 5.2% is not documented here, so it is checked
    # rather than assumed: whichever reading agrees with equity/total assets
    # from the same record is the right one.
    assert F.equity_to_assets(5.2, 24.18e12, 433.9e12) == _near(0.052, 0.001)
    assert F.equity_to_assets(0.052, 24.18e12, 433.9e12) == _near(0.052, 0.001)
    assert F.equity_to_assets(24.3, 8.05e12, 33.0e12) == _near(0.243, 0.001)


def test_equity_to_assets_is_dropped_when_it_agrees_with_neither_reading():
    # Better no number than a wrong one — the whole reason this is checked.
    assert F.equity_to_assets(85.0, 24.18e12, 433.9e12) is None
    assert F.equity_to_assets(None, None, None) is None
    # With no balance sheet to check against, a plausible fraction still passes
    # and an implausible one does not.
    assert F.equity_to_assets(5.2, None, None) == _near(0.052, 0.001)
    assert F.equity_to_assets(520.0, None, None) is None


def test_equity_to_assets_is_never_derived_when_none_was_filed():
    # equity/total_assets is a *different* ratio: it carries non-controlling
    # interests, which the filed one excludes — 5.5% against MUFG's filed 5.2%.
    # On a figure sitting this close to the subject of capital adequacy, that
    # is not a substitute, so the tile stays empty until the real one arrives.
    assert F.equity_to_assets(None, 24.18e12, 433.9e12) is None


def test_payout_is_suppressed_across_a_split_too():
    # SMFG files a ¥90 interim before the split and a ¥45 final after it, and
    # J-Quants has no annual total to use instead — so the summed ¥135 over a
    # restated EPS is a ratio of two different bases.
    fundrow = {"bps": 4135.71}
    slots = {("eps", "fy1", "company"): 223.75, ("dps", "fy1", "company"): 135.0}
    v = F.compute_valuations(6971.0, 3.8275e9, 26.7e12, fundrow, slots, "financial", 2.0)
    assert v["payout_fy1_company"] is None


def test_no_regulatory_capital_metric_exists_anywhere():
    # Deliberate, and load-bearing: no feed this app reads carries CET1, the
    # solvency margin or ESR, and a proxied capital ratio is worse than none.
    # If a future change adds one, this test is where the argument happens.
    import consensus_vision as V
    banned = ("cet1", "tier1", "tier_1", "solvency", "esr", "capital_adequacy",
              "leverage_ratio")
    for name in banned:
        assert name not in V._METRICS, name
        assert not any(name in m for m in V._METRICS), name
        assert not any(name in c for c in F._JQ_ALIASES), name
    assert "not a regulatory capital ratio" in F.CAPITAL_DISCLAIMER



# ── Watchlist: durable, code-keyed storage ───────────────────────────────
# The old store was a local-only list of bare company names. On Streamlit Cloud
# the file is written at runtime and wiped on every restart, so the watchlist
# emptied itself silently; and with no ticker on an entry, a freehand name could
# never be joined to a company. Both are load-bearing for anything scoped "to my
# watchlist", so both are checked here.

import watchlist as W

_NAMES = {"7203": "TOYOTA MOTOR CORPORATION", "8766": "Tokio Marine Holdings, Inc.",
          "6758": "SONY GROUP CORPORATION"}


def _restores_watchlist_file(fn):
    """Put W.WATCHLIST_FILE back after a test that calls _fresh_watchlist().
    Left pointing at that test's scratch file, it sent every later test in the
    process there too, including test_watchlist.py's. A decorator rather than
    monkeypatch, so the __main__ runner below can still call the test."""
    @functools.wraps(fn)
    def wrapped():
        old = W.WATCHLIST_FILE
        try:
            fn()
        finally:
            W.WATCHLIST_FILE = old
    return wrapped


def _fresh_watchlist(tmp_state=None):
    """Point the module at a scratch cache file and seed it. Callers carry
    @_restores_watchlist_file."""
    import tempfile
    W.WATCHLIST_FILE = os.path.join(tempfile.mkdtemp(), "watchlist.json")
    if tmp_state is not None:
        with open(W.WATCHLIST_FILE, "w", encoding="utf-8") as fh:
            json.dump(tmp_state, fh)


def test_codes_resolve_from_a_name_a_code_or_a_japanese_alias():
    assert W.resolve_code("7203", _NAMES) == "7203"
    assert W.resolve_code("Toyota", _NAMES) == "7203"          # KNOWN_COMPANIES
    assert W.resolve_code("トヨタ", _NAMES) == "7203"            # Japanese alias
    assert W.resolve_code("Tokio Marine Holdings, Inc.", _NAMES) == "8766"  # exact name
    assert W.resolve_code("", _NAMES) == ""


def test_an_ambiguous_name_resolves_to_nothing_rather_than_a_coin_flip():
    # Two companies contain "corporation"; picking either would silently attach
    # the watchlist entry to the wrong ticker.
    assert W.resolve_code("corporation", _NAMES) == ""
    # A unique substring is still allowed to match.
    assert W.resolve_code("tokio marine", _NAMES) == "8766"


@_restores_watchlist_file
def test_a_legacy_list_of_names_is_migrated_not_lost():
    _fresh_watchlist(["Toyota", "Sony", "My Unlisted Co"])
    entries = W.load_watchlist_entries()
    assert entries["7203"]["name"] == "Toyota"
    assert entries["6758"]["name"] == "Sony"
    # An unresolvable name is kept under a marker key, never dropped.
    assert any(k.startswith("_unresolved:") for k in entries)
    # And the name-based contract every existing caller depends on is unchanged.
    assert sorted(W.load_watchlist()) == ["My Unlisted Co", "Sony", "Toyota"]
    assert sorted(W.load_watchlist_codes()) == ["6758", "7203"]


@_restores_watchlist_file
def test_add_and_remove_work_by_either_name_or_code():
    _fresh_watchlist({})
    W.add_to_watchlist("Toyota", "", "", _NAMES)
    assert W.load_watchlist_codes() == ["7203"]
    W.add_to_watchlist("Toyota", "", "", _NAMES)          # duplicate
    assert W.load_watchlist_codes() == ["7203"], "adding twice must not duplicate"
    W.remove_from_watchlist("7203", "", "", _NAMES)       # by code
    assert W.load_watchlist_codes() == []
    W.add_to_watchlist("8766", "", "", _NAMES)
    W.remove_from_watchlist("Tokio Marine Holdings, Inc.", "", "", _NAMES)  # by name
    assert W.load_watchlist_codes() == []


@_restores_watchlist_file
def test_without_a_token_the_entry_still_works_but_says_it_is_not_durable():
    _fresh_watchlist({})
    ok, msg = W.add_to_watchlist("Toyota", "", "", _NAMES)
    assert not ok and "session only" in msg
    assert W.load_watchlist_codes() == ["7203"], "the cache must still be usable"


@_restores_watchlist_file
def test_a_durable_write_commits_the_whole_store():
    _fresh_watchlist({})
    puts = _stub_github({})
    ok, msg = W.add_to_watchlist("Toyota", "o/r", "tok", _NAMES)
    assert ok and msg == "Saved."
    assert "7203" in _written(puts)
    assert puts[-1]["branch"] == "main" and "[skip ci]" in puts[-1]["message"]


@_restores_watchlist_file
def test_a_token_with_no_write_access_says_so_in_plain_english():
    # GitHub answers this exact 403 when a token authenticates fine but was
    # never granted write access to the repo -- the common case, and the one
    # the raw "Resource not accessible by personal access token" body leaves
    # a reader with no next step for.
    _fresh_watchlist({})

    def get(url, headers=None, timeout=None):
        return _Resp(200, {"sha": "sha1", "content": base64.b64encode(b"{}").decode()})

    def put(url, headers=None, json=None, timeout=None):
        return _Resp(403, text='{"message":"Resource not accessible by personal access token"}')

    sys.modules["requests"] = types.ModuleType("requests")
    sys.modules["requests"].get, sys.modules["requests"].put = get, put

    ok, msg = W.add_to_watchlist("Toyota", "o/r", "tok", _NAMES)
    assert not ok
    assert "Contents: Read and write" in msg and "Streamlit" in msg
    assert "Resource not accessible" not in msg, "the raw GitHub body must not reach the reader unexplained"
    # The cache is still usable even though the durable write failed.
    assert W.load_watchlist_codes() == ["7203"]


@_restores_watchlist_file
def test_sync_unions_rather_than_overwriting_the_cache():
    # A company added while the token was missing exists only locally. A blind
    # overwrite from GitHub would throw it away.
    _fresh_watchlist({"7203": {"name": "Toyota", "added_at": "2026-01-01"}})
    module = types.ModuleType("requests")
    module.get = lambda url, headers=None, timeout=None: _Resp(
        200, {"8766": {"name": "Tokio Marine", "added_at": "2026-02-02"}})
    module.put = lambda *a, **k: _Resp(200)
    sys.modules["requests"] = module
    merged = W.sync_from_github("o/r", "tok")
    assert sorted(merged) == ["7203", "8766"]
    assert sorted(W.load_watchlist_codes()) == ["7203", "8766"]


@_restores_watchlist_file
def test_sync_survives_a_repo_with_no_watchlist_yet():
    _fresh_watchlist({})
    module = types.ModuleType("requests")
    module.get = lambda url, headers=None, timeout=None: _Resp(404, None)
    module.put = lambda *a, **k: _Resp(200)
    sys.modules["requests"] = module
    assert W.sync_from_github("o/r", "tok") == {}



# ── Year-to-date actuals and the progress rate ───────────────────────────
# Every quarterly tanshin carries cumulative year-to-date figures, and the
# collector used to drop them one line into company_actuals — they arrived in
# the same /fins/summary response and were never looked at. They are what makes
# 進捗率 computable, so the labelling and the arithmetic are checked here.

import collect_consensus as C


def _rec(period, fy_end, disc, **fields):
    base = {"Code": "7203", "CurPerType": period, "CurFYEn": fy_end, "DiscDate": disc,
            "DocType": f"{period}FinancialStatements_Consolidated_JP"}
    base.update({k: str(v) for k, v in fields.items()})
    return base


# One closed year, the quarters inside it, and the year now running.
_RECS = [
    _rec("FY", "2025-03-31", "2025-05-14", Sales=45_000_000, OP=4_000_000, NP=3_000_000, EPS=230.0),
    _rec("1Q", "2026-03-31", "2025-08-06", Sales=11_000_000, OP=1_000_000, NP=800_000),
    _rec("2Q", "2026-03-31", "2025-11-06", Sales=23_000_000, OP=2_100_000, NP=1_700_000),
    _rec("FY", "2026-03-31", "2026-05-13", Sales=50_685_000, OP=3_766_200, NP=3_848_100,
         EPS=295.2, DivAnn=95, NxFOP=3_000_000, NxFSales=51_000_000),
    _rec("1Q", "2027-03-31", "2026-08-05", Sales=12_400_000, OP=900_000, NP=780_000,
         FOP=3_000_000, FSales=51_000_000),
]


def test_quarterly_filings_are_labelled_by_the_year_in_progress():
    # On a quarterly tanshin CurFYEn is the year *running*; on a full-year one
    # it is the year just closed. Conflating them is what put a whole column
    # out by a year in forecast_horizon, and the same trap applies here.
    ytd, _ = C.company_ytd(_RECS)
    assert ytd[("operating_profit", "FY2027", "ytd_1q")] == 900_000
    assert ytd[("operating_profit", "FY2026", "ytd_2q")] == 2_100_000
    assert ytd[("operating_profit", "FY2026", "ytd_1q")] == 1_000_000


def test_no_year_to_date_dividend_is_collected():
    # An annual DPS is a rate for the year, not a flow that accumulates quarter
    # by quarter — the same reason there is no implied-2H dividend.
    ytd, _ = C.company_ytd(_RECS)
    assert not [k for k in ytd if k[0] == "dps"]


def test_actuals_now_cover_several_years_so_progress_has_a_denominator():
    actual, label, _, _ = C.company_actuals(_RECS)
    assert label == "FY2026", "the newest closed year is still the headline one"
    assert actual[("operating_profit", "FY2026", "actual")] == 3_766_200
    assert actual[("operating_profit", "FY2025", "actual")] == 4_000_000


def test_the_progress_rate_reads_against_the_same_quarter_last_year():
    actual, _, _, _ = C.company_actuals(_RECS)
    ytd, _ = C.company_ytd(_RECS)
    guide, _, _, _, _ = C.company_guidance(_RECS)
    # Year running: year to date over guidance.
    now = (ytd[("operating_profit", "FY2027", "ytd_1q")]
           / guide[("operating_profit", "FY2027", "company")])
    # Year closed: the same quarter over what the year actually delivered.
    then = (ytd[("operating_profit", "FY2026", "ytd_1q")]
            / actual[("operating_profit", "FY2026", "actual")])
    assert now == _near(0.30, 0.001)
    assert then == _near(0.2655, 0.001)


def test_a_company_with_no_quarterly_filings_yields_nothing():
    fy_only = [r for r in _RECS if r["CurPerType"] == "FY"]
    assert C.company_ytd(fy_only) == ({}, set())


def test_year_to_date_rows_are_written_as_filed_data():
    actual, _, _, nc_a = C.company_actuals(_RECS)
    ytd, nc_y = C.company_ytd(_RECS)
    rows = C.build_rows("7203", "Toyota", {**actual, **ytd}, {},
                        "2026-08-05", "2026-09-01", nc_a | nc_y)
    ytd_rows = [r for r in rows if r["basis"].startswith("ytd_")]
    assert ytd_rows, "the year-to-date figures must reach the store"
    assert {r["source"] for r in ytd_rows} == {"jquants"}
    assert {r["unit"] for r in ytd_rows} <= {"jpy", "jpy_abs"}



# ── Guidance revision history ────────────────────────────────────────────

def _guidance_recs():
    def rec(per, fy_end, disc, nxt="", **kw):
        d = {"Code": "7203", "CurPerType": per, "CurFYEn": fy_end,
             "DiscDate": disc, "NxtFYEn": nxt}
        d.update({k: str(v) for k, v in kw.items()})
        return d
    return [
        rec("FY", "2026-03-31", "2026-05-13", nxt="2027-03-31",
            NxFOP=3_000_000, NxFNP=3_000_000),
        rec("1Q", "2027-03-31", "2026-08-05", FOP=3_000_000, FNP=3_000_000),
        rec("2Q", "2027-03-31", "2026-11-06", FOP=3_400_000, FNP=3_300_000),
        rec("3Q", "2027-03-31", "2027-02-05", FOP=3_800_000, FNP=3_300_000),
    ]


def test_guidance_first_filed_on_the_full_year_tanshin_starts_the_series():
    # A year's guidance is announced under the NxF* family and then restated
    # under F* on every quarterly filing. Reading only one family would show a
    # year's guidance as never having been revised.
    rows = {r["metric"]: r for r in C.guidance_history(_guidance_recs(), "7203", "Toyota")}
    op = rows["operating_profit"]
    assert op["first_value"] == 3_000_000 and op["first_as_of"] == "2026-05-13"
    assert op["latest_value"] == 3_800_000 and op["latest_as_of"] == "2027-02-05"


def test_restating_guidance_unchanged_is_not_a_revision():
    # Most quarterly filings repeat the same number verbatim; counting those
    # would make every company look like a serial reviser.
    rows = {r["metric"]: r for r in C.guidance_history(_guidance_recs(), "7203", "Toyota")}
    assert rows["operating_profit"]["revisions"] == 2   # 3.0 -> 3.4 -> 3.8
    assert rows["net_profit"]["revisions"] == 1         # 3.0 -> 3.3, then held


def test_the_move_is_reported_against_where_guidance_started():
    rows = {r["metric"]: r for r in C.guidance_history(_guidance_recs(), "7203", "Toyota")}
    move, direction = F.revision_move(rows["operating_profit"])
    assert direction == "raised" and move == _near(0.2667, 0.001)


def test_no_chip_where_guidance_has_not_moved():
    assert F.revision_move({"first_value": 100, "latest_value": 100, "revisions": 0}) is None
    # Nor for a move inside the rounding threshold.
    assert F.revision_move({"first_value": 1000, "latest_value": 1002, "revisions": 1}) is None
    assert F.revision_move({}) is None
    assert F.revision_move({"first_value": 0, "latest_value": 50, "revisions": 1}) is None


# --- Which companies to re-collect the evening they report -------------------
# The daily TDnet job feeds these codes to `collect_consensus.py --only`, so a
# wrong answer here either wastes a workflow run or silently leaves the
# forecast table stale through the week that matters most.

import select_refresh_codes as SR


def _filing(code, title, when="2026-08-06 15:00"):
    return {"Code": code, "Name": "", "Title": title, "PubDateTime": when}


# One evening's index, as collect_tdnet.py leaves it: a three-day trailing
# window, so the same filing is present on the two previous runs too.
FILINGS = [
    _filing("7203", "2026年3月期 決算短信〔日本基準〕（連結）"),
    _filing("6501", "2027年3月期　第１四半期決算短信〔日本基準〕（連結）"),
    _filing("8306", "剰余金の配当に関するお知らせ"),
    _filing("9984", "2026年3月期 決算短信〔日本基準〕（連結）"),
    _filing("7203", "2025年3月期 決算短信〔日本基準〕（連結）", "2026-08-04 15:00"),
]
WATCHED = ["7203", "6501", "8306"]


def test_a_watchlist_company_that_filed_results_today_is_refreshed():
    assert SR.select_refresh_codes(FILINGS, WATCHED) == ["7203", "6501"]


def test_a_quarterly_tanshin_counts_as_a_results_filing():
    # 第１四半期決算短信 is the whole point: it carries the year-to-date figures
    # the progress rate divides by guidance.
    only_q = [_filing("6501", "2027年3月期　第１四半期決算短信〔日本基準〕（連結）")]
    assert SR.select_refresh_codes(only_q, ["6501"]) == ["6501"]


def test_the_same_filing_from_two_days_ago_is_not_refreshed_again():
    # The index is a rolling three-day window. Without the date filter a
    # company would be re-collected on three consecutive evenings.
    stale_only = [f for f in FILINGS if f["PubDateTime"].startswith("2026-08-04")]
    assert SR.select_refresh_codes(stale_only, WATCHED, on_date="2026-08-06") == []
    assert SR.select_refresh_codes(stale_only, WATCHED) == ["7203"]   # it is the newest date there


def test_a_company_that_is_not_watched_is_not_refreshed():
    assert "9984" not in SR.select_refresh_codes(FILINGS, WATCHED)


def test_a_filing_that_is_not_results_is_not_refreshed():
    assert "8306" not in SR.select_refresh_codes(FILINGS, WATCHED)


def test_an_empty_watchlist_asks_for_nothing():
    assert SR.select_refresh_codes(FILINGS, []) == []
    assert SR.select_refresh_codes([], WATCHED) == []


def test_a_heavy_filing_day_is_capped():
    many = [_filing(str(4000 + i), "2026年3月期 決算短信") for i in range(30)]
    watched = [str(4000 + i) for i in range(30)]
    assert len(SR.select_refresh_codes(many, watched)) == 20
    assert len(SR.select_refresh_codes(many, watched, cap=5)) == 5


def test_a_company_filing_twice_in_one_evening_is_asked_for_once():
    twice = [_filing("7203", "2026年3月期 決算短信"),
             _filing("7203", "2026年3月期 決算短信（訂正）")]
    assert SR.select_refresh_codes(twice, ["7203"]) == ["7203"]


# --- Reading a management's own guidance record -----------------------------

def _hist(*pairs):
    return {(fy, "operating_profit"): {"first_value": a, "latest_value": b,
                                       "revisions": 0 if a == b else 1}
            for fy, a, b in pairs}


def test_a_management_that_guides_low_and_revises_up_reads_that_way():
    c = F.conservatism(_hist(("FY2025", 2000, 2400), ("FY2026", 2200, 2500),
                             ("FY2027", 2400, 3000)))
    assert c["years"] == 3 and c["raised"] == 3 and c["cut"] == 0
    assert c["median_move"] == _near(0.2, 0.01)
    assert c["thin"] is False


def test_a_year_where_guidance_never_moved_counts_as_evidence_not_absence():
    # Leaving the opening number alone all year is a behaviour, so it belongs in
    # the denominator; dropping it would flatter a company that revises rarely.
    c = F.conservatism(_hist(("FY2026", 2500, 2500), ("FY2027", 2400, 3000)))
    assert c["years"] == 2 and c["unchanged"] == 1 and c["raised"] == 1


def test_a_cut_is_not_reported_as_a_raise():
    c = F.conservatism(_hist(("FY2027", 3200, 3000)))
    assert c["cut"] == 1 and c["raised"] == 0 and c["median_move"] < 0


def test_too_few_years_is_flagged_rather_than_dressed_up():
    assert F.conservatism(_hist(("FY2027", 2400, 3000)))["thin"] is True
    assert F.conservatism(_hist(("FY2025", 1, 2), ("FY2026", 1, 2),
                                ("FY2027", 1, 2)))["thin"] is False


def test_conservatism_ignores_other_metrics_and_unusable_rows():
    mixed = {("FY2027", "net_profit"): {"first_value": 100, "latest_value": 200},
             ("FY2027", "operating_profit"): {"first_value": 0, "latest_value": 200}}
    assert F.conservatism(mixed) == {}          # the only OP row divides by zero
    assert F.conservatism({}) == {}


def test_progress_is_ranked_against_the_same_company_not_a_distribution():
    r = F.progress_rank(0.30, [0.35, 0.28])
    assert r["n_prior"] == 2 and r["ahead_of"] == 1
    assert r["priors"] == [0.35, 0.28]
    # Behind its best year, ahead of its worst: inside its own range.
    assert r["gap_to_best"] < 0 < r["gap_to_worst"]


def test_progress_rank_needs_something_to_compare_against():
    assert F.progress_rank(0.30, []) == {}
    assert F.progress_rank(None, [0.35]) == {}
    assert F.progress_rank(0.30, [None]) == {}


def test_share_counts_are_not_labelled_as_yen():
    import collect_consensus as C
    rows = C.build_rows("7203", "T",
                        {("shares", "FY2027", "actual"): 1.3e10,
                         ("treasury", "FY2027", "actual"): 4.0e8,
                         ("net_profit", "FY2027", "company"): 3e12}, {},
                        "2026-08-06", "")
    units = {r["metric"]: r["unit"] for r in rows}
    assert units["shares"] == "count" and units["treasury"] == "count"
    assert units["net_profit"] == "jpy_abs"


# --- Liquidity: can you actually get out of this position? -------------------

import compute_liquidity as L


def _obs(n, close, vol, start_day=1, step=3):
    """n snapshots `step` days apart -- the archive is one file per workflow run,
    not one per trading session, and the gap is the point of the fixture."""
    from datetime import date, timedelta
    d0 = date(2026, 6, 1)
    return [((d0 + timedelta(days=(start_day + i * step))).isoformat(),
             close, vol, close * vol if vol else None, 100.0)
            for i in range(n)]


def test_days_to_exit_is_the_position_over_the_tradeable_share_of_a_day():
    # Y48m a day, 20% participation -> Y9.6m a day out -> Y100m takes 10.4 days.
    r = L.liquidity_row("9999", _obs(30, 800, 60_000))
    assert r["adv_jpy_20"] == 48_000_000
    assert r["days_to_exit_100m"] == _near(10.4, 0.05)
    assert r["tier"] == "very thin"


def test_a_deep_name_is_not_reported_as_instant():
    # Y12bn a day: 0.04 days, not "0.0 days", which would read as no constraint
    # at all rather than as an afternoon.
    r = L.liquidity_row("7203", _obs(30, 3000, 4_000_000))
    assert r["tier"] == "deep"
    assert 0 < r["days_to_exit_100m"] < 1


def test_a_window_of_twenty_observations_reports_the_days_it_actually_spans():
    r = L.liquidity_row("9999", _obs(30, 800, 60_000, step=3))
    assert r["obs_20"] == 20
    # Twenty snapshots three days apart span 57 calendar days, not 20 sessions.
    assert r["span_days_20"] == 57


def test_archives_written_before_volume_was_collected_are_not_an_error():
    old = [(d, c, None, None, m) for d, c, _v, _t, m in _obs(30, 4665, 0)]
    r = L.liquidity_row("1301", old)
    assert r["adv_jpy_20"] == "" and r["days_to_exit_100m"] == ""
    assert r["tier"] == "unknown"
    assert r["close"] == 4665.0        # the closes still carry


def test_no_observations_yields_no_row_rather_than_a_zero():
    assert L.liquidity_row("9999", []) == {}


def test_participation_is_an_assumption_the_caller_can_change():
    r10 = L.liquidity_row("9999", _obs(30, 800, 60_000), participation=0.10)
    r20 = L.liquidity_row("9999", _obs(30, 800, 60_000), participation=0.20)
    assert r10["days_to_exit_100m"] == _near(r20["days_to_exit_100m"] * 2, 0.1)
    assert r10["participation"] == 0.10


def test_the_hurdle_note_hardens_as_the_exit_lengthens():
    def note(adv):
        return F.liquidity_read({"adv_jpy_20": adv, "participation": 0.2,
                                 "days_to_exit_100m": 100e6 / (adv * 0.2),
                                 "tier": "x", "obs_20": 20, "span_days_20": 57})["hurdle"]
    assert "not a constraint" in note(1e10)      # under a day
    assert "within days" in note(5e8)            # 1 day
    assert "raise the hurdle rate" in note(5e7)  # 10 days
    assert "illiquid position" in note(1e7)      # 50 days


def test_a_thin_sample_is_flagged_rather_than_averaged_over():
    read = F.liquidity_read({"adv_jpy_20": 48e6, "participation": 0.2,
                             "days_to_exit_100m": 10.4, "tier": "very thin",
                             "obs_20": 4, "span_days_20": 12})
    assert read["thin_sample"] is True


def test_a_position_size_rescales_the_exit_estimate():
    r = {"adv_jpy_20": 48_000_000, "participation": 0.2, "days_to_exit_100m": 10.4}
    assert F.liquidity_read(r, position_jpy=20_000_000)["days"] == _near(2.083, 0.01)


# --- The yen: archived daily, and regressed against the share price ----------

import fx_history as FXH


def test_a_same_day_rerun_corrects_the_row_rather_than_duplicating_it():
    h = FXH.merge_fx_row({}, "2026-09-05", {"USDJPY": 147.2, "EURJPY": 172.1})
    h = FXH.merge_fx_row(h, "2026-09-05", {"USDJPY": 147.5})
    assert list(h) == ["2026-09-05"]
    assert h["2026-09-05"]["USDJPY"] == 147.5
    # A pair that failed to fetch leaves the stored value alone rather than
    # blanking a rate that was collected successfully earlier in the day.
    assert h["2026-09-05"]["EURJPY"] == 172.1


def _walk(n, drift, noise, seed, start=100.0, driver=None):
    """A price series. With `driver`, each step is `drift` times the driver's
    same-step return plus its own noise -- so the true beta is known."""
    import random
    rng = random.Random(seed)
    lvl, out, steps = start, {}, []
    for i in range(n):
        day = f"2026-{6 + i // 28:02d}-{1 + i % 28:02d}"
        r = (driver[i] * drift) if driver else rng.gauss(0, noise)
        if driver:
            r += rng.gauss(0, noise)
        steps.append(r)
        lvl *= (1 + r)
        out[day] = lvl
    return out, steps


def test_the_regression_recovers_a_known_beta():
    import random
    rng = random.Random(3)
    drivers = [rng.gauss(0, 0.005) for _ in range(90)]
    fx, _ = _walk(90, 1.0, 0.0, 1, 147.0, drivers)
    stock, _ = _walk(90, 1.8, 0.002, 2, 3000.0, drivers)
    res = FXH.fx_beta(stock, fx)
    assert res["insufficient"] is False
    assert res["beta"] == _near(1.8, 0.25)
    assert res["r2"] > 0.5 and res["weak"] is False


def test_a_yen_that_barely_moved_gives_no_beta_rather_than_a_confident_one():
    # sxx is tiny but not zero here, so a bare "if not sxx" guard would divide
    # noise by noise and return a number that looks like a measurement.
    days = [f"2026-06-{d:02d}" for d in range(1, 29)] + [f"2026-07-{d:02d}" for d in range(1, 29)]
    flat = {d: 147.0 for d in days}
    rising = {d: 3000 * (1.01 ** i) for i, d in enumerate(days)}
    res = FXH.fx_beta(rising, flat)
    assert res["insufficient"] is True
    assert "barely moved" in res.get("reason", "")


def test_too_little_overlap_says_so_instead_of_regressing_on_three_points():
    fx = {"2026-06-01": 147.0, "2026-06-02": 148.0, "2026-06-03": 146.0}
    st = {"2026-06-01": 3000.0, "2026-06-02": 3050.0, "2026-06-03": 2990.0}
    res = FXH.fx_beta(st, fx)
    assert res["insufficient"] is True and res["obs"] < FXH.MIN_OBS


def test_returns_are_taken_between_available_observations_not_calendar_days():
    # The archive is one snapshot per workflow run, so consecutive observations
    # can be days apart; treating a gap as a missing day would understate moves.
    gappy = {"2026-06-01": 100.0, "2026-06-08": 110.0, "2026-06-20": 99.0}
    r = FXH._returns(gappy)
    assert r["2026-06-08"] == _near(0.10)
    assert r["2026-06-20"] == _near(-0.10)


def test_the_wording_never_states_a_beta_without_its_direction():
    up = F.fx_beta_read({"fx_beta": 1.8, "r2": 0.9, "obs": 89, "weak": "no"})
    dn = F.fx_beta_read({"fx_beta": -0.9, "r2": 0.4, "obs": 89, "weak": "no"})
    assert "weaker yen" in up["verdict"] and "rises" in up["verdict"]
    assert "weaker yen" in dn["verdict"] and "falls" in dn["verdict"]


def test_a_weak_fit_is_reported_as_a_finding_not_hidden():
    read = F.fx_beta_read({"fx_beta": 0.004, "r2": 0.0, "obs": 89, "weak": "yes"})
    assert read["weak"] is True
    assert "explains almost none" in read["verdict"]
    assert F.fx_beta_read({}) == {}


# --- Reading FX assumptions off a company's own deck -------------------------

import fx_extract as FXE
import fx_store as FXS


def test_a_link_that_returned_a_web_page_is_caught_before_the_api_call():
    # IR links go stale and return an HTML error page from a .pdf URL. Without
    # the header check this fails deep inside the API call with a message that
    # does not point at the cause.
    ok, problems = FXE.validate_pdf("deck.pdf", b"<!DOCTYPE html><html>")
    assert ok is False and "does not look like a PDF" in problems[0]
    assert FXE.validate_pdf("deck.pdf", b"%PDF-1.7 ...")[0] is True
    assert FXE.validate_pdf("deck.pdf", b"")[0] is False


def test_an_oversized_document_is_refused_with_its_size():
    ok, problems = FXE.validate_pdf("big.pdf", b"%PDF-" + b"x" * (33 * 1024 * 1024))
    assert ok is False and "MB" in problems[0]


def test_currency_pairs_are_normalised_however_the_deck_writes_them():
    assert FXE._pair("USDJPY") == "USD/JPY"
    assert FXE._pair("usd/jpy") == "USD/JPY"
    assert FXE._pair("ドル円") == "USD/JPY"
    assert FXE._pair("ユーロ円") == "EUR/JPY"
    assert FXE._pair("GBPJPY") == "GBP/JPY"


def test_an_unlabelled_pair_is_not_defaulted_to_the_commonest_one():
    # Filing a euro sensitivity under the dollar would look entirely plausible
    # in the review grid and be wrong.
    assert FXE._pair("") == "UNKNOWN"
    assert FXE._pair(None) == "UNKNOWN"


def test_an_invented_scope_is_downgraded_to_unstated():
    out = FXE.normalise({"sensitivities": [
        {"pair": "USD/JPY", "op_impact_jpy_per_1yen": 4.5e9, "scope": "guessed",
         "page_number": 4, "source_quote": "感応度"}]})
    assert out["sensitivities"][0]["scope"] == "unstated"


def test_a_deck_that_discloses_nothing_normalises_to_empty_not_to_junk():
    out = FXE.normalise({"fiscal_year": "FY2027", "assumptions": [],
                         "sensitivities": [], "unreadable": [], "notes": ""})
    assert out["assumptions"] == [] and out["sensitivities"] == []
    assert FXE.normalise({})["assumptions"] == []
    # A row with no usable number is dropped rather than shown blank.
    assert FXE.normalise({"assumptions": [{"pair": "USD/JPY", "rate": None}]})["assumptions"] == []


def test_the_unreadable_escape_hatch_survives_normalisation():
    out = FXE.normalise({"unreadable": [
        {"page_number": 9, "what": "chart label", "why": "too small to read"}]})
    assert out["unreadable"][0]["page_number"] == 9


def test_the_fx_gap_needs_both_halves_and_will_not_invent_the_missing_one():
    assumption_only = {"assumptions": [{"pair": "USD/JPY", "rate": 145.0}]}
    assert FXS.fx_gap(assumption_only, {"USD/JPY": 152.3}) == {}
    sens_only = {"sensitivities": [{"pair": "USD/JPY",
                                    "op_impact_jpy_per_1yen": 4.5e9}]}
    assert FXS.fx_gap(sens_only, {"USD/JPY": 152.3}) == {}
    assert FXS.fx_gap({}, {}) == {}


def test_the_fx_gap_multiplies_the_move_by_the_disclosed_sensitivity():
    entry = {"assumptions": [{"pair": "USD/JPY", "rate": 145.0}],
             "sensitivities": [{"pair": "USD/JPY", "op_impact_jpy_per_1yen": 4.5e9,
                                "scope": "translation"}]}
    g = FXS.fx_gap(entry, {"USD/JPY": 152.3})
    assert g["move_yen"] == _near(7.3, 0.001)
    assert g["impact_jpy"] == _near(32.85e9, 1e6)


def test_the_caveats_travel_with_the_number_rather_than_being_optional():
    entry = {"assumptions": [{"pair": "USD/JPY", "rate": 145.0}],
             "sensitivities": [{"pair": "USD/JPY", "op_impact_jpy_per_1yen": 4.5e9,
                                "scope": "unstated"}]}
    g = FXS.fx_gap(entry, {"USD/JPY": 152.3})
    assert len(g["caveats"]) == 3
    assert any("hedg" in c for c in g["caveats"])
    assert any("does not say what this sensitivity covers" in c for c in g["caveats"])
    assert g["verdict"] == "flag to investigate, not a revised forecast"


def test_a_stated_scope_is_reported_instead_of_the_unstated_caveat():
    entry = {"assumptions": [{"pair": "USD/JPY", "rate": 145.0}],
             "sensitivities": [{"pair": "USD/JPY", "op_impact_jpy_per_1yen": 4.5e9,
                                "scope": "translation"}]}
    caveats = FXS.fx_gap(entry, {"USD/JPY": 152.3})["caveats"]
    assert any("translation exposure only" in c for c in caveats)


def test_a_stronger_yen_produces_a_negative_flag_not_an_absolute_one():
    entry = {"assumptions": [{"pair": "USD/JPY", "rate": 155.0}],
             "sensitivities": [{"pair": "USD/JPY", "op_impact_jpy_per_1yen": 4.5e9,
                                "scope": "translation"}]}
    g = FXS.fx_gap(entry, {"USD/JPY": 145.0})
    assert g["move_yen"] < 0 and g["impact_jpy"] < 0


def test_saving_without_a_token_says_so_rather_than_failing_silently():
    ok, msg = FXS.save_entry("owner/repo", "", "7203", "FY2027", {})
    assert ok is False and "session only" in msg
    ok, msg = FXS.save_entry("owner/repo", "tok", "", "FY2027", {})
    assert ok is False and "fiscal year" in msg


# --- What management did not answer ------------------------------------------

import qa_extract as QA


def _ex(topic, cls, quote="…", q="A question?"):
    return {"question": q, "topic": topic, "answered_by": "CFO",
            "classification": cls, "evidence_quote": quote, "why": "",
            "page_number": 3}


def test_a_classification_with_no_quote_behind_it_is_dropped():
    # This is the rule the module rests on: these are claims about named
    # executives, made from their own words, so a claim with no words is not
    # shown at all.
    out = QA.normalise({"exchanges": [
        _ex("margin", "deflected", quote="環境を注視してまいります"),
        _ex("buyback", "deflected", quote=""),
        {"question": "", "topic": "x", "classification": "deflected",
         "evidence_quote": "something", "why": "", "page_number": 1},
        _ex("china", "not-a-real-class", quote="something"),
    ]})
    assert len(out["exchanges"]) == 1
    assert out["exchanges"][0]["topic"] == "margin"


def test_declining_openly_is_not_counted_as_evasion():
    # "We do not disclose that" is an honest refusal. Lumping it in with
    # deflection would punish the more candid answer.
    rows = [_ex("a", "declined"), _ex("b", "declined"), _ex("c", "answered")]
    s = QA.summarise(rows)
    assert s["evaded"] == 0 and s["counts"]["declined"] == 2
    assert s["topics_evaded"] == []


def test_deflected_and_unanswered_are_what_count():
    rows = [_ex("margin", "deflected"), _ex("china", "unanswered"),
            _ex("x", "answered"), _ex("y", "partial")]
    s = QA.summarise(rows)
    assert s["evaded"] == 2 and s["evasion_rate"] == _near(0.5)
    assert s["topics_evaded"] == ["china", "margin"]


def test_a_handful_of_questions_is_flagged_rather_than_turned_into_a_rate():
    assert QA.summarise([_ex("a", "deflected")])["thin"] is True
    assert QA.summarise([_ex(str(i), "answered") for i in range(9)])["thin"] is False
    assert QA.summarise([]) == {}


def test_a_topic_dodged_once_is_noise_and_twice_is_a_pattern():
    events = [
        {"summary": {"total": 12, "evaded": 4,
                     "topics_evaded": ["margin guidance", "China"]}},
        {"summary": {"total": 10, "evaded": 3,
                     "topics_evaded": ["margin guidance", "buyback"]}},
        {"summary": {"total": 8, "evaded": 1, "topics_evaded": ["margin guidance"]}},
    ]
    a = QA.across_events(events)
    assert a["recurring"] == ["margin guidance"]      # China and buyback appear once
    assert a["questions"] == 30 and a["evaded"] == 8
    assert a["thin"] is False


def test_findings_read_only_from_company_summaries_are_marked_as_such():
    events = [{"document_kind": "company_summary",
               "summary": {"total": 20, "evaded": 1, "topics_evaded": []}}]
    assert QA.across_events(events)["verbatim_events"] == 0
    events.append({"document_kind": "verbatim_transcript",
                   "summary": {"total": 12, "evaded": 5, "topics_evaded": ["margin"]}})
    assert QA.across_events(events)["verbatim_events"] == 1


def test_an_unknown_document_kind_falls_back_to_unclear_not_to_verbatim():
    assert QA.normalise({"document_kind": "something_else"})["document_kind"] == "unclear"
    assert QA.normalise({})["document_kind"] == "unclear"
    assert QA.across_events([]) == {}


# --- A blank company name is a float, and floats have no .strip() -----------
# metadata.csv has 134 rows with no Name out of ~3,400. pandas reads those as
# float NaN, NaN is truthy, so it walked past every `if name:` guard in
# resolve_code and died on .strip() -- which is what "AttributeError: 'float'
# object has no attribute 'strip'" was when favouriting a company.

import watchlist as WL

NAN = float("nan")
LOOKUP_WITH_HOLES = {"6504": "Fuji Electric Co., Ltd.", "7203": "TOYOTA MOTOR CORPORATION",
                     "296A": NAN, "9023": NAN, "8303": None}


def test_a_name_lookup_containing_blanks_still_resolves():
    assert WL.resolve_code("Fuji Electric Co., Ltd.", LOOKUP_WITH_HOLES) == "6504"
    assert WL.resolve_code("6504", LOOKUP_WITH_HOLES) == "6504"


def test_a_substring_search_steps_over_the_blanks():
    assert WL.resolve_code("TOYOTA MOTOR", LOOKUP_WITH_HOLES) == "7203"
    assert WL.resolve_code("Not A Company", LOOKUP_WITH_HOLES) == ""


def test_a_nan_handed_in_as_the_company_is_not_an_error():
    assert WL.resolve_code(NAN, LOOKUP_WITH_HOLES) == ""
    assert WL.key_for(NAN, LOOKUP_WITH_HOLES) == WL._UNRESOLVED
    assert WL.add_to_watchlist(NAN)[0] is False
    assert WL.add_to_watchlist(None)[0] is False


def test_blank_names_never_match_a_blank_search():
    # The holes must not all collide into one match on an empty string, which
    # would resolve any unknown name to whichever blank row came first.
    assert WL.resolve_code("", LOOKUP_WITH_HOLES) == ""
    assert WL._text(NAN) == "" and WL._text(None) == "" and WL._text("  x ") == "x"


# --- A rejected token reads as "file not found", not as "unauthorised" -------
# GitHub answers 404, not 401, when an Authorization header is invalid -- even
# for a file that is plainly present in a public repo. Every loader treated 404
# as "not generated yet", so one expired GITHUB_TOKEN silently emptied the
# forecast table, both filing indexes, market caps and the link library at once,
# and the app then advised running backfill actions that could not have helped.

import gh_read


class _GHStub:
    """requests, with GitHub's actual behaviour: 404 whenever a token is sent."""
    def __init__(self, body='{"7203": {"name": "Toyota"}}', anon_status=200):
        self.body, self.anon_status, self.calls = body, anon_status, []

    def get(self, url, headers=None, timeout=None):
        authed = "Authorization" in (headers or {})
        self.calls.append("authed" if authed else "anon")
        if authed:
            return _Resp(404, None, "404: Not Found")
        return _Resp(self.anon_status, None,
                     self.body if self.anon_status == 200 else "")


def _with_stub(stub, fn):
    real = sys.modules.get("requests")
    sys.modules["requests"] = types.SimpleNamespace(get=stub.get)
    gh_read.TOKEN_STATE.update({"bad": False, "checked": False})
    try:
        return fn()
    finally:
        if real is not None:
            sys.modules["requests"] = real
        else:
            sys.modules.pop("requests", None)


def test_a_rejected_token_falls_back_to_an_anonymous_read():
    stub = _GHStub()
    out = _with_stub(stub, lambda: gh_read.raw_json("o/r", "data/x.json", "ghp_bad"))
    assert out == {"7203": {"name": "Toyota"}}      # the data still arrives
    assert stub.calls == ["authed", "anon"]         # exactly one retry
    assert gh_read.TOKEN_STATE["bad"] is True


def test_a_genuinely_missing_file_is_still_reported_missing():
    # Both reads 404, so the file really is absent -- do not blame the token.
    stub = _GHStub(anon_status=404)
    out = _with_stub(stub, lambda: gh_read.raw_json("o/r", "data/nope.json", "ghp_bad"))
    assert out == {}
    assert gh_read.TOKEN_STATE["bad"] is False


def test_no_token_means_no_retry_and_no_accusation():
    stub = _GHStub()
    out = _with_stub(stub, lambda: gh_read.raw_json("o/r", "data/x.json", None))
    assert out == {"7203": {"name": "Toyota"}}
    assert stub.calls == ["anon"]
    assert gh_read.TOKEN_STATE["bad"] is False


def test_the_warning_names_what_actually_stops_working():
    stub = _GHStub()
    _with_stub(stub, lambda: gh_read.raw_json("o/r", "data/x.json", "ghp_bad"))
    warn = gh_read.token_warning()
    # Reads keep working; writes are what the reader loses.
    assert "watchlist" in warn and "persist" in warn
    gh_read.TOKEN_STATE.update({"bad": False, "checked": False})
    assert gh_read.token_warning() == ""


def test_csv_reads_recover_through_a_bad_token_too():
    stub = _GHStub(body="code,name\n7203,Toyota\n")
    rows = _with_stub(stub, lambda: gh_read.raw_csv("o/r", "data/x.csv", "ghp_bad"))
    assert rows == [{"code": "7203", "name": "Toyota"}]


# --- A write failure says what to fix, not just what GitHub said -----------
# 403 on a Contents API write means the token authenticates but was never
# granted write access -- a different, more common problem than the expired/
# revoked-token 404 the module otherwise exists for. Distinguished by status
# code alone, since GitHub's own body text is aimed at API clients, not readers.

def test_a_permission_denied_write_names_the_fix():
    msg = gh_read.write_error(403, '{"message":"Resource not accessible by personal access token"}')
    assert "Contents: Read and write" in msg
    assert "Streamlit" in msg
    assert "Resource not accessible" not in msg


def test_an_invalid_token_write_points_at_replacing_it():
    msg = gh_read.write_error(401, "Bad credentials")
    assert "expired, revoked, or mistyped" in msg
    assert "Streamlit" in msg


def test_an_unrecognised_write_status_still_carries_the_raw_detail():
    msg = gh_read.write_error(500, "Internal Server Error")
    assert "500" in msg and "Internal Server Error" in msg


# --- ...and, given the token, which of the 403's causes it is ---------------
# The generic message was not enough to fix it: the usual culprit is a
# fine-grained token left on "Public repositories", which is read-only by
# design and looks from the outside exactly like a token with write access.

_DENIED = '{"message":"Resource not accessible by personal access token"}'


def test_a_refused_fine_grained_token_names_the_read_only_trap():
    msg = gh_read.write_error(403, _DENIED, "github_pat_11ABC", {}, "o/r")
    assert "fine-grained" in msg
    assert '"Public repositories"' in msg and "read-only" in msg
    assert '"Only select repositories"' in msg and "o/r" in msg
    assert '"Contents" to "Read and write"' in msg
    assert "Resource not accessible" not in msg


def test_a_refused_classic_token_says_which_scopes_it_has():
    msg = gh_read.write_error(403, _DENIED, "ghp_abc",
                              {"x-oauth-scopes": "gist, read:user"}, "o/r")
    assert "classic" in msg and '"repo"' in msg
    assert "gist, read:user" in msg


def test_a_classic_token_with_no_scopes_says_so():
    msg = gh_read.write_error(403, _DENIED, "ghp_abc", {"X-OAuth-Scopes": ""}, "o/r")
    assert "no scopes at all" in msg


def test_a_classic_token_that_has_repo_scope_blames_the_account_not_the_token():
    msg = gh_read.write_error(403, _DENIED, "ghp_abc",
                              {"X-OAuth-Scopes": "repo, workflow"}, "o/r")
    assert "account" in msg and "o/r" in msg
    assert "tick" not in msg


def test_a_rate_limited_write_is_not_blamed_on_permissions():
    msg = gh_read.write_error(403, '{"message":"You have exceeded a secondary rate limit"}',
                              "github_pat_11ABC", {}, "o/r")
    assert "rate-limiting" in msg
    assert "Read and write" not in msg


@_restores_watchlist_file
def test_the_watchlist_passes_the_token_through_to_the_explanation():
    """End to end through add_to_watchlist: a fine-grained token refused on
    the PUT gets the fine-grained explanation, not the generic one."""
    _fresh_watchlist({})
    sys.modules["requests"] = types.ModuleType("requests")
    sys.modules["requests"].get = lambda url, headers=None, timeout=None: _Resp(404)
    sys.modules["requests"].put = lambda url, headers=None, json=None, timeout=None: _Resp(
        403, text=_DENIED)

    ok, msg = W.add_to_watchlist("Toyota", "o/r", "github_pat_11ABC", _NAMES)
    assert not ok
    assert '"Public repositories"' in msg and "o/r" in msg
    assert W.load_watchlist_codes() == ["7203"]


# --- An interim dividend is not an annual one -------------------------------
# Fuji Electric's FY3/27 forecast came through as JPY 107 against JPY 200 paid
# the year before, which reads as a 47% cut. It is the interim instalment; the
# year-end was not yet declared, and the prior interim was JPY 91, so the real
# signal is +18%.

def _pick(d):
    return lambda concept: (d.get(concept), "")


def test_an_interim_with_no_year_end_is_not_reported_as_a_full_year():
    assert F.dps_annual(_pick({"nx_div_q2": 107.0}), "nx_") is None


def test_a_complete_schedule_still_sums():
    assert F.dps_annual(_pick({"nx_div_q2": 107.0, "nx_div_fy": 107.0}), "nx_") == 214.0
    # A year-end-only payer files just that instalment, and it is complete.
    assert F.dps_annual(_pick({"nx_div_fy": 160.0}), "nx_") == 160.0
    # A quarterly payer files all four.
    assert F.dps_annual(_pick({"nx_div_q1": 25.0, "nx_div_q2": 25.0,
                               "nx_div_q3": 25.0, "nx_div_fy": 25.0}), "nx_") == 100.0


def test_a_filed_annual_total_beats_the_instalments():
    # Where the company files the total outright, take it and do not re-derive.
    assert F.dps_annual(_pick({"nx_dps": 214.0, "nx_div_q2": 107.0}), "nx_") == 214.0


def test_a_company_paying_nothing_at_the_year_end_is_not_suppressed():
    # A real zero is filed as 0, not left blank, so the schedule is complete.
    assert F.dps_annual(_pick({"nx_div_q2": 107.0, "nx_div_fy": 0.0}), "nx_") == 107.0


def test_total_yen_paid_is_never_a_per_share_dividend():
    """A company that splits its shares inside the year files no annual
    per-share total, only the yen paid out. That total was the fallback, and
    put Sony's FY3/25 dividend at JPY 120 billion a share; nor can the
    instalments be added, one being per old share and one per new."""
    import collect_consensus as CC
    rec = {"DiscDate": "2025-05-14", "CurPerType": "FY", "CurFYEn": "2025-03-31",
           "NxtFYEn": "2026-03-31", "Sales": "1", "DivAnn": "", "DivTotalAnn": "120597000000",
           "Div2Q": "50", "DivFY": "10"}
    actual = CC.company_actuals([rec])[0]
    assert ("net_sales", "FY2025", "actual") in actual
    assert ("dps", "FY2025", "actual") not in actual
    assert not [r for r in CC.filing_log_rows([rec], "2026-12-26")
                if r["metric"] == "dps" and r["basis"] == "actual"]
    # The normal case: both are filed, and the per-share one is used.
    assert CC.company_actuals([{**rec, "DivAnn": "60"}])[0][("dps", "FY2025", "actual")] == 60.0
    # And the current-year forecast, which preferred the total outright.
    q = {"FDivAnn": "70", "FDivTotalAnn": "130000000000"}
    assert F.dps_annual(lambda c: F.jq_pick(q, c), "f_") == 70.0


def test_no_dividend_data_at_all_is_none_not_zero():
    assert F.dps_annual(_pick({}), "nx_") is None


# --- The year-to-date column reports one quarter, set by the live year -------
# Showing each year its own newest quarter put Q1 beside the prior years' Q3 --
# 25% of a year next to 75% of one -- and called the difference a progress rate.

def _getter(cells):
    """cells: {(metric, year, basis): value} -> a _get-shaped callable."""
    return lambda m, y, b: cells.get((m, y, b))


_YTD_ROWS = [("net_sales",), ("operating_profit",)]


def _quarter(cells, years, reported):
    """Mirror of app.py's _ytd_quarter, which lives inside the tab body."""
    YTD_BASES = ("ytd_3q", "ytd_2q", "ytd_1q")
    get = _getter(cells)
    for y in [y for y in years if y not in reported]:
        for basis in YTD_BASES:
            if any(get(m[0], y, basis) is not None for m in _YTD_ROWS):
                return basis
    return None


def test_the_quarter_comes_from_the_year_still_running():
    cells = {("net_sales", "FY2025", "ytd_3q"): 791.0,
             ("net_sales", "FY2026", "ytd_3q"): 851.0,
             ("net_sales", "FY2026", "ytd_1q"): 247.0,
             ("net_sales", "FY2027", "ytd_1q"): 260.0}
    got = _quarter(cells, ["FY2025", "FY2026", "FY2027"], {"FY2025", "FY2026"})
    assert got == "ytd_1q"      # not 3q, even though prior years have one


def test_no_quarter_reported_yet_means_no_ytd_column_at_all():
    # Fuji Electric in September: the year in progress has filed nothing, and a
    # completed year's "progress" is 100% by construction.
    cells = {("net_sales", "FY2025", "ytd_3q"): 791.0,
             ("net_sales", "FY2026", "ytd_3q"): 851.0}
    assert _quarter(cells, ["FY2025", "FY2026", "FY2027"], {"FY2025", "FY2026"}) is None


def test_the_newest_quarter_wins_within_the_live_year():
    # Cumulative figures: Q2 already contains Q1, so Q2 is the one to show.
    cells = {("net_sales", "FY2027", "ytd_1q"): 260.0,
             ("net_sales", "FY2027", "ytd_2q"): 540.0}
    assert _quarter(cells, ["FY2026", "FY2027"], {"FY2026"}) == "ytd_2q"


# --- The expanded view: every quarter, so Progress % reads as a curve --------
# Collapsed, one matched quarter answers "is this year behind?". Expanded, each
# reported year shows 1Q/2Q/3Q beside its full year, and the row becomes the
# company's seasonal shape -- for Fuji Electric 15% / 34% / 58% / 100%, i.e.
# nearly half the year's operating profit lands in Q4.

_YTD_READ_ORDER = ("ytd_1q", "ytd_2q", "ytd_3q")


def _filed_quarters(cells, year, metrics=("net_sales", "operating_profit")):
    """Mirror of app.py's _filed_quarters, which lives inside the tab body."""
    return [b for b in _YTD_READ_ORDER
            if any(cells.get((m, year, b)) is not None for m in metrics)]


FUJI = {
    ("operating_profit", "FY2025", "ytd_1q"): 17.254,
    ("operating_profit", "FY2025", "ytd_2q"): 40.336,
    ("operating_profit", "FY2025", "ytd_3q"): 68.431,
    ("operating_profit", "FY2025", "actual"): 117.646,
    ("operating_profit", "FY2026", "ytd_1q"): 18.091,
    ("operating_profit", "FY2026", "ytd_2q"): 42.759,
    ("operating_profit", "FY2026", "ytd_3q"): 74.027,
    ("operating_profit", "FY2026", "actual"): 136.620,
    ("operating_profit", "FY2027", "company"): 142.5,
}


def test_a_reported_year_offers_every_quarter_it_filed():
    assert _filed_quarters(FUJI, "FY2025", ("operating_profit",)) == list(_YTD_READ_ORDER)
    # The year in progress has filed none of them yet.
    assert _filed_quarters(FUJI, "FY2027", ("operating_profit",)) == []


def test_a_year_that_filed_only_some_quarters_shows_only_those():
    partial = {("operating_profit", "FY2027", "ytd_1q"): 20.5}
    assert _filed_quarters(partial, "FY2027", ("operating_profit",)) == ["ytd_1q"]


def test_the_progress_curve_is_cumulative_and_reaches_the_full_year():
    def progress(year, basis):
        num = FUJI.get(("operating_profit", year, basis))
        den = FUJI.get(("operating_profit", year, "actual"))
        return None if (num is None or not den) else num / den

    curve25 = [progress("FY2025", b) for b in _YTD_READ_ORDER]
    assert [round(p * 100) for p in curve25] == [15, 34, 58]
    curve26 = [progress("FY2026", b) for b in _YTD_READ_ORDER]
    assert [round(p * 100) for p in curve26] == [13, 31, 54]
    # Cumulative, so each quarter is at least the one before it.
    assert curve25 == sorted(curve25) and curve26 == sorted(curve26)
    # And the fourth point is the full year itself.
    assert progress("FY2025", "actual") == 1.0


def test_the_curve_says_where_the_profit_actually_lands():
    # The finding the expanded view exists to surface: Q4 alone carries more of
    # the year than the first three quarters' increments do individually.
    q4 = 1.0 - (FUJI[("operating_profit", "FY2025", "ytd_3q")]
                / FUJI[("operating_profit", "FY2025", "actual")])
    assert q4 == _near(0.418, 0.01)      # ~42% of operating profit in Q4


def test_the_live_year_is_still_compared_with_the_same_quarter_above_it():
    # Expanding the view must not make the read compare Q1 against Q3.
    cells = dict(FUJI)
    cells[("operating_profit", "FY2027", "ytd_1q")] = 20.5
    live_qs = _filed_quarters(cells, "FY2027", ("operating_profit",))
    newest = live_qs[-1]
    assert newest == "ytd_1q"
    priors = [y for y in ("FY2025", "FY2026")
              if newest in _filed_quarters(cells, y, ("operating_profit",))]
    assert priors == ["FY2025", "FY2026"]


# --- IR page period grouping: "FY2026 1Q Financial Results (announced on ---
# July 30, 2026)" and "Business Strategy Meeting (announced on May 27, 2026)"
# are the exact titles a real IR library used, and both exposed the same gap:
# extract_period() had no rule for the "1Q"/"2Q" shorthand (only the spelled-
# out "first quarter" form), so a quarterly title fell back to _fy_token alone
# and was labelled as if it covered the whole year; and a non-fiscal event
# name in front of a bare announcement date was discarded entirely, grouping
# the event under its date with no indication what happened on it.

import ir_scanner as IRS


def test_the_1q_shorthand_is_read_as_a_quarter_not_a_full_year():
    p = IRS.extract_period("FY2026 1Q Financial Results (announced on July 30, 2026)")
    assert p["period_label"] == "Q1 FY2026"
    assert p["fiscal"] is True and p["span"] == "quarter" and p["quarter"] == 1
    assert p["date"] == "2026-07-30"     # the announcement date is not lost


def test_all_four_quarter_shorthands_and_both_orderings_are_read():
    assert IRS.extract_period("FY2026 2Q Financial Results")["period_label"] == "Q2 FY2026"
    assert IRS.extract_period("FY2026 3Q Financial Results")["period_label"] == "Q3 FY2026"
    assert IRS.extract_period("FY2026 4Q Financial Results")["period_label"] == "Q4 FY2026"
    # Q-before-number reads the same as number-before-Q.
    assert IRS.extract_period("Q1 FY2026 Supplementary Data")["period_label"] == "Q1 FY2026"


def test_the_compact_1q26_form_is_untouched_by_the_shorthand_change():
    # Already handled earlier in extract_period, by _FY_Q_RE -- confirms the
    # new \b1Q\b rule doesn't also fire and produce a second, conflicting read.
    p = IRS.extract_period("fy26q1_presentation.pdf")
    assert p["period_label"] == "Q1 FY2026" and p["fiscal"] is True


def test_a_bare_number_is_not_mistaken_for_a_quarter_marker():
    # "21Q" must not read as "1Q" with a stray "2" in front of it.
    assert IRS._span_phrase("Room 21Q Booking Notice") is None


def test_a_non_fiscal_event_keeps_its_name_ahead_of_its_date():
    p = IRS.extract_period("Business Strategy Meeting (announced on May 27, 2026)")
    assert p["period_label"] == "Business Strategy Meeting"
    assert p["period_note"] == "announced May 27, 2026"
    assert p["date"] == "2026-05-27"
    assert not p.get("fiscal")     # a plain date, not a fiscal period


def test_a_bare_date_with_no_name_in_front_of_it_still_falls_back_to_the_date():
    p = IRS.extract_period("(announced on May 27, 2026)")
    assert p["period_label"] == "May 27, 2026"
    assert "period_note" not in p


def test_a_short_or_numeric_lead_in_does_not_pass_as_an_event_name():
    assert IRS._event_name_before_date(
        "12 (announced on May 27, 2026)",
        IRS._EN_DATE_RE.search("12 (announced on May 27, 2026)")) == ""
    assert IRS._event_name_before_date(
        "- (announced on May 27, 2026)",
        IRS._EN_DATE_RE.search("- (announced on May 27, 2026)")) == ""


def test_the_event_name_survives_into_the_group_note_scan_page_writes():
    # The field scan_page_for_documents used to hardcode to "" regardless of
    # what extract_period found -- confirms it now actually carries through.
    period = IRS.extract_period("ESG meeting (announced on March 3, 2026)")
    assert period["period_note"] == "announced Mar 3, 2026"



# ── Quarterly breakdown ──────────────────────────────────────────────────

def _getter(m):
    return lambda metric, fy, basis: m.get((metric, fy, basis))


def _vk(bd):
    """Drop the basis, for the assertions that are about value and kind."""
    return {k: v[:2] for k, v in bd.items()}


def test_quarters_are_differences_of_cumulative_filings():
    g = _getter({("operating_profit", "FY2026", "ytd_1q"): 10.0,
                 ("operating_profit", "FY2026", "ytd_2q"): 25.0,
                 ("operating_profit", "FY2026", "ytd_3q"): 45.0,
                 ("operating_profit", "FY2026", "actual"): 70.0})
    bd = F.quarter_breakdown(g, "operating_profit", "FY2026")
    assert bd["q1"] == (10.0, "actual", "ytd_1q")
    assert _vk(bd)["q2"] == (15.0, "derived")
    assert _vk(bd)["q3"] == (20.0, "derived")
    assert _vk(bd)["q4"] == (25.0, "derived")
    assert bd["ytd_2q"] == (25.0, "actual", "ytd_2q") and bd["fy"] == (70.0, "actual", "actual")


def test_typed_street_quarter_fills_the_gap_and_implies_4q():
    """Live year at 2Q: a typed 3Q street estimate plus the full-year
    consensus give a street YTD 3Q and the 4Q the street is implying."""
    g = _getter({("operating_profit", "FY2027", "ytd_1q"): 12.0,
                 ("operating_profit", "FY2027", "ytd_2q"): 30.0,
                 ("operating_profit", "FY2027", "consensus_q3"): 22.0,
                 ("operating_profit", "FY2027", "consensus"): 80.0})
    bd = _vk(F.quarter_breakdown(g, "operating_profit", "FY2027"))
    assert bd["q3"] == (22.0, "street")
    assert bd["ytd_3q"] == (52.0, "street_derived")
    assert bd["q4"] == (28.0, "street_derived")
    assert bd["fy"] == (80.0, "street")


def test_guidance_implies_the_remaining_quarter():
    g = _getter({("operating_profit", "FY2027", "ytd_1q"): 12.0,
                 ("operating_profit", "FY2027", "ytd_2q"): 30.0,
                 ("operating_profit", "FY2027", "ytd_3q"): 50.0,
                 ("operating_profit", "FY2027", "company"): 70.0})
    bd = _vk(F.quarter_breakdown(g, "operating_profit", "FY2027"))
    assert bd["q4"] == (20.0, "company_derived")


def test_filed_quarter_beats_typed_street_and_is_scored_against_it():
    g = _getter({("net_sales", "FY2027", "ytd_1q"): 100.0,
                 ("net_sales", "FY2027", "ytd_2q"): 210.0,
                 ("net_sales", "FY2027", "consensus_q2"): 100.0})
    bd = _vk(F.quarter_breakdown(g, "net_sales", "FY2027"))
    assert bd["q2"] == (110.0, "derived")
    assert F.quarter_street(g, "net_sales", "FY2027", "q2") == 100.0


def test_typed_street_ytd_gives_the_quarter():
    g = _getter({("net_profit", "FY2027", "ytd_1q"): 5.0,
                 ("net_profit", "FY2027", "consensus_ytd_2q"): 12.0})
    bd = _vk(F.quarter_breakdown(g, "net_profit", "FY2027"))
    assert bd["q2"] == (7.0, "street_derived")
    assert bd["ytd_2q"] == (12.0, "street")


def test_typed_actual_quarter_counts_as_reported():
    """The collector is a week behind the results: 2Q typed by hand as a
    single quarter is a reported figure, and so is the YTD it makes."""
    g = _getter({("operating_profit", "FY2027", "ytd_1q"): 12.0,
                 ("operating_profit", "FY2027", "actual_q2"): 20.0,
                 ("operating_profit", "FY2027", "consensus_q2"): 18.0})
    bd = F.quarter_breakdown(g, "operating_profit", "FY2027")
    assert bd["q2"] == (20.0, "actual", "actual_q2")
    assert _vk(bd)["ytd_2q"] == (32.0, "derived")


def test_typed_actual_ytd_derives_the_quarter():
    g = _getter({("operating_profit", "FY2027", "ytd_1q"): 12.0,
                 ("operating_profit", "FY2027", "ytd_2q"): 31.0})
    assert _vk(F.quarter_breakdown(g, "operating_profit", "FY2027"))["q2"] == (19.0, "derived")


def test_change_has_no_percentage_off_a_loss():
    assert F.change(120.0, 100.0) == 0.2
    assert F.change(10.0, -5.0) is None
    assert F.change(None, 5.0) is None
    assert F.prior_fy("FY2027") == "FY2026" and F.prior_fy("x") == ""


def test_quarterly_bases_can_be_typed():
    entries, _, notes = plan(rows(("operating_profit", "FY2027", "consensus_q2", 40.0),
                                  ("operating_profit", "FY2027", "consensus_ytd_3q", 95.0),
                                  ("operating_profit", "FY2027", "actual_q1", 30.0),
                                  ("operating_profit", "FY2027", "ytd_2q", 61.0)),
                             seed=[])
    assert notes == []
    assert entries["operating_profit|FY2027|consensus_q2"]["value"] == 40e9
    assert entries["operating_profit|FY2027|consensus_ytd_3q"]["value"] == 95e9
    assert entries["operating_profit|FY2027|actual_q1"]["value"] == 30e9
    assert entries["operating_profit|FY2027|ytd_2q"]["value"] == 61e9



# ── Typed sources ────────────────────────────────────────────────────────

def test_a_chosen_source_is_stored_with_the_value():
    entries, _, _ = plan([{"metric": "operating_profit", "fiscal_year": "FY2027",
                           "basis": "consensus_q2", "value": 40.0, "source": "Koyfin"}],
                         seed=[])
    assert entries["operating_profit|FY2027|consensus_q2"]["source"] == "typed:Koyfin"


def test_relabelling_a_typed_row_alone_is_saved():
    cur = {("eps", "FY2027", "consensus"): {"value": 763.13, "source": "typed"}}
    entries, _, _ = F.plan_typed_overrides(
        [{"metric": "eps", "fiscal_year": "FY2027", "basis": "consensus",
          "value": 763.13, "source": "QUICK"}], list(cur), cur, {}, TODAY)
    assert entries["eps|FY2027|consensus"]["source"] == "typed:QUICK"


def test_untouched_collected_row_with_its_own_label_writes_nothing():
    cur = {("net_sales", "FY2027", "company"): {"value": 1.29e12, "source": "jquants"}}
    entries, _, _ = F.plan_typed_overrides(
        [{"metric": "net_sales", "fiscal_year": "FY2027", "basis": "company",
          "value": 1290.0, "source": "J-Quants"}], list(cur), cur, {}, TODAY)
    assert entries == {}


def test_retyped_collected_value_is_not_credited_to_the_collector():
    cur = {("net_sales", "FY2027", "company"): {"value": 1.29e12, "source": "jquants"}}
    entries, _, _ = F.plan_typed_overrides(
        [{"metric": "net_sales", "fiscal_year": "FY2027", "basis": "company",
          "value": 1300.0, "source": "J-Quants"}], list(cur), cur, {}, TODAY)
    assert entries["net_sales|FY2027|company"]["source"] == "typed"


def test_source_labels():
    assert F.source_label("typed:Koyfin") == "Koyfin"
    assert F.source_label("typed") == ""
    assert F.source_label("jquants:nonconsolidated") == "J-Quants"
    assert F.source_label("screenshot:IMG.png") == "Screenshot"


# ── Edit-grid ordering ───────────────────────────────────────────────────

_MO = {"net_sales": 0, "operating_profit": 1}
_BO = {"actual": 0, "company": 1, "consensus": 2, "company_h1": 3, "consensus_q2": 4}
_KEYS = [("net_sales", "FY2026", "actual"), ("operating_profit", "FY2027", "consensus_q2"),
         ("net_sales", "FY2027", "company"), ("net_sales", "FY2027", "company_h1"),
         ("operating_profit", "FY2028", "consensus")]


def test_grid_newest_first_is_latest_year_then_latest_period():
    got = sorted(_KEYS, key=lambda k: F.grid_sort_key(k, "Newest first", _MO, _BO))
    assert got == [("operating_profit", "FY2028", "consensus"),
                   ("net_sales", "FY2027", "company"),
                   ("net_sales", "FY2027", "company_h1"),
                   ("operating_profit", "FY2027", "consensus_q2"),
                   ("net_sales", "FY2026", "actual")]


def test_grid_oldest_first_is_the_reverse_reading():
    got = sorted(_KEYS, key=lambda k: F.grid_sort_key(k, "Oldest first", _MO, _BO))
    assert got[0] == ("net_sales", "FY2026", "actual")
    assert got[-1] == ("operating_profit", "FY2028", "consensus")


def test_grid_last_updated_puts_undated_rows_last():
    k = ("net_sales", "FY2027", "company")
    got = sorted(["", "2026-09-01", "2026-10-01"],
                 key=lambda a: F.grid_sort_key(k, "Last updated", _MO, _BO, a))
    assert got == ["2026-10-01", "2026-09-01", ""]


def test_basis_period_and_kind():
    assert [F.basis_period(b) for b in ("consensus_q3", "ytd_2q", "company_h1",
                                        "actual_q1", "company")] == [3, 2, 2, 1, 4]
    assert F.basis_kind("consensus_ytd_3q") == "Street"
    assert F.basis_kind("company_h1") == "Company guidance"
    assert F.basis_kind("actual_q2") == "Actual"

if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items())
             if n.startswith("test_") and callable(f)]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"  ok   {name}")
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL {name}: {exc or '(assertion)'}")
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
