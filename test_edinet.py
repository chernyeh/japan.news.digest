"""The EDINET index records whose shares a 5%-rule filing is about, not only
who filed it. No network."""

import sys

import edinet as E
import holders_extract as HX


class _Session:
    def __init__(self, docs):
        self.docs = docs

    def get(self, *a, **k):
        docs = self.docs

        class R:
            status_code = 200
            text = ""

            @staticmethod
            def json():
                return {"results": docs}
        return R()


def _doc(doc_id, dtype, edinet_code, sec=None, issuer=None, name="x", when="2026-12-01 09:00"):
    return {"docID": doc_id, "docTypeCode": dtype, "edinetCode": edinet_code, "secCode": sec,
            "issuerEdinetCode": issuer, "filerName": name, "docDescription": "変更報告書",
            "submitDateTime": when}


DOCS = [
    _doc("A1", "120", "E02144", "72030", name="トヨタ自動車株式会社"),
    _doc("A2", "120", "E35000", "285A0", name="キオクシア"),
    _doc("H1", "350", "E02144", "72030", issuer="E35000", name="トヨタ自動車株式会社"),
    _doc("H2", "350", "E99999", None, issuer="E02144", name="エリオット"),
    _doc("H3", "350", "E99999", None, issuer="E77777", name="エリオット"),
    _doc("U1", "120", "E88888", None, name="unlisted company's own report"),
]


def _rows():
    rows = E.fetch_edinet_day("2026-12-01", "key", session=_Session(DOCS))
    assert E.resolve_subjects(rows) == (3, 2)
    return rows


def test_a_fund_that_is_not_listed_is_kept_when_its_filing_is_about_a_company():
    by_id = {r["DocID"]: r for r in _rows()}
    assert set(by_id) == {"A1", "A2", "H1", "H2", "H3"}     # U1: nobody listed involved
    assert (by_id["H2"]["SecCode"], by_id["H2"]["SubjectCode"]) == ("", "7203")
    # Not in the index yet: kept, with the EDINET code to try again with.
    assert (by_id["H3"]["SubjectCode"], by_id["H3"]["SubjectEdinetCode"]) == ("", "E77777")


def test_holders_are_those_of_the_company_not_the_stakes_it_holds():
    idx = E.index_by_company(_rows())
    toyota = HX.large_holding_rows(idx["7203"], "7203")
    assert [(r["doc_id"], r["activist"]) for r in toyota] == [("H2", "Elliott")]
    assert [r["doc_id"] for r in HX.large_holding_rows(idx["285A"], "285A")] == ["H1"]
    notes = {r["DocID"]: E.holding_note(r, "7203") for r in idx["7203"]}
    assert notes == {"A1": "", "H1": "this company's stake in 285A", "H2": "holder: エリオット"}


def test_rows_from_before_the_subject_was_recorded_show_no_holders():
    old = {"SecCode": "7203", "DocTypeCode": "350", "DocID": "O", "FilerName": "トヨタ自動車株式会社",
           "SubmitDateTime": "2026-01-01 09:00"}
    assert HX.large_holding_rows([old], "7203") == []
    assert E.subjects_since([old]) == ""
    assert E.subjects_since([old] + _rows()) == "2026-12-01"


def test_codes_with_letters_are_listed_companies():
    assert E._normalize_sec_code("285A0") == "285A"
    assert E._normalize_sec_code("72030") == "7203"
    assert E._normalize_sec_code("") == E._normalize_sec_code(None) == E._normalize_sec_code("E0214") == ""


def test_a_refetch_keeps_the_english_already_paid_for(tmp_path=None, monkeypatch=None):
    if tmp_path is None:
        return
    import collect_edinet as C
    out = tmp_path / "idx.csv"
    rows = _rows()
    for r in rows:
        r["DocDescriptionEN"] = "Change report"
    E.write_filings_csv(str(out), rows)
    monkeypatch.setenv("EDINET_API_KEY", "key")
    monkeypatch.setattr(C, "fetch_edinet_day",
                        lambda d, key: E.fetch_edinet_day(d, key, session=_Session(DOCS)))
    asked = []
    monkeypatch.setattr(C, "fill_translations", lambda rows, *a, **k: (
        asked.extend(r for r in rows if not r.get("DocDescriptionEN")), (0, 0))[1])
    monkeypatch.setattr(sys, "argv", ["collect_edinet.py", "--days", "1", "--out", str(out)])
    C.main()
    assert asked == []
    back = {r["DocID"]: r for r in E.read_filings_csv(str(out))}
    assert back["H2"]["SubjectCode"] == "7203"


if __name__ == "__main__":
    for _n, _f in sorted(globals().items()):
        if _n.startswith("test_") and callable(_f):
            _f()
            print("  ok  ", _n)
