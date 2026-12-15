"""
shashi.py — governance, ownership and segment history from The社史 (the-shashi.com).

The社史 publishes, per listed company, JSON read out of ten years of annual
securities reports and 5%-rule filings: the board with each director's first
employer and background, every director's AGM approval rate, named pay, the
shareholder register by holder type, the top ten, the large-holding filings,
and segment / region results. No key, no rate limit, CORS open.
API reference: https://the-shashi.com/api/

Every file carries "Redistribution is prohibited", and this repository is
public, so nothing from it is ever written to data/, the feed or any other
file: the Research tab fetches it when a section is opened and holds it in
memory (st.cache_data), with the source and a link on every section. Keep it
that way: no collector job, no backfill, no test fixture copied from a reply.

The data is machine-extracted and has errors (a register that swings by 25
points for one year and swings back), so the sections flag what looks wrong
rather than plot it silently, and the yuho stays the reference.

The schema "may change without notice" (their words): everything here reads
with .get() and returns empty rather than raising on a missing key.

All transforms are pure functions over the parsed JSON, so they test offline.
"""

import re
import unicodedata
from concurrent.futures import ThreadPoolExecutor

import requests

BASE = "https://the-shashi.com"
TIMEOUT = 20

LOW_APPROVAL = 80.0          # same line as holders_extract.LOW_APPROVAL

# ── Fetch ────────────────────────────────────────────────────────────────────

def fetch(code: str, path: str):
    """One file, or None on a 404 (no such company / section not populated)."""
    r = requests.get(f"{BASE}/api/{code}/{path}", timeout=TIMEOUT,
                     headers={"Accept": "application/json"})
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


# Our key → the resource key in company.json and the path to fall back on.
SECTIONS = {"executives": ("executives", "executives.json"),
            "shareholders": ("shareholders", "shareholders.json"),
            "remuneration": ("remuneration", "remuneration.json"),
            "segment": ("financials-segment", "financials/segment.json")}


def bundle(code: str) -> dict:
    """company.json first, then the four sections it says are live, in
    parallel. {} when the company is not published. A section that fails
    comes back as None, so one bad file does not lose the other three."""
    code = str(code)[:4]
    comp = fetch(code, "company.json")
    if not comp:
        return {}
    res = comp.get("resources") or {}

    def one(item):
        key, (rkey, path) = item
        r = res.get(rkey) or {}
        if r and not r.get("is_active", True):
            return key, None
        url = r.get("url") or f"/api/{code}/{path}"
        try:
            got = requests.get(BASE + url, timeout=TIMEOUT, headers={"Accept": "application/json"})
            return key, (got.json() if got.status_code == 200 else None)
        except Exception as e:                    # noqa: BLE001 — one section, not the tab
            print(f"the-shashi {code} {key}: {e}")
            return key, None

    out = {"company": comp}
    with ThreadPoolExecutor(max_workers=4) as ex:
        out.update(dict(ex.map(one, SECTIONS.items())))
    return out


def page_url(b: dict, key: str) -> str:
    """The The社史 page a section should link to."""
    comp = b.get("company") or {}
    return next((p.get("html_url") for p in comp.get("pages") or [] if p.get("key") == key),
                comp.get("canonical_url") or BASE)


# ── Text helpers ─────────────────────────────────────────────────────────────

_ITAIJI = str.maketrans({"髙": "高", "﨑": "崎", "德": "徳", "濵": "浜", "邊": "辺", "邉": "辺",
                         "齋": "斎", "齊": "斉", "櫻": "桜", "廣": "広", "澤": "沢"})


def norm(s: str) -> str:
    """Names as filed vary in width, spacing and old character forms."""
    s = unicodedata.normalize("NFKC", s or "").translate(_ITAIJI)
    return re.sub(r"\s+", "", s)


def fy_num(fy: str) -> int:
    return int(fy[2:]) if fy and fy.startswith("FY") else -1


_EXEC = {"会長": "Chair", "社長": "President", "副会長": "Vice chair", "副社長": "EVP",
         "専務": "Senior MD", "常務": "MD", "執行役員": "Exec officer", "CEO": "CEO"}
_BOARD = {"代表取締役": "Rep. director", "取締役": "Director", "監査役": "Auditor"}


def role_en(o: dict) -> str:
    bits = []
    ex = o.get("role_exec") or ""
    for jp, en in _EXEC.items():
        if ex.startswith(jp) or ex == jp:
            bits.append(en)
            break
    else:
        if ex:
            bits.append(ex)
    rb = o.get("role_board") or ""
    bits.append(_BOARD.get(rb) or ("Auditor" if rb.startswith("監査役") else "Director"))
    if o.get("role_audit") or "監査等委員" in (o.get("role") or "") + rb:
        bits.append("audit cttee")
    if "常勤" in (o.get("role") or "") + rb:
        bits.append("full-time")
    return " · ".join(dict.fromkeys(b for b in bits if b))


def is_exec(o: dict) -> bool:
    return bool(o.get("role_exec") or o.get("role_rep"))


# Same vocabulary as yuho_extract._TAG_LABEL, so the two board tables agree.
_TAG_RULES = [
    ("founder family", r"創業家|創業者"),
    ("ex-government", r"官僚|省出身|庁出身|外務省|財務省|大蔵|経産|警察庁|日銀"),
    ("ex-bank", r"銀行"),
    ("finance", r"金融|証券|投信|運用|ファンド|会計|財務"),
    ("legal", r"法曹|弁護士|法務"),
    ("academic", r"大学|教授|研究者|学者"),
    ("engineering", r"技術|研究|開発|エンジニア"),
    ("sales", r"営業"),
    ("overseas", r"海外|外資|国際|北米|欧州|アジア"),
    ("HR/admin", r"人事|総務"),
]


def tags(o: dict, company_name: str, parents: list) -> list:
    sp, fc = o.get("specialty") or "", norm(o.get("first_career") or "")
    out = []
    if "プロパー" in sp or (fc and fc == norm(company_name)):
        out.append("career insider")
    for p in parents:
        if fc and norm(p) in fc:
            out.append("ex-parent")
    for lab, rx in _TAG_RULES:
        if re.search(rx, sp) and lab not in out:
            out.append(lab)
    return out[:4]


# ── 1. Governance ────────────────────────────────────────────────────────────

def board_rows(b: dict) -> dict:
    """The board with each director's AGM approval in every meeting on file
    and, where the yuho names them (pay of ¥100m or more), their latest pay."""
    ex, sh, rem = b.get("executives") or {}, b.get("shareholders") or {}, b.get("remuneration") or {}
    cname = (b.get("company") or {}).get("company_name", "")
    parents = parent_names(sh)
    meetings = sorted({v["meeting_date"] for v in ex.get("voting") or []})
    votes = {}
    for v in ex.get("voting") or []:
        votes.setdefault(norm(v["name"]), {})[v["meeting_date"]] = v.get("for_ratio")
    indiv = rem.get("individual") or []
    last_fy = max((x["FY"] for x in indiv), key=fy_num, default=None)
    pay = {norm(x["name"]): x for x in indiv if x["FY"] == last_fy and x.get("company") in (None, "提出会社")}
    rows = []
    for o in ex.get("board") or []:
        k = norm(o["name"])
        rows.append({
            "name": o["name"], "romaji": o.get("romaji") or "", "role": role_en(o),
            "role_jp": o.get("role") or "", "exec": is_exec(o),
            "tags": tags(o, cname, parents), "specialty": o.get("specialty") or "",
            "first_career": o.get("first_career") or "", "shares": o.get("shares_held"),
            "votes": [votes.get(k, {}).get(m) for m in meetings],
            "pay": (pay.get(k) or {}).get("total"),
        })
    return {"rows": rows, "meetings": meetings, "pay_fy": last_fy,
            "as_of": max((o.get("as_of") or "" for o in ex.get("board") or []), default="")}


def governance_points(g: dict) -> list:
    """The few lines worth reading before the table."""
    rows, pts = g["rows"], []
    n, nx = len(rows), sum(r["exec"] for r in rows)
    ins = sum("career insider" in r["tags"] for r in rows)
    pts.append(f"{n} directors: {nx} executive, {n - nx} non-executive; "
               f"{ins} career insider{'s' if ins != 1 else ''}"
               + (f", {sum('ex-parent' in r['tags'] for r in rows)} from the parent"
                  if any('ex-parent' in r['tags'] for r in rows) else ""))
    if g["meetings"]:
        last = [(r["romaji"] or r["name"], r["votes"][-1]) for r in rows if r["votes"][-1] is not None]
        if last:
            lo = min(last, key=lambda x: x[1])
            pts.append(f"Lowest approval at the {g['meetings'][-1][:4]} AGM: {lo[0]} {lo[1]:.1f}%"
                       + (" — under 80%" if lo[1] < LOW_APPROVAL else ""))
        drops = []
        for r in rows:
            v = [x for x in r["votes"] if x is not None]
            if len(v) >= 2 and v[-2] - v[-1] >= 5:
                drops.append(f"{r['romaji'] or r['name']} {v[-2]:.1f}% → {v[-1]:.1f}%")
        if drops:
            pts.append("Down 5+ points on the prior vote: " + " · ".join(drops))
    return pts


def pay_series(b: dict) -> dict:
    """Top-paid director's pay over the years on file, by component. Where no
    one is named (nobody reached ¥100m), the board's pay per head instead."""
    rem = b.get("remuneration") or {}
    indiv = [x for x in rem.get("individual") or [] if x.get("company") in (None, "提出会社")]
    comp = ("fixed", "bonus", "share_awards", "retirement", "other")
    if indiv:
        last_fy = max((x["FY"] for x in indiv), key=fy_num)
        top = max((x for x in indiv if x["FY"] == last_fy), key=lambda x: x.get("total") or 0)
        k = norm(top["name"])
        rows = [x for x in indiv if norm(x["name"]) == k]
        label = f"{top['name']} — pay by year, ¥m"
        per = 1
    else:
        rows = [x for x in rem.get("remuneration") or [] if x.get("category") in
                ("directors", "directors_excl_outside", "inside_directors")]
        label = "Board pay per director, ¥m (no one named: all under ¥100m)"
        per = None
    out = []
    for x in rows:
        div = per or (x.get("officers") or 0)
        if not div:
            continue
        for c in comp:
            v = x.get(c)
            if v:
                out.append({"fy": x["FY"], "part": c.replace("_", " "), "value": v / div})
    return {"label": label, "rows": sorted(out, key=lambda r: fy_num(r["fy"]))}


# ── 2. Ownership ─────────────────────────────────────────────────────────────

_CAT = {"foreign_corporation": "Foreign", "foreign_individual": "Foreign",
        "financial": "Financial inst.", "financial_service": "Financial inst.",
        "other_corporation": "Other corporates", "individual": "Individuals",
        "government": "Gov't & other"}


def ownership_mix(b: dict) -> list:
    sh = b.get("shareholders") or {}
    agg = {}
    for c in sh.get("categories") or []:
        lab = _CAT.get(c.get("category_key"))
        if lab and c.get("ratio") is not None:
            agg[(c["FY"], lab)] = agg.get((c["FY"], lab), 0) + c["ratio"]
    return sorted(({"fy": fy, "group": g, "pct": v} for (fy, g), v in agg.items()),
                  key=lambda r: fy_num(r["fy"]))


def parent_names(sh: dict) -> list:
    """Corporate holders of 15%+ in any register on file — a parent or anchor,
    present or former (a director from a former parent is still worth a tag)."""
    regs = sh.get("shareholders") or []
    return list(dict.fromkeys(r.get("holder_name") or r["name"] for r in regs
                              if r.get("holder_type") == "corporate"
                              and (r.get("shareholding_ratio") or 0) >= 15))


def top_holders(b: dict, back: int = 3) -> dict:
    """Latest top-ten with the change against `back` years earlier."""
    regs = (b.get("shareholders") or {}).get("shareholders") or []
    if not regs:
        return {"rows": []}
    fys = sorted({r["FY"] for r in regs}, key=fy_num)
    last = fys[-1]
    then = next((f for f in reversed(fys) if fy_num(f) <= fy_num(last) - back), fys[0])
    prev = {norm(r.get("holder_name") or r["name"]): r.get("shareholding_ratio")
            for r in regs if r["FY"] == then}
    rows = []
    for r in sorted((r for r in regs if r["FY"] == last), key=lambda r: r["rank"]):
        k = norm(r.get("holder_name") or r["name"])
        rows.append({"rank": r["rank"], "name": r.get("holder_name") or r["name"],
                     "type": r.get("holder_type") or "", "pct": r.get("shareholding_ratio"),
                     "then": prev.get(k)})
    return {"rows": rows, "fy": last, "then": then}


# Filers the Digest treats as activists. The-shashi's purpose fields are empty
# on every filing sampled (0 of 1,191), so the flag has to come from a list.
ACTIVISTS = ["エフィッシモ", "ストラテジックキャピタル", "オアシス", "ダルトン", "シティインデックス",
             "南青山不動産", "レノ", "野村絢", "村上", "エリオット", "バリューアクト", "パリサー",
             "スリーディー", "3D", "アセット・バリュー", "ファラロン", "サード・ポイント",
             "ひびき・パース", "シンプレクス・アセット", "Effissimo", "Oasis", "Dalton", "Elliott",
             "ValueAct", "Palliser", "Simplex Asset"]


def is_activist(filer: str) -> bool:
    f = norm(filer)
    return any(norm(a) in f for a in ACTIVISTS)


def large_holdings(b: dict, since: str) -> list:
    """Latest 5%-rule filing per filer since `since` (ISO date)."""
    lh = (b.get("shareholders") or {}).get("large_holdings") or []
    latest = {}
    for r in lh:
        if (r.get("submit_date") or "") < since:
            continue
        k = norm(r["filer"])
        if k not in latest or r["submit_date"] > latest[k]["submit_date"]:
            latest[k] = r
    rows = [{"date": r["submit_date"], "filer": unicodedata.normalize("NFKC", r["filer"]),
             "pct": r.get("ratio"), "prev": r.get("ratio_prev"),
             "activist": is_activist(r["filer"])} for r in latest.values()]
    rows.sort(key=lambda r: r["date"], reverse=True)
    return sorted(rows, key=lambda r: not r["activist"])     # stable: activists first


# ── 3. Segments ──────────────────────────────────────────────────────────────

_ADJ = re.compile(r"調整|消去|全社")


def segment_table(b: dict) -> dict:
    seg = (b.get("segment") or {}).get("segment") or []
    if not seg:
        return {"rows": []}
    fys = sorted({r["FY"] for r in seg}, key=fy_num)
    last = fys[-1]
    base = next((f for f in fys if fy_num(f) == fy_num(last) - 5), None)
    by = {(r["FY"], r["segment"]): r for r in seg}
    cur = [r for r in seg if r["FY"] == last]
    ops = [r for r in cur if not _ADJ.search(r["segment"])]
    s_tot = sum(r["sales"] or 0 for r in ops) or None
    p_tot = sum(r["profit"] or 0 for r in ops) or None
    rows = []
    for r in sorted(ops, key=lambda r: -(r["sales"] or 0)):
        b5 = by.get((base, r["segment"])) if base else None
        cagr = ((r["sales"] / b5["sales"]) ** (1 / 5) - 1) * 100 if (b5 and b5.get("sales") and r["sales"]) else None
        rows.append({"segment": r["segment"], "sales": r["sales"], "profit": r["profit"],
                     "s_share": (r["sales"] or 0) / s_tot * 100 if s_tot else None,
                     "p_share": (r["profit"] or 0) / p_tot * 100 if p_tot else None,
                     "margin": r["profit"] / r["sales"] * 100 if r.get("sales") and r.get("profit") is not None else None,
                     "margin5": b5["profit"] / b5["sales"] * 100 if b5 and b5.get("sales") and b5.get("profit") is not None else None,
                     "cagr5": cagr})
    adj = sum(r["profit"] or 0 for r in cur if _ADJ.search(r["segment"]))
    stds = []
    for f in fys:
        s = next((r.get("accounting_standard") for r in seg if r["FY"] == f), None)
        if stds and s != stds[-1][1]:
            stds.append((f, s))
        elif not stds:
            stds.append((f, s))
    return {"rows": rows, "fy": last, "base": base, "adj": adj, "unit": cur[0].get("unit"),
            "standards": stds}


_UNIT_TO_BN = {"円": 1e9, "千円": 1e6, "百万円": 1e3, "億円": 10.0}


def to_bn(v, unit: str):
    """A value in the file's own unit, in ¥bn. None when the unit is unknown
    rather than a number off by a factor of a thousand."""
    d = _UNIT_TO_BN.get((unit or "").strip())
    return None if v is None or d is None else v / d


def segment_op_series(b: dict) -> list:
    seg = (b.get("segment") or {}).get("segment") or []
    out = []
    for r in seg:
        op = to_bn(r.get("profit"), r.get("unit"))
        if op is not None and r.get("FY") and not _ADJ.search(r.get("segment") or ""):
            out.append({"fy": r["FY"], "segment": r["segment"], "op": op})
    return out


_AMER = ("北米", "米国", "米州", "アメリカ")


def region_mix(b: dict) -> dict:
    """Sales by region, % of the year's total. A company that re-cuts its
    regions mid-run (Toyota, FY25: five regions became Japan / US / Other)
    would break the series, so the run is then collapsed to the cut every
    year can give: Japan, North America (or the US), rest of world."""
    reg = [r for r in (b.get("segment") or {}).get("region") or [] if r.get("sales")]
    sets = {}
    for r in reg:
        sets.setdefault(r["FY"], set()).add(r["region"])
    recut = len({frozenset(v) for v in sets.values()}) > 1
    note = ""
    if recut:
        chg = sorted(sets, key=fy_num)
        first = next(f for i, f in enumerate(chg) if i and sets[f] != sets[chg[i - 1]])
        note = (f"Regions re-cut in {first}; shown as Japan / North America (US where that is "
                f"all that is given) / rest of world so the years compare.")

        def bucket(x):
            return "日本" if x == "日本" else ("北米" if x in _AMER else "その他")
    else:
        def bucket(x):
            return x
    agg, tot = {}, {}
    for r in reg:
        k = (r["FY"], bucket(r["region"]))
        agg[k] = agg.get(k, 0) + r["sales"]
        tot[r["FY"]] = tot.get(r["FY"], 0) + r["sales"]
    rows = [{"fy": fy, "region": rg, "pct": v / tot[fy] * 100} for (fy, rg), v in agg.items()]
    return {"rows": sorted(rows, key=lambda r: fy_num(r["fy"])), "note": note}


# Display names for the common cases; the Research tab sends anything else
# through translate.py (one batched call, cached for the process).
EN = {"自動車": "Automotive", "金融": "Financial services", "その他": "Other",
      "コネクタ事業": "Connectors", "航機事業": "Aerospace & industrial",
      "インターフェース・ソリューション事業": "Interface solutions",
      "日本": "Japan", "北米": "North America", "米国": "US", "欧州": "Europe", "アジア": "Asia",
      "custody": "custody", "corporate": "corporate", "trust": "trust", "bank": "bank",
      "insurance": "insurer", "individual": "individual", "foreign": "foreign",
      "treasury": "treasury"}


def en(s: str) -> str:
    return EN.get(s, s)


def mix_anomalies(mix: list, jump: float = 15.0) -> list:
    """Years where a holder type jumps by `jump` points and reverses the next
    year — the mark of a mis-read register, not a real change. Shown as a
    flag, with the year left in the chart, so the reader checks the yuho."""
    by, fys = {}, sorted({r["fy"] for r in mix}, key=fy_num)
    for r in mix:
        by[(r["fy"], r["group"])] = r["pct"]
    out = []
    for i in range(1, len(fys) - 1):
        a, b_, c = fys[i - 1], fys[i], fys[i + 1]
        for g in {r["group"] for r in mix}:
            x, y, z = by.get((a, g)), by.get((b_, g)), by.get((c, g))
            if None not in (x, y, z) and abs(y - x) >= jump and abs(z - y) >= jump and (y - x) * (z - y) < 0:
                out.append((b_, g, x, y, z))
    return out


def left_top10(b: dict, back: int = 3) -> list:
    regs = (b.get("shareholders") or {}).get("shareholders") or []
    if not regs:
        return []
    fys = sorted({r["FY"] for r in regs}, key=fy_num)
    last = fys[-1]
    then = next((f for f in reversed(fys) if fy_num(f) <= fy_num(last) - back), fys[0])
    now = {norm(r.get("holder_name") or r["name"]) for r in regs if r["FY"] == last}
    return [(r.get("holder_name") or r["name"], r.get("shareholding_ratio"), then) for r in regs
            if r["FY"] == then and norm(r.get("holder_name") or r["name"]) not in now
            and (r.get("shareholding_ratio") or 0) >= 3]


def short_filer(f: str) -> str:
    """The English name a filing carries in brackets, else the name as filed."""
    m = re.search(r"\(([A-Za-z][^()]+)\)\s*$", f)
    return m.group(1) if m else f
