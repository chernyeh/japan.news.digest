
import streamlit as st
import pandas as pd
import os
import threading
from datetime import datetime
import pytz
import sys as _sys


def _drop_stale_local_modules():
    """After a deploy, Streamlit Cloud re-runs the new app.py but keeps this
    repo's helper modules (one_offs, fundamentals, ...) as they were first
    imported, so new code calls functions the old module does not have
    (AttributeError: module 'one_offs' has no attribute 'bubble_text').
    Where any local module's file is newer than when it was loaded, drop
    every local module so the imports below load them all afresh — all of
    them, not just the changed ones, so no module keeps a reference to an
    old copy of another."""
    _here = os.path.dirname(os.path.abspath(__file__))
    _local = {}
    for _name, _mod in list(_sys.modules.items()):
        _f = getattr(_mod, "__file__", None)
        if (_name == "__main__" or not _f
                or os.path.dirname(os.path.abspath(_f)) != _here):
            continue
        _local[_name] = _mod
    _stale = False
    for _mod in _local.values():
        try:
            _mt = os.path.getmtime(_mod.__file__)
        except OSError:
            continue
        _seen = _mod.__dict__.setdefault("_jnd_loaded_mtime", _mt)
        _stale = _stale or _mt > _seen
    if _stale:
        for _name in _local:
            _sys.modules.pop(_name, None)


_drop_stale_local_modules()

from collector import (fetch_all_news, fetch_source_headlines,
                        SOURCE_DIRECTORY, SOURCE_GROUPS, FEATURE_SOURCES,
                        CORP_ACTION_META, PRIORITY_ACTIONS, DIRECTION_ORDER,
                        RSS_SOURCES, SCRAPE_SOURCES)
from emailer import subscribe_email, send_digest, get_secret, load_subscribers
from market_data import (fetch_market_overview, fetch_tse_movers,
                          fetch_underperformance_screen, TSE_STOCKS)
from watchlist import (load_watchlist, add_to_watchlist, remove_from_watchlist,
                       scan_all_watchlist, KNOWN_COMPANIES,
                       sync_and_report as watchlist_sync_and_report,
                       load_watchlist_codes, load_watchlist_entries)
import watchlist as WL
import watchlist_grid as WG
import guidance_screen as GS
from edinet import (load_edinet_filings_from_github, doc_type_label,
                    index_by_company as edinet_index_by_company,
                    holding_note, load_older_edinet_filings, subjects_since,
                    fetch_edinet_document_bytes, DocumentNotAvailable)
from tdnet import (load_older_tdnet_filings, load_tdnet_filings_from_github,
                   classify_title as classify_tdnet_title)
from research_links import load_links_from_github, save_link, delete_link, DOC_TYPES as RESEARCH_DOC_TYPES
from ir_scanner import ScanResults, scan_page_for_documents, build_zip, fetch_document_bytes
import fundamentals as fund
import financials as FIN
import results_notes as RN
import estimates_log as EL
import capital_events as CE
from capital_events import load_from_github as load_capital_events
import results_day as RD
import forward as FW
import one_offs as OO
import consensus_revisions as CR
import flag_dismissals as FD
import notice_reader as NR
import models
import consensus_vision
import gh_read
import fx_extract
import fx_store
import qa_extract
import yuho_extract as YX
import holders_extract as HX
import shashi as SX


@st.cache_data(ttl=86400, show_spinner=False, max_entries=300)
def _shashi_bundle(code: str) -> dict:
    """The社史 files for one company, in memory for a day. Never written to
    disk: their licence prohibits redistribution and this repo is public."""
    return SX.bundle(code)

# Batch ZIP downloads are fetched server-side and held in memory, so cap how
# many documents one ZIP can contain; the UI tells the user what was skipped.
_IR_ZIP_MAX_FILES = 25
from ai_summary_store import (load_summaries_from_github, save_summary as save_summary_to_github,
                              clear_summaries as clear_summaries_on_github)
from sentiment import score_all_sectors, flag_high_value_articles
from jquants import (get_jquants_secret, fetch_earnings_calendar,
                     group_calendar_by_date, label_date_bucket,
                     fetch_financial_summary, format_summary_for_display,
                     safe_num, guidance_direction,
                     get_performance_band, fetch_3m_performance_batch,
                     fetch_market_data_batch, load_mktcap_from_github, load_price_dates_from_github,
                     load_3m_perf_from_github, load_earnings_cal_from_github,
                     fetch_jpx_excel_from_github, filter_upcoming,
                     load_perf_map_from_github, load_prices_from_github,
                     compute_perf_map_inline)

# ── HELPER: LOAD METADATA BRAIN ───────────────────────────────────────────────
@st.cache_data
def load_metadata_brain():
    import pandas as _pd
    path = os.path.join("data", "metadata.csv")
    if os.path.exists(path):
        try:
            df = _pd.read_csv(path, dtype={"Code": str})
            shares  = df.set_index("Code")["Shares"].to_dict()
            # 134 of the ~3,400 rows have no Name, which pandas reads as float
            # NaN rather than an empty string. NaN is truthy, so it survives
            # every `if name:` guard downstream and then fails on the first
            # string method -- which is what broke favouriting a company from
            # the Research tab. Blank them here, once, rather than defending
            # against a float in each of the places this map is read.
            names   = {c: ("" if _pd.isna(n) else str(n))
                       for c, n in df.set_index("Code")["Name"].to_dict().items()}
            sectors = df.set_index("Code")["Sector"].to_dict() if "Sector" in df.columns else {}
            return shares, names, _augment_with_jpx400(names, sectors)
        except Exception as e:
            print(f"Error loading metadata.csv: {e}")
    return {}, {}, {}


def _augment_with_jpx400(names: dict, sectors: dict) -> dict:
    """metadata.csv is built from a hardcoded ticker list and misses 17 of the
    JPX-Nikkei 400 — Marubeni, Sekisui House, Yamaha Motor, Chiba Bank and Keio
    among them — so those companies cannot be found in the Research search at
    all. The constituent list carries their names, so fold them in here rather
    than leaving index members unsearchable. `names` is mutated in place; only
    `sectors` is returned because that is the one this sits inside.

    They get no Shares or Sector entry, which the lookups already treat as
    absent, so only the affected valuation cells stay blank."""
    added = 0
    for filename in ("universe.csv", "jpxnikkei400.csv"):
        path = os.path.join("data", filename)
        if not os.path.exists(path):
            continue
        try:
            import csv as _csv
            with open(path, newline="", encoding="utf-8") as fh:
                for row in _csv.DictReader(fh):
                    code = (row.get("Code") or "").strip()
                    if code and code not in names and row.get("Name"):
                        names[code] = row["Name"].strip()
                        added += 1
        except Exception as e:
            print(f"Error loading {filename}: {e}")
    if added:
        print(f"Metadata: added {added} index constituent name(s) missing from metadata.csv")
    return sectors

SHARES_LOOKUP, NAMES_LOOKUP, SECTOR_LOOKUP = load_metadata_brain()

def calculate_mkt_cap(code, price):
    """Calculates Market Cap in Billions of Yen."""
    try:
        str_code = str(code).strip()
        shares = SHARES_LOOKUP.get(str_code, 0)
        if shares > 0 and price and price > 0:
            return round((float(price) * float(shares)) / 1_000_000_000, 2)
    except:
        pass
    return None

# ── Shared in-memory cache (survives browser close, lives as long as app is awake) ──
# Uses st.cache_resource so it's shared across ALL sessions on the same server instance.
# This means your data persists when you close and reopen the tab.
CACHE_TTL_HOURS = 3  # Show stale warning after this many hours
SHARED_TTL_HOURS = 6  # How long _shared() holds a structure before refetching

@st.cache_resource
def _get_app_cache():
    """Returns a single shared dict that persists across sessions."""
    return {
        "articles":         {},
        "source_map":       {},
        "market_data":      None,
        "movers":           None,
        "foreign_flow":     None,
        "sentiment_scores": {},
        "watchlist_hits":   {},
        "breaking_news":    [],
        "filings":          [],
        "ai_summaries":     {},   # key -> summary text
        "last_fetch":             None,
        "last_market_fetch":      None,
        "breaking_last_fetch":    None,
        "filings_last_fetch":     None,
        # Large read-only structures rebuilt weekly by the workflows. These live
        # here rather than in st.session_state because session state is per
        # browser tab: see _shared() below for why that mattered.
        "edinet_idx":       None,
        "tdnet_idx":        None,
        "consensus_map":    None,
        "fundamentals_map": None,
        "jpx400_map":       None,
        "guidance_history": None,
        "prices_map":       None,
    }


def _shared(key: str, build):
    """Build an expensive structure once per app process, not once per tab.

    st.session_state is per browser session, so every tab that opened the app
    got its own copy of the filing indexes. Measured, that is 85 MB for EDINET
    (75k rows held as dicts cost roughly 1 KB each -- about 7x their size on
    disk) plus 14 MB for the consensus map, and Streamlit Community Cloud gives
    the whole app 1 GB. Seven tabs exhausted it, and the TDnet index is on
    course to triple as it fills its 760-day retention window.

    _get_app_cache() is process-wide and already holds the news articles this
    way, so this is the same pattern rather than a new one.

    An empty result is deliberately not cached: these files are never legitimately
    empty, so an empty build means the fetch failed, and caching that would leave
    every later session looking at a blank tab until the app restarted.

    Entries expire after SHARED_TTL_HOURS. Without that, a process that stays up
    for days would keep serving the snapshot it happened to load first, and the
    daily jobs (prices, TDnet, the post-results consensus refresh) would not
    reach a reader until the app restarted. Six hours is short enough that a
    daily commit lands the same day and long enough that everyone reading the
    app at once still shares one copy.
    """
    cache = _get_app_cache()
    stamps = cache.setdefault("_shared_at", {})
    fresh = (datetime.now() - stamps[key]).total_seconds() < SHARED_TTL_HOURS * 3600 \
        if stamps.get(key) else False
    hit = cache.get(key)
    if hit and fresh:
        return hit
    built = build()
    if built:
        cache[key] = built
        stamps[key] = datetime.now()
        return built
    # A failed refresh keeps the last good copy rather than blanking the tab.
    return hit or built

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Japan Investment Digest",
    page_icon="🗾",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── Viewer's local timezone ───────────────────────────────────────────────────
# Detected from the browser (Intl API) via a one-time redirect that appends
# ?tz=<IANA name> to the URL. Falls back to Tokyo time -- the market's own
# clock, and the one zone every reader of a Japan digest can place -- until
# that redirect lands (first paint only) or if detection fails for any reason.
# It used to fall back to Malaysia time, which was right only for the reader
# the app was first built for.
_FALLBACK_TZ = "Asia/Tokyo"
_tz_name = st.query_params.get("tz")
if not _tz_name:
    # The browser reports its own zone to Streamlit on connect, so no redirect
    # is needed on any release that exposes it. The redirect below cannot work
    # on current releases anyway: components run in a sandboxed iframe without
    # allow-top-navigation, so the browser refuses location.replace() and every
    # visitor silently got the fallback zone. It stays for older releases.
    try:
        _tz_name = st.context.timezone or None
    except Exception:
        _tz_name = None
try:
    LOCAL_TZ = pytz.timezone(_tz_name) if _tz_name else pytz.timezone(_FALLBACK_TZ)
    _tz_detected = bool(_tz_name)
except pytz.UnknownTimeZoneError:
    LOCAL_TZ = pytz.timezone(_FALLBACK_TZ)
    _tz_detected = False


def tz_place_name(zone: str):
    """The place an IANA zone is named after, for the dateline strip:
    'Asia/Kuala_Lumpur' -> 'Kuala Lumpur', 'America/Argentina/Buenos_Aires'
    -> 'Buenos Aires'. None for zones that name no place ('UTC', 'Etc/GMT+8').

    This is the city the zone is named for, not the reader's own town: a
    reader in Petaling Jaya reports Asia/Kuala_Lumpur, so the strip says
    Kuala Lumpur. The browser offers nothing finer without a location
    permission prompt or sending the reader's IP to a geolocation service,
    and a dateline is not worth either."""
    if not zone or "/" not in zone or zone.startswith("Etc/"):
        return None
    return zone.rsplit("/", 1)[-1].replace("_", " ")


# Only a zone the browser actually reported names a place. On the fallback the
# strip names none, rather than claiming the reader is in Tokyo.
LOCAL_PLACE = tz_place_name(LOCAL_TZ.zone) if _tz_detected else None

if not _tz_name:
    import streamlit.components.v1 as components
    components.html(
        """
        <script>
        const tz = Intl.DateTimeFormat().resolvedOptions().timeZone;
        const url = new URL(window.parent.location.href);
        if (url.searchParams.get('tz') !== tz) {
            url.searchParams.set('tz', tz);
            window.parent.location.replace(url.toString());
        }
        </script>
        """,
        height=0,
    )

def now_local():
    return datetime.now(LOCAL_TZ)

def format_local_dt(dt):
    """Format a datetime in the viewer's local time."""
    if dt is None:
        return "—"
    if dt.tzinfo is None:
        dt = pytz.utc.localize(dt).astimezone(LOCAL_TZ)
    else:
        dt = dt.astimezone(LOCAL_TZ)
    return dt.strftime("%a, %d %b %Y · %H:%M %Z")

def format_mkt_ts(dt):
    """Compact market data timestamp for inline display, e.g. '16 Apr · 22:32'."""
    if dt is None:
        return ""
    if dt.tzinfo is None:
        dt = pytz.utc.localize(dt).astimezone(LOCAL_TZ)
    else:
        dt = dt.astimezone(LOCAL_TZ)
    return dt.strftime("%-d %b · %H:%M")

# ── Media source directory ────────────────────────────────────────────────────
MEDIA_SOURCES = [
    # General / Business news
    ("Japan Times",         "https://www.japantimes.co.jp/business/",     "🗞️"),
    ("Nikkei Asia",         "https://asia.nikkei.com/Business",           "📊"),
    ("Nikkei.com",          "https://www.nikkei.com/",                    "📰"),
    ("Nikkei Business",     "https://business.nikkei.com/",               "💼"),
    ("Nikkei Xtech",        "https://xtech.nikkei.com/",                  "⚙️"),
    ("Reuters Japan",       "https://www.reuters.com/world/japan/",       "📡"),
    ("NHK World Business",  "https://www3.nhk.or.jp/nhkworld/en/news/business/", "📺"),
    ("Asahi Shimbun",       "https://www.asahi.com/business/",            "🗞️"),
    ("Mainichi Shimbun",    "https://mainichi.jp/english/business/",      "🗞️"),
    ("Sankei Shimbun",      "https://www.sankei.com/economy/",            "🗞️"),
    ("Yahoo Japan Business","https://news.yahoo.co.jp/categories/business","🔎"),
    ("Toyo Keizai",         "https://toyokeizai.net/",                    "📈"),
    ("Diamond Online",      "https://diamond.jp/category/economy",       "💎"),
    # Specialist trade papers
    ("Nikkan Kogyo",        "https://www.nikkan.co.jp/",                  "⚙️"),
    ("Nikkan Jidosha",      "https://www.njd.jp/",                        "🚗"),
    ("Denki Shimbun",       "https://www.denkishimbun.com/",              "⚡"),
    ("Dempa Shimbun",       "https://www.dempa.com/",                     "📻"),
    ("Kagaku Kogyo Nippo",  "https://www.kagakukogyonippo.com/",          "🧪"),
    ("Japan Marine Daily",  "https://www.jmd.co.jp/",                     "🚢"),
    ("Nikkan Kensetsu",     "https://www.constnews.com/",                 "🏗️"),
    ("Nihon Nogyo",         "https://www.agrinews.co.jp/",                "🌾"),
    ("IT Media Business",   "https://www.itmedia.co.jp/business/",       "💻"),
    ("Bloomberg Japan",     "https://www.bloomberg.com/asia",               "📰"),
    ("Japan Industry News", "https://japanindustrynews.com/",             "🏭"),
    ("FACTA",               "https://facta.co.jp/",                        "🔍"),
    # New sources added
    ("Kabutan",             "https://kabutan.jp/news/marketnews/",          "📈"),
    ("Fisco",               "https://web.fisco.jp/",                        "📊"),
    ("Jiji Press",          "https://www.jiji.com/jc/list?g=eco",           "📡"),
    ("JBpress",             "https://jbpress.ismedia.jp/",                  "📝"),
    ("TSE Manebu",          "https://tokyoipo.com/tsemanebu/",              "🏛️"),
    ("President Online",    "https://president.jp/",                        "💼"),
    ("Rakumachi",           "https://www.rakumachi.jp/news/",               "🏘️"),
    ("Zaikai Online",       "https://www.zaikai.jp/",                       "🏢"),
    ("QUICK Money World",   "https://moneyworld.jp/",                       "💰"),
]

# ── CSS ───────────────────────────────────────────────────────────────────────
# Inject Google Fonts via <link> — @import inside dynamically injected <style>
# tags is unreliable in browsers (often silently ignored).
st.markdown(
    '<link href="https://fonts.googleapis.com/css2?family=Spectral:ital,wght@0,400;0,600;0,700;0,800;1,400&family=Noto+Serif+JP:wght@300;400;500;600&display=swap" rel="stylesheet">',
    unsafe_allow_html=True,
)
st.markdown("""
<style>

html, body {
    background-color: #F7F4EF;
    color: #1A1A1A;
}
/* Apply Spectral globally — use !important to override Streamlit/BaseWeb emotion CSS */
*, *::before, *::after {
    font-family: 'Spectral', serif !important;
}
/* Restore monospace for code elements */
code, pre, kbd, samp {
    font-family: monospace !important;
}
/* Restore the icon font. The universal rule above also lands on Streamlit's
   icon spans, and those work by *ligature* — the glyph is chosen by the literal
   word inside the span ("upload", "keyboard_arrow_right"). Force a text face
   onto them and the ligature never forms, so the raw word renders instead:
   the file uploader's button read "uploadUpload". */
span[data-testid="stIconMaterial"], [data-testid*="stIconMaterial"],
[class*="material-symbols"], [class*="material-icons"],
.material-icons, .material-symbols-rounded, .material-symbols-outlined {
    font-family: 'Material Symbols Rounded', 'Material Symbols Outlined',
                 'Material Icons', sans-serif !important;
}
/* Belt and braces on the uploader: this app draws its own labels and emoji, so
   drop the button's icon entirely. That way the button reads "Upload" even if
   the icon font fails to load client-side, which this app cannot control. */
[data-testid="stFileUploader"] button [data-testid="stIconMaterial"],
[data-testid="stFileUploaderDropzone"] [data-testid="stIconMaterial"] {
    display: none !important;
}
/* Streamlit advertises its server-wide 200MB limit here, which is not the
   limit that applies — the vision request caps each image far lower. Hide it
   and state the real one in the caption below the widget. */
/* Streamlit has moved this text between a <small> and a <span> across
   versions, so target the block's secondary line however it is marked up —
   the first child carries the "Drag and drop" prompt and is worth keeping. */
[data-testid="stFileUploaderDropzoneInstructions"] small,
[data-testid="stFileUploaderDropzoneInstructions"] > div > span:last-child,
[data-testid="stFileUploaderDropzoneInstructions"] > div > *:not(:first-child) {
    display: none !important;
}

#MainMenu, footer, header { visibility: hidden; }
.block-container { padding-top: 1rem; padding-bottom: 3rem; max-width: 1060px; }
/* Streamlit's own default vertical rhythm (1rem between every element in a
   vertical block) reads as generous whitespace once a section is doing its
   own tight, custom-CSS layout around it — a lone checkbox or a row of
   collapsed toggles ends up floating in its own visible box of air. Halved
   app-wide; every spot that needs the full rhythm back, or none at all
   (the item-list rows above), already carries its own !important override
   and wins over this un-important default regardless of source order. */
[data-testid="stVerticalBlock"] { gap: 0.5rem; }

/* ── Spacing scale ──────────────────────────────────────────────────────
   The page had grown fifteen section dividers carrying five different
   margins and a hundred-odd one-off paddings between 0.1 and 1rem, so
   nothing on it shared a rhythm: two sections the reader treats as equals
   were 0.5rem apart in one tab and 0.9rem apart in the next. These five
   steps are the vocabulary for anything structural from here on — the
   dividers, section headers and callout boxes below are all expressed in
   them. Component-internal padding (a badge, a chip, a table cell) is left
   alone: it answers to the type inside it, not to the page's rhythm. */
:root {
    --sp-1: 0.25rem;
    --sp-2: 0.5rem;
    --sp-3: 0.75rem;
    --sp-4: 1rem;
    --sp-6: 1.5rem;
}
/* Two dividers, two jobs. Major separates one section of a tab from the
   next; minor separates parts within one section, and is lighter in both
   colour and spacing so the hierarchy is visible rather than implied.
   Both sit modestly below the step you would pick in isolation, because
   the 0.5rem block gap above and below is already part of the gap the
   reader sees: a major rule really separates by 2rem, not by 0.5rem.

   Qualified by the markdown container these are always rendered into, to
   outrank Streamlit's own `<emotion class> hr { margin: 2em 0 }` — which is
   specificity (0,1,1) and beats a bare `.rule-major` (0,1,0). The inline
   styles these classes replaced won that fight for free by being inline, so
   an unqualified class here would have quietly made every divider on the
   page looser than the ones it was tidying up. */
[data-testid="stMarkdownContainer"] hr.rule-major {
    border: 0; border-top: 1px solid #D9D3C8; margin: var(--sp-2) 0;
}
[data-testid="stMarkdownContainer"] hr.rule-minor {
    border: 0; border-top: 1px solid #E8E3DC; margin: var(--sp-1) 0;
}

/* ── Control rows: put the buttons on the line they belong to ───────────
   A Streamlit column holding a bare button, sitting beside one holding a
   labelled input, starts 13px higher than it: the input's column spends
   that height on its label and the button's column has nothing to spend it
   on. Every filter row in the app was landing its buttons above the boxes
   they act on -- Watchlist's "Add", Reg Filings' "Refresh"/"Summarise".
   Bottom-aligning the row fixes it without a magic offset, so it holds at
   any font size the text-size stepper is set to.

   Scoped to rows that carry a widget label at all, which in this app means
   a control row: the row is stretch-aligned by default, so every column is
   as tall as the tallest and short content sits at the top of its own box.
   Bottom-aligning collapses each column to its content and lines the
   controls up on one baseline. A row of equals (all labelled, or none) is
   unaffected either way, and a browser without :has() keeps today's look.

   Note for anyone tightening this further: :not(:has(...)) is not a valid
   selector -- an earlier attempt to exclude labelled columns that way made
   the whole rule invalid, and the browser dropped it silently. */
[data-testid="stHorizontalBlock"]:has([data-testid="stWidgetLabel"]) {
    align-items: flex-end;
}
/* ...except when the columns are forms rather than controls. Two forms side
   by side are cards, and cards line up along their top edge: bottom-aligning
   the Subscribe/Unsubscribe pair dropped the shorter one 28px down the page
   for no reason a reader could see. Stretching makes them equal-height
   instead, which is what a pair of cards should be. Source order does the
   overriding here -- same specificity, later rule wins. */
[data-testid="stHorizontalBlock"]:has([data-testid="stForm"]) {
    align-items: stretch;
}

/* Masthead */
.masthead {
    border-top: 4px solid #1A1A1A; border-bottom: 1px solid #1A1A1A;
    padding: 0.9rem 0 0.6rem 0; margin-bottom: 0.3rem; text-align: center;
}
.masthead-title {
    font-family: 'Spectral', serif; font-size: 2.2rem;
    font-weight: 900; letter-spacing: -0.02em; line-height: 1; color: #1A1A1A;
}
.masthead-sub {
    font-size: 0.68rem; font-weight: 600; letter-spacing: 0.18em;
    text-transform: uppercase; color: #6B6B6B; margin-top: 0.25rem;
}
.masthead-date { font-size: 0.72rem; color: #6B6B6B; margin-top: 0.15rem; }
.dateline-strip {
    background: #1A1A1A; color: #F7F4EF; text-align: center;
    padding: 0.25rem; font-size: 0.64rem; letter-spacing: 0.14em;
    text-transform: uppercase; font-weight: 600; margin-bottom: 0.8rem;
}

/* ── Buttons — Spectral font, 20% smaller, all variants ─────────────────── */
/* Covers old Streamlit class names, data-testid (stable), and emotion cache */
.stButton button,
.stButton > button,
div[data-testid="stButton"] button,
div[data-testid="stButton"] > button,
button[data-testid="baseButton-secondary"],
button[data-testid="baseButton-primary"] {
    font-family: 'Spectral', serif !important;
    font-size: 0.60rem !important;
    padding: 0.22rem 0.56rem !important;
    font-weight: 600 !important;
    height: auto !important;
    min-height: 0 !important;
    line-height: 1.5 !important;
}

/* ── Form elements — Spectral font for consistency ───────────────────────── */
/* Radio button labels (e.g. Next 2 Days / This Week in Earnings tab) */
div[data-testid="stRadio"] label p,
div[data-testid="stRadio"] label span,
div[data-testid="stRadio"] div[role="radiogroup"] label {
    font-family: 'Spectral', serif !important;
    font-size: 0.72rem !important;
}
/* Number inputs, selectbox, text input labels */
div[data-testid="stNumberInput"] label,
div[data-testid="stSelectbox"] label,
div[data-testid="stTextInput"] label,
div[data-testid="stMultiSelect"] label {
    font-family: 'Spectral', serif !important;
    font-size: 0.70rem !important;
}

/* Compact multiselect tags — keep all selected chips on one line */
div[data-baseweb="tag"] {
    height: 1.3rem !important;
    padding: 0 0.35rem !important;
    line-height: 1.3rem !important;
    font-size: 0.60rem !important;
    border-radius: 2px !important;
}
div[data-baseweb="tag"] span { font-size: 0.60rem !important; }
div[data-baseweb="tag"] button { width: 0.85rem !important; height: 0.85rem !important; }

/* Ticker strip */
.ticker-strip {
    background: #1A1A1A; border-radius: 4px; padding: 0.5rem 0.9rem;
    margin-bottom: 0.8rem; display: flex; gap: 1.2rem;
    flex-wrap: wrap; align-items: center;
}
.ticker-item { display: flex; flex-direction: column; min-width: 70px; }
.ticker-label {
    font-size: 0.58rem; font-weight: 700; letter-spacing: 0.1em;
    text-transform: uppercase; color: #888; margin-bottom: 1px;
}
.ticker-price { font-size: 0.85rem; font-weight: 700; color: #F7F4EF; }
.ticker-change-up { font-size: 0.68rem; color: #66BB6A; font-weight: 600; }
.ticker-change-dn { font-size: 0.68rem; color: #EF5350; font-weight: 600; }
.ticker-state { font-size: 0.52rem; color: #555; margin-top: 1px; }
.ticker-divider { width: 1px; background: #333; align-self: stretch; }

/* Section headers */
.section-title {
    font-family: 'Spectral', serif; font-size: 1.1rem; font-weight: 700;
    color: #1A1A1A; border-bottom: 2px solid #1A1A1A;
    padding-bottom: var(--sp-1); margin-bottom: var(--sp-2);
}
.section-subtitle {
    font-size: 0.66rem; font-weight: 600; letter-spacing: 0.12em;
    text-transform: uppercase; color: #9B8B7A; margin-bottom: var(--sp-2);
}

/* Market boxes */
.flow-box {
    background: white; border-radius: 3px; padding: 0.65rem 0.9rem;
    margin-bottom: 0.4rem; border: 1px solid #E8E3DC;
}
.flow-value-up { font-size: 1.3rem; font-weight: 700; color: #2E7D32; }
.flow-value-dn { font-size: 1.3rem; font-weight: 700; color: #C62828; }
.flow-label { font-size: 0.65rem; color: #9B8B7A; margin-top: 0.1rem; }

/* Movers */
.mover-card {
    background: white; border-radius: 3px; padding: 0.45rem 0.65rem;
    margin-bottom: 0.25rem; border-left: 3px solid transparent;
    display: flex; justify-content: space-between; align-items: center;
}
.mover-card.up { border-left-color: #2E7D32; }
.mover-card.dn { border-left-color: #C62828; }
.mover-name { font-size: 0.78rem; font-weight: 600; color: #1A1A1A; }
.mover-sym  { font-size: 0.62rem; color: #9B8B7A; }
.mover-pct-up { font-size: 0.82rem; font-weight: 700; color: #2E7D32; }
.mover-pct-dn { font-size: 0.82rem; font-weight: 700; color: #C62828; }

/* Sentiment */
.sentiment-row {
    display: flex; align-items: center; justify-content: space-between;
    padding: 0.3rem 0; border-bottom: 1px solid #EDE8E0; font-size: 0.78rem;
}
.sentiment-badge {
    font-size: 0.63rem; font-weight: 700; padding: 0.12rem 0.45rem;
    border-radius: 10px; letter-spacing: 0.04em; text-transform: uppercase;
}
.badge-pos { background: #E8F5E9; color: #2E7D32; }
.badge-neg { background: #FFEBEE; color: #C62828; }
.badge-neu { background: #F5F5F5; color: #6B6B6B; }

/* Watchlist */
.watchlist-hit {
    background: #FFF8E1; border-left: 3px solid #F9A825;
    border-radius: 2px; padding: 0.55rem 0.75rem; margin-bottom: 0.35rem;
}

/* Article cards */
.article-card { border-bottom: 1px solid #D9D3C8; padding: 0.7rem 0; }

/* Unified article headline styles — used across all tabs */
.article-title a {
    font-size: 1.0rem; font-weight: 500; color: #1A1A1A;
    text-decoration: none; line-height: 1.5;
}
.article-title a:hover { color: #8B4513; text-decoration: underline; }
/* article-link: By Time / Breaking News use this class — same style */
.article-link {
    display: inline; font-size: 1.0rem; font-weight: 400; color: #1A1A1A;
    text-decoration: none; line-height: 1.5;
}
.article-link:hover { color: #8B4513; text-decoration: underline; }
/* Japanese original title — shown below English translation */
.article-title-jp {
    font-family: 'Noto Serif JP', serif; font-size: 0.88rem;
    color: #9B8B7A; margin-top: 0.12rem; font-weight: 400;
}
/* original-title: By Time / Breaking News use this class — same style */
.original-title {
    font-family: 'Noto Serif JP', serif; font-size: 0.88rem;
    color: #9B8B7A; margin-top: 0.12rem; font-weight: 400;
}
.article-source {
    font-size: 0.72rem; font-weight: 700; letter-spacing: 0.13em;
    text-transform: uppercase; color: #8B4513; margin-bottom: 0.15rem;
}
.article-meta { font-size: 0.72rem; color: #9B8B7A; margin-top: 0.12rem; }
/* Date headers in By Time tab */
.date-group { margin-bottom: 0.5rem; }
.date-header {
    font-family: 'Spectral', serif; font-size: 1.05rem; font-weight: 700;
    color: #1A1A1A; border-bottom: 2px solid #1A1A1A;
    padding-bottom: 0.3rem; margin: 1rem 0 0.5rem 0;
}
/* hv-badge: corp action tag in By Time */
.hv-badge {
    display: inline-block; background: #8B4513; color: white;
    font-size: 0.64rem; font-weight: 700; letter-spacing: 0.07em;
    text-transform: uppercase; padding: 0.08rem 0.35rem;
    border-radius: 2px; margin-left: 0.35rem; vertical-align: middle;
}
.high-value-tag {
    display: inline-block; background: #8B4513; color: white;
    font-size: 0.57rem; font-weight: 700; letter-spacing: 0.07em;
    text-transform: uppercase; padding: 0.08rem 0.35rem;
    border-radius: 2px; margin-left: 0.35rem; vertical-align: middle;
}
/* micro/macro badges — inline after headline */
.badge-micro, .badge-macro {
    display: inline !important; font-size: 0.5rem !important;
    font-weight: 700 !important; letter-spacing: 0.06em !important;
    text-transform: uppercase !important; padding: 0.04rem 0.28rem !important;
    border-radius: 8px !important; margin-left: 0.3rem !important;
    vertical-align: middle !important; white-space: nowrap !important;
}
.badge-micro { background: #EBF5FB !important; color: #1B4F72 !important; border: 1px solid #AED6F1 !important; }
.badge-macro { background: #F2F3F4 !important; color: #5D6D7E !important; border: 1px solid #D5D8DC !important; }
/* Signal direction badges — compact pill style */
.signal-positive, .signal-negative, .signal-mixed, .signal-neutral {
    display: inline; font-size: 0.52rem; font-weight: 700;
    padding: 0.05rem 0.28rem; border-radius: 10px;
    margin-right: 0.25rem; vertical-align: middle;
    letter-spacing: 0.03em; white-space: nowrap;
}
.signal-positive  { background: #E8F5E9; color: #2E7D32; border: 1px solid #A5D6A7; }
.signal-negative  { background: #FFEBEE; color: #C62828; border: 1px solid #FFCDD2; }
.signal-mixed     { background: #FFF3E0; color: #E65100; border: 1px solid #FFCC80; }
.signal-neutral   { background: #F5F5F5; color: #6B6B6B; border: 1px solid #E0E0E0; }
.signal-priority {
    display: inline-block; background: #F9A825; color: #1A1A1A;
    font-size: 0.55rem; font-weight: 900; padding: 0.08rem 0.3rem;
    border-radius: 2px; margin-right: 0.2rem; vertical-align: middle;
    letter-spacing: 0.06em; text-transform: uppercase;
}
.signal-company {
    display: inline-block; background: #E8F4F8; color: #0D47A1;
    font-size: 0.6rem; font-weight: 700; padding: 0.06rem 0.32rem;
    border-radius: 2px; margin-right: 0.25rem; vertical-align: middle;
}
/* The company chip doubles as a link into the Research tab. */
[data-testid="stMarkdownContainer"] a.signal-company {
    color: #0D47A1; text-decoration: none;
}
[data-testid="stMarkdownContainer"] a.signal-company:hover { background: #D6EAF8; }
/* The small magnifier after a company name that opens it in Research. */
[data-testid="stMarkdownContainer"] a.research-jump {
    margin-left: 5px; text-decoration: none; font-size: 0.72rem; opacity: 0.55;
}
[data-testid="stMarkdownContainer"] a.research-jump:hover { opacity: 1; }
.signal-card {
    border-left: 4px solid #D9D3C8;
    padding: 0.55rem 0.6rem 0.45rem;
    margin-bottom: 0.4rem;
    background: #FDFCFB;
    border-radius: 0 3px 3px 0;
}
.signal-card.pos { border-left-color: #2E7D32; }
.signal-card.neg { border-left-color: #C62828; }
.signal-card.mix { border-left-color: #E65100; }
.sector-header {
    font-family: 'Spectral', serif; font-size: 1.45rem; font-weight: 700;
    color: #1A1A1A; border-bottom: 2px solid #1A1A1A;
    padding-bottom: 0.3rem; margin-bottom: 0.15rem;
}
.sector-count {
    font-size: 0.75rem; font-weight: 600; letter-spacing: 0.11em;
    text-transform: uppercase; color: #9B8B7A; margin-bottom: 0.75rem;
}

/* Media source grid */
.media-grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(140px, 1fr));
    gap: 0.5rem;
    margin-top: 0.5rem;
}
.media-card {
    background: white; border: 1px solid #E8E3DC; border-radius: 4px;
    padding: 0.55rem 0.7rem; text-decoration: none;
    display: flex; align-items: center; gap: 0.4rem;
    transition: border-color 0.15s, background 0.15s;
}
.media-card:hover { border-color: #8B4513; background: #FFF8F5; }
/* Streamlit's own markdown link style outranks the bare class and underlined
   every card; these are tiles, not inline links. */
[data-testid="stMarkdownContainer"] a.media-card { text-decoration: none; color: #1A1A1A; }
.media-icon { font-size: 0.9rem; flex-shrink: 0; }
.media-name {
    font-size: 0.72rem; font-weight: 600; color: #1A1A1A;
    line-height: 1.2; word-break: break-word;
}

/* Tabs — scrollable, compact, no wrap */

.stTabs [data-baseweb="tab-list"] {
    background: transparent;
    gap: 0.2rem;
    border-bottom: 2px solid #1A1A1A;
    overflow-x: auto !important;
    flex-wrap: nowrap !important;
    scrollbar-width: thin;
    scrollbar-color: #8B4513 #EDE8E0;
    padding-bottom: 2px;
    -webkit-overflow-scrolling: touch;
}
.stTabs [data-baseweb="tab-list"]::-webkit-scrollbar {
    height: 3px;
}
.stTabs [data-baseweb="tab-list"]::-webkit-scrollbar-thumb {
    background: #8B4513; border-radius: 2px;
}
.stTabs [data-baseweb="tab"] {
    background: #EDE8E0; border-radius: 3px 3px 0 0;
    font-size: 0.62rem; font-weight: 600; padding: 0.28rem 0.45rem;
    color: #6B6B6B; border: none;
    white-space: nowrap !important;
    flex-shrink: 0 !important;
}
.stTabs [aria-selected="true"] {
    background: #1A1A1A !important; color: #F7F4EF !important;
}

/* Info box */
.info-box {
    background: #EDE8E0; border-radius: 3px; padding: var(--sp-2) var(--sp-3);
    font-size: 0.76rem; color: #6B6B6B; margin-bottom: var(--sp-2);
}

/* Empty state. Roomy on purpose — it is the whole content of the panel when
   it shows, so it is centred in space rather than squeezed against the
   section above it. */
.empty-state {
    font-family: 'Spectral', serif; font-size: 0.95rem;
    color: #6B6B6B; text-align: center; padding: var(--sp-6) var(--sp-4);
    line-height: 1.7;
}

/* Instrument cards (Markets tab). auto-fit, not auto-fill: with only the
   Nikkei and TOPIX cards, auto-fill kept an empty third track open and the
   pair sat in two-thirds of the row, out of line with the full-width rows of
   sub-index and FX cards below. auto-fit collapses the empty track. */
.instrument-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 0.5rem;
    margin-bottom: 0.3rem;
}
.instrument-card {
    background: white; border: 1px solid #E8E3DC; border-radius: 4px;
    padding: 0.6rem 0.75rem; position: relative;
}
.instrument-card.unavailable { opacity: 0.5; }
.inst-header {
    display: flex; justify-content: space-between; align-items: baseline;
    margin-bottom: 0.15rem;
}
.inst-label {
    font-size: 0.68rem; font-weight: 700; letter-spacing: 0.08em;
    text-transform: uppercase; color: #8B4513;
}
.inst-state {
    font-size: 0.55rem; color: #AAAAAA; font-weight: 400;
}
.inst-price-row {
    display: flex; align-items: baseline; gap: 0.4rem;
    margin-bottom: 0.35rem;
}
.inst-price {
    font-size: 1.15rem; font-weight: 700; color: #1A1A1A;
    font-family: 'Spectral', serif;
}
.inst-change {
    font-size: 0.72rem; font-weight: 600;
}
/* One column per period, however many are shown: a fixed repeat(6) left an
   empty sixth column once the card settled on five periods. */
.ret-grid {
    display: grid; grid-auto-flow: column; grid-auto-columns: 1fr;
    gap: 0.15rem; border-top: 1px solid #EDE8E0; padding-top: 0.3rem;
}
.ret-cell { text-align: center; }
.ret-period {
    font-size: 0.5rem; font-weight: 700; letter-spacing: 0.05em;
    text-transform: uppercase; color: #AAAAAA; margin-bottom: 0.05rem;
}
.ret-value { font-size: 0.62rem; font-weight: 600; }

/* Refresh progress. It takes over the "News: … · N articles" line at the
   left of the toolbar rather than stacking under the Refresh button: content
   added under the button made its column taller, and with the row centred
   vertically that pushed the button up out of line with its neighbours. */
.refresh-status {
    display: flex; align-items: center; gap: 0.5rem;
    font-size: 0.72rem; color: #8B4513; letter-spacing: 0.02em;
}
.refresh-status .rs-step { color: #9B8B7A; }
.refresh-spinner {
    width: 0.8rem; height: 0.8rem; flex: 0 0 auto;
    border: 2px solid #E8DFD3; border-top-color: #8B4513; border-radius: 50%;
    animation: refresh-spin 0.8s linear infinite;
}
@keyframes refresh-spin { to { transform: rotate(360deg); } }

/* AI Summary panel */
.ai-summary {
    background: #FDFAF7; border: 1px solid #D9D3C8; border-left: 4px solid #8B4513;
    border-radius: 4px; padding: 1.2rem 1.4rem; margin: 0.6rem 0 1rem 0;
    font-size: 1.0rem; line-height: 1.8; color: #1A1A1A;
}
.ai-h2 {
    font-family: 'Spectral', serif;
    font-size: 0.78rem; font-weight: 800; letter-spacing: 0.08em;
    text-transform: uppercase; color: #8B4513; margin: 1.2rem 0 0.4rem 0;
    border-bottom: 2px solid #EDE8E0; padding-bottom: 0.2rem;
}
.ai-h2:first-child { margin-top: 0; }
.ai-h3 {
    font-size: 0.8rem; font-weight: 700; letter-spacing: 0.02em;
    color: #5C4033; margin: 0.7rem 0 0.1rem 0;
}
.ai-summary ul { margin: 0.4rem 0 0.6rem 1.2rem; padding: 0; }
.ai-summary li { margin-bottom: 0.55rem; font-size: 1.0rem; line-height: 1.75; }
.ai-summary li strong, .ai-summary strong { font-weight: 700; color: #1A1A1A; }
a.summary-link {
    display: inline-block !important; margin-left: 0.3rem;
    background: #8B4513 !important; color: #FFF !important;
    font-size: 0.68rem !important; font-family: 'Spectral', serif !important;
    font-weight: 700 !important; letter-spacing: 0.06em !important;
    text-transform: uppercase !important;
    padding: 0.08rem 0.4rem !important; border-radius: 3px !important;
    text-decoration: none !important; vertical-align: middle !important;
    line-height: 1.6 !important; white-space: nowrap !important;
}
a.summary-link:hover { background: #5C2E00 !important; }
.ai-summary a.summary-link:hover { background: #5C2E00; }
.summary-source-text {
    display: inline-block; background: #6B6B6B; color: white;
    font-size: 0.62rem; font-weight: 700; letter-spacing: 0.07em;
    text-transform: uppercase; padding: 0.1rem 0.45rem;
    border-radius: 3px; margin-left: 0.3rem; vertical-align: middle;
}
.ai-summary p { margin: 0.5rem 0; font-size: 1.0rem; line-height: 1.8; }
.ai-summary .intro-block {
    background: #F5F0EA; border-radius: 3px; padding: 0.6rem 0.9rem;
    margin-bottom: 0.8rem; font-size: 1.0rem; line-height: 1.8;
}

/* In-Brief panel — newspaper-sidebar list of notable-but-not-headlined items */
.in-brief-panel {
    background: #FBF7F1; border-left: 3px solid #C9A87C;
    padding: 0.65rem 0.9rem 0.75rem 0.95rem; margin: 0.4rem 0 0.8rem 0;
    border-radius: 2px;
}
.in-brief-title {
    font-size: 0.72rem; font-weight: 700; letter-spacing: 0.06em;
    text-transform: uppercase; color: #5C4033; margin-bottom: 0.5rem;
}
.in-brief-grid {
    display: grid; grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 0.45rem 1.2rem;
}
.in-brief-section-title {
    font-size: 0.68rem; font-weight: 700; letter-spacing: 0.04em;
    color: #4A3528; margin-bottom: 0.25rem;
}
.in-brief-list {
    list-style: none; margin: 0; padding: 0;
}
.in-brief-list li {
    margin: 0 0 0.4rem 0; padding: 0; font-size: 0.82rem; line-height: 1.35;
}
.in-brief-list li a {
    color: #1A1A1A; text-decoration: none; font-weight: 500;
}
.in-brief-list li a:hover { text-decoration: underline; }
.in-brief-meta {
    font-size: 0.66rem; color: #8B7B6A; margin-top: 0.1rem;
    letter-spacing: 0.02em;
}
@media (max-width: 600px) {
    .in-brief-grid { grid-template-columns: 1fr; }
}

/* Filings table */
.filings-table {
    width: 100%; border-collapse: collapse; font-size: 0.82rem;
    background: white; border: 1px solid #E8E3DC;
}
.filings-table th {
    background: #F5F0EA; text-align: left; padding: 0.45rem 0.6rem;
    font-size: 0.65rem; font-weight: 700; letter-spacing: 0.07em;
    text-transform: uppercase; color: #5C4033; border-bottom: 2px solid #D9D3C8;
    white-space: nowrap;
}
.filings-table td {
    padding: 0.4rem 0.6rem; border-bottom: 1px solid #EDE8E0;
    vertical-align: top; line-height: 1.4;
}
.filings-table tr:hover td { background: #FDFAF7; }

/* Research tab */
.research-date {
    font-size: 0.68rem; color: #9B8B7A; white-space: nowrap; padding-top: 0.2rem;
}
.research-type-badge {
    display: inline-block; font-size: 0.56rem; font-weight: 700;
    padding: 0.05rem 0.35rem; border-radius: 9px; letter-spacing: 0.02em;
    white-space: nowrap;
}
/* Small outlined chip for in-list links. The app-wide a.summary-link is a
   solid brown block built for prose callouts — far too heavy when every
   row in a long document list carries one. */
a.research-link {
    display: inline-block; font-size: 0.6rem; font-weight: 700;
    letter-spacing: 0.04em; text-transform: uppercase; white-space: nowrap;
    color: #8B4513 !important; text-decoration: none !important;
    border: 1px solid #E0D5C5; border-radius: 3px;
    padding: 0.05rem 0.35rem; background: #FAF8F5;
}
a.research-link:hover { background: #F0EDE8; }
.research-type-edinet  { background: #F0EDE8; color: #8B4513; border: 1px solid #E0D5C5; }
.research-type-tdnet   { background: #EBF5FB; color: #1B4F72; border: 1px solid #AED6F1; }
.research-type-custom  { background: #F1F8E9; color: #33691E; border: 1px solid #C5E1A5; }
.research-title { font-size: 0.76rem; line-height: 1.3; padding-top: 0.05rem; }
.research-col-header {
    font-size: 0.62rem; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase;
    color: #9B8B7A;
}
.research-no-doc { font-size: 0.65rem; color: #B0A798; }
/* Item rows use their own flexbox (not st.columns' data-testid=stHorizontalBlock,
   which fully stacks each column to 100% width below Streamlit's internal
   mobile breakpoint — with 4 columns that meant 4 full-width lines per item).
   flex-wrap here is deliberate and self-contained: date/badge stay inline,
   title wraps onto its own line only when the row is too narrow to fit it. */
/* One item = one block of flowing text (date, type badge, title as inline
   spans) with the action buttons floated to its right. Deliberately NOT a
   flex row: as a flex item the title's height gets measured against its
   max-content width, so a title that really needs three lines at the
   column's true width resolves to a two-line box and its last line spills
   into the row below. Inline text flowing around a float has no such
   measurement step, and it also reads better — the title wraps *under* the
   buttons once it passes them instead of being boxed beside them. */
.research-item-row { display: block; }
.research-item-header-row {
    border-bottom: 2px solid #D9D3C8; padding-bottom: 0.25rem; margin-bottom: 0.1rem;
}
.research-item-row .research-date,
.research-item-row .research-type-badge,
.research-item-row .research-title {
    display: inline; padding-top: 0;
}
.research-item-row .research-type-badge { display: inline-block; vertical-align: baseline; }

/* The actions are taken out of flow and pinned to the row's top-right, with
   the title reserving a matching right-hand gutter. That is deliberate:
   while the actions are in flow, Streamlit's own block sizing resolves the
   row shorter than its content (a three-line title renders ~10px past its
   own row box, so the separator gets drawn through the last line of text).
   Out of flow, the row's height depends only on the title block, which
   measures correctly — and the buttons still land exactly where they should,
   at the end of the title. min-height keeps a one-line title's row tall
   enough to contain the buttons. */
[class*="st-key-research_item_row_"] {
    position: relative; min-height: 1.55rem;
    padding: 0.18rem 0; border-bottom: 1px solid #F2EDE6;
    flex: 0 0 auto !important;
}
[class*="st-key-research_item_row_"] > div:first-child {
    position: absolute; top: 0.16rem; right: 0; width: auto !important;
    display: flex !important; flex-flow: row nowrap; align-items: center; gap: 0.25rem;
    /* Positioned siblings paint in DOM order when both have z-index:auto, and
       a Streamlit release since this was written started giving its own
       .stElementContainer wrapper `position: relative` by default — which
       makes the title (the *next* sibling, added after this one) win that
       order and paint over these buttons. Invisibly: the title's own text
       doesn't reach this corner, but its element box spans the full row width
       and swallows every click aimed here regardless. z-index settles the
       stacking outright so a future Streamlit default can't silently do this
       again to a sibling that never had position:relative in its own right. */
    z-index: 2;
}
[class*="st-key-research_item_actions_"] {
    display: flex !important; flex-flow: row nowrap; align-items: center;
    gap: 0.25rem; width: auto !important; min-width: 0 !important;
}
[class*="st-key-research_item_actions_"] .stElementContainer { width: auto !important; }
/* Right gutter reserved for the pinned actions. Sized for the widest group
   the row can show (an open-link chip plus a delete button); the JP/EN pair
   and the save-icon pair both fit inside it. position:static is the other
   half of the z-index fix above: this div has no reason to be a positioned
   element at all, and taking that away is what stops it from ever being able
   to out-stack an absolutely positioned sibling again. */
[class*="st-key-research_item_row_"] > .stElementContainer {
    padding-right: 5.4rem; position: static !important;
}
/* Streamlit wraps markdown in its own display:flex div; nested inside a
   sized box that makes the text block a flex item measured at its
   max-content width. Forcing plain blocks makes height follow the wrapped
   content. Scoped with ">" so it only hits the title — the link chips
   inside the pinned actions must stay auto-width. */
[class*="st-key-research_item_row_"] > .stElementContainer .stMarkdown,
[class*="st-key-research_item_row_"] > .stElementContainer .stMarkdown > div,
[class*="st-key-research_scan_item_"] > .stElementContainer .stMarkdown,
[class*="st-key-research_scan_item_"] > .stElementContainer .stMarkdown > div {
    display: block !important; width: 100% !important;
}
/* Streamlit's markdown container carries margin-bottom:-1rem to cancel the
   1rem margin a markdown <p> would add. This tab's rows render a <div>
   instead, which has no such margin — so the negative one is left
   uncancelled and the container reports 16px shorter than the content it
   holds, drawing each row's separator through the last line of its title.
   Scoped with ">" to the raw-HTML slots only — item titles, and the column
   and group headers that sit directly in the list containers. The action
   chips beside a title are real markdown <p> content, so their negative
   margin is doing its proper job and zeroing it there would make every row
   1rem taller. */
[class*="st-key-research_item_row_"] > .stElementContainer [data-testid="stMarkdownContainer"],
[class*="st-key-research_scan_item_"] > .stElementContainer [data-testid="stMarkdownContainer"],
[class*="st-key-research_items_list"] > .stElementContainer [data-testid="stMarkdownContainer"],
[class*="st-key-research_scan_results"] > .stElementContainer [data-testid="stMarkdownContainer"] {
    margin-bottom: 0 !important;
}
[class*="st-key-research_item_row_"] .stButton button,
[class*="st-key-research_item_row_"] .stDownloadButton button {
    font-size: 0.6rem !important; padding: 0.03rem 0.4rem !important;
    min-height: 1.3rem !important; height: 1.3rem !important;
    line-height: 1.1 !important; white-space: nowrap;
}
/* Streamlit's own inter-element gap on a vertical block would add a second
   source of vertical rhythm on top of each row's padding — zero it out and
   let the rows themselves do the spacing. */
[class*="st-key-research_items_list"],
[class*="st-key-research_scan_results"] { gap: 0 !important; }
/* The list's sort / filter / show controls: labels and boxes a size down. */
[class*="st-key-research_filter_row"] [data-testid="stWidgetLabel"] p,
[class*="st-key-research_filter_row"] label p { font-size: 0.7rem !important; }
[class*="st-key-research_filter_row"] [data-baseweb="select"] > div { min-height: 2rem !important;
    height: auto !important; padding-top: 0 !important; padding-bottom: 0 !important; }
[class*="st-key-research_filter_row"] [data-baseweb="select"] div { font-size: 0.74rem !important; }
/* Smaller filter-pill text in the type multiselect */
[class*="st-key-research_filter_row"] [data-baseweb="tag"] {
    font-size: 0.68rem !important; padding: 0.05rem 0.4rem !important; height: 1.5rem !important;
}
[class*="st-key-research_filter_row"] [data-baseweb="tag"] span {
    font-size: 0.68rem !important;
}
/* Section toggles — plain-character arrows instead of st.expander's built-in
   icon font (which silently shows raw ligature text like "keyboard_arrow_right"
   if that external font fails to load), styled to read like a collapsible
   section header rather than a generic centered button. */
[class*="st-key-research_section_toggle"] button {
    text-align: left !important; justify-content: flex-start !important;
    min-height: 1.9rem !important; padding: 0.1rem 0.7rem !important;
}
[class*="st-key-research_section_toggle"] button p { font-size: 0.82rem !important; }
[class*="st-key-research_section_toggle"] { margin-bottom: -0.45rem; }
/* Streamlit now wraps the label in a full-width flex <div> of its own that
   centres it, so left-aligning the button alone no longer moved the text. */
[class*="st-key-research_section_toggle"] button > div {
    justify-content: flex-start !important;
}
/* IR-scan results — grouped candidate list */
/* ── Forecast / consensus / valuation panel (Research tab) ───────────── */
/* Capped rather than full-bleed: six numbers spread over 1800px of a desktop
   is not a table anyone reads across. */
.fc-tablewrap { overflow-x: auto; border: 1px solid #D9D3C8; border-radius: 5px;
                background: #FDFAF7; margin-top: 0.4rem; max-width: 1180px; }
.fc-table { display: grid; min-width: 340px; font-size: 0.76rem;
            grid-template-columns: minmax(88px, 1.1fr)
                                   repeat(var(--fc-cols, 2), minmax(84px, 1fr)); }
.fc-cell { padding: 3px 7px; text-align: right; border-bottom: 1px solid #E8E3DC;
           font-variant-numeric: tabular-nums; white-space: nowrap; }
/* nowrap above keeps a figure and its source marker on one line: on a phone
   "48,036.7" used to wrap its superscript "A" onto a line of its own. The
   table already scrolls sideways under the pinned metric column. */
.fc-h { font-size: 0.62rem; letter-spacing: 0.04em; text-transform: uppercase;
        color: #9B8B7A; font-weight: 600; background: #F0EDE8;
        border-bottom: 1px solid #D9D3C8; white-space: nowrap; }
/* The metric name stays put while the years scroll past it. Without this a
   phone shows a column of numbers with no way to tell which row is which. */
.fc-metric { text-align: left; font-weight: 600; color: #1A1A1A; white-space: nowrap;
             position: sticky; left: 0; z-index: 2; background: #FDFAF7;
             box-shadow: 1px 0 0 #E8E3DC; }
.fc-h.fc-metric { background: #F0EDE8; z-index: 3; box-shadow: 1px 0 0 #D9D3C8; }
.fc-span2 { grid-row: span 2; display: flex; align-items: flex-end; }
/* The fiscal year once, spanning its own columns, centred over them, with the
   same rule carried down the body so the year boundaries stay visible. */
.fc-yhead, .fc-ystart { border-left: 1px solid #E0DAD1; }
.fc-yhead { text-align: center; }
.fc-sub { font-size: 0.58rem; letter-spacing: 0.03em; }
.fc-grp { color: #8B4513; font-size: 0.66rem; }
.fc-num { font-family: monospace; }
.fc-cons { background: #F4EADC; }
/* Reported, not forecast — set apart so the eye does not read it as another
   estimate sitting next to two of them. */
.fc-actual { color: #5C4033; }
.fc-h.fc-actual-h { color: #5C4033; }
.fc-na { color: #B0A798; }
/* Implied 2H — arithmetic on two filed figures, not a third filed figure.
   Tinted a shade off both the reported and the street columns so the eye can
   see at a glance which number in the row is the derived one. */
.fc-derived { background: #EAF0F5; color: #3D5266; }
.fc-h.fc-derived { color: #7A6A57; }
/* nowrap: "+10.4%" was breaking between the number and the sign on a phone. */
.fc-delta { font-family: monospace; font-size: 0.64rem; font-weight: 700;
            margin-left: 0.3em; white-space: nowrap; }
.fc-delta.u { color: #2E7D32; }
.fc-delta.d { color: #C62828; }
.fc-src { font-family: monospace; font-size: 0.56rem; vertical-align: super;
          margin-left: 0.18em; font-weight: 700; cursor: default; }
.fc-src-a { color: #9B8B7A; }
.fc-src-s { color: #E65100; }
.fc-src-t { color: #8B4513; }
.fc-src-d { color: #1B4F72; }
/* Parent-company-only (単体) — flagged in the same red as a warning, because a
   holding company's standalone ordinary profit sitting in a consolidated
   column is a wrong number, not a footnote. */
.fc-src-p { color: #C62828; }
/* "n/c" — a street cell whose estimate is not measuring the filed line beside
   it. Deliberately not styled as a missing value: the number exists, it just
   cannot be put on this row. */
.fc-nc { color: #9B8B7A; font-style: italic; cursor: default; }
/* Derived ratio rows, below the ¥bn flows. The rule above the group is what
   stops a percentage being read as another money line; the rows themselves
   stay quieter than the figures they are computed from. */
.fc-rgroup { border-top: 1px solid #D9D3C8; background: #F7F4EF;
             color: #8B4513; font-size: 0.62rem; letter-spacing: 0.06em;
             text-transform: uppercase; font-weight: 700; }
.fc-rrow { color: #6E5E4C; }
/* One table, quarters and years. A money line carries the rule above it;
   its margin / YoY / QoQ lines sit tight underneath in a smaller face with no
   rules between, so each metric reads as one block. */
.fc-mrow { border-bottom: 0; border-top: 1px solid #E3DDD3; }
.fc-subrow, .fc-sub-cell { border-bottom: 0; padding-top: 0; padding-bottom: 1px;
                           font-size: 0.66rem; }
.fc-metric.fc-subrow { font-weight: 400; padding-left: 16px; color: #9B8B7A;
                       font-size: 0.62rem; letter-spacing: 0.02em; }
.fc-margin { color: #1B4F72; font-style: italic; }
.fc-metric.fc-margin { color: #1B4F72; }
.fc-pos { color: #2E7D32; }
.fc-neg { color: #C62828; }
/* The year to date under a 2Q / 3Q figure: same cell, quieter line. */
.fc-ytd { font-size: 0.6rem; color: #9B8B7A; line-height: 1.15; margin-top: 1px; }
.fc-ytd small { font-size: 0.5rem; letter-spacing: 0.04em; }
/* Chips (beat/miss, guidance revision, street vs guidance) on a line of their
   own under the figure: beside it they ran into the next column. */
.fc-num .fc-delta { display: block; margin-left: 0; line-height: 1.15; }
/* Quarter headers lighter than the annual ones; a dashed rule where a year's
   quarters give way to its annual columns. */
.fc-h.fc-qh { color: #B3A390; }
/* A / E after a quarter label: reported or estimate, at a glance. */
.fc-ae { margin-left: 1px; font-weight: 800; color: #5C4033; }
.fc-qh.fc-cons .fc-ae { color: #A0522D; }
.fc-annstart { border-left: 1px dashed #D9D3C8; }
/* ── Forward view card ──────────────────────────────────────────────────
   Three columns (next result / this year / valuation), one big figure each,
   two or three quiet lines under it, and the flags beneath as chips that open
   to the sentence behind them. */
.fv-card { border: 1px solid #E3DDD3; border-radius: 6px; background: #FFFDFA;
           padding: 10px 14px 8px; margin: 0.3rem 0 0.6rem; max-width: 1180px; }
.fv-grid { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 6px 22px; }
.fv-col { min-width: 0; }
.fv-k { font-size: 0.6rem; letter-spacing: 0.07em; text-transform: uppercase; color: #9B8B7A;
        font-weight: 600; }
.fv-v { font-size: 1.02rem; font-weight: 600; color: #2B2420; margin: 1px 0 3px;
        font-variant-numeric: tabular-nums; }
.fv-s { font-size: 0.72rem; color: #5A5044; line-height: 1.45; }
/* The lines under each headline figure are a bulleted list. Streamlit's own
   markdown styles size and indent every li, so this is spelled out in full. */
.fv-card ul.fv-ul { margin: 0; padding: 0 0 0 1.05em; list-style: disc outside; }
.fv-card ul.fv-ul li.fv-s { font-size: 0.72rem; margin: 0 0 1px; padding: 0; }
.fv-card ul.fv-ul li.fv-s::marker { color: #B8A898; }
.fv-muted, .fv-s.fv-muted { color: #A89A8A; font-style: italic; }
/* The table's view controls (quarters, margins, past estimates) on one
   short line, the radio's own label inline with its options. */
.st-key-fc_view_row [data-testid="stHorizontalBlock"] { align-items: center; gap: 0.8rem; }
.st-key-fc_view_row [data-testid="stRadio"] { display: flex; flex-direction: row;
                                              align-items: center; gap: 0.6rem; }
.st-key-fc_view_row [data-testid="stRadio"] [data-testid="stWidgetLabel"] { margin: 0; min-height: 0;
    flex-shrink: 0; white-space: nowrap; }
.st-key-fc_view_row [data-testid="stRadio"] [data-testid="stWidgetLabel"] p { white-space: nowrap; }
.st-key-fc_view_row p { font-size: 0.7rem !important; }
.st-key-fc_view_row [role="radiogroup"] { gap: 0.2rem 0.8rem; }
.st-key-fc_view_row [data-testid="stCheckbox"] label { min-height: 0; }
.st-key-fc_view_row { margin-bottom: -0.4rem; }
/* The Edit tabs: smaller tab labels, widget labels and inputs, so a form
   reads as a form rather than a page of large controls. */
.st-key-research_edit_tabs [role="tab"] p { font-size: 0.76rem !important; }
.st-key-research_edit_tabs [role="tab"] { padding: 0.15rem 0.55rem !important; height: auto !important; }
.st-key-research_edit_tabs [data-testid="stWidgetLabel"] p,
.st-key-research_edit_tabs label p { font-size: 0.72rem !important; }
.st-key-research_edit_tabs [data-baseweb="select"] > div,
.st-key-research_edit_tabs [data-baseweb="input"] { min-height: 2rem !important; }
.st-key-research_edit_tabs input, .st-key-research_edit_tabs [data-baseweb="select"] div
    { font-size: 0.76rem !important; }
.st-key-research_edit_tabs [data-baseweb="select"] > div { padding-top: 0 !important; padding-bottom: 0 !important; }
.st-key-research_edit_tabs [data-testid="stVerticalBlock"] { gap: 0.55rem; }
.st-key-research_edit_tabs .stButton button,
.st-key-research_edit_tabs [data-testid="stFormSubmitButton"] button { min-height: 1.9rem; padding: 0.1rem 0.8rem; }
.st-key-research_edit_tabs .stButton button p,
.st-key-research_edit_tabs [data-testid="stFormSubmitButton"] button p { font-size: 0.76rem !important; }
.st-key-research_edit_tabs .fc-note { margin: 4px 0; padding: 4px 9px; font-size: 0.68rem; }
/* Results notes: the form tight, the earlier notes as one-line folds. */
[class*="st-key-research_notes_"] [data-testid="stWidgetLabel"] p { font-size: 0.72rem !important; }
[class*="st-key-research_notes_"] textarea { font-size: 0.78rem !important; line-height: 1.45; }
[class*="st-key-research_notes_"] [data-baseweb="select"] > div,
[class*="st-key-research_notes_"] [data-baseweb="input"] { min-height: 2rem !important; }
[class*="st-key-research_notes_"] .stButton button { min-height: 1.9rem; padding: 0.1rem 0.8rem; }
[class*="st-key-research_notes_"] .stButton button p { font-size: 0.76rem !important; }
.rn-list { display: flex; flex-direction: column; gap: 3px; max-width: 1180px; margin-top: 2px; }
.rn-item { font-size: 0.72rem; border: 1px solid #E6DFD4; border-radius: 5px;
           background: #FFFDFA; padding: 3px 9px; color: #4A4036; }
.rn-item summary { cursor: pointer; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.rn-item[open] summary { white-space: normal; }
.rn-date { color: #9B8B7A; font-size: 0.66rem; margin: 0 4px; }
.rn-body { white-space: pre-wrap; line-height: 1.5; margin-top: 3px; }
.fv-flag .rn-body { color: #4A4036; }
[data-testid="stMarkdownContainer"]:has(> .rn-list) { margin-bottom: 0 !important; }
/* Balance sheet & cash flow: a compact ruled table inside an open chip. */
.bs-wrap[open] { background: #FFFDFA; padding: 4px 10px 6px; }
.bs-table { border-collapse: collapse; font-size: 0.7rem; margin: 4px 0 2px;
            font-variant-numeric: tabular-nums; width: auto; min-width: 420px; }
.bs-table th, .bs-table td { padding: 1px 10px 1px 6px; border: 0; border-bottom: 1px solid #EFEAE2;
                             text-align: right; white-space: nowrap; line-height: 1.35; }
.bs-table tr > th:first-child { text-align: left; font-weight: 500; color: #3D3529; padding-left: 0; }
.bs-table tr:first-child th { font-size: 0.6rem; letter-spacing: 0.05em; text-transform: uppercase;
                              color: #9B8B7A; font-weight: 600; border-bottom: 1px solid #D9D3C8; }
.bs-table tr.bs-grp td { text-align: left; font-size: 0.58rem; letter-spacing: 0.07em;
                         text-transform: uppercase; color: #8B4513; font-weight: 700;
                         padding: 4px 0 1px; border-bottom: 1px solid #E3DDD3; }
.bs-table { margin: 4px 0 0 !important; }
.fc-chip .bs-scroll { overflow-x: auto; padding: 0; }
@media (max-width: 640px) { .bs-table { min-width: 0; } .bs-table th, .bs-table td { padding-right: 6px; } }
.bs-wrap .bs-foot { padding: 3px 0 0; }
/* Raw-HTML blocks in a markdown container inherit Streamlit's -1rem bottom
   margin (meant to cancel a trailing <p>); with no <p> to cancel, the next
   element rides up over them — it clipped the second row of chips and hid
   the chart titles behind the charts. Zeroed for each such block. */
[data-testid="stMarkdownContainer"]:has(> .fc-chips),
[data-testid="stMarkdownContainer"]:has(> .bs-wrap),
[data-testid="stMarkdownContainer"]:has(> .fv-card),
[data-testid="stMarkdownContainer"]:has(> .fv-ch) { margin-bottom: 0 !important; }
.bs-src { font-size: 0.5rem; font-weight: 700; margin-left: 1px; cursor: help; }
.bs-y { color: #E65100; } .bs-t { color: #8B4513; } .bs-f { color: #1B4F72; }
.bs-foot { font-size: 0.6rem; color: #9B8B7A; line-height: 1.4; margin-top: 2px; }
.fv-ch { font-size: 0.64rem; color: #8B7B6A; letter-spacing: 0.02em; margin: 2px 0 0; }
.fv-flags, .fc-chips { display: flex; flex-wrap: wrap; gap: 4px; margin-top: 6px; max-width: 1180px; }
.fv-flag, .fc-chip { font-size: 0.66rem; border-radius: 10px; padding: 1px 8px; line-height: 1.5;
                     background: #F4F0EA; color: #4A4036; border: 1px solid #E6DFD4; }
.fc-chip summary b, .fv-flag summary b { font-weight: 600; color: #3D3529; }
.fv-flag summary, .fc-chip summary { cursor: pointer; list-style: none; white-space: nowrap; }
.fv-flag summary::-webkit-details-marker, .fc-chip summary::-webkit-details-marker { display: none; }
.fv-flag[open], .fc-chip[open] { border-radius: 8px; flex-basis: 100%; }
.fv-flag div, .fc-chip div { padding: 4px 0 3px; line-height: 1.5; color: #5A5044; white-space: normal; }
.fv-good { background: #EEF6EF; border-color: #CFE5D2; color: #24622F; }
.fv-bad  { background: #FBEDEC; border-color: #F0CFCB; color: #8E2A20; }
.fv-warn { background: #FDF3E4; border-color: #F1DDBA; color: #7A4A12; }
.fv-info { background: #F1F3F6; border-color: #DCE2EA; color: #34495E; }
.fv-oo { color: #B26A00; cursor: default; }
.fc-more { background: #FFFDFA; }
.fc-more[open] { background: #FFFDFA; }
.fc-more .fc-vgrid { margin-top: 4px; }
/* The "ex one-offs" line: same weight as the other sub-lines, amber label. */
.fc-metric.fc-exoo { color: #B26A00; }
.fc-metric.fc-adj { font-weight: 600; }
.fc-bubble { cursor: default; border-bottom: 1px dotted #B26A00; white-space: nowrap; }
/* Hover notes in the forecast table. The table's title= attributes are
   rewritten to data-tip= when it is built: the browser's native tooltip only
   appears after holding still for a second or more, so all a reader saw was
   the "?" (help) cursor. This one opens at once, with a plain pointer (no "?"), under the thing hovered,
   leftwards from its right edge (cells are right-aligned), rightwards in the
   first two columns (.fc-tl) where leftwards would run under the pinned
   metric column. */
.fc-table [data-tip]:not(.fc-metric) { position: relative; cursor: default; }
.fc-table [data-tip]:not(.fc-metric):hover::after {
    content: attr(data-tip); position: absolute; top: calc(100% + 3px); right: 0;
    z-index: 30; width: max-content; max-width: 300px; white-space: pre-line;
    background: #2B2420; color: #FDFAF7; text-align: left; text-transform: none;
    font: 400 0.7rem/1.45 -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    letter-spacing: 0; padding: 6px 9px; border-radius: 4px; pointer-events: none;
    box-shadow: 0 2px 8px rgba(0, 0, 0, 0.18); }
.fc-table .fc-tl[data-tip]:hover::after,
.fc-table .fc-tl [data-tip]:hover::after { left: 0; right: auto; }
.fc-pastest { color: #A0522D; }
/* Notes are explanations, not findings: smaller and quieter than before. */
.fc-note { font-size: 0.68rem !important; color: #9B8B7A; border-left: 0 !important;
           background: transparent !important; padding: 2px 0 !important; margin: 4px 0 !important; }
.fc-note.fc-warn { border-left: 3px solid #E65100 !important; background: #FDF4EE !important;
                   padding: 6px 10px !important; color: #7A4A22; }
@media (max-width: 640px) { .fv-grid { grid-template-columns: 1fr; } }
/* Section heading inside the forecast panel's screens. */
.fc-qhead { margin: 0.9rem 0 0.15rem; font-size: 0.7rem; font-weight: 700;
            letter-spacing: 0.06em; text-transform: uppercase; color: #8B4513; }
/* Track record and results-day readouts: plain ruled tables, figures right. */
.tr-table { border-collapse: collapse; font-size: 0.74rem; margin: 0.3rem 0 0.2rem;
            width: 100%; max-width: 1180px; }
.tr-table th { font-size: 0.6rem; letter-spacing: 0.05em; text-transform: uppercase;
               color: #9B8B7A; background: #F0EDE8; font-weight: 600; text-align: right;
               padding: 4px 8px; border-bottom: 1px solid #D9D3C8; white-space: nowrap; }
.tr-table td { padding: 4px 8px; border-bottom: 1px solid #E8E3DC; text-align: right;
               font-variant-numeric: tabular-nums; white-space: nowrap; }
.tr-table th:first-child, .tr-table td:first-child { text-align: left; }
.tr-steps td { white-space: normal; text-align: left; line-height: 1.5; }
.tr-adj td { color: #B26A00; font-weight: 600; background: #FFFBF3; }
/* What-if price: a quiet popover button under the summary card, a compact box inside. */
.st-key-research_px_row { margin: -0.4rem 0 -0.2rem 0; }
.st-key-research_px_row button { font-size: 0.68rem !important; min-height: 0 !important;
    padding: 2px 10px !important; color: #9B8B7A !important; border-color: #E3DDD3 !important; }
.st-key-research_px_row button p { font-size: 0.68rem !important; }
[data-testid="stPopoverBody"]:has(.st-key-research_px_pop) { width: 300px !important;
    min-width: 0 !important; max-width: 92vw !important; padding: 10px 12px !important; }
.st-key-research_px_pop .px-label { font-size: 0.78rem; color: #3A3A3A; white-space: nowrap;
    line-height: 2rem; margin: 0 !important; }
.st-key-research_px_pop [data-testid="stMarkdownContainer"] { margin: 0 !important; }
.st-key-research_px_pop [data-testid="stHorizontalBlock"] { gap: 0.5rem !important;
    align-items: center !important; }
.st-key-research_px_pop .fc-note { margin-top: 2px !important; }
.st-key-research_px_pop input { font-size: 0.8rem !important; height: 1.9rem !important;
    padding: 2px 8px !important; }
.st-key-research_px_pop [data-testid="stNumberInputContainer"] { height: 2rem !important; min-height: 0 !important; }
.st-key-research_px_pop button { min-height: 0 !important; height: 2rem !important; padding: 0 6px !important; }
.st-key-research_px_active button { font-size: 0.68rem !important; min-height: 0 !important;
    padding: 2px 10px !important; }
.st-key-research_px_active button p { font-size: 0.68rem !important; }
/* Yuho card: bullet lists in the table face, and a quiet romanisation beside a name. */
ul.yx-list { font-size: 0.74rem !important; margin: 0.15rem 0 0.4rem 1.1rem !important;
             padding: 0 !important; line-height: 1.45 !important; }
ul.yx-list li { font-size: 0.74rem !important; margin: 0.05rem 0 !important; line-height: 1.45 !important; }
.yx-sub { color: #9B8B7A; font-size: 0.66rem; font-weight: 400; }
.tr-steps td:first-child { white-space: nowrap; }
/* Read-only result tables (_frame): the tr-table look, text columns left and
   wrapping, numbers right. Scrolls inside a box past ~14 rows, as the canvas
   grid it replaces did, so a long Q&A read does not run the page on. */
.ro-wrap { max-height: 26rem; overflow: auto; margin: 0.3rem 0 0.2rem; }
.ro-wrap .tr-table { margin: 0; }
.ro-wrap .tr-table th { position: sticky; top: 0; z-index: 1; text-align: left; }
.ro-wrap .tr-table th.n { text-align: right; }
.ro-wrap .tr-table td { text-align: left; white-space: normal; vertical-align: top;
                        line-height: 1.4; min-width: 4rem; }
.ro-wrap .tr-table td.n { text-align: right; white-space: nowrap; min-width: 0; }
/* Watchlist comparison grid. Scrolls sideways inside its own box with the
   company column pinned, so a phone shows the names while you swipe through
   the figures. */
.wl-wrap { overflow-x: auto; max-width: 100%; margin: 0.3rem 0 0.1rem; }
.wl-grid { border-collapse: separate; border-spacing: 0; font-size: 0.72rem; }
.wl-grid th, .wl-grid td { padding: 3px 7px; white-space: nowrap; text-align: right;
                           border-bottom: 1px solid #E8E3DC; font-variant-numeric: tabular-nums; }
.wl-grid th { font-size: 0.58rem; letter-spacing: 0.04em; text-transform: uppercase;
              color: #9B8B7A; background: #F0EDE8; font-weight: 600; vertical-align: bottom; }
.wl-grid th.wl-grp { color: #8B4513; text-align: center; }
.wl-grid .wl-gs { border-left: 1px solid #D9D3C8; }
.wl-grid .wl-first { position: sticky; left: 0; z-index: 1; background: #F7F4EF;
                     text-align: left; white-space: normal; min-width: 150px; max-width: 220px; }
.wl-grid th.wl-first { background: #F0EDE8; z-index: 2; }
.wl-grid td.wl-good, .fc-key.wl-good { background: #E3F1E5; }
.wl-grid td.wl-bad, .fc-key.wl-bad { background: #FBE6E2; }
.wl-grid tr.wl-sector td { background: #F5F0E8; color: #5C4033; font-weight: 700; text-align: left;
                           font-size: 0.62rem; letter-spacing: 0.05em; text-transform: uppercase; }
.wl-grid tr.wl-ref td { color: #7A6A57; font-style: italic; background: #FAF7F2; font-size: 0.66rem; }
.wl-grid tfoot tr.wl-ref td { border-top: 1px solid #D9D3C8; font-weight: 600; }
.wl-grid a { color: #1A1A1A; font-weight: 600; text-decoration: none; }
/* Remove-from-watchlist cross beside each name: faint until the row is hovered,
   so 15 red marks do not shout down the figures, but never hidden (no hover on
   a phone). */
.wl-grid a.wl-x, .fc-note a.wl-x { float: right; margin-left: 6px; color: #C0392B; font-weight: 400;
           font-size: 0.72rem; line-height: 1.3; opacity: 0.35; }
.wl-grid tr:hover a.wl-x, a.wl-x:hover { opacity: 1; }
.fc-note a.wl-x { float: none; opacity: 0.8; }
.wl-grid .wl-pin { position: sticky; left: 7px; }
.wl-est { font-style: italic; }
.wl-sub { font-size: 0.6rem; color: #9B8B7A; line-height: 1.3; }
.wl-buy { color: #1B7F4F; font-weight: 700; }
.wl-warn { color: #B26A00; }
.wl-grid td.wl-flags { text-align: left; white-space: normal; min-width: 120px; }
.wl-chip { display: inline-block; font-size: 0.56rem; font-weight: 700; letter-spacing: 0.03em;
           padding: 1px 5px; border-radius: 3px; margin: 1px 2px 1px 0; white-space: nowrap; }
.wl-chip-act { background: #1B7F4F; color: #FFFFFF; }
.wl-chip-warn { background: #FBE3C4; color: #7A4A00; }
.wl-chip-info { background: #E9E4DA; color: #5C4033; }
.wl-decisions { margin: 0.2rem 0 0.6rem; max-width: 1180px; }
.wl-dec-head { font-size: 0.7rem; font-weight: 700; letter-spacing: 0.05em; text-transform: uppercase;
               color: #8B4513; margin-bottom: 0.25rem; }
.wl-dec { font-size: 0.74rem; color: #3D3529; padding: 4px 8px; border-left: 3px solid #D9D3C8;
          background: #FBF7F0; margin-bottom: 3px; line-height: 1.45; }
.wl-dec a { color: #1A1A1A; font-weight: 600; text-decoration: none; }
.wl-dec-act { border-left-color: #1B7F4F; }
.wl-dec-warn { border-left-color: #E09A3A; }
.fc-legend .fc-key { display: inline-block; width: 9px; height: 9px; margin-right: 4px;
                     border: 1px solid #D9D3C8; vertical-align: -1px; }
.fc-key-a { background: #FDFAF7; border-color: #5C4033 !important; }
.fc-key-s { background: #F4EADC; }
.fc-key-d { background: #EAF0F5; }
.fc-legend { display: flex; gap: 2px 12px; flex-wrap: wrap; font-size: 0.62rem;
             color: #9B8B7A; margin: 4px 0 0; max-width: 1180px; }
[data-testid="stMarkdownContainer"]:has(> .fc-tablewrap) { margin-bottom: 0 !important; }
/* Findings drawn from the company's own filing history. Deliberately louder
   than .fc-note -- a note explains why a column is empty, these say something
   about the business -- and deliberately quieter than the table itself. */
.fc-reads { display: flex; flex-direction: column; gap: 5px; margin: 8px 0 2px;
            max-width: 760px; }   /* same right edge as the table and tiles */
.fc-read { font-size: 0.72rem; color: #5A5044; border-left: 3px solid #B8A98F;
           padding: 5px 10px; background: #FBF7F0; border-radius: 0 3px 3px 0; }
.fc-read b { color: #3D3529; font-weight: 600; }
.fc-read em { color: #9B8B7A; font-style: italic; }
.fc-note { font-size: 0.72rem; color: #9B8B7A; border-left: 3px solid #D9D3C8;
           padding: 6px 10px; margin: 8px 0; background: #FDFAF7; max-width: 760px; }
.fc-note.fc-warn { border-left-color: #E65100; color: #7A4A22; background: #FDF4EE; }
.fc-note code { font-family: monospace; font-size: 0.95em; }
/* Separators drawn inside the cells rather than as a 1px grid gap over a dark
   background: an unfilled slot at the end of the last row used to show that
   background through as a grey slab. */
.fc-vgrid { display: grid; grid-template-columns: repeat(auto-fit, minmax(104px, 1fr));
            border: 1px solid #D9D3C8; border-radius: 5px; overflow: hidden;
            margin-top: 0.6rem; background: #FDFAF7; max-width: 760px; }
.fc-vcell { background: #FDFAF7; padding: 5px 9px;
            box-shadow: inset -1px 0 0 #E8E3DC, inset 0 -1px 0 #E8E3DC; }
/* Three stacked lines (label, value, sub-label), each its own block so they
   wrap independently — but with no line-height set, each inherited the
   ambient ~1.5-1.6 of the page's body text, which is generous for prose and
   nearly doubles a one-line label's own height. Tightened to fit the number
   the tile exists to show, not a paragraph. */
.fc-k { font-size: 0.6rem; letter-spacing: 0.05em; text-transform: uppercase;
        color: #9B8B7A; font-weight: 600; display: block; line-height: 1.15; }
.fc-v { font-family: monospace; font-size: 1.02rem; font-weight: 700;
        font-variant-numeric: tabular-nums; display: block; color: #1A1A1A;
        line-height: 1.2; margin: 1px 0; }
.fc-vsub { font-size: 0.6rem; color: #9B8B7A; font-family: monospace;
           display: block; line-height: 1.15; }
/* The tiles are a raw <div> in a markdown container, so they inherit the
   -1rem margin-bottom Streamlit sets to cancel a trailing <p>'s margin (see
   the research_item_row_ note above). With no <p> to cancel, the next
   element rode 16px up over the grid and cut through the bottom row's
   sub-labels. Zeroed here so the block gap alone separates them. */
[data-testid="stMarkdownContainer"]:has(> .fc-vgrid) { margin-bottom: 0 !important; }
/* Export chips under the tiles: one right-aligned row, sized to their labels
   and muted, because exporting is a footnote to the panel rather than a
   section of it. max-width matches the tile grid so the row ends on the
   grid's right edge instead of the page's. */
[class*="st-key-fc_export_row_"] {
    display: flex !important; flex-flow: row wrap; align-items: center;
    justify-content: flex-end; gap: var(--sp-1) !important;
    max-width: 760px; margin-bottom: var(--sp-2);
}
[class*="st-key-fc_export_row_"] > div { width: auto !important; flex: 0 0 auto; }
[class*="st-key-fc_export_row_"] [data-testid="stMarkdownContainer"] { margin-bottom: 0 !important; }
.fc-export-label { font-size: 0.6rem; letter-spacing: 0.05em; text-transform: uppercase;
                   color: #B0A798; font-weight: 600; margin-right: 0.15rem; line-height: 1; }
[class*="st-key-fc_export_row_"] button {
    font-size: 0.64rem !important; padding: 0.05rem 0.5rem !important;
    min-height: 1.45rem !important; height: 1.45rem !important;
    line-height: 1.1 !important; white-space: nowrap; width: auto !important;
    background: transparent !important; color: #7A6A57 !important;
    border: 1px solid #E0DAD1 !important; box-shadow: none !important;
}
[class*="st-key-fc_export_row_"] button:hover { border-color: #B8A98F !important; color: #3D3529 !important; }
[class*="st-key-fc_export_row_"] button p { font-size: 0.64rem !important; }
/* "Group by:" label and its two options on one line, one size up (0.72→0.80rem) */
[class*="st-key-ir_scan_groupby_"] {
    display: flex !important; flex-direction: row !important; align-items: center !important;
    gap: 0.8rem; flex-wrap: wrap;
}
[class*="st-key-ir_scan_groupby_"] label p,
[class*="st-key-ir_scan_groupby_"] label span,
[class*="st-key-ir_scan_groupby_"] div[role="radiogroup"] label,
[class*="st-key-ir_scan_groupby_"] [data-testid="stWidgetLabel"] p {
    font-size: 0.80rem !important;
}
[class*="st-key-ir_scan_groupby_"] [data-testid="stWidgetLabel"] { margin-bottom: 0 !important; }
.research-scan-group {
    font-size: 0.64rem; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase;
    color: #8B4513; border-bottom: 1px solid #E0D5C5; padding-bottom: 0.15rem;
    margin: 0.55rem 0 0.1rem;
}
/* One line per candidate: checkbox (grows, wraps its own label text) with
   the open-link chip pinned at the end. nowrap keeps the chip on the
   checkbox's line instead of dropping it onto a line of its own, which is
   what an st.columns() split did on a narrow screen. */
[class*="st-key-research_scan_item_"] {
    display: flex; flex-flow: row nowrap; align-items: flex-start; gap: 0.4rem;
    padding: 0.22rem 0; border-bottom: 1px solid #F5F1EA;
    flex: 0 0 auto !important;   /* content-sized height — see research_item_row_ */
}
[class*="st-key-research_scan_item_"] > .stElementContainer:first-child { flex: 1 1 auto; min-width: 0; }
/* width:auto matters as much as flex-basis here — Streamlit puts width:100%
   on every element container, so without it the open chip's box claims the
   whole row and the checkbox label gets squeezed to one character per line. */
[class*="st-key-research_scan_item_"] > .stElementContainer:not(:first-child) {
    flex: 0 0 auto; width: auto !important;
}
[class*="st-key-research_scan_item_"] .stCheckbox { min-height: 0; }
[class*="st-key-research_scan_results"] .stCheckbox label p {
    font-size: 0.8rem !important; line-height: 1.3 !important;
}

/* Mobile responsive */
@media (max-width: 600px) {
    .masthead-title { font-size: 1.6rem; }
    .ticker-strip { gap: 0.7rem; padding: 0.4rem 0.6rem; }
    .ticker-price { font-size: 0.78rem; }
    .media-grid { grid-template-columns: repeat(auto-fill, minmax(120px, 1fr)); }
    .stTabs [data-baseweb="tab"] { font-size: 0.58rem; padding: 0.25rem 0.35rem; }

    /* Earnings calendar: seven columns on a phone left the company name
       wrapping over four lines. Sector is the one a reader can spare here;
       the Research tab carries it. Inline grid templates need !important. */
    .ec-grid { grid-template-columns: 0.9rem 1.7fr 0.6fr 0.55fr 0.9fr 0.9fr !important; }
    .ec-grid > :nth-child(5) { display: none; }

    /* Forecast panel on a phone. The table keeps its shape and scrolls
       sideways under a pinned metric column — turning it into stacked cards
       would cost the side-by-side comparison the table exists for — while
       everything around it stops assuming a desktop's width. */
    .fc-table { font-size: 0.7rem; min-width: 280px;
                grid-template-columns: minmax(70px, 1fr)
                                       repeat(var(--fc-cols, 2), minmax(56px, 1fr)); }
    .fc-cell { padding: 5px 5px; }
    .fc-h { font-size: 0.57rem; letter-spacing: 0.02em; }
    .fc-sub { font-size: 0.54rem; }
    .fc-delta { font-size: 0.58rem; margin-left: 0.2em; }
    .fc-src { font-size: 0.5rem; }
    /* Two tiles across, not three-and-a-bit: a 118px minimum left the last
       row half-empty and squeezed "1,679.6B" onto two lines. */
    .fc-vgrid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    .fc-v { font-size: 0.92rem; }
    .fc-vcell { padding: 6px 8px; }
    .fc-note { font-size: 0.68rem; padding: 5px 8px; margin: 6px 0; }
    .fc-legend { gap: 9px; font-size: 0.62rem; }
    .fc-read { font-size: 0.66rem; padding: 5px 8px; }
}

/* The toolbar's timestamp is a raw <div> in a markdown container, which
   keeps Streamlit's -1rem margin meant to cancel a trailing <p> (see the
   research_item_row_ note). Uncancelled, its column measured 2px tall: on a
   desktop the text hung ~8px below the buttons it is centred against, and on
   a phone, where it sits on a line of its own, it rode up into the ticker. */
.st-key-toolbar [data-testid="stColumn"]:first-child [data-testid="stMarkdownContainer"] {
    margin-bottom: 0 !important;
}
/* ── Toolbar on a phone ─────────────────────────────────────────────────
   Below 640px Streamlit stacks every column to full width, which gave the
   stepper, Refresh and Clear a full-width row each: ~150px of controls
   between the ticker and the tabs on every visit. Keep the timestamp on a
   line of its own and the three controls on the next. */
@media (max-width: 640px) {
    .st-key-toolbar [data-testid="stHorizontalBlock"] {
        flex-flow: row wrap !important; gap: 0.5rem !important;
    }
    .st-key-toolbar [data-testid="stColumn"] {
        flex: 1 1 0 !important; min-width: 0 !important; width: auto !important;
    }
    .st-key-toolbar [data-testid="stColumn"]:first-child { flex: 1 1 100% !important; }
    .st-key-toolbar [data-testid="stColumn"]:nth-child(2) { flex: 0 0 auto !important; }
}

/* ── Text-size stepper ─────────────────────────────────────────────────
   Two hairline circles and a figure between them. Sized to the touch target
   rather than to the page, and in the muted grey the app uses for anything
   secondary, so it sits under the dateline strip without competing with it.
   Streamlit stamps `st-key-<key>` on a keyed widget's container; on a build
   too old to do that the buttons simply keep their default look rather than
   breaking. */
.st-key-zoombar {
    flex-direction: row !important; align-items: center;
    justify-content: flex-end; gap: 0.4rem;
    margin: 0;   /* the toolbar row centres it; its own margin would fight that */
}
.st-key-zoombar > [data-testid="stElementContainer"] {
    width: auto !important; flex: 0 0 auto !important;
}
/* The selectors carry the extra `div[data-testid="stButton"]` step to outrank
   the app's own button rule above, which is `!important` at specificity
   (0,1,2) — a bare `.st-key-x button` is (0,1,1) and loses to it, which is
   what left the circle a 35x30 oval with the global button padding still on. */
.st-key-zoom_dec div[data-testid="stButton"] button,
.st-key-zoom_inc div[data-testid="stButton"] button {
    width: 2.2rem !important; height: 2.2rem !important;
    min-width: 2.2rem !important; min-height: 2.2rem !important;
    padding: 0 !important; border-radius: 50% !important;
    border: 1px solid #D9D3C8 !important;
    background: #FDFAF7; color: #6B6B6B; line-height: 1;
    display: flex; align-items: center; justify-content: center;
}
.st-key-zoom_dec div[data-testid="stButton"] button p,
.st-key-zoom_inc div[data-testid="stButton"] button p {
    font-size: 1rem !important; font-weight: 400 !important;
    margin: 0; line-height: 1;
}
.st-key-zoom_dec div[data-testid="stButton"] button:hover,
.st-key-zoom_inc div[data-testid="stButton"] button:hover {
    border-color: #9B8B7A; background: #F7F4EF; color: #1A1A1A;
}
.st-key-zoom_dec div[data-testid="stButton"] button:disabled,
.st-key-zoom_inc div[data-testid="stButton"] button:disabled { opacity: 0.3; }
/* Matched to the buttons' own height and centred inside it, rather than
   leaned on a line-height: the markdown wrapper Streamlit puts around this
   div carries its own spacing, which dropped the figure below the circles. */
.zoom-readout {
    display: flex; align-items: center; justify-content: center;
    height: 2.2rem; min-width: 2.7rem;
    font-size: 0.76rem; color: #6B6B6B; font-variant-numeric: tabular-nums;
}
.st-key-zoombar [data-testid="stMarkdownContainer"],
.st-key-zoombar [data-testid="stMarkdownContainer"] p { margin: 0; padding: 0; }
</style>
""", unsafe_allow_html=True)

# ── Display size ──────────────────────────────────────────────────────────────
# Added to an iPhone Home Screen, this page launches as a standalone web app,
# and iOS disables pinch-to-zoom in that mode. Nothing in this app causes it:
# Streamlit's viewport meta is "width=device-width, initial-scale=1,
# shrink-to-fit=no", which permits scaling (user-scalable defaults to yes and no
# maximum-scale is set), and neither Streamlit's stylesheet nor the block above
# sets a `touch-action` that would block a pinch. It is the standalone launch
# mode itself, which is why the same page zooms normally in Safari.
#
# So the app carries its own size control instead. Every font-size in this file
# is in rem — 229 of them, not one absolute px — so scaling the root font size
# scales the whole interface, Streamlit's own widgets included. That also beats
# pinch-zoom for a page this dense: text reflows in the same column width
# rather than forcing you to pan sideways to read a line.
ZOOM_STEPS = (90, 100, 110, 125, 140)
ZOOM_DEFAULT = 100


def _clamp_zoom(value) -> int:
    """Nearest supported step to `value`, or the default if it is not a number.
    Guards the query-parameter path, which is user-editable text."""
    try:
        wanted = int(float(value))
    except (TypeError, ValueError):
        return ZOOM_DEFAULT
    return min(ZOOM_STEPS, key=lambda step: abs(step - wanted))


# Seeded from the URL so the size survives a reload and, on iOS, a relaunch that
# restores the last address. Streamlit rewrites the query string in place
# without reloading, so this costs nothing and needs no javascript.
if "ui_zoom" not in st.session_state:
    st.session_state.ui_zoom = _clamp_zoom(st.query_params.get("z", ZOOM_DEFAULT))


def _set_zoom(value: int):
    st.session_state.ui_zoom = value
    if value == ZOOM_DEFAULT:
        # Keep the default out of the URL, so a shared link stays clean.
        if "z" in st.query_params:
            del st.query_params["z"]
    else:
        st.query_params["z"] = str(value)


# Injected here, after the stylesheet above and before anything is drawn, so it
# beats both that block and Streamlit's own base styles. Only the root size
# moves: every rem in the app is measured against it. The control that changes
# it is drawn under the masthead — NOT in the sidebar, which this app cannot
# open: the rule `#MainMenu, footer, header { visibility: hidden }` above hides
# Streamlit's header, and the sidebar's expand arrow lives inside it.
if st.session_state.ui_zoom != ZOOM_DEFAULT:
    st.markdown(
        f"<style>html {{ font-size: {st.session_state.ui_zoom}% !important; }}</style>",
        unsafe_allow_html=True)


# Grids in the Research tab at a tighter row height than Streamlit's 35px
# default, which made a five-line grid most of a screen. Passed only where the
# installed Streamlit knows the argument, so an older one still renders.
import inspect as _inspect
_GRID_KW = ({"row_height": 27}
            if "row_height" in _inspect.signature(st.data_editor).parameters else {})
# Blank cells read as blank rather than Streamlit's grey "None", where the
# installed Streamlit can say so. Passed to the results-day grids.
_BLANK_KW = ({"placeholder": ""}
             if "placeholder" in _inspect.signature(st.data_editor).parameters else {})


def _editor(*args, **kwargs):
    return st.data_editor(*args, **{**_GRID_KW, **kwargs})


def _frame(df, **_ignored):
    """A read-only table, drawn as HTML in the page's own table style.

    st.dataframe paints its cells on a <canvas> in the theme's font at a fixed
    0.875rem, so these tables came out in a different face and about 15% larger
    than the text around them (measured: 14px against 11-12px), and no CSS can
    reach inside a canvas. As HTML they match exactly. Every cell is escaped: what these tables show is model output read
    from company documents, which is reachable by prompt injection.

    Editable grids stay on st.data_editor (see _editor): a canvas grid is the
    only way to edit cells in place, and Streamlit offers no setting for its
    font size. The theme font in .streamlit/config.toml makes them Spectral."""
    import html as _h

    def _is_num(v):
        return isinstance(v, (int, float)) and not isinstance(v, bool)

    def _fmt(v):
        if v is None or (isinstance(v, float) and v != v):
            return ""
        if isinstance(v, float):
            if v.is_integer() and abs(v) < 1e15:
                return f"{int(v):,}" if abs(v) >= 10000 else str(int(v))
            return f"{v:,.4f}".rstrip("0").rstrip(".")
        return _h.escape(str(v))

    _cols = list(df.columns)
    _numcol = {c: all(_is_num(v) or v is None or (isinstance(v, float) and v != v)
                      for v in df[c].tolist()) for c in _cols}
    _head = "".join(f'<th class="{"n" if _numcol[c] else ""}">'
                    f'{_h.escape(str(c).replace("_", " "))}</th>' for c in _cols)
    _rows = []
    for _rec in df.itertuples(index=False, name=None):
        _rows.append("<tr>" + "".join(
            f'<td class="{"n" if _numcol[c] else ""}">{_fmt(v)}</td>'
            for c, v in zip(_cols, _rec)) + "</tr>")
    st.markdown(f'<div class="ro-wrap"><table class="tr-table"><tr>{_head}</tr>'
                + "".join(_rows) + "</table></div>", unsafe_allow_html=True)


def _price_date(_rcode: str) -> str:
    """The trading day the latest close is for, or ''."""
    try:
        return (_shared("price_dates", lambda: load_price_dates_from_github(_ec_repo, _gh_token))
                or {}).get(_rcode, "")
    except Exception as _e:
        print(f"price dates load error: {_e}")
        return ""


def _valuation_inputs(_rcode: str, _rmcap=None, _price_override=None) -> dict:
    """Everything the Research forecast panel computes its multiples from, for
    one company: the forecast map (manual overrides applied), the years shown,
    the fy1-fy3 forecast slots, the income-statement profile, any detected
    split, and the multiples themselves.

    Shared by the Research panel and the Valuation Screen, so a stock screened
    at a PEG of 0.9 shows the same 0.9 when it is opened in Research. Reads the
    session maps (consensus, fundamentals, universe, prices); returns {} when
    the company has no forecast data. `_rmcap` is the market cap in ¥bn."""
    _fc_map = fund.apply_manual_overrides(
        (st.session_state.get("consensus_map") or {}).get(_rcode, {}),
        (st.session_state.get("consensus_manual_map") or {}).get(_rcode, {}))
    if not _fc_map:
        return {}
    _fundrow = (st.session_state.get("fundamentals_map") or {}).get(_rcode, {})
    _close = (st.session_state.research_prices_map or {}).get(_rcode)
    _price = _price_override or _close
    _shares = SHARES_LOOKUP.get(_rcode) or _fundrow.get("shares")
    # Market cap at the price being used (the latest close, or the reader's
    # own): price x shares. The stored ¥bn figure (`_rmcap`) is only a
    # fallback for a company with no price or share count.
    _mcap = (_price * _shares if (_price and _shares) else
             (_rmcap * 1e9) if _rmcap else None)

    # Two fiscal years, earliest first, taken from the data
    # rather than today's date — a company mid-year and one that
    # has just reported are on different calendars, and the label
    # has to match what the filing actually said.
    # Three years, earliest first, taken from the data rather
    # than today's date — a company mid-year and one that has
    # just reported are on different calendars, and the label
    # has to match what the filing actually said. Three because
    # the street, and the terminals a screenshot comes from,
    # routinely reach a year further than the company does.
    # The reported year plus the forecast years, earliest
    # first, taken from the data rather than today's date — a
    # company mid-year and one that has just reported are on
    # different calendars, and the label has to match what the
    # filing actually said.
    # Pick the years to show explicitly. The collector keeps
    # three years of actuals so a progress rate has a prior year
    # to be read against, but a sorted()[:4] would then take the
    # OLDEST four and push the street's forecast years off the
    # edge. Two reported years and three forecast years is the
    # most a phone can carry.
    _all_years = sorted({k[1] for k in _fc_map if k[1]})
    _rep_years = [_y for _y in _all_years
                  if any((_m, _y, "actual") in _fc_map for _m in fund.METRICS)]
    _years = sorted(set(_rep_years[-2:])
                    | set([_y for _y in _all_years
                           if _y not in _rep_years][:3]))
    _get = lambda m, y, b: (_fc_map.get((m, y, b)) or {}).get("value")
    _src = lambda m, y, b: (_fc_map.get((m, y, b)) or {}).get("source", "")

    # fy1 is the first year still being *forecast*: the
    # multiples are about what you are paying for the year
    # ahead, not the one that has closed.
    _actual_yrs = {_y for _y in _years
                   if any(_get(_m, _y, "actual") is not None
                          for _m in fund.METRICS)}
    _fc_years = [_y for _y in _years if _y not in _actual_yrs]
    _slots = {}
    for _slot, _y in zip(("fy1", "fy2", "fy3"), _fc_years):
        for _b in ("company", "consensus"):
            for _m in fund.METRICS:
                _v = _get(_m, _y, _b)
                if _v is not None:
                    _slots[(_m, _slot, _b)] = _v

    # Which income statement this company files. The JPX
    # 33-sector code is the authority where the universe file
    # carries it; failing that, a company with no operating
    # profit in any period but an ordinary profit has a
    # financial issuer's shape whatever it is called.
    _uni_row = (st.session_state.jpx400_map or {}).get(_rcode, {})
    _has_op = any(_get("operating_profit", _y, _b) is not None
                  for _y in _years
                  for _b in ("actual", "company", "consensus"))
    _has_odp = any(_get("ordinary_profit", _y, _b) is not None
                   for _y in _years
                   for _b in ("actual", "company", "consensus"))
    _profile = fund.profile_for(
        sector33=_uni_row.get("sector33", ""),
        sector_name=_uni_row.get("sector", ""),
        doc_type=_fundrow.get("doc_type", ""),
        has_operating_profit=_has_op,
        has_ordinary_profit=_has_odp,
        sector_hint=SECTOR_LOOKUP.get(_rcode, ""))

    # A split between the filing and today's close makes every
    # per-share multiple wrong by the split factor. Detected
    # from the company's own guidance — net profit over EPS is
    # the share count it struck that EPS on — against the filed
    # share count, so it needs no corporate-action feed.
    _split_factor = None
    for _y in _fc_years:
        _split_factor = fund.detect_split(
            _get("net_profit", _y, "company"),
            _get("eps", _y, "company"),
            _fundrow.get("shares"))
        if _split_factor:
            break

    return {
        "fc_map": _fc_map, "fundrow": _fundrow, "price": _price, "shares": _shares,
        "close": _close, "price_override": bool(_price_override),
        "mcap": _mcap, "years": _years, "get": _get, "src": _src,
        "fc_years": _fc_years, "slots": _slots, "profile": _profile,
        "split_factor": _split_factor,
        "vals": fund.compute_valuations(_price, _shares, _mcap, _fundrow,
                                        _slots, _profile, _split_factor),
    }


def _load_valuation_maps():
    """Load the session maps _valuation_inputs() reads, through the shared
    process-wide cache, so the Research tab, the Valuation Screen and the
    Watchlist grid hold one copy between them."""
    if not st.session_state.get("consensus_map"):
        st.session_state.consensus_map = _shared(
            "consensus_map", lambda: fund.load_consensus_from_github(_ec_repo, _gh_token))
    if not st.session_state.get("fundamentals_map"):
        st.session_state.fundamentals_map = _shared(
            "fundamentals_map", lambda: fund.load_fundamentals_from_github(_ec_repo, _gh_token))
    if not st.session_state.get("jpx400_map"):
        st.session_state.jpx400_map = _shared(
            "jpx400_map", lambda: fund.load_universe_from_github(_ec_repo, _gh_token))
    if not st.session_state.get("consensus_manual_map"):
        st.session_state.consensus_manual_map = fund.load_manual_from_github(_ec_repo, _gh_token)
    if not st.session_state.get("research_prices_map"):
        st.session_state.research_prices_map = _shared(
            "prices_map", lambda: load_prices_from_github(_ec_repo, _gh_token))
    if not st.session_state.get("mktcap_map"):
        st.session_state.mktcap_map = load_mktcap_from_github(_ec_repo, _gh_token) or {}


def _vs_str(x) -> str:
    return x.strip() if isinstance(x, str) else ""


def _company_sector(code: str) -> str:
    _uni = st.session_state.get("jpx400_map") or {}
    return (_vs_str((_uni.get(code) or {}).get("sector"))
            or _vs_str(SECTOR_LOOKUP.get(code)) or "Unclassified")


def _valuation_row(code: str) -> dict:
    """One company's screen row (multiples on the latest close), or {} when it
    has no forecast data. Needs _load_valuation_maps() to have run."""
    _mc_map = st.session_state.get("mktcap_map") or {}
    _uni = st.session_state.get("jpx400_map") or {}
    try:
        _vi = _valuation_inputs(code, _mc_map.get(code))
    except Exception as _ve:
        print(f"Valuation row: {code} skipped ({_ve})")
        return {}
    if not _vi:
        return {}
    _v = _vi["vals"]
    _mcap = _vi["mcap"]
    _nd = _v.get("net_debt")
    return {
        "code": code,
        "name": _vs_str(NAMES_LOOKUP.get(code)) or _vs_str((_uni.get(code) or {}).get("name")),
        "sector": _company_sector(code),
        "fy1": (_vi["fc_years"] or [""])[0],
        "price": _vi["price"],
        "mcap_bn": _mcap / 1e9 if _mcap else None,
        "pe_st": _v.get("pe_fy1_consensus"),
        "pe_co": _v.get("pe_fy1_company"),
        "pe_st2": _v.get("pe_fy2_consensus"),
        "peg": _v.get("peg"),
        "eps_growth": _v.get("eps_growth"),
        "pb": _v.get("pb"),
        "ev_ebitda": _v.get("ev_ebitda"),
        "net_debt_bn": _nd / 1e9 if _nd is not None else None,
        "net_cash_pct": (-_nd / _mcap) if (_nd is not None and _mcap) else None,
        "yield": _v.get("yield_fy1_company") if _v.get("yield_fy1_company") is not None
                 else _v.get("yield_fy1_consensus"),
        "split": bool(_vi["split_factor"]),
    }


def _valuation_rows_all() -> list:
    """A screen row for every company with forecast data (~980)."""
    _rows = []
    for _code in sorted(st.session_state.get("consensus_map") or {}):
        _r = _valuation_row(_code)
        if _r:
            _rows.append(_r)
    return _rows


@st.cache_data
def _company_options() -> list:
    """"code — name" for every listed company, sorted by name: the picker the
    Watchlist adds from, same list as the Research search."""
    opts = [f"{code} — {name}" for code, name in NAMES_LOOKUP.items() if code and name]
    return sorted(opts, key=lambda s: s.split(" — ", 1)[1].lower())


def _load_price_history_map() -> dict:
    """{code: [(iso date, close)]} weekly, from data/price_history.csv. Same
    shape and _shared key as the Research tab's loader, so one copy serves both."""
    _st, _txt = gh_read.raw_get(_ec_repo, "data/price_history.csv", _gh_token)
    _out = {}
    if _st == 200 and _txt:
        import csv as _csv
        import io as _io
        for _r in _csv.DictReader(_io.StringIO(_txt)):
            try:
                _out.setdefault(_r["code"], []).append((_r["date"], float(_r["close"])))
            except (KeyError, ValueError):
                continue
    return _out


_WL_VAL_KEYS = ("pe_st", "pe_co", "peg", "ev_ebitda", "pb", "yield", "net_cash_pct")


def _watchlist_grid_data(codes: list) -> dict:
    """Every figure the Watchlist grid shows, for `codes`, plus the reference
    medians. Thesis figures are not here: they are merged in at draw time so a
    saved edit shows without rebuilding all of this."""
    import splits as _splits
    _load_valuation_maps()
    _cons = st.session_state.get("consensus_map") or {}
    _prices = st.session_state.get("research_prices_map") or {}
    _mc = st.session_state.get("mktcap_map") or {}

    _perf, _topix = {}, {}
    try:
        _pm = _shared("perf_full_map", lambda: (
            lambda r: r if (r and r[0]) else None)(load_perf_map_from_github(_ec_repo, _gh_token)))
        if _pm:
            _perf, _topix = _pm
    except Exception as _e:
        print(f"watchlist perf map error: {_e}")
    try:
        _liq = _shared("liquidity_map",
                       lambda: fund.load_liquidity_from_github(_ec_repo, _gh_token)) or {}
    except Exception as _e:
        print(f"watchlist liquidity error: {_e}")
        _liq = {}
    try:
        _hist = _shared("price_history_map", _load_price_history_map) or {}
    except Exception as _e:
        print(f"watchlist price history error: {_e}")
        _hist = {}
    try:
        _events = _splits.parse_events(gh_read.raw_csv(_ec_repo, "data/split_events.csv", _gh_token))
    except Exception as _e:
        print(f"watchlist split events error: {_e}")
        _events = {}
    _tpx = WG.topix_series(_hist)

    # The next scheduled result per company, from the JPX calendar, so a
    # consensus move can be read against how close the print is.
    _next_res = {}
    try:
        _cal = _shared("earnings_cal",
                       lambda: load_earnings_cal_from_github(_ec_repo, _gh_token)) or []
        _t0 = now_local().date().isoformat()
        for _e in _cal:
            _d, _cc = _e.get("announcement_date") or "", _e.get("code") or ""
            if _cc in codes and _d >= _t0 and (_cc not in _next_res or _d < _next_res[_cc]):
                _next_res[_cc] = _d
    except Exception as _e:
        print(f"watchlist earnings calendar error: {_e}")

    # The whole collected universe, for the sector reference rows.
    try:
        _uni_rows = _shared("valuation_rows_all", _valuation_rows_all) or []
    except Exception as _e:
        print(f"watchlist universe rows error: {_e}")
        _uni_rows = []

    _logs = st.session_state.setdefault("estimates_log_map", {})
    for _c in codes:
        if _c not in _logs:
            try:
                _logs[_c] = EL.load_from_github(_ec_repo, _c, _gh_token)
            except Exception as _e:
                print(f"estimates log load error {_c}: {_e}")
                _logs[_c] = []
    _oo_map = st.session_state.get("one_offs_map")
    if _oo_map is None:
        try:
            _oo_map = st.session_state.one_offs_map = OO.load_from_github(_ec_repo, _gh_token)
        except Exception:
            _oo_map = {}

    _rows = []
    for _c in codes:
        _vr = _valuation_row(_c) if _c in _cons else {}
        _row = {"code": _c, "sector": _vr.get("sector") or _company_sector(_c),
                "price": _vr.get("price") or _prices.get(_c),
                "mcap_bn": _vr.get("mcap_bn") or _mc.get(_c),
                "fy1": _vr.get("fy1", ""), "covered": _c in _cons,
                "split": _vr.get("split", False), "next_result": _next_res.get(_c)}
        for _k in _WL_VAL_KEYS:
            _row[_k] = _vr.get(_k)

        # Latest result against the street, as the results scorecard reads it.
        _sm = EL.summarize_latest(_logs.get(_c) or [])
        if _sm:
            _row.update({"op_vs_street": _sm.get("op_vs_street"),
                         "guide_move": _sm.get("guide_move"),
                         "street_move": _sm.get("street_move"),
                         "result_label": f'{_sm["period"]} {_sm["fy"]}, reported {_sm["date"]}',
                         "result_period": f'{_sm["period"]} {CR.fy_short(_sm["fy"])}',
                         "result_date": _sm["date"]})
            if _sm.get("op_vs_street") is not None and _sm.get("op_quarter") is not None \
                    and _sm["period"] != "FY":
                _i = OO.impact(_oo_map.get(_c) or [], "operating_profit", _sm["fy"],
                               (_sm["period"],))
                if _i:
                    _street = _sm["op_quarter"] / (1 + _sm["op_vs_street"])
                    _row["op_vs_street_adj"] = (_sm["op_quarter"] - _i) / _street - 1

        # Price against TOPIX: the precomputed figure where there is one, else
        # measured off the weekly price history (marked as such in the grid).
        _p = _perf.get(_c) or {}
        _row.update({"vs3m": _p.get("vs3m"), "vs6m": _p.get("vs6m"), "vs12m": _p.get("vs12m")})
        _row["perf_est"] = []
        if any(_row[k] is None for k in ("vs3m", "vs6m", "vs12m")) and _hist.get(_c) and _tpx:
            _fb = WG.rel_perf_from_history(_hist[_c], _tpx, _events.get(_c, []))
            for _k, _v in _fb.items():
                if _row[_k] is None and _v is not None:
                    _row[_k] = _v
                    _row["perf_est"].append(_k)

        # How the stock took the latest result, against TOPIX: rule 10's input.
        if _row.get("result_date") and _hist.get(_c) and _tpx:
            _rx = WG.reaction_after(_hist[_c], _tpx, _row["result_date"], _events.get(_c, []))
            if _rx:
                _row["reaction"], _row["reaction_end"], _row["reaction_settled"] = _rx

        # A company outside the daily price sweep still has a weekly close.
        if not _row["price"] and _hist.get(_c):
            _row["price"] = max(_hist[_c])[1]
            _row["price_weekly"] = True
        _l = _liq.get(_c) or {}
        _row["adv_m"] = (_l["adv_jpy_20"] / 1e6) if _l.get("adv_jpy_20") else None
        _row["days_exit"] = _l.get("days_to_exit_100m")
        _row["liq_tier"] = _l.get("tier", "")
        _rows.append(_row)

    return {"rows": _rows,
            "sector_med": WG.sector_medians(_uni_rows),
            "uni_med": WG.medians(_uni_rows, WG.SECTOR_MEDIAN_KEYS),
            "topix": _topix or {},
            "prices": {r["code"]: r["price"] for r in _rows},
            # Kept for the consensus-revision flags, which are built at draw
            # time (their thresholds are adjustable) and need the price move
            # against TOPIX over the same stretch as the revision.
            "hist": {c: _hist.get(c) for c in codes}, "events": _events, "tpx": _tpx,
            "built": now_local()}


def _wl_cell(row: dict, key: str, kind: str, shade: str = "") -> str:
    """One grid cell: formatted figure, rank shade and the reading cues."""
    v = row.get(key)
    if kind == "flags":
        fl = row.get("flags") or []
        if not fl:
            return '<td class="wl-flags"><span class="fc-na">—</span></td>'
        chips = "".join(f'<span class="wl-chip wl-chip-{f["severity"]}" '
                        f'title="{_safe_text(f["text"])}">{_safe_text(f["short"])}</span>'
                        for f in fl)
        return f'<td class="wl-flags">{chips}</td>'
    txt = WG.fmt(v, kind)
    cls = [c for c in (f"wl-{shade}" if shade else "",) if c]
    title = ""
    if not txt:
        return f'<td class="{" ".join(cls)}"><span class="fc-na">—</span></td>'
    if key in ("vs3m", "vs6m", "vs12m"):
        cls.append("fc-pos" if v >= 0 else "fc-neg")
        if key in (row.get("perf_est") or []):
            cls.append("wl-est")
            title = "Measured from the weekly price history"
    elif key in ("op_vs_street", "guide_move", "street_move"):
        cls.append("fc-pos" if v >= 0 else "fc-neg")
        title = row.get("result_label", "")
        if key == "op_vs_street" and row.get("op_vs_street_adj") is not None:
            txt += (f'<div class="fc-ytd"><small>ADJ</small> '
                    f'{WG.fmt(row["op_vs_street_adj"], "spct1")}</div>')
    elif key == "reaction":
        cls.append("fc-pos" if v >= 0 else "fc-neg")
        title = (f'{row.get("result_label", "")}: vs TOPIX from the close before the result '
                 f'to {row.get("reaction_end", "")}'
                 + ("" if row.get("reaction_settled") else " (so far — under 5 days)"))
        if not row.get("reaction_settled"):
            cls.append("wl-est")
    elif key == "rr":
        hurdle = row.get("_rr_hurdle", WG.DEFAULTS["rr_hurdle"])
        if v >= hurdle:
            cls.append("wl-buy")
            title = f"Clears your {hurdle:.0f}:1 hurdle"
        elif v < 1:
            cls.append("fc-neg")
            title = "Less upside to exit than downside to bear"
        else:
            title = f"Below your {hurdle:.0f}:1 hurdle"
    elif key == "days_exit":
        if v >= 20:
            cls.append("fc-neg")
        elif v >= 5:
            cls.append("wl-warn")
        title = row.get("liq_tier", "")
    elif key == "vs_munger" and v <= 0:
        cls.append("wl-buy")
        title = "At or below your Munger price"
    elif key == "to_exit" and v < 0:
        cls.append("fc-neg")
        title = "Above your exit price"
    elif key == "review_date" and str(v) <= now_local().strftime("%Y-%m-%d"):
        cls.append("wl-warn")
        title = "Review date reached"
    elif key in ("pe_st", "pe_co") and row.get("split"):
        txt += "*"
        title = "A share split was detected; per-share figures are adjusted"
    t = f' title="{_safe_text(title)}"' if title else ""
    return f'<td class="{" ".join(cls)}"{t}>{txt}</td>'


def _watchlist_grid_html(rows: list, data: dict, groups: list, sort_label: str,
                         descending: bool, by_sector: bool) -> str:
    """The comparison grid as one HTML table: grouped headers, a sticky
    company column, rank shading within the list, and reference rows (sector
    medians across the universe, the list's own median, the universe median)."""
    groups_shown = [(g, cols) for g, cols in WG.GROUPS if g in groups]
    cols = [c for _, cs in groups_shown for c in cs]
    sort_key = {"Company": "name", "Mkt cap ¥bn": "mcap_bn"}.get(
        sort_label, next((k for lbl, k, *_ in cols if lbl == sort_label), "name"))
    rows = WG.sort_rows(rows, sort_key, descending)
    if sort_key == "name" and not descending:
        rows = sorted(rows, key=lambda r: (r.get("name") or "").lower())
    shades = {k: WG.rank_shades(rows, k, d) for _, k, _, d in cols}
    idx = {id(r): i for i, r in enumerate(rows)}
    n_cols = 3 + len(cols)

    h = ['<div class="wl-wrap"><table class="wl-grid"><thead><tr>'
         '<th class="wl-first" rowspan="2">Company</th>'
         '<th rowspan="2">Mkt cap<br>¥bn</th><th rowspan="2">Price<br>¥</th>']
    for g, cs in groups_shown:
        h.append(f'<th class="wl-grp wl-gs" colspan="{len(cs)}">{_safe_text(g)}</th>')
    h.append('</tr><tr>')
    for _, cs in groups_shown:
        for j, (lbl, k, _, _) in enumerate(cs):
            mark = (" ▼" if descending else " ▲") if k == sort_key else ""
            h.append(f'<th class="{"wl-gs" if j == 0 else ""}">{_safe_text(lbl)}{mark}</th>')
    h.append('</tr></thead><tbody>')

    def body_row(r):
        sub = [_safe_text(r["code"])]
        if not by_sector:
            sub.append(_safe_text(r.get("sector", "")))
        if r.get("news"):
            sub.append(f'📰 {r["news"]}')
        if not r.get("covered"):
            sub.append('<span class="wl-warn" title="Not in the collected universe yet: '
                       'forecasts arrive after the next weekly collection">no forecasts yet</span>')
        _nm = _safe_text(r.get("name") or r["code"])
        out = [f'<tr><td class="wl-first"><a class="wl-x" href="{_wl_remove_href(r["code"])}" '
               f'target="_self" title="Remove {_nm} from the watchlist">✕</a>'
               f'<a href="{_research_href(r["code"])}" target="_self">{_nm}</a>'
               f'<div class="wl-sub">{" · ".join(sub)}</div></td>',
               f'<td>{WG.fmt(r.get("mcap_bn"), "n0") or "—"}</td>',
               (f'<td class="wl-est" title="Latest weekly close">{WG.fmt(r.get("price"), "n0")}</td>'
                if r.get("price_weekly") and r.get("price") else
                f'<td>{WG.fmt(r.get("price"), "n0") or "—"}</td>')]
        for _, cs in groups_shown:
            for j, (_, k, kind, _) in enumerate(cs):
                c = _wl_cell(r, k, kind, shades[k][idx[id(r)]])
                if j == 0:
                    c = c.replace('<td class="', '<td class="wl-gs ', 1)
                out.append(c)
        out.append('</tr>')
        return "".join(out)

    def ref_row(label: str, med: dict):
        out = [f'<tr class="wl-ref"><td class="wl-first">{_safe_text(label)}</td>',
               f'<td>{WG.fmt(med.get("mcap_bn"), "n0")}</td><td></td>']
        for _, cs in groups_shown:
            for j, (_, k, kind, _) in enumerate(cs):
                txt = (WG.fmt(med.get(k), kind)
                       if (k in med and kind not in ("text", "flags")) else "")
                out.append(f'<td class="{"wl-gs" if j == 0 else ""}">{txt}</td>')
        out.append('</tr>')
        return "".join(out)

    sec_med = data.get("sector_med") or {}
    if by_sector:
        by = {}
        for r in rows:
            by.setdefault(r.get("sector") or "Unclassified", []).append(r)
        for sector in sorted(by):
            h.append(f'<tr class="wl-sector"><td colspan="{n_cols}"><span class="wl-pin">'
                     f'{_safe_text(sector)} · {len(by[sector])}</span></td></tr>')
            h.extend(body_row(r) for r in by[sector])
            if sector in sec_med:
                h.append(ref_row(f'Sector median · universe (n={sec_med[sector]["_n"]})',
                                 sec_med[sector]))
    else:
        h.extend(body_row(r) for r in rows)

    # Yen levels differ by company, so a median of them means nothing.
    num_keys = ["mcap_bn"] + [k for _, k, kind, _ in cols
                              if kind not in ("text", "yen", "flags")]
    h.append('</tbody><tfoot>')
    h.append(ref_row(f"Watchlist median (n={len(rows)})", WG.medians(rows, num_keys)))
    if data.get("uni_med", {}).get("_n"):
        h.append(ref_row(f'Universe median (n={data["uni_med"]["_n"]})', data["uni_med"]))
    h.append('</tfoot></table></div>')

    tpx = data.get("topix") or {}
    tpx_txt = " · ".join(f"{p} {tpx[p]:+.1f}%" for p in ("3M", "6M", "12M")
                         if tpx.get(p) is not None)
    h.append('<div class="fc-legend" style="margin-bottom:1.1rem;">'
             '<span><span class="fc-key wl-good"></span>best third of the list on that measure'
             '</span><span><span class="fc-key wl-bad"></span>worst third</span>'
             '<span>Multiples on FY1 (first year still forecast); a loss-making or '
             'negative-book figure is left out of ranks and medians.</span>'
             '<span>OP vs street: latest result against the estimate logged the day before; '
             'hover for the period. ADJ = with logged one-offs taken out.</span>'
             '<span><i>Italic</i> price figures are measured from the weekly price history.'
             + (f' TOPIX: {tpx_txt}.' if tpx_txt else '') + '</span>'
             '<span>Days to exit: ¥100m at 20% of 20-day ADV; amber ≥5 days, red ≥20.</span>'
             '<span>Price vs Munger at or below 0% is in green: at or under your '
             'margin-of-safety price.</span>'
             '<span>Reward : risk = (exit − price) ÷ (price − bear); green when it clears '
             'your hurdle. Stock since result: vs TOPIX from the close before the result to '
             'the first weekly close at least 5 days on (italic until then).</span>'
             '<span>Flags: hover a chip for the reasoning; the full list is in Decisions '
             'waiting above.</span></div>')
    return "".join(h)


def _watchlist_grid_frame(rows: list):
    """The grid as a flat table for CSV / Excel, raw numbers (not text)."""
    import pandas as _pd
    head = [("Code", "code"), ("Company", "name"), ("Sector", "sector"),
            ("Mkt cap ¥bn", "mcap_bn"), ("Price ¥", "price"), ("FY1", "fy1")]
    pct_kinds = {"pct0", "pct1", "spct0", "spct1"}
    out = []
    for r in rows:
        rec = {lbl: r.get(k) for lbl, k in head}
        for g, cs in WG.GROUPS:
            for lbl, k, kind, _ in cs:
                v = r.get(k)
                # Fractions become percentages so the sheet reads like the grid.
                if kind in pct_kinds:
                    lbl = f"{lbl} (%)"
                    if isinstance(v, (int, float)):
                        v = round(v * 100, 2)
                rec[lbl] = v
        rec["OP vs street ADJ (%)"] = (round(r["op_vs_street_adj"] * 100, 2)
                                       if r.get("op_vs_street_adj") is not None else None)
        rec["Latest result"] = r.get("result_label", "")
        if rec.get("Reward : risk") == float("inf"):
            rec["Reward : risk"] = "∞"          # Excel has no infinity
        rec.pop("Flags", None)
        rec["Flags"] = "; ".join(f["short"] for f in r.get("flags") or [])
        rec["Action since"] = r.get("action_since") or ""
        rec["Note"] = r.get("note") or ""
        out.append(rec)
    return _pd.DataFrame(out)


def _research_href(code: str) -> str:
    """Link that reopens the app on the Research tab with `code` selected.

    A bare ?research=… would drop every other query parameter, and the
    text-size control keeps its setting in ?z. Carry it across so following
    the link does not silently reset the reader's font size."""
    _z = st.session_state.get("ui_zoom", ZOOM_DEFAULT)
    return f"?research={code}" + (f"&amp;z={_z}" if _z != ZOOM_DEFAULT else "")


def _wl_remove_href(key: str) -> str:
    """Link that reopens the app and removes `key` from the watchlist (handled
    once, right after the watchlist sync). Carries ?z like _research_href."""
    from urllib.parse import quote
    _z = st.session_state.get("ui_zoom", ZOOM_DEFAULT)
    return f"?wl_remove={quote(key, safe='')}" + (f"&amp;z={_z}" if _z != ZOOM_DEFAULT else "")


def _zoom_step(delta: int):
    """Move one step along ZOOM_STEPS.

    Wired as an on_click callback rather than a branch on the button's return
    value, because Streamlit runs callbacks *before* it reruns the script — so
    the style block at the top of this file already sees the new size on the
    very next pass, with no st.rerun() needed to catch up."""
    _z = st.session_state.ui_zoom
    _i = ZOOM_STEPS.index(_z) if _z in ZOOM_STEPS else ZOOM_STEPS.index(ZOOM_DEFAULT)
    _set_zoom(ZOOM_STEPS[max(0, min(len(ZOOM_STEPS) - 1, _i + delta))])


def render_text_size_control():
    """A −/+ stepper, set small and right-aligned in the toolbar row.

    Sits with Refresh and Clear, above the tabs, so it is reachable whichever
    tab you are reading, and quiet enough to disappear until you go looking
    for it — which is the whole brief: this is set once, not read.

    Not inside an expander. An expander re-asserts its collapsed state on every
    rerun, so the panel snapped shut after the first tap and had to be reopened
    for the second — a stepper is only worth having if you can press it twice."""
    _z = st.session_state.ui_zoom
    _idx = ZOOM_STEPS.index(_z) if _z in ZOOM_STEPS else ZOOM_STEPS.index(ZOOM_DEFAULT)
    # A keyed container rather than st.columns: Streamlit stacks columns
    # vertically below a mobile breakpoint, which turned the stepper into three
    # rows on the phone it exists for. A container is a flex column by default,
    # so one CSS property turns it into the row instead — and it cannot stack.
    with st.container(key="zoombar"):
        # No help= on either button. It wraps them in a tooltip layer that
        # renders a second, zero-size copy of the button and squashes the real
        # one into an oval — and a hover tooltip is no use on a phone.
        # U+2212 minus, not a hyphen: it matches the plus in weight and width.
        st.button("−", key="zoom_dec", disabled=_idx == 0,
                  on_click=_zoom_step, args=(-1,))
        st.markdown(f'<div class="zoom-readout">{_z}%</div>', unsafe_allow_html=True)
        st.button("+", key="zoom_inc", disabled=_idx == len(ZOOM_STEPS) - 1,
                  on_click=_zoom_step, args=(1,))

# ── MSCI Sectors ──────────────────────────────────────────────────────────────
MSCI_SECTORS = [
    ("Energy", "⛽"), ("Materials", "🏭"), ("Industrials", "⚙️"),
    ("Consumer Discretionary", "🛍️"), ("Consumer Staples", "🛒"),
    ("Health Care", "💊"), ("Financials", "🏦"),
    ("Information Technology", "💻"), ("Communication Services", "📡"),
    ("Utilities", "💡"), ("Real Estate", "🏢"), ("General / Macro", "🗾"),
]

# ── Session state ─────────────────────────────────────────────────────────────
for key, default in [
    ("articles", {}), ("last_fetch", None), ("selected_sector", None),
    ("market_data", None), ("movers", None), ("foreign_flow", None),
    ("sentiment_scores", {}), ("watchlist_hits", {}),
    ("last_market_fetch", None),
    ("source_cache", {}),
    ("source_map", {}),
    ("source_selected", None),
    ("source_group", None),
    # Market / JPX
    ("jpx_movers", {}), ("topix_returns", {}),
    ("screen_data", []), ("screen_last_fetch", None), ("wl_perf", {}),
    # Breaking news
    ("breaking_news", []), ("breaking_last_fetch", None),
    # Filings
    ("filings", []), ("filings_last_fetch", None),
    # AI summaries
    ("ai_market_wrap", None), ("ai_market_wrap_ts", None), ("ai_market_wrap_idx", {}),
    # Earnings / J-Quants
    ("earnings_cal", []), ("earnings_last_fetch", None),
    ("earnings_mkt_ts", None),
    ("mktcap_map", {}), ("mktcap_loaded_ts", None), ("mktcap_load_attempted", False),
    ("perf_3m_map", {}), ("perf_3m_loaded_ts", None),
    ("earnings_auto_loaded", False),
    ("earnings_perf", {}), ("fin_summary_cache", {}),
    # Research tab forecast panel (consensus / guidance / valuation)
    ("consensus_map", {}), ("fundamentals_map", {}), ("jpx400_map", {}),
    ("consensus_run", {}),
    ("consensus_manual_map", {}), ("consensus_loaded_ts", None),
    ("consensus_load_attempted", False),
    ("research_prices_map", {}), ("research_prices_attempted", False),
    ("consensus_shot_parse", None),
]:
    if key not in st.session_state:
        st.session_state[key] = default

# ── GitHub repo config (used by Screener, Earnings Calendar, Research tab,
#    and durable AI-summary/research-link storage) ─────────────────────────────
_ec_repo_default = "chernyeh/japan.news.digest"
_gh_token = None
try:
    _ec_repo = st.secrets.get("GITHUB_REPO", _ec_repo_default)
    _gh_token = st.secrets.get("GITHUB_TOKEN", None)
except Exception:
    _ec_repo = _ec_repo_default

# ── Gloomberg (the portfolio app) ─────────────────────────────────────────────
# Its address, for the "↗ Gloomberg" link beside a company in Research, which
# opens that company's holding or watchlist entry there (?ticker=7203.T). Set
# GLOOMBERG_URL in the Streamlit secrets; with none set the link is not drawn.
# Only https addresses are used: this goes straight into an href.
_gloomberg_url = (get_secret("GLOOMBERG_URL") or "").strip().rstrip("/")
GLOOMBERG_URL = _gloomberg_url if _gloomberg_url.startswith("https://") else ""


def gloomberg_link(code: str) -> str:
    """The Gloomberg address for a TSE code, or '' when no address is set."""
    from urllib.parse import quote
    c = str(code or "").strip().upper()
    if not GLOOMBERG_URL or not (len(c) == 4 and c.isalnum()):
        return ""
    return f"{GLOOMBERG_URL}/?ticker={quote(c)}.T"

# ── Watchlist: pull the durable copy down once per session ────────────────────
# The local watchlist.json is only a cache and is wiped on every Streamlit Cloud
# restart; data/watchlist.json in the repo is the copy that survives. Done once
# per session behind a sentinel, because load_watchlist() runs several times per
# rerun and cannot afford an HTTP round trip each time.
#
# What the sync found is kept, because "is my list actually saved?" was the
# question nothing answered: the repo never had a data/watchlist.json, so the
# list lived only in the cache and emptied itself on every restart, and the
# warning from a failed save was shown on the Research tab rather than here.
if "watchlist_synced" not in st.session_state:
    st.session_state.watchlist_synced = True
    try:
        _wl_sync = watchlist_sync_and_report(_ec_repo, _gh_token or "")
        st.session_state.watchlist_remote_found = _wl_sync["remote_found"]
        if _wl_sync["seed"] is not None:
            st.session_state.watchlist_save_result = _wl_sync["seed"]
    except Exception as _wl_e:
        print(f"Watchlist sync error: {_wl_e}")
        st.session_state.watchlist_save_result = (False, f"Could not read the saved watchlist: {_wl_e}")

# ── Arriving from a ✕ in the watchlist grid (?wl_remove=CODE) ────────────────
# Removal happens here, after the sync above, so the freshly pulled list is
# what is edited. The param is consumed so a reload does not repeat it. The
# entry as it was is handed to the flash message, whose Undo puts it back with
# its thesis figures — the cross is one click, so the way back must be too.
_wl_rm_req = str(st.query_params.get("wl_remove", "")).strip()
if _wl_rm_req:
    del st.query_params["wl_remove"]
    st.session_state.wl_open_tab = True
    _wl_rm_ents = load_watchlist_entries()
    if _wl_rm_req in _wl_rm_ents:
        _wl_rm_gone = {_wl_rm_req: _wl_rm_ents[_wl_rm_req]}
        _wl_rm_name = WL.display_name(_wl_rm_req, _wl_rm_ents[_wl_rm_req], NAMES_LOOKUP)
        _ok, _msg = WL.remove_many([_wl_rm_req], _ec_repo, _gh_token or "")
        st.session_state.watchlist_save_result = (_ok, _msg)
        if _ok:
            st.session_state.watchlist_remote_found = True
        st.session_state.watchlist_flash = (
            ("success", f"Removed {_wl_rm_name} from the watchlist.", _wl_rm_gone) if _ok else
            ("warning", f"Removed {_wl_rm_name} for this session only — {_msg}", _wl_rm_gone))
        st.session_state.pop("wl_grid_cache", None)

# ── Restore from shared cache on first page load of a new session ─────────────
if "_cache_loaded" not in st.session_state:
    _c = _get_app_cache()

    # One-time (per running process, not per session) hydration of AI briefings
    # from the durable GitHub-backed store. The in-memory shared cache above is
    # wiped on every app restart/redeploy — this fills it back in so a briefing
    # generated before the restart is still there instead of needing a re-click.
    if not _c.get("ai_summaries_hydrated"):
        _c["ai_summaries_hydrated"] = True
        try:
            for _sk, _entry in load_summaries_from_github(_ec_repo, _gh_token).items():
                if _sk not in _c["ai_summaries"]:  # don't clobber anything generated this run
                    try:
                        _ts_dt = datetime.fromisoformat(_entry["ts"]) if _entry.get("ts") else None
                    except ValueError:
                        _ts_dt = None
                    _c["ai_summaries"][_sk]            = _entry.get("text", "")
                    _c["ai_summaries"][_sk + "_ts"]     = _ts_dt
                    _c["ai_summaries"][_sk + "_idx"]    = _entry.get("idx", {})
        except Exception as _hyd_e:
            print(f"AI summaries hydration error: {_hyd_e}")

    if _c["articles"]:
        st.session_state.articles          = _c["articles"]
        st.session_state.source_map        = _c["source_map"]
        st.session_state.sentiment_scores  = _c["sentiment_scores"]
        st.session_state.watchlist_hits    = _c["watchlist_hits"]
        st.session_state.last_fetch        = _c["last_fetch"]
    if _c["market_data"]:
        st.session_state.market_data       = _c["market_data"]
        st.session_state.movers            = _c["movers"]
        st.session_state.last_market_fetch = _c["last_market_fetch"]
    if _c["breaking_news"]:
        st.session_state.breaking_news       = _c["breaking_news"]
        st.session_state.breaking_last_fetch = _c["breaking_last_fetch"]
    if _c.get("filings"):
        st.session_state.filings             = _c["filings"]
        st.session_state.filings_last_fetch  = _c["filings_last_fetch"]
    for _sk, _sv in _c.get("ai_summaries", {}).items():
        if _sk not in st.session_state:
            # Discard old-format briefings that used [LINK](url) instead of [N] citations
            if isinstance(_sv, str) and "](" in _sv and "[LINK]" in _sv.upper():
                continue  # force regeneration
            st.session_state[_sk] = _sv
    # Also restore _idx lookups for citation rendering
    for _sk in list(st.session_state.keys()):
        if _sk.endswith("_idx") and _sk not in st.session_state:
            _cached_idx = _c.get("ai_summaries", {}).get(_sk)
            if _cached_idx:
                st.session_state[_sk] = _cached_idx
    st.session_state._cache_loaded = True


# ── In-Brief panel helper ─────────────────────────────────────────────────────
# Terms used to spot "named-stock big price move" headlines for the In-Brief
# panel's price-movers section. Kept inline (not imported from collector) so the
# panel logic stays self-contained.
_IN_BRIEF_PRICE_MOVE_TERMS = (
    "plunge", "slump", "surge", "tumble", "jump", "soar", "sink",
    "limit up", "limit down",
    "急落", "急騰", "急伸", "急反発", "ストップ高", "ストップ安",
)
_IN_BRIEF_TSE_CODE_RE_PY = __import__("re").compile(r"\b\d{4}\b")


def _article_url(a) -> str:
    return a.get("url", "") or ""


def _article_headline_text(a) -> str:
    return ((a.get("translated_title") or a.get("title") or a.get("original_title") or "") +
            " " + (a.get("original_title") or "")).lower()


def _build_in_brief_items(pool_all, briefing_pool, max_per_section: int = 4):
    """Return an ordered list of (section_label, emoji, [articles]) tuples for
    the In-Brief panel. Each article appears in at most one section
    (first-section-wins). Articles already in `briefing_pool[:20]` are skipped
    so the panel never duplicates a full AI bullet above it.
    """
    try:
        from watchlist import KNOWN_COMPANIES
        # Flatten all aliases into a single lowercase set for fast matching.
        known_aliases = {alias.lower() for aliases in KNOWN_COMPANIES.values() for alias in aliases}
    except Exception:
        known_aliases = set()

    # URLs that already appear at the top of the briefing — skip in the panel.
    top_briefing_urls = {_article_url(a) for a in (briefing_pool or [])[:20] if _article_url(a)}
    seen_urls = set(top_briefing_urls)

    pe_actions = {"shareholder_selldown", "activist_stake",
                  "ma_acquirer", "ma_target", "ma_rumour"}

    def _take(predicate, limit):
        out = []
        for a in pool_all:
            if len(out) >= limit:
                break
            url = _article_url(a)
            if not url or url in seen_urls:
                continue
            if predicate(a):
                out.append(a)
                seen_urls.add(url)
        return out

    sections = []

    # 1. Activists & PE moves — corporate-action driven.
    pe_items = _take(lambda a: a.get("corp_action") in pe_actions, max_per_section)
    if pe_items:
        sections.append(("Activists & PE moves", "🦅", pe_items))

    # 2. Price movers — high-value AND a sharp-price-move term AND a company/TSE code.
    def _is_price_mover(a):
        if not a.get("high_value"):
            return False
        text = _article_headline_text(a)
        if not any(term in text for term in _IN_BRIEF_PRICE_MOVE_TERMS):
            return False
        if a.get("company_code"):
            return True
        if _IN_BRIEF_TSE_CODE_RE_PY.search(text):
            return True
        return any(alias in text for alias in known_aliases) if known_aliases else False

    mover_items = _take(_is_price_mover, max_per_section)
    if mover_items:
        sections.append(("Price movers", "📉", mover_items))

    # 3. Watchlist mentions — the companies on *your* watchlist, matched on
    #    ticker and name. This used to match the 30 hardcoded KNOWN_COMPANIES
    #    whatever the list held, so it showed Toyota and Sony under a
    #    "Watchlist" label to someone watching neither.
    try:
        _wl_alias = [(c, WL.get_company_aliases(WL.display_name(c, e, NAMES_LOOKUP), c))
                     for c, e in load_watchlist_entries().items()
                     if not c.startswith("_unresolved:")]
    except Exception:
        _wl_alias = []
    if _wl_alias:
        watch_items = _take(lambda a: any(WL.article_matches(a, _al, _c) for _c, _al in _wl_alias),
                            max_per_section)
        if watch_items:
            sections.append(("Watchlist mentions", "👀", watch_items))

    # 4. Macro notes — high-value macro headlines not covered above.
    macro_items = _take(
        lambda a: a.get("news_type") == "macro" and a.get("high_value"),
        max_per_section,
    )
    if macro_items:
        sections.append(("Macro notes", "🌐", macro_items))

    total = sum(len(items) for _, _, items in sections)
    if total < 3:
        return []
    return sections


def _render_in_brief_panel(sections) -> str:
    """Render the In-Brief panel as HTML. Empty string if no sections."""
    if not sections:
        return ""
    parts = ['<div class="in-brief-panel">',
             '<div class="in-brief-title">✦ In Brief — Also Notable</div>',
             '<div class="in-brief-grid">']
    for label, emoji, items in sections:
        parts.append('<div class="in-brief-section">')
        parts.append(f'<div class="in-brief-section-title">{emoji} {label}</div>')
        parts.append('<ul class="in-brief-list">')
        for a in items:
            title = a.get("title") or a.get("translated_title") or a.get("original_title", "")
            url   = _article_url(a) or "#"
            src   = a.get("source", "")
            pub_dt = a.get("pub_dt")
            time_str = ""
            if pub_dt:
                try:
                    time_str = format_local_dt(pub_dt)
                except Exception:
                    time_str = ""
            meta = src + (" · " + time_str if time_str else "")
            parts.append(
                '<li>'
                f'<a href="{_safe_url(url)}" target="_blank">{_safe_text(title)}</a>'
                f'<div class="in-brief-meta">{_safe_text(meta)}</div>'
                '</li>'
            )
        parts.append('</ul></div>')
    parts.append('</div></div>')
    return "".join(parts)


def _build_magazine_features(pool_all, max_items: int = 8):
    """Long-form magazine features (週刊東洋経済, 週刊ダイヤモンド, President,
    Zaikai, JBpress) from the 24h pool, de-duplicated and newest first.

    These pieces are flagged at fetch time (is_magazine_feature) so they can be
    surfaced in their own block regardless of how the ranked briefing pool falls.
    """
    seen, out = set(), []
    for a in pool_all or []:
        if not a.get("is_magazine_feature"):
            continue
        url = _article_url(a)
        if not url or url in seen:
            continue
        seen.add(url)
        out.append(a)
    out.sort(key=lambda a: a.get("pub_dt") or datetime.min, reverse=True)
    return out[:max_items]


def _render_magazine_features(items) -> str:
    """Render the Weekly Magazine Features block as HTML. Empty if no items."""
    if not items:
        return ""
    parts = ['<div class="in-brief-panel">',
             '<div class="in-brief-title">📕 Weekly Magazine Features</div>',
             '<ul class="in-brief-list">']
    for a in items:
        title = a.get("title") or a.get("translated_title") or a.get("original_title", "")
        url   = _article_url(a) or "#"
        src   = a.get("source", "")
        pub_dt = a.get("pub_dt")
        time_str = ""
        if pub_dt:
            try:
                time_str = format_local_dt(pub_dt)
            except Exception:
                time_str = ""
        meta = src + (" · " + time_str if time_str else "")
        parts.append(
            '<li>'
            f'<a href="{_safe_url(url)}" target="_blank">{_safe_text(title)}</a>'
            f'<div class="in-brief-meta">{_safe_text(meta)}</div>'
            '</li>'
        )
    parts.append('</ul></div>')
    return "".join(parts)


# ── AI Summary helper ─────────────────────────────────────────────────────────
def _summary_to_html(text: str, art_index: dict = None) -> str:
    """Convert AI summary markdown to styled HTML.
    art_index: optional dict of {int: {source, url}} for resolving [N] citations.
    """
    import re as _re2, html as _html2
    lines  = text.split("\n")
    out    = []
    in_ul  = False
    in_intro = True   # first paragraph(s) before any ## header get styled as intro
    # Whether the intro-block <div> is actually open. Tracked explicitly: the
    # old test ("has any <div class> been emitted?") was fooled by a leading
    # "# Title" line, so the intro never opened but its </div> was still
    # written -- closing the enclosing .ai-summary box instead, which left
    # every section after the intro rendered outside the panel.
    intro_open = False

    for line in lines:
        line = line.rstrip()

        # Convert **bold** → <strong>
        line = _re2.sub(r"\*\*(.*?)\*\*", r"<strong>\1</strong>", line)

        # Resolve [N] citation markers → source pills
        if art_index:
            def _resolve_idx(m):
                try:
                    idx = int(m.group(1))
                    info = art_index.get(idx, {})
                    _src = info.get("source", "")
                    _u   = info.get("url", "")
                    if _src and _u and _u.startswith("http") and len(_u) > 12:
                        _display = _src if len(_src) <= 30 else _src[:28] + "…"
                        return f'<a class="summary-link" href="{_safe_url(_u)}" target="_blank">{_display}</a>'
                    elif _src:
                        return f'<span class="summary-source-text">{_src}</span>'
                except (ValueError, AttributeError):
                    pass
                return ''  # remove unresolvable [N] markers cleanly
            # Resolve [N] citations
            line = _re2.sub(r"\[(\d+)\]", _resolve_idx, line)
            # Also handle legacy (Headline N) format
            def _resolve_headline(m):
                try:
                    idx = int(m.group(1))
                    info = art_index.get(idx, {})
                    _src = info.get("source", "")
                    _u   = info.get("url", "")
                    if _src and _u and _u.startswith("http"):
                        _display = _src if len(_src) <= 30 else _src[:28] + "…"
                        return f'<a class="summary-link" href="{_safe_url(_u)}" target="_blank">{_display}</a>'
                    elif _src:
                        return f'<span class="summary-source-text">{_src}</span>'
                except (ValueError, AttributeError):
                    pass
                return ''  # remove (Headline N) cleanly
            line = _re2.sub(r"\(Headline\s+(\d+)\)", _resolve_headline, line)

        # Convert [Source Name](url) → source-labelled button (legacy format)
        def _make_link(m):
            _label = m.group(1).strip()
            _u     = m.group(2).strip()
            if not _u or not _u.startswith("http") or len(_u) < 12:
                return _label
            _display = _label if len(_label) <= 40 else _label[:38] + "…"
            return f'<a class="summary-link" href="{_safe_url(_u)}" target="_blank">{_display}</a>'
        line = _re2.sub(r"\[([^\]]+)\]\(([^)]+)\)", _make_link, line)

        if line.startswith("### "):
            # Sub-heading inside a section (the Company Briefs block uses
            # them); without this branch the "###" printed as literal text.
            if in_ul:
                out.append("</ul>"); in_ul = False
            if intro_open:
                out.append("</div>"); intro_open = False
            in_intro = False
            out.append(f'<div class="ai-h3">{line[4:]}</div>')

        elif line.startswith("## "):
            if in_ul:
                out.append("</ul>"); in_ul = False
            if intro_open:
                out.append("</div>"); intro_open = False
            in_intro = False
            out.append(f'<div class="ai-h2">{line[3:]}</div>')

        elif line.startswith("# "):
            if in_ul:
                out.append("</ul>"); in_ul = False
            if intro_open:
                out.append("</div>"); intro_open = False
            # A leading title keeps the paragraph under it styled as the intro.
            if out:
                in_intro = False
            out.append(f'<div class="ai-h2">{line[2:]}</div>')

        elif line.startswith("- ") or line.startswith("* "):
            if intro_open:
                out.append("</div>"); intro_open = False
            in_intro = False
            if not in_ul:
                out.append("<ul>"); in_ul = True
            bullet_text = line[2:]
            # Auto-append source pill by keyword matching against art_index
            # Skip if bullet already has inline citation links from [N] resolution
            if art_index and 'summary-link' not in bullet_text:
                best_idx, best_score = None, 0
                bullet_lower = bullet_text.lower()
                for _ai, _ad in art_index.items():
                    if not _ad.get("url"):
                        continue
                    _title = (_ad.get("title_for_match") or "").lower()
                    _title_words = [w for w in _re2.sub(r"[^a-z0-9 ]", "", _title).split() if len(w) > 3]
                    score = sum(1 for w in _title_words if w in bullet_lower)
                    if score > best_score:
                        best_score = score
                        best_idx = _ai
                if best_idx and best_score >= 1:
                    _src = art_index[best_idx].get("source", "")
                    _u   = art_index[best_idx].get("url", "")
                    _disp = _src if len(_src) <= 40 else _src[:38] + "…"
                    if _src and _u and _u.startswith("http"):
                        bullet_text += f' <a class="summary-link" href="{_safe_url(_u)}" target="_blank">{_disp}</a>'
                    elif _src:
                        bullet_text += f' <span class="summary-source-text">{_disp}</span>'
            out.append(f"<li>{bullet_text}</li>")

        elif line.strip() == "" or line.strip() == "---" or line.strip() == "***":
            if in_ul:
                out.append("</ul>"); in_ul = False

        else:
            if in_ul:
                out.append("</ul>"); in_ul = False
            if in_intro and not intro_open:
                out.append('<div class="intro-block">'); intro_open = True
            out.append(f"<p>{line}</p>")

    if in_ul:
        out.append("</ul>")
    if intro_open:
        out.append("</div>")
    return "\n".join(out)


def _action_badge(a, css_class: str = "hv-badge") -> str:
    """Headline badge for a corporate action.

    Prefers the classifier's own label ("🔄 Buyback", "🎯 Guidance ▲") over
    the generic star, which only says a keyword matched. Falls back to that
    star for articles the classifier never saw."""
    _act = a.get("corp_action") or "none"
    _meta = CORP_ACTION_META.get(_act) or {}
    if _act != "none" and _meta.get("label"):
        return f'<span class="{css_class}">{_meta.get("emoji", "")} {_meta["label"]}</span>'
    return f'<span class="{css_class}">★ Corp Action</span>' if a.get("high_value") else ""


def _safe_url(url: str) -> str:
    """Sanitize a URL for safe insertion into an HTML href attribute."""
    if not url or url == "#":
        return "#"
    import re as _re_url, html as _html_url
    # Strip whitespace and control characters
    url = _re_url.sub(r'[\x00-\x1f\x7f]', '', url.strip())
    # Escape & for HTML attribute context
    url = url.replace("&", "&amp;")
    # Must start with http
    if not url.startswith("http"):
        return "#"
    return url


def _safe_text(text: str) -> str:
    """Escape text for safe insertion into HTML."""
    import html as _h
    return _h.escape(str(text)) if text else ""


@st.fragment(run_every=2)
def _render_ai_summary_progress(session_key: str):
    """Auto-refreshing status pill shown while a background summary generation
    is in flight. Polls the shared cache every 2s; once the background thread
    finishes (or errors), triggers a full app rerun so the parent call site
    picks up and renders the final result — this keeps working even if the
    user switched to another tab/app while the generation was running."""
    _status = _get_app_cache()["ai_summaries"].get(session_key + "_status")
    if _status == "running":
        st.markdown(
            '<div style="font-size:0.7rem;color:#9B8B7A;padding:0.3rem 0;">'
            '⏳ Generating AI summary in the background — this continues even if '
            'you switch tabs or apps.</div>',
            unsafe_allow_html=True
        )
    else:
        st.rerun()


def render_ai_summary(articles: list, context: str, session_key: str, max_articles: int = 60,
                      _override_btn=None, model: str = models.SUMMARY_MODEL_FAST,
                      max_tokens: int = models.SUMMARY_MAX_TOKENS_FAST, prompt_extra: str = ""):
    """
    Renders an AI-powered summary panel with a Generate button.
    Uses the Anthropic API (ANTHROPIC_API_KEY in Streamlit Secrets).
    articles: list of article dicts with title/translated_title/url/source/pub_date
    context:  short description for the prompt ("last 24h news", "co filings today", etc.)
    session_key: unique key for caching the summary in session_state
    """

    _ai_cache   = _get_app_cache()["ai_summaries"]
    _status_key = session_key + "_status"
    _error_key  = session_key + "_error"

    if session_key not in st.session_state:
        st.session_state[session_key]           = _ai_cache.get(session_key)
        st.session_state[session_key + "_ts"]   = _ai_cache.get(session_key + "_ts")
        st.session_state[session_key + "_idx"]  = _ai_cache.get(session_key + "_idx", {})

    # Sync from shared cache *before* anything below reads session_state, so
    # every element rendered this run (the button row and the summary body)
    # agrees on the same "generated at" timestamp — picks up results/errors
    # from the background thread, whether kicked off by this session or another.
    if _ai_cache.get(session_key) and _ai_cache.get(session_key + "_ts") != st.session_state.get(session_key + "_ts"):
        st.session_state[session_key]          = _ai_cache.get(session_key)
        st.session_state[session_key + "_ts"]  = _ai_cache.get(session_key + "_ts")
        st.session_state[session_key + "_idx"] = _ai_cache.get(session_key + "_idx", {})

    if _override_btn is not None:
        # Button already rendered by caller — do NOT create another one.
        # The "generated at" timestamp is shown once, in the summary body below.
        gen_btn = _override_btn
    else:
        col_s1, col_s2 = st.columns([4, 1])
        with col_s2:
            gen_btn = st.button("✨ Summarise", key=f"btn_{session_key}", use_container_width=True)
        with col_s1:
            if st.session_state.get(session_key):
                st.markdown(
                    '<div style="font-size:0.68rem;color:#9B8B7A;padding-top:0.45rem;">'
                    '✨ AI briefing · click Summarise to refresh</div>',
                    unsafe_allow_html=True
                )


    if gen_btn:
        if not articles:
            st.warning("No articles to summarise — fetch news first.")
        else:
            try:
                import anthropic as _anthropic
            except ImportError:
                st.error("The `anthropic` package is not installed. Add `anthropic>=0.25.0` to requirements.txt and redeploy.")
                st.stop()
            api_key = get_secret("ANTHROPIC_API_KEY")
            if not api_key:
                st.warning("ANTHROPIC_API_KEY not found in Streamlit Secrets.")
                with st.expander("How to add it"):
                    st.markdown("""
1. Go to [console.anthropic.com](https://console.anthropic.com/) and sign in (or create a free account)
2. Navigate to **API Keys** and create a new key
3. In Streamlit Cloud, open your app → **⋮ menu → Settings → Secrets**
4. Add this line (paste your actual key):
ANTHROPIC_API_KEY = "sk-ant-..."
5. Click **Save** — the app restarts in ~30 seconds and summaries will work
""")
            elif _ai_cache.get(_status_key) == "running":
                pass  # a generation is already in flight for this key — don't start another
            else:
                # Build article list for the prompt (newest first, capped)
                subset = articles[:max_articles]
                # Build index lookup: article number → {source, url}
                _art_index = {}
                lines = []
                for i, a in enumerate(subset, 1):
                    title  = a.get("title") or a.get("translated_title") or a.get("original_title","")
                    url    = a.get("url","")
                    source = a.get("source","")
                    pub    = a.get("pub_date","")
                    _art_index[i] = {"source": source, "url": url, "title_for_match": title}
                    lines.append(f"{i}. [{source}] {title} ({pub})")
                article_text = "\n".join(lines)

                prompt = f"""You are an investment analyst helping a Malaysian fundamental investor monitor Japan equities and macroeconomics.

Here are {len(subset)} headlines from {context}:

{article_text}

Write a COMPLETE, INVESTMENT-FOCUSED briefing. For each story, go beyond the headline — provide context, historical levels where relevant (e.g. previous interest rate levels, prior guidance figures, historical precedent), and flag whether this is part of a trend or a one-off event. Highlight actionable implications for stock or sector positioning.

Structure (follow this top-to-bottom order):

1. Opening paragraph (3-4 sentences): overall market tone, dominant themes across BOTH macro and corporate news, and the top investment implication.

2. **Macro, policy & business clusters FIRST** — these come before any company briefs and form the bulk of the briefing. Use ## headers, one per cluster, grouped logically. Treat the headline list as a checklist: do not silently drop a macro, policy, sectoral, or business-trend item that has real investment implications.
   Cluster examples (use what fits the day's news): "BOJ & Rates", "Yen & FX", "Trade & Geopolitics", "Government Policy & Regulation", "Energy & Commodities", "Industry & Sector Trends", "Supply Chain & Raw Materials", "Tech & Semiconductors", "Auto & Mobility", "Banks & Financials", "Real Estate & Construction", "Business Features & Macro Analyses" (e.g. Toyo Keizai, Diamond, President in-depth pieces).
   Under each cluster: 2-4 sentence bullets that lead with the key fact, add context/comparison (e.g. "vs prior quarter", "first time since...", "X-year high/low", previous policy-rate level), and state the investment implication.

3. **## Company Briefs** — single ## section at the END, just before What to Watch. Cover single-name corporate developments here: earnings & guidance, M&A, shareholder activity (selldowns, activist stakes, PE exits, lock-up expiries), executive changes, contract wins/losses, regulatory actions, and single-stock price moves with their company-specific cause. Use **sub-bullets grouped by event type** (e.g. one parent bullet "Earnings & guidance:" then sub-bullets per name; another "Shareholder activity:" with KKR/Kokusai-class items; another "M&A & restructuring:"). Each item can be 1-2 sentences — be concise; the goal is breadth across names, not depth per name. Ensure stake-sale / PE-exit / activist stories make it into this section when present in the headline pool — they are highly actionable.

4. **## What to Watch** — 3-5 forward-looking points with specific catalysts to monitor (data releases, BOJ meetings, earnings dates, expected M&A closings, etc.).

Format rules:
- ## headers for each cluster and for "Company Briefs" / "What to Watch".
- Macro/business bullets: 2-4 sentences as above.
- Company Briefs sub-bullets: 1-2 sentences each, terse.
- Cite sources using [N] at the end of each bullet where N is the headline number from the list above (e.g. [12] or [12][15]). Use only numbers, no other brackets or URLs.
- Do NOT write (Headline N) — use [N] only.
- Cover every meaningful story across BOTH macro and micro — do not skip or truncate.
- Company Briefs goes at the bottom; do not let it crowd out macro/business clusters above. Macro/business analysis should account for roughly two-thirds of the briefing's bulk.
- No preamble, no filler, no generic observations.
{prompt_extra}
IMPORTANT: Complete the entire briefing including What to Watch. Never truncate mid-bullet.

Respond only with the briefing."""

                # Run the actual API call on a background thread, writing results
                # into the shared cross-session cache (not st.session_state, which
                # isn't safe to touch off the script-run thread). This decouples
                # generation from this particular script run, so it keeps going
                # even if the user switches tabs/apps or the connection drops —
                # the polling fragment below picks up the result once it lands.
                _ai_cache[_status_key] = "running"
                _ai_cache.pop(_error_key, None)

                _effort = models.effort_for(model, get_secret("SUMMARY_EFFORT", ""))

                def _bg_generate(_prompt=prompt, _idx=_art_index, _model=model, _max_tokens=max_tokens,
                                  _effort=_effort, _api_key=api_key, _session_key=session_key,
                                  _status_key=_status_key, _error_key=_error_key, _ai_cache=_ai_cache):
                    try:
                        _client = _anthropic.Anthropic(api_key=_api_key)
                        # models.call streams and picks the request options this
                        # model accepts — the deep model thinks before it writes,
                        # so the reply is not simply content[0].
                        _text = models.call(_client, _model, _prompt, _max_tokens, _effort)
                        _ts_dt = now_local()
                        _ai_cache[_session_key]          = _text
                        _ai_cache[_session_key + "_ts"]  = _ts_dt
                        _ai_cache[_session_key + "_idx"] = _idx
                        _ai_cache[_status_key]           = "done"
                        # Persist durably so this briefing survives an app restart/redeploy
                        # and shows up on other devices, not just this running process.
                        try:
                            _dsk_ok, _dsk_msg = save_summary_to_github(
                                _ec_repo, _gh_token, _session_key, _text, _ts_dt.isoformat(), _idx
                            )
                            if not _dsk_ok:
                                print(f"AI summary not persisted durably ({_session_key}): {_dsk_msg}")
                        except Exception as _dsk_err:
                            print(f"AI summary durable-save error ({_session_key}): {_dsk_err}")
                    except Exception as _bg_err:
                        _ai_cache[_status_key] = "error"
                        _ai_cache[_error_key]  = str(_bg_err)

                threading.Thread(target=_bg_generate, daemon=True).start()

    if _ai_cache.get(_status_key) == "running":
        _render_ai_summary_progress(session_key)
    elif _ai_cache.get(_status_key) == "error":
        st.error(f"AI summary error: {_ai_cache.get(_error_key)}")
        _ai_cache[_status_key] = None

    if st.session_state[session_key]:
        _art_idx_stored = st.session_state.get(session_key + "_idx", {})
        _ts_val = st.session_state.get(session_key + "_ts")
        # A briefing restored from the durable store can be weeks old while the
        # heading above it still says "Last 24 Hours", so say its age outright
        # once it is past a day rather than leaving the reader to do the sum.
        _age_note, _bar_bg, _bar_col = "", "#F0EDE8", "#9B8B7A"
        if _ts_val:
            try:
                _ts_aware = _ts_val if _ts_val.tzinfo else pytz.utc.localize(_ts_val)
                _age_h = (now_local() - _ts_aware).total_seconds() / 3600
                if _age_h >= 24:
                    _age_d = int(_age_h // 24)
                    _age_note = (f' · <strong>{_age_d} day{"s" if _age_d != 1 else ""} old</strong>'
                                 ' — press ✨ Summarise for a fresh one')
                    _bar_bg, _bar_col = "#FFF8E1", "#795548"
            except (TypeError, AttributeError):
                pass
        _ts_bar = (
            f'<div style="font-size:0.65rem;color:{_bar_col};margin-bottom:0.5rem;'
            f'padding:0.3rem 0.5rem;background:{_bar_bg};border-radius:3px;'
            f'border-left:3px solid #8B4513;">✨ Briefing generated: {format_local_dt(_ts_val)}'
            f'{_age_note}</div>'
        ) if _ts_val else ""
        st.markdown(
            '<div class="ai-summary">' + _ts_bar + _summary_to_html(st.session_state[session_key], _art_idx_stored) + '</div>',
            unsafe_allow_html=True
        )

# ── Masthead ──────────────────────────────────────────────────────────────────
# The strip used to open with a fixed "Petaling Jaya" and claim 42 sources.
# The place is now the reader's own (from their browser's time zone, see
# tz_place_name) and the count is read from the collector, which fetches 48
# today -- a hand-typed number goes stale the first time a feed is added.
_N_NEWS_SOURCES = len({s[0] for s in RSS_SOURCES} | {s[0] for s in SCRAPE_SOURCES})
_dateline_place = (_safe_text(LOCAL_PLACE) + " · ") if LOCAL_PLACE else ""
st.markdown(f"""
<div class="masthead">
    <div class="masthead-title">Japan Investment Digest</div>
    <div class="masthead-sub">Japan equities · macro · corporate news · TDnet filings · JPY rates</div>
    <div class="masthead-date">{now_local().strftime('%A, %d %B %Y · %H:%M %Z')}</div>
</div>
<div class="dateline-strip">{_dateline_place}Nikkei 225 · TOPIX · JPY Rates · TSE Timely Disclosures · {_N_NEWS_SOURCES} News Sources</div>
""", unsafe_allow_html=True)

# ── Market data freshness ─────────────────────────────────────────────────────
# Prices were fetched only when someone pressed Refresh, or when a session
# opened with no news at all. Every later session was handed the process-wide
# copy whatever its age, so a snapshot taken before Tokyo opened could be the
# front page all day, with only a yellow "may be stale" note after three hours.
# The rule below decides when that copy is too old to show, and the block
# after it refetches the prices (not the news, which is the slow part).
from datetime import timedelta as _timedelta
JST = pytz.timezone("Asia/Tokyo")
_TSE_OPEN, _TSE_CLOSE = (9, 0), (15, 30)   # cash session; the close moved to 15:30 on 2024-11-05
MARKET_INTRADAY_MAX_AGE_MIN = 20   # while Tokyo trades, refetch prices older than this
_CLOSE_SETTLE_MIN = 20             # a fetch this soon after the close may still miss the final print


def _tse_in_session(now_jst) -> bool:
    """Weekday, 09:00-15:30 JST. Exchange holidays are not modelled; on one the
    rule only refetches a little more often than it needs to."""
    return now_jst.weekday() < 5 and _TSE_OPEN <= (now_jst.hour, now_jst.minute) < _TSE_CLOSE


def _last_tse_close(now_jst):
    """The most recent weekday 15:30 JST at or before now_jst."""
    _close = now_jst.replace(hour=_TSE_CLOSE[0], minute=_TSE_CLOSE[1], second=0, microsecond=0)
    if now_jst.weekday() < 5 and now_jst >= _close:
        return _close
    _close -= _timedelta(days=1)
    while _close.weekday() >= 5:
        _close -= _timedelta(days=1)
    return _close


def market_data_is_stale(fetched_at, now=None) -> bool:
    """True when prices fetched at `fetched_at` should not be the front page.

    - Never fetched: stale.
    - Tokyo is trading: stale after MARKET_INTRADAY_MAX_AGE_MIN minutes.
    - Fetched before the latest close had settled: stale, so the closing
      prints replace the morning's (or yesterday's) prices.
    - Otherwise (evenings, weekends): stale after CACHE_TTL_HOURS, which keeps
      the currency pairs, which trade round the clock, reasonably current."""
    if fetched_at is None:
        return True
    now = now or datetime.now(pytz.utc)
    if fetched_at.tzinfo is None:
        fetched_at = pytz.utc.localize(fetched_at)
    _now_jst = now.astimezone(JST)
    _age_min = (now - fetched_at).total_seconds() / 60
    if _tse_in_session(_now_jst):
        return _age_min > MARKET_INTRADAY_MAX_AGE_MIN
    if fetched_at < _last_tse_close(_now_jst) + _timedelta(minutes=_CLOSE_SETTLE_MIN):
        return True
    return _age_min > CACHE_TTL_HOURS * 60


def market_asof_label(data, short=False):
    """What a quote card should say about *when* its price is from.

    Each card used to show the time the app fetched it, which is not the same
    thing: fetched at 07:30 on a Monday, the Nikkei card said "Mon 07:30" over
    Friday's close. Tokyo instruments now say "Close · Fri 7 Nov" unless the
    price is from today's session, still running, when they say "Intraday"
    with the fetch time. Returns '' when the source gave no date."""
    _as_of = (data or {}).get("as_of")
    _fetched = st.session_state.get("last_market_fetch")
    try:
        _d = datetime.strptime(_as_of, "%Y-%m-%d")
    except (TypeError, ValueError):
        return ""
    _fetched_jst = _fetched.astimezone(JST) if _fetched else None
    if (_fetched_jst and _d.date() == _fetched_jst.date() and _tse_in_session(_fetched_jst)):
        return ("live " if short else "Intraday · ") + format_mkt_ts(_fetched)
    return ("close " if short else "Close · ") + _d.strftime("%a %-d %b")


@st.cache_resource
def _market_refresh_lock():
    """One price refetch at a time across every session. A cache_resource
    rather than an entry in _get_app_cache(): the Clear button resets that
    dict's plain values to None, and would take a lock in it with them."""
    return threading.Lock()


def refresh_market_data(keep_old_on_error=False) -> bool:
    """Fetch the index and currency cards and the large-cap movers into this
    session, and into the shared cache for other sessions if it worked.

    The JPX daily-movers, TOPIX-returns and foreign-flow fetches that used to
    run here are gone: nothing on any tab displayed them any more, and the two
    JPX requests could each wait out a 12-15s timeout on every refresh."""
    _md = fetch_market_overview()
    _ok = bool(_md) and _md.get("_source") not in (None, "error")
    if not _ok and keep_old_on_error and st.session_state.get("market_data"):
        return False   # keep the older prices, and their honest timestamp
    _mv = fetch_tse_movers()
    _ts = now_local()
    st.session_state.market_data = _md
    st.session_state.movers = _mv
    st.session_state.last_market_fetch = _ts
    if _ok:
        _c = _get_app_cache()
        _c["market_data"] = _md
        _c["movers"] = _mv
        _c["last_market_fetch"] = _ts
    return _ok


def _auto_refresh_market_data():
    """Bring this session's prices up to date before the ticker is drawn."""
    if not market_data_is_stale(st.session_state.get("last_market_fetch")):
        return
    # A cold session with no news is about to run the full refresh in the
    # toolbar below, prices included; fetching them here as well would double it.
    if not st.session_state.get("_auto_fetch_done") and not st.session_state.get("articles"):
        return
    # Another session may already have fetched newer prices.
    _c = _get_app_cache()
    if _c.get("market_data") and not market_data_is_stale(_c.get("last_market_fetch")):
        st.session_state.market_data = _c["market_data"]
        st.session_state.movers = _c.get("movers")
        st.session_state.last_market_fetch = _c["last_market_fetch"]
        return
    # A failed fetch must not be retried on every click of every widget.
    _tried = st.session_state.get("_mkt_auto_tried")
    if _tried and (now_local() - _tried).total_seconds() < 600:
        return
    st.session_state._mkt_auto_tried = now_local()
    _lock = _market_refresh_lock()
    if not _lock.acquire(blocking=False):
        return   # another session is fetching; show what this one has
    try:
        with st.spinner("Updating market prices…"):
            refresh_market_data(keep_old_on_error=True)
    except Exception as _e:
        print(f"Auto market refresh error: {_e}")
    finally:
        _lock.release()


_auto_refresh_market_data()

# ── Market ticker strip ───────────────────────────────────────────────────────
def render_ticker(label, data):
    if not data or data.get("price", 0) == 0:
        return (
            '<div class="ticker-item">'
            '<div class="ticker-label">' + label + '</div>'
            '<div class="ticker-price" style="color:#555;">—</div>'
            '</div>'
        )
    price = data["price"]
    pct = data.get("pct_change", 0)
    # Every item used to repeat the same fetch time the strip's own "Updated"
    # column already shows. Only a source-provided state (no fetch time known)
    # still says something the strip does not -- and, for the two Tokyo
    # indices, whether the price is today's session or an earlier close, which
    # the fetch time alone cannot tell you before 09:00 JST or at a weekend.
    _lmf = st.session_state.get("last_market_fetch")
    if label in ("Nikkei", "TOPIX") and market_asof_label(data):
        state = market_asof_label(data, short=True)
    else:
        state = "" if _lmf else data.get("state_label", "")
    chg_class = "ticker-change-up" if pct >= 0 else "ticker-change-dn"
    arrow = "▲" if pct >= 0 else "▼"
    # Format: JPY pairs get 1dp; other large numbers as integers; small as 2dp
    if label.endswith("JPY") and price > 100:
        price_str = f"{price:,.1f}"
    elif price > 100:
        price_str = f"{price:,.0f}"
    else:
        price_str = f"{price:,.2f}"
    return (
        '<div class="ticker-item">'
        '<div class="ticker-label">' + label + '</div>'
        '<div class="ticker-price">' + price_str + '</div>'
        '<div class="' + chg_class + '">' + arrow + ' ' + f"{abs(pct):.2f}%" + '</div>'
        + ('<div class="ticker-state">' + state + '</div>' if state else '') +
        '</div>'
    )

if st.session_state.market_data and st.session_state.market_data.get("_source") not in (None, "error"):
    md = st.session_state.market_data
    indices = md.get("indices", {})
    forex   = md.get("forex", {})
    # Build flat dicts for the ticker render function
    ticker_items = [
        ("Nikkei",  indices.get("nikkei")),
        ("TOPIX",   indices.get("topix")),
        ("USD/JPY", forex.get("usdjpy")),
        ("EUR/JPY", forex.get("eurjpy")),
        ("CNY/JPY", forex.get("cnyjpy")),
        ("SGD/JPY", forex.get("sgdjpy")),
    ]
    ticker_html = '<div class="ticker-strip">'
    first = True
    for label, data in ticker_items:
        if not first:
            ticker_html += '<div class="ticker-divider"></div>'
        ticker_html += render_ticker(label, data)
        first = False
    last_mkt = st.session_state.last_market_fetch
    updated_str = format_local_dt(last_mkt) if last_mkt else "—"
    ticker_html += '<div style="margin-left:auto;font-size:0.55rem;color:#9B8B7A;align-self:center;">Updated<br>' + updated_str + '</div>'
    ticker_html += '</div>'
    st.markdown(ticker_html, unsafe_allow_html=True)

# ── Toolbar ───────────────────────────────────────────────────────────────────
# The text-size stepper used to sit in a band of its own between the dateline
# strip and the ticker, which cost ~50px of the fold on every tab to hold one
# control that is set once and then never read. It belongs with the other
# controls: this row already had an empty spacer column the width of it, and
# grouping the three together says they are the same kind of thing.
# vertical_alignment centres them against the timestamp properly, in place of
# the hand-tuned padding-top that used to approximate it.
with st.container(key="toolbar"):   # keyed for the phone layout rule in the CSS
    col_info, col_zoom, col_refresh, col_clear = st.columns(
        [2.6, 1.0, 0.9, 0.7], vertical_alignment="center")
with col_info:
    # A placeholder, so a refresh can swap this line for its progress readout
    # in place instead of growing the Refresh button's column (see CSS).
    _info_ph = st.empty()
    if st.session_state.last_fetch:
        total = sum(len(v) for v in st.session_state.articles.values())
        _info_ph.markdown(
            '<div style="font-size:0.72rem;color:#9B8B7A;">News: '
            + format_local_dt(st.session_state.last_fetch)
            + ' · ' + str(total) + ' articles</div>',
            unsafe_allow_html=True
        )

def _show_refresh_step(step: str) -> None:
    _info_ph.markdown(
        '<div class="refresh-status"><span class="refresh-spinner"></span>'
        '<span>Refreshing — typically 30–60s</span>'
        '<span class="rs-step">· ' + step + '</span></div>',
        unsafe_allow_html=True
    )

with col_zoom:
    render_text_size_control()
with col_refresh:
    _do_refresh = st.button("🔄 Refresh", use_container_width=True)
    if not st.session_state.get("_auto_fetch_done") and not st.session_state.articles:
        _do_refresh = True
        st.session_state._auto_fetch_done = True
    if _do_refresh:
        _show_refresh_step("news")
        # News
        try:
            sector_map, source_map = fetch_all_news()
            st.session_state.articles   = sector_map if isinstance(sector_map, dict) else {}
            st.session_state.source_map = source_map if isinstance(source_map, dict) else {}
        except Exception as e:
            st.error("News fetch failed: " + str(e))
            st.session_state.articles = {}
            st.session_state.source_map = {}
        st.session_state.last_fetch = now_local()
        if st.session_state.articles:
            _show_refresh_step("sentiment & watchlist")
            try:
                st.session_state.sentiment_scores = score_all_sectors(st.session_state.articles)
            except Exception as e:
                st.session_state.sentiment_scores = {}
            try:
                st.session_state.watchlist_hits = scan_all_watchlist(
                    load_watchlist_entries(), st.session_state.articles, NAMES_LOOKUP)
            except Exception as e:
                st.session_state.watchlist_hits = {}
            if not st.session_state.selected_sector:
                for name, _ in MSCI_SECTORS:
                    if st.session_state.articles.get(name):
                        st.session_state.selected_sector = name
                        break
        # Markets -- the same fetch the automatic refresh uses, which also
        # saves the prices to the shared cache when they came back.
        _show_refresh_step("markets")
        refresh_market_data()
        # Save the news to the shared cache
        _c = _get_app_cache()
        _c["articles"]          = st.session_state.articles
        _c["source_map"]        = st.session_state.source_map
        _c["sentiment_scores"]  = st.session_state.sentiment_scores
        _c["watchlist_hits"]    = st.session_state.watchlist_hits
        _c["last_fetch"]        = st.session_state.last_fetch
        st.rerun()

with col_clear:
    if st.button("🗑️ Clear", use_container_width=True, help="Clear all cached data and summaries"):
        # Wipe the shared cache
        _c = _get_app_cache()
        for _k in list(_c.keys()):
            if isinstance(_c[_k], dict):
                _c[_k].clear()
            elif isinstance(_c[_k], list):
                _c[_k].clear()
            else:
                _c[_k] = None
        # The loop above also reset the hydrated flag, so the next run would
        # reload every briefing from the durable GitHub store and they would
        # all come straight back. Keep the flag set, and empty the store too,
        # so a cleared briefing stays cleared after a restart and elsewhere.
        _c["ai_summaries_hydrated"] = True
        _clr_ok, _clr_msg = clear_summaries_on_github(_ec_repo, _gh_token)
        # Wipe session state
        for _k in list(st.session_state.keys()):
            del st.session_state[_k]
        if not _clr_ok:
            # Shown on the next run: a message written right before st.rerun()
            # does not reliably reach the browser (see research_flash).
            st.session_state.clear_flash = (
                "warning",
                "Summaries cleared for now, but the saved copy could not be "
                f"emptied, so they will return after the app restarts. {_clr_msg}")
        st.rerun()

_clear_flash = st.session_state.pop("clear_flash", None)
if _clear_flash:
    getattr(st, _clear_flash[0])(_clear_flash[1])

# ── Stale data banner (shows after 3 hours) ──────────────────────────────────
_now = now_local()
_stale_news   = st.session_state.last_fetch and (_now - st.session_state.last_fetch).total_seconds() > CACHE_TTL_HOURS * 3600
_stale_market = st.session_state.last_market_fetch and (_now - st.session_state.last_market_fetch).total_seconds() > CACHE_TTL_HOURS * 3600
_from_cache   = st.session_state.get("_cache_loaded") and (st.session_state.last_fetch or st.session_state.last_market_fetch)

if _stale_news or _stale_market:
    _stale_parts = []
    if _stale_news:
        _stale_parts.append("news (" + format_local_dt(st.session_state.last_fetch) + ")")
    if _stale_market:
        _stale_parts.append("market data (" + format_local_dt(st.session_state.last_market_fetch) + ")")
    st.markdown(
        '<div style="background:#FFF8E1;border:1px solid #FFD54F;border-radius:3px;'
        'padding:0.35rem 0.8rem;font-size:0.75rem;color:#795548;margin-bottom:0.4rem;">'
        '⏱ Data may be stale — last fetched: ' + " · ".join(_stale_parts) +
        '. Click <strong>🔄 Refresh</strong> above to update.</div>',
        unsafe_allow_html=True
    )
elif _from_cache and not _stale_news and not _stale_market:
    # Fresh data restored from cache — show a quiet note
    _cache_time = st.session_state.last_fetch or st.session_state.last_market_fetch
    st.markdown(
        '<div style="font-size:0.66rem;color:#9B8B7A;margin-bottom:0.3rem;">'
        '✓ Restored from previous session · fetched ' + format_local_dt(_cache_time) + '</div>',
        unsafe_allow_html=True
    )

st.markdown("<div style='margin-bottom:0.2rem'></div>", unsafe_allow_html=True)


# ── Digest webhook (triggered by cron-job.org or GitHub Actions) ─────────────
# Hit: https://your-app.streamlit.app/?digest=premarket  or  ?digest=close
_digest_trigger = st.query_params.get("digest", "")
if _digest_trigger in ("premarket", "close"):
    _wh_token  = get_secret("DIGEST_WEBHOOK_TOKEN")
    _req_token = st.query_params.get("token", "")
    if _wh_token and _req_token != _wh_token:
        st.error("Unauthorised digest request.")
        st.stop()
    # Ensure we have data — fetch if needed
    _wh_articles = st.session_state.get("articles") or {}
    _wh_market   = st.session_state.get("market_data")
    _wh_filings  = st.session_state.get("filings", [])
    if not _wh_articles:
        from collector import fetch_all_news as _fn
        _wh_sector_map, _ = _fn()
        _wh_articles = _wh_sector_map
    if not _wh_market:
        _wh_market = fetch_market_overview()
    try:
        from emailer import send_digest as _sd
        _ok = _sd(
            articles_by_sector=_wh_articles,
            edition=_digest_trigger,
            market_data=_wh_market,
            filings=_wh_filings,
        )
        st.success(f"✅ {_digest_trigger.title()} digest sent to all subscribers." if _ok
                   else "⚠️ Digest send failed — check SENDGRID_API_KEY.")
    except Exception as _e:
        st.error(f"Digest webhook error: {_e}")
    st.stop()


# ── Tabs ──────────────────────────────────────────────────────────────────────
# Watchlist sits right after Research: the two are used together (a company
# is researched, then compared side by side with the rest of the list), so
# they belong next to each other rather than nine tabs apart. The order here
# is the only thing that sets tab position; the variables are matched by name.
(tab_market, tab_bytime, tab_breaking, tab_signals, tab_filings, tab_research,
 tab_watchlist, tab_earnings, tab_screener, tab_valscreen, tab_guidance, tab_bysource, tab_news,
 tab_sentiment, tab_subscribe, tab_sources) = st.tabs([
    "📊 Markets", "📰 News Feed", "📡 Nikkei Live",
    "🚦 Signals", "📋 Reg Filings", "🔎 Research", "⭐ Watchlist",
    "📅 Earnings", "🔬 Screener", "🧮 Valuation Screen", "🎯 Guidance Screen",
    "📰 By Publication", "🏭 By Sector",
    "🌡️ Sentiment", "📬 Subscribe", "🔗 Sources",
])

# Arriving from a ?research=CODE link (the 🔎 beside a company in Earnings,
# Screener or Signals). The Research tab preselects the company, but Streamlit
# always opens on the first tab, so the reader landed on Markets and had to go
# looking. Click the Research tab for them. The param is consumed further down
# in this same run, so this fires once per arrival, not on every rerun.
def _click_tab(label: str):
    """Select the tab whose label contains `label`, client-side."""
    import streamlit.components.v1 as components
    components.html(
        """
        <script>
        (function () {
            const doc = window.parent.document;
            let tries = 0;
            (function go() {
                const tab = [...doc.querySelectorAll('[role="tab"]')]
                    .find(t => t.innerText.includes(%s));
                if (tab) {
                    if (tab.getAttribute('aria-selected') !== 'true') tab.click();
                } else if (tries++ < 50) {
                    setTimeout(go, 200);
                }
            })();
        })();
        </script>
        """ % __import__("json").dumps(label),
        height=0,
    )


if st.query_params.get("research"):
    _click_tab("Research")
# Back from a ✕ in the watchlist grid: land on the Watchlist, not Markets.
if st.session_state.pop("wl_open_tab", False):
    _click_tab("Watchlist")

# ════════════════════════════════════════════════════════════
# ════════════════════════════════════════════════════════════
# TAB — BY TIME (all headlines newest first)
# ════════════════════════════════════════════════════════════
with tab_bytime:
    st.markdown('<div class="section-title">🕐 All Headlines — Latest First</div>', unsafe_allow_html=True)
    all_articles = []
    sm = st.session_state.get("sector_map", {})
    seen_urls = set()
    for sector_articles in sm.values():
        for a in sector_articles:
            url = a.get("url", "")
            if url and url not in seen_urls:
                seen_urls.add(url)
                all_articles.append(a)
    # Also pull from source_map for any articles not in sector_map
    srm = st.session_state.get("source_map", {})
    for src_articles in srm.values():
        for a in src_articles:
            url = a.get("url", "")
            if url and url not in seen_urls:
                seen_urls.add(url)
                all_articles.append(a)

    # 24h subset for summary
    from datetime import datetime as _dtnow, timedelta as _td24
    _24h_ago = _dtnow.now() - _td24(hours=24)
    articles_24h = [a for a in all_articles if a.get("pub_dt") and a["pub_dt"] >= _24h_ago]

    if not all_articles:
        st.markdown('<div class="empty-state">No headlines loaded — click <strong>🔄 Refresh</strong> above to fetch news.</div>', unsafe_allow_html=True)
    else:
        _bt_col1, _bt_col2 = st.columns([4, 1])
        with _bt_col1:
            st.markdown('<div style="font-size:0.78rem;font-weight:700;letter-spacing:0.04em;color:#1A1A1A;padding-top:0.3rem;">✨ AI Briefing — Last 24 Hours</div>', unsafe_allow_html=True)
        with _bt_col2:
            _bytime_gen_btn = st.button("✨ Summarise", key="btn_summary_bytime", use_container_width=True)
        # Balance micro vs macro so high-frequency wire services can't crowd out
        # company-specific articles. Within each pool, prefer priority corporate-action
        # signals and high-value flags so important micro stories (selldowns, earnings,
        # M&A, big price moves) aren't pushed out by FIFO ordering.
        _brief_all   = flag_high_value_articles(articles_24h or all_articles)
        def _brief_rank(a):
            # Business-feature magazines (Toyo Keizai, Diamond, President, etc.)
            # publish of-the-moment features that rarely trip the high_value
            # keyword flag. Give them a gentle tier below priority signals and
            # high-value news but above generic recency, so a few reliably reach
            # the briefing's "Business Features & Macro Analyses" cluster.
            return (
                0 if a.get("is_priority_signal") else 1,
                0 if a.get("high_value") else 1,
                0 if a.get("source") in FEATURE_SOURCES else 1,
                -(a.get("pub_dt").timestamp() if a.get("pub_dt") else 0),
            )
        _brief_micro = sorted(
            [a for a in _brief_all if a.get("news_type") == "micro"],
            key=_brief_rank,
        )
        _brief_macro = sorted(
            [a for a in _brief_all if a.get("news_type") != "micro"],
            key=_brief_rank,
        )
        # Macro-leaning split: the briefing covers macro/business as the bulk
        # and consolidates single-name news into a Company Briefs section at
        # the bottom. The In-Brief panel below catches micro spillover, so
        # the pool can afford to lean toward macro coverage.
        _n_macro     = min(len(_brief_macro), 45)
        _n_micro     = min(len(_brief_micro), 75 - _n_macro)
        _briefing_pool = _brief_macro[:_n_macro] + _brief_micro[:_n_micro]
        render_ai_summary(
            _briefing_pool,
            "the last 24 hours of Japan business news across all sources",
            "summary_bytime",
            max_articles=75,
            model=models.SUMMARY_MODEL_DEEP,
            max_tokens=models.SUMMARY_MAX_TOKENS_DEEP,
            _override_btn=_bytime_gen_btn,
        )

        # ── Weekly Magazine Features ───────────────────────────────────────
        # Dedicated, always-visible block for long-form print-magazine features
        # (週刊東洋経済, 週刊ダイヤモンド, President, Zaikai, JBpress). Surfaced
        # on their own so they're flagged even when the ranked briefing pool
        # leans toward higher-frequency breaking news.
        _mag_html = _render_magazine_features(_build_magazine_features(_brief_all))
        if _mag_html:
            st.markdown(_mag_html, unsafe_allow_html=True)

        # ── In Brief — Also Notable ────────────────────────────────────────
        # Code-driven sidebar list of notable headlines that didn't get a full
        # AI bullet. Pulled from the same 24h pool (already flagged for
        # high_value above when _brief_all was built). The briefing pool is
        # passed so we can suppress duplicates of items already covered in the
        # AI briefing's top bullets.
        _in_brief_sections = _build_in_brief_items(_brief_all, _briefing_pool)
        _in_brief_html = _render_in_brief_panel(_in_brief_sections)
        if _in_brief_html:
            st.markdown(_in_brief_html, unsafe_allow_html=True)

        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)

        # Ensure high_value flags are set
        all_articles = flag_high_value_articles(all_articles)

        # Sort by pub_dt descending (articles without dates go last)
        def sort_key(a):
            dt = a.get("pub_dt")
            if dt is None:
                from datetime import datetime
                return datetime.min
            return dt
        all_articles.sort(key=sort_key, reverse=True)


        _micro_count = sum(1 for a in all_articles if a.get("news_type") == "micro")
        _macro_count = len(all_articles) - _micro_count
        st.markdown(
            f'<div class="info-box">{len(all_articles)} headlines — '
            f'<span style="color:#1B4F72;font-weight:700;">🏢 {_micro_count} company/micro</span> · '
            f'<span style="color:#4A4A4A;font-weight:700;">🌐 {_macro_count} macro/policy</span></div>',
            unsafe_allow_html=True
        )

        # ── News type filter ──────────────────────────────────────────────
        news_type_filter = st.radio(
            "Filter:", ["All", "🏢 Company / Micro", "🌐 Macro / Policy"],
            horizontal=True, key="nt_filter_bytime", label_visibility="collapsed",
        )
        _nt_map = {"All": None, "🏢 Company / Micro": "micro", "🌐 Macro / Policy": "macro"}
        _nt_sel = _nt_map[news_type_filter]
        filtered_bytime = [a for a in all_articles
                           if _nt_sel is None or a.get("news_type", "macro") == _nt_sel]

        html = ""
        last_date = None
        for a in filtered_bytime:
            pub_dt = a.get("pub_dt")
            if pub_dt:
                day_str = pub_dt.strftime("%A, %d %B %Y")
            else:
                day_str = "Undated"
            if day_str != last_date:
                if last_date is not None:
                    html += "</div>"
                html += (
                    '<div class="date-group">'
                    '<div class="date-header">' + day_str + '</div>'
                )
                last_date = day_str

            title  = a.get("title") or a.get("translated_title") or a.get("original_title", "")
            orig   = a.get("original_title", "")
            url    = a.get("url", "#")
            source = a.get("source", "")
            pub    = a.get("pub_date", "")
            is_jp  = a.get("language", "en") == "ja"
            hv = a.get("high_value", False)
            news_type = a.get("news_type", "macro")
            badge_html = _action_badge(a, "hv-badge")
            nt_badge = ('<span class="badge-micro">🏢 Co</span>' if news_type == "micro"
                        else '<span class="badge-macro">🌐 Macro</span>')

            time_str = ""
            if pub_dt:
                time_str = format_local_dt(pub_dt)

            html += (
                '<div class="article-card">'
                '<div class="article-meta">'
                + source
                + (' · ' + time_str if time_str else '')
                + '</div>'
                '<div class="article-title"><a href="' + _safe_url(url) + '" target="_blank">' + _safe_text(title) + '</a>'
                + nt_badge + (badge_html if badge_html else '')
                + '</div>'
                + ('<div class="article-title-jp">' + _safe_text(orig) + '</div>' if is_jp and orig and orig != title else '')
                + '</div>'
            )
        if last_date:
            html += "</div>"
        st.markdown(html, unsafe_allow_html=True)

# ════════════════════════════════════════════════════════════
# TAB — BREAKING NEWS (Nikkei.com via Google News RSS)
# ════════════════════════════════════════════════════════════
with tab_breaking:
    st.markdown('<div class="section-title">⚡ Breaking News — Nikkei Shimbun</div>', unsafe_allow_html=True)
    st.markdown(
        '<div class="info-box">Latest headlines from Nikkei Shimbun (日本経済新聞). '
        'Auto-translated. Click any headline to read on nikkei.com (subscription may be required).</div>',
        unsafe_allow_html=True
    )

    if "breaking_news" not in st.session_state:
        st.session_state.breaking_news = []
    if "breaking_last_fetch" not in st.session_state:
        st.session_state.breaking_last_fetch = None

    if st.session_state.breaking_last_fetch:
        st.markdown(
            '<div style="font-size:0.7rem;color:#9B8B7A;margin-bottom:0.3rem;">Updated: '
            + format_local_dt(st.session_state.breaking_last_fetch) + '</div>',
            unsafe_allow_html=True
        )

    if not st.session_state.breaking_news:
        with st.spinner("Fetching Nikkei breaking news…"):
            try:
                from collector import fetch_rss, translate_articles
                # Google News RSS for nikkei.com — broader than category page
                breaking = fetch_rss(
                    "Nikkei Shimbun",
                    "https://news.google.com/rss/search?q=site:nikkei.com&hl=ja&gl=JP&ceid=JP:ja",
                    "ja"
                )
                # Also fetch the Nikkei main news category RSS if available
                import feedparser, requests as _req
                try:
                    _hdrs = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36", "Accept": "application/rss+xml,*/*", "Referer": "https://www.google.com/"}
                    _r = _req.get("https://news.google.com/rss/search?q=nikkei+%E6%97%A5%E7%B5%8C+%E7%B5%8C%E6%B8%88&hl=ja&gl=JP&ceid=JP:ja", headers=_hdrs, timeout=12)
                    _feed = feedparser.parse(_r.content)
                    import re as _re
                    from collector import parse_date
                    for entry in _feed.entries[:20]:
                        _title = _re.sub(r"<[^>]+>", "", entry.get("title","").strip())
                        if not _title or "nikkei" not in entry.get("link","").lower():
                            continue
                        _pub, _dt = parse_date(entry)
                        _url = entry.get("link","#")
                        if not any(a["url"] == _url for a in breaking):
                            breaking.append({"source":"Nikkei Shimbun","original_title":_title,"translated_title":"","title":"","url":_url,"pub_date":_pub,"pub_dt":_dt,"sector":"","language":"ja"})
                except Exception:
                    pass
                breaking = translate_articles(breaking)
                breaking.sort(key=lambda a: a.get("pub_dt") or __import__("datetime").datetime.min, reverse=True)
                st.session_state.breaking_news = breaking
                st.session_state.breaking_last_fetch = now_local()
                _c = _get_app_cache()
                _c["breaking_news"]       = breaking
                _c["breaking_last_fetch"] = st.session_state.breaking_last_fetch
            except Exception as e:
                st.error(f"Error fetching breaking news: {e}")

    items = st.session_state.breaking_news
    if not items:
        st.markdown('<div class="empty-state">No headlines loaded. Click Refresh.</div>', unsafe_allow_html=True)
    else:
        st.markdown('<div class="section-title" style="font-size:0.78rem;margin-top:0.2rem;">✨ AI Briefing</div>', unsafe_allow_html=True)
        render_ai_summary(items, "Nikkei Shimbun breaking news", "summary_breaking")
        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)
        html = ""
        for a in items[:60]:
            title  = a.get("title") or a.get("translated_title") or a.get("original_title","")
            orig   = a.get("original_title","")
            url    = a.get("url","#")
            pub_dt = a.get("pub_dt")
            time_str = format_local_dt(pub_dt) if pub_dt else a.get("pub_date","")
            html += (
                '<div class="article-card">'
                '<div class="article-meta">Nikkei Shimbun'
                + (' · ' + time_str if time_str else '') + '</div>'
                '<div class="article-title"><a href="' + _safe_url(url) + '" target="_blank">' + _safe_text(title) + '</a></div>'
                + ('<div class="article-title-jp">' + _safe_text(orig) + '</div>' if orig and orig != title else '')
                + '</div>'
            )
        st.markdown(html, unsafe_allow_html=True)

# TAB — BY INDUSTRY (formerly News)
# ════════════════════════════════════════════════════════════
with tab_news:
    if not st.session_state.articles:
        st.markdown('<div class="empty-state">Click <strong>🔄 Refresh</strong> above to load today\'s headlines.</div>', unsafe_allow_html=True)
    else:
        available_sectors = [
            (name, icon, len(st.session_state.articles.get(name, [])))
            for name, icon in MSCI_SECTORS
            if st.session_state.articles.get(name)
        ]
        sector_labels = [f"{icon} {name}  ({count})" for name, icon, count in available_sectors]
        sector_names  = [name for name, icon, count in available_sectors]

        # Fix issue 2: use a key tied to articles so selectbox resets cleanly
        current_index = 0
        if st.session_state.selected_sector in sector_names:
            current_index = sector_names.index(st.session_state.selected_sector)

        def _on_sector_change():
            try:
                st.session_state.selected_sector = sector_names[
                    sector_labels.index(st.session_state._sector_sel)
                ]
            except (ValueError, AttributeError, KeyError):
                if sector_names:
                    st.session_state.selected_sector = sector_names[0]

        selected_label = st.selectbox(
            "Sector:", options=sector_labels, index=current_index,
            label_visibility="collapsed", key="_sector_sel",
            on_change=_on_sector_change,
        )
        # Sync in case on_change hasn't fired yet (first render)
        try:
            _cur = sector_names[sector_labels.index(selected_label)]
        except ValueError:
            _cur = st.session_state.selected_sector
        if _cur != st.session_state.selected_sector:
            st.session_state.selected_sector = _cur

        # `or ""` because selected_sector is None when nothing was fetched —
        # every RSS source down, or a first run that has not fetched yet. It is
        # interpolated into an f-string and a widget key a few lines below, and
        # None.replace raised straight out of the tab body, which in Streamlit
        # takes down the *whole page*: every tab after this one, Research and
        # Earnings included, stopped rendering. Not st.stop() for the same
        # reason. Everything else here already degrades to empty.
        sector_name = st.session_state.selected_sector or ""
        raw_articles = st.session_state.articles.get(sector_name, [])
        articles = flag_high_value_articles(raw_articles)
        icon = next((i for n, i in MSCI_SECTORS if n == sector_name), "📰")

        sent = st.session_state.sentiment_scores.get(sector_name, {})
        sent_label = sent.get("label", "")
        sent_color = sent.get("color", "#6B6B6B")
        badge_class = "badge-pos" if sent_label == "Positive" else ("badge-neg" if sent_label == "Negative" else "badge-neu")
        sentiment_html = (' &nbsp;<span class="sentiment-badge ' + badge_class + '">' + sent.get("icon","") + ' ' + sent_label + '</span>') if sent_label else ""

        # ── News type filter + Summarise button on the same row ──────────
        _micro_n = sum(1 for a in articles if a.get("news_type") == "micro")
        _macro_n = len(articles) - _micro_n
        _ni_sum_key = f"summary_industry_{sector_name.replace(' ','_').replace('/','_')}"
        _ni_col1, _ni_col2 = st.columns([4, 1])
        with _ni_col1:
            _ni_filter = st.radio(
                "Filter:", ["All", "🏢 Company / Micro", "🌐 Macro / Policy"],
                horizontal=True, key=f"nt_filter_industry_{sector_name}", label_visibility="collapsed",
            )
        with _ni_col2:
            _ni_sum_btn = st.button("✨ Summarise", key=f"btn_{_ni_sum_key}", use_container_width=True)

        # AI summary (button rendered above via _override_btn)
        if raw_articles:
            render_ai_summary(
                raw_articles,
                f"{sector_name} sector news",
                _ni_sum_key,
                _override_btn=_ni_sum_btn,
            )
        _ni_map = {"All": None, "🏢 Company / Micro": "micro", "🌐 Macro / Policy": "macro"}
        _ni_sel = _ni_map[_ni_filter]
        if _ni_sel:
            articles = [a for a in articles if a.get("news_type", "macro") == _ni_sel]

        _micro_shown = sum(1 for a in articles if a.get("news_type") == "micro")
        count_label = (
            str(len(articles)) + " article" + ("s" if len(articles) != 1 else "") +
            f' &nbsp;<span style="color:#1B4F72;font-size:0.62rem;">🏢 {_micro_n} co</span>'
            f' &nbsp;<span style="color:#4A4A4A;font-size:0.62rem;">🌐 {_macro_n} macro</span>'
        )
        cards = []
        for article in articles:
            orig      = article.get("original_title", "")
            trans     = article.get("translated_title", article.get("title", ""))
            source    = article.get("source", "")
            url       = article.get("url", "#")
            date      = article.get("pub_date", "")
            hv        = article.get("high_value", False)
            news_type = article.get("news_type", "macro")

            hv_tag    = _action_badge(article, "high-value-tag")
            nt_badge  = ('<span class="badge-micro">🏢 Co</span>' if news_type == "micro"
                         else '<span class="badge-macro">🌐 Macro</span>')
            orig_part = '<div class="article-title-jp">' + _safe_text(orig) + '</div>' if orig and orig != trans else ""
            date_part = '<div class="article-meta">' + date + '</div>' if date else ""

            cards.append(
                '<div class="article-card">'
                '<div class="article-source">' + source + '</div>'
                '<div class="article-title"><a href="' + _safe_url(url) + '" target="_blank">' + _safe_text(trans) + '</a>'
                + nt_badge + hv_tag + '</div>'
                + orig_part + date_part + '</div>'
            )

        st.markdown(
            '<div class="sector-header">' + icon + ' ' + sector_name + sentiment_html + '</div>'
            '<div class="sector-count">' + count_label + '</div>'
            + ''.join(cards),
            unsafe_allow_html=True
        )

# ════════════════════════════════════════════════════════════
# TAB 2 — MARKETS
# ════════════════════════════════════════════════════════════
with tab_market:
    md = st.session_state.market_data

    if not md:
        st.markdown('<div class="empty-state">Click <strong>🔄 Refresh</strong> above to load live data.</div>', unsafe_allow_html=True)
    elif md.get("_source") == "error":
        err = md.get("_error", "Unknown error")
        st.warning("⚠️ " + err)
        # Still show any sub-index data that came through from Stooq
        if md.get("indices") or md.get("forex"):
            st.markdown("Partial data from Stooq (may be incomplete):", unsafe_allow_html=False)
    else:
        RETURN_PERIODS = ["MTD", "1M", "3M", "YTD", "1Y"]

        def fmt_price(price, is_forex=False):
            if is_forex:
                return f"{price:,.2f}"
            return f"{price:,.2f}" if price < 1000 else f"{price:,.0f}"

        def fmt_ret(v):
            if v is None:
                return '<span style="color:#BBBBBB">—</span>'
            color = "#2E7D32" if v >= 0 else "#C62828"
            arrow = "▲" if v >= 0 else "▼"
            return f'<span style="color:{color}">{arrow}{abs(v):.1f}%</span>'

        def instrument_card(data, is_forex=False):
            """Render a full instrument card with price + return grid."""
            if not data or data.get("price", 0) == 0:
                label = data.get("label", "—") if data else "—"
                err   = data.get("error", "No data") if data else "No data"
                return (
                    '<div class="instrument-card unavailable">'
                    '<div class="inst-label">' + label + '</div>'
                    '<div style="font-size:0.75rem;color:#9B8B7A;">' + err + '</div>'
                    '</div>'
                )

            price   = data["price"]
            pct     = data.get("pct_change", 0)
            chg     = data.get("change", 0)
            _lmf    = st.session_state.get("last_market_fetch")
            state   = format_mkt_ts(_lmf) if _lmf else data.get("state_label", "Last close")
            if not is_forex:
                # Tokyo indices: the session the price is from, not the fetch time.
                state = market_asof_label(data) or state
            else:
                # Currencies trade round the clock, so the fetch time is fair,
                # unless the source's last quote is days old.
                try:
                    _fx_d = datetime.strptime(data.get("as_of") or "", "%Y-%m-%d").date()
                    if _lmf and (_lmf.date() - _fx_d).days >= 4:
                        state = "Stale · as of " + _fx_d.strftime("%-d %b")
                except ValueError:
                    pass
            label   = data.get("label", "")
            rets    = data.get("returns", {})

            price_str = fmt_price(price, is_forex)
            chg_str   = (f"{chg:+,.3f}" if is_forex else (f"{chg:+,.0f}" if price >= 1000 else f"{chg:+,.2f}"))
            pct_color = "#2E7D32" if pct >= 0 else "#C62828"
            pct_arrow = "▲" if pct >= 0 else "▼"

            # Return cells
            ret_cells = ""
            for p in RETURN_PERIODS:
                v = rets.get(p)
                ret_cells += (
                    '<div class="ret-cell">'
                    '<div class="ret-period">' + p + '</div>'
                    '<div class="ret-value">' + fmt_ret(v) + '</div>'
                    '</div>'
                )

            return (
                '<div class="instrument-card">'
                '<div class="inst-header">'
                '<div class="inst-label">' + label + '</div>'
                '<div class="inst-state">' + state + '</div>'
                '</div>'
                '<div class="inst-price-row">'
                '<span class="inst-price">' + price_str + '</span>'
                '<span class="inst-change" style="color:' + pct_color + ';">'
                + pct_arrow + ' ' + f"{abs(pct):.2f}%" + ' (' + chg_str + ')'
                '</span>'
                '</div>'
                '<div class="ret-grid">' + ret_cells + '</div>'
                '</div>'
            )

        # ── Indices ──────────────────────────────────────────
        st.markdown('<div class="section-title">📈 Japanese Indices</div>', unsafe_allow_html=True)
        indices = md.get("indices", {})
        idx_html = '<div class="instrument-grid">'
        for key in ["nikkei", "topix"]:
            data = indices.get(key)
            if data:
                idx_html += instrument_card(data, is_forex=False)
        idx_html += '</div>'
        st.markdown(idx_html, unsafe_allow_html=True)
        # TOPIX sub-indices compact row
        _sub_items = [(k, indices.get(k)) for k in ["topix_large","topix_mid","topix_small"]
                      if indices.get(k) and indices[k].get("price",0)]
        if _sub_items:
            sub_html = '<div style="display:grid;grid-template-columns:repeat(3,1fr);gap:0.4rem;margin-top:0.35rem;">'
            for _sk, _sd in _sub_items:
                _sp = _sd.get("price",0); _spct = _sd.get("pct_change",0) or 0
                _slab = _sd.get("label", _sk.replace("_"," ").title())
                _scol = "#2E7D32" if _spct >= 0 else "#C62828"
                _sarr = "▲" if _spct >= 0 else "▼"
                sub_html += (
                    '<div style="background:white;border:1px solid #E8E3DC;border-radius:4px;padding:0.4rem 0.6rem;">'
                    f'<div style="font-size:0.6rem;font-weight:700;letter-spacing:0.08em;text-transform:uppercase;color:#6B6B6B;">{_slab}</div>'
                    f'<div style="font-size:0.9rem;font-weight:700;">{_sp:,.2f}</div>'
                    f'<div style="font-size:0.7rem;color:{_scol};font-weight:600;">{_sarr} {abs(_spct):.2f}%</div>'
                    '</div>')
            sub_html += '</div>'
            st.markdown(sub_html, unsafe_allow_html=True)

        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)

        # ── Forex — compact 4-column row ─────────────────────
        st.markdown('<div class="section-title">💱 Currency Pairs vs JPY</div>', unsafe_allow_html=True)
        forex = md.get("forex", {})
        _fx_pairs = [(k, forex.get(k)) for k in ["usdjpy","eurjpy","cnyjpy","sgdjpy"]
                     if forex.get(k) and forex[k].get("price")]
        if _fx_pairs:
            _fx_ts_str = format_mkt_ts(st.session_state.get("last_market_fetch"))
            fx_html = '<div style="display:grid;grid-template-columns:repeat(4,1fr);gap:0.4rem;">'
            for _fk, _fd in _fx_pairs:
                _fp = _fd["price"]; _fchg = _fd.get("pct_change",0) or 0
                _flab = _fd.get("label", _fk.upper())
                _fcol = "#2E7D32" if _fchg >= 0 else "#C62828"
                _farr = "▲" if _fchg >= 0 else "▼"
                _fp_str = f"{_fp:,.1f}" if _fk in ("usdjpy", "eurjpy", "sgdjpy") else f"{_fp:,.2f}"
                fx_html += (
                    '<div style="background:white;border:1px solid #E8E3DC;border-radius:4px;padding:0.4rem 0.6rem;">'
                    f'<div style="font-size:0.6rem;font-weight:700;letter-spacing:0.08em;text-transform:uppercase;color:#6B6B6B;">{_flab}</div>'
                    f'<div style="font-size:1.0rem;font-weight:700;">{_fp_str}</div>'
                    f'<div style="font-size:0.72rem;color:{_fcol};font-weight:600;">{_farr} {abs(_fchg):.2f}%</div>'
                    + (f'<div style="font-size:0.55rem;color:#9B8B7A;margin-top:0.15rem;">{_fx_ts_str}</div>' if _fx_ts_str else '')
                    + '</div>')
            fx_html += '</div>'
            st.markdown(fx_html, unsafe_allow_html=True)

        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)


    # ── TSE Movers ───────────────────────────────────────
    movers    = st.session_state.movers or {}
    # The ⚠ badges read st.session_state.screen_data, which nothing ever
    # filled, so they never appeared and the note telling readers to run the
    # Screener could not work. The Screener and Watchlist read the relative
    # performance file the workflows commit (data/jquants_3m_perf.csv); the
    # badges now read the same file, through the same shared loader.
    try:
        _perf_pm = _shared("perf_full_map", lambda: (
            lambda r: r if (r and r[0]) else None)(load_perf_map_from_github(_ec_repo, _gh_token)))
        _under_lookup = _perf_pm[0] if _perf_pm else {}
    except Exception as _pe:
        print(f"Markets perf map error: {_pe}")
        _under_lookup = {}

    # Threshold for flag — share the screener slider value if set, else 10%
    _mover_threshold = st.session_state.get("scr_threshold", 10)

    def _under_flags(symbol: str) -> str:
        """Return underperformance badges for a mover card given its .T symbol."""
        code = symbol.replace(".T", "")
        d = _under_lookup.get(code)
        if not d:
            return ""
        flags = []
        for period, key in [("3M", "vs3m"), ("6M", "vs6m"), ("12M", "vs12m")]:
            val = d.get(key)
            if val is not None and val < -_mover_threshold:
                flags.append(period)
        if not flags:
            return ""
        return (
            f' <span style="background:#C62828;color:white;font-size:0.52rem;font-weight:700;'
            f'padding:0.04rem 0.28rem;border-radius:2px;letter-spacing:0.05em;vertical-align:middle;">'
            f'⚠ {" ".join(flags)}</span>'
        )

    # ── Sector Gainers / Losers ──────────────────────────
    # Averaged over every large cap the movers fetch prices (about 180), by
    # sector. This used to average only the day's top-10 gainers and top-10
    # losers from a JPX file, so a sector's figure was the mean of its most
    # extreme names, and the file was fetched from an address that cannot be
    # checked from here; when it failed the panel silently disappeared.
    _all_stocks = movers.get("all", []) or []
    _sect_n = 0
    if _all_stocks:
        from collections import defaultdict as _dd2
        _sect_totals = _dd2(list)
        for _s in _all_stocks:
            _sec = SECTOR_LOOKUP.get(str(_s.get("symbol", "")).replace(".T", ""))
            if isinstance(_sec, str) and _sec:
                _sect_totals[_sec].append(_s.get("pct_change", 0) or 0)
        # Three names at least, or one stock's move is the "sector".
        _sect_avgs = {s: sum(v)/len(v) for s, v in _sect_totals.items() if len(v) >= 3}
        _sect_n = sum(len(_sect_totals[s]) for s in _sect_avgs)
        if _sect_avgs:
            _sect_sorted = sorted(_sect_avgs.items(), key=lambda x: x[1], reverse=True)
            _sec_g = [x for x in _sect_sorted if x[1] > 0][:5]
            _sec_l = list(reversed([x for x in _sect_sorted if x[1] < 0]))[:5]
            if _sec_g or _sec_l:
                st.markdown('<div class="section-title">🏭 Sector Movers</div>', unsafe_allow_html=True)
                st.markdown(
                    f'<div style="font-size:0.62rem;color:#9B8B7A;margin:0.1rem 0 0.3rem;">'
                    f'Average day change of the {_sect_n} large caps tracked, by sector</div>',
                    unsafe_allow_html=True)
                _sg_col, _sl_col = st.columns(2)
                with _sg_col:
                    st.markdown('<div style="font-size:0.65rem;font-weight:700;color:#2E7D32;letter-spacing:0.08em;text-transform:uppercase;margin-bottom:0.3rem;">Top Sectors</div>', unsafe_allow_html=True)
                    for _sn, _sv in _sec_g:
                        st.markdown(
                            f'<div style="display:flex;justify-content:space-between;align-items:center;'
                            f'padding:0.2rem 0.4rem;margin-bottom:0.15rem;background:#F0FAF0;border-radius:3px;">'
                            f'<span style="font-size:0.72rem;">{_sn}</span>'
                            f'<span style="font-size:0.72rem;font-weight:700;color:#2E7D32;">▲ {_sv:.2f}%</span>'
                            f'</div>', unsafe_allow_html=True)
                with _sl_col:
                    st.markdown('<div style="font-size:0.65rem;font-weight:700;color:#C62828;letter-spacing:0.08em;text-transform:uppercase;margin-bottom:0.3rem;">Weakest Sectors</div>', unsafe_allow_html=True)
                    for _sn, _sv in _sec_l:
                        st.markdown(
                            f'<div style="display:flex;justify-content:space-between;align-items:center;'
                            f'padding:0.2rem 0.4rem;margin-bottom:0.15rem;background:#FFF0F0;border-radius:3px;">'
                            f'<span style="font-size:0.72rem;">{_sn}</span>'
                            f'<span style="font-size:0.72rem;font-weight:700;color:#C62828;">▼ {abs(_sv):.2f}%</span>'
                            f'</div>', unsafe_allow_html=True)
                st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)

    col3, col4 = st.columns(2)
    with col3:
        st.markdown('<div class="section-title">🚀 Top Gainers</div>', unsafe_allow_html=True)
        gainers = list({m["symbol"]: m for m in movers.get("gainers", [])}.values())
        if gainers:
            html = ""
            for m in gainers:
                flags_html = _under_flags(m["symbol"])
                _yf_url = f'https://finance.yahoo.com/quote/{m["symbol"]}/'
                html += (
                    '<div class="mover-card up">'
                    '<div><div class="mover-name"><a href="' + _yf_url + '" target="_blank" style="color:inherit;text-decoration:none;border-bottom:1px dotted #9B8B7A;">' + m["name"] + '</a>' + flags_html + '</div>'
                    '<div class="mover-sym">' + m["symbol"] + " · ¥" + f'{m["price"]:,.0f}' + '</div></div>'
                    '<div class="mover-pct-up">▲ ' + f'{m["pct_change"]:.2f}%' + '</div>'
                    '</div>'
                )
            st.markdown(html, unsafe_allow_html=True)
        else:
            st.markdown('<div class="info-box">No mover data available.</div>', unsafe_allow_html=True)
    with col4:
        st.markdown('<div class="section-title">📉 Top Losers</div>', unsafe_allow_html=True)
        losers = list({m["symbol"]: m for m in movers.get("losers", [])}.values())
        if losers:
            html = ""
            for m in losers:
                flags_html = _under_flags(m["symbol"])
                _yf_url = f'https://finance.yahoo.com/quote/{m["symbol"]}/'
                html += (
                    '<div class="mover-card dn">'
                    '<div><div class="mover-name"><a href="' + _yf_url + '" target="_blank" style="color:inherit;text-decoration:none;border-bottom:1px dotted #9B8B7A;">' + m["name"] + '</a>' + flags_html + '</div>'
                    '<div class="mover-sym">' + m["symbol"] + " · ¥" + f'{m["price"]:,.0f}' + '</div></div>'
                    '<div class="mover-pct-dn">▼ ' + f'{abs(m["pct_change"]):.2f}%' + '</div>'
                    '</div>'
                )
            st.markdown(html, unsafe_allow_html=True)
        else:
            st.markdown('<div class="info-box">No mover data available.</div>', unsafe_allow_html=True)
    # Say what the lists are drawn from: a fixed set of large caps, not the
    # whole market, so a small cap's 20% day never appears here.
    _n_tracked = len((movers or {}).get("all") or [])
    _mv_note = (f"Gainers and losers among the {_n_tracked} large caps tracked, not the whole market"
                if _n_tracked else "")
    if _under_lookup:
        _mv_note += ((" · " if _mv_note else "")
                     + f"⚠ = trails TOPIX by more than {_mover_threshold}% over that period")
    if _mv_note:
        st.markdown(
            f'<div style="font-size:0.62rem;color:#9B8B7A;margin-top:0.2rem;">{_mv_note}</div>',
            unsafe_allow_html=True
        )

    # ── Results ahead ────────────────────────────────────
    # This box used to be a fixed list of "Key BOJ/macro themes" -- still
    # naming the YCC exit, which happened in March 2024 -- that nothing ever
    # updated. In its place, dated events from the JPX results calendar the
    # weekly workflow commits: which watchlist companies report in the next
    # fortnight, and how busy the market's week is. BOJ meeting dates are a
    # link to the BOJ's own schedule rather than a list typed in here, which
    # would go stale exactly the way the old box did.
    try:
        _cal = _shared("earnings_cal",
                       lambda: load_earnings_cal_from_github(_ec_repo, _gh_token)) or []
    except Exception as _ce:
        print(f"Markets results calendar error: {_ce}")
        _cal = []
    if _cal:
        _today_jst = datetime.now(JST).date()
        _wk_end = (_today_jst + _timedelta(days=7)).isoformat()
        _fn_end = (_today_jst + _timedelta(days=14)).isoformat()
        _t0 = _today_jst.isoformat()
        _wl_codes = load_watchlist_entries()
        _wl_next = {}
        _mkt_week = set()
        for _e in _cal:
            _d = _e.get("announcement_date") or ""
            _code = _e.get("code") or ""
            if not (_t0 <= _d <= _fn_end):
                continue
            if _d <= _wk_end:
                _mkt_week.add(_code)
            if _code in _wl_codes and (_code not in _wl_next or _d < _wl_next[_code]):
                _wl_next[_code] = _d
        _items = []
        for _code, _d in sorted(_wl_next.items(), key=lambda x: x[1]):
            _nm = ((_wl_codes.get(_code) or {}).get("name") or NAMES_LOOKUP.get(_code) or _code)
            _items.append(f'{_safe_text(_nm)} ({_code}) '
                          f'<strong>{datetime.strptime(_d, "%Y-%m-%d").strftime("%a %-d %b")}</strong>')
        _wl_line = (" · ".join(_items) if _items
                    else ("No watchlist company reports in the next 14 days" if _wl_codes
                          else "Add companies to the ⭐ Watchlist to see their dates here"))
        st.markdown(
            '<div class="info-box" style="margin-top:0.8rem">'
            f'<strong>📅 Results ahead (JST):</strong> {_wl_line}<br>'
            f'<span style="font-size:0.85em;color:#6B6B6B;">{len(_mkt_week):,} companies report in the '
            'next 7 days (JPX calendar) · full list in 📅 Earnings · '
            '<a href="https://www.boj.or.jp/en/mopo/mpmsche_minu/index.htm" target="_blank">'
            'BOJ policy meeting dates</a></span></div>',
            unsafe_allow_html=True
        )

# ════════════════════════════════════════════════════════════
# TAB 3 — WATCHLIST
# ════════════════════════════════════════════════════════════
with tab_watchlist:
    st.markdown('<div class="section-title">⭐ Watchlist — compare side by side</div>', unsafe_allow_html=True)

    def _wl_saved(ok: bool, msg: str, success: str):
        """Record a save's outcome where this tab can show it. A failed save
        used to be routed to the Research tab's banner, so it never appeared
        on the tab where the button was pressed."""
        st.session_state.watchlist_save_result = (ok, msg)
        if ok:
            st.session_state.watchlist_remote_found = True
        st.session_state.watchlist_flash = (
            ("success", success) if ok else
            ("warning", msg if "session only" in msg else f"Kept for this session only — {msg}"))

    def _wl_undo(saved: dict):
        """Undo a removal: put the entry back as it was, thesis included. Runs
        as a callback because the flash carrying the button is gone by the
        rerun the click triggers."""
        _ok, _msg = WL.restore_entries(saved, _ec_repo, _gh_token or "")
        _names = ", ".join(WL.display_name(k, e, NAMES_LOOKUP) for k, e in saved.items())
        _wl_saved(_ok, _msg, f"Restored {_names}.")
        st.session_state.pop("wl_grid_cache", None)

    _wl_flash = st.session_state.pop("watchlist_flash", None)
    if _wl_flash:
        _wl_show_msg = st.success if _wl_flash[0] == "success" else st.warning
        if len(_wl_flash) > 2 and _wl_flash[2]:
            _wf1, _wf2 = st.columns([5, 1], vertical_alignment="center")
            with _wf1:
                _wl_show_msg(_wl_flash[1])
            with _wf2:
                st.button("↶ Undo", key="wl_undo_btn", use_container_width=True,
                          on_click=_wl_undo, args=(_wl_flash[2],))
        else:
            _wl_show_msg(_wl_flash[1])

    _wl_entries = load_watchlist_entries()
    _wl_codes = load_watchlist_codes()

    # ── Is the list actually saved? ──────────────────────────────────────
    _wl_res = st.session_state.get("watchlist_save_result")
    _wl_need_save = False
    if not _gh_token:
        st.markdown('<div class="fc-note fc-warn">No GITHUB_TOKEN is configured, so this list '
                    'lives only until the app restarts. Add one under Manage app → Settings → '
                    'Secrets on Streamlit Community Cloud.</div>', unsafe_allow_html=True)
    elif _wl_res and not _wl_res[0]:
        st.markdown(f'<div class="fc-note fc-warn"><b>The last save to GitHub failed</b> — the list '
                    f'below is kept for this session only and will be lost on the next restart. '
                    f'{_safe_text(_wl_res[1])}</div>', unsafe_allow_html=True)
        _wl_need_save = True
    elif _wl_entries and not st.session_state.get("watchlist_remote_found"):
        st.markdown('<div class="fc-note fc-warn">This list is not saved in the repo yet '
                    '(there is no data/watchlist.json), so it will be lost on the next restart. '
                    'Press <b>Save to GitHub now</b>.</div>', unsafe_allow_html=True)
        _wl_need_save = True
    elif _wl_entries:
        st.markdown(f'<div class="wl-sub">Saved in the repo (data/watchlist.json) · '
                    f'{len(_wl_entries)} compan{"y" if len(_wl_entries) == 1 else "ies"}</div>',
                    unsafe_allow_html=True)
    if _wl_need_save and _gh_token:
        if st.button("💾 Save to GitHub now", key="wl_save_now"):
            _ok, _msg = WL.save_all(_ec_repo, _gh_token or "")
            _wl_saved(_ok, _msg, "Watchlist saved to GitHub.")
            st.rerun()

    # ── Add ──────────────────────────────────────────────────────────────
    # Picked from the listed companies rather than typed, so every entry is
    # keyed on its ticker: a typed name could miss, or match two companies.
    _wl_a1, _wl_a2 = st.columns([4, 1])
    with _wl_a1:
        _wl_pick = st.selectbox("Add a company (name or 4-digit code):", options=_company_options(),
                                index=None, placeholder="Start typing a company name or code…",
                                key="wl_add_pick")
    with _wl_a2:
        st.markdown("<div style='margin-top:1.55rem'></div>", unsafe_allow_html=True)
        if st.button("➕ Add", use_container_width=True, key="wl_add_btn", disabled=not _wl_pick):
            _code = _wl_pick.split(" — ", 1)[0]
            _ok, _msg = add_to_watchlist(_code, _ec_repo, _gh_token or "", NAMES_LOOKUP)
            _wl_saved(_ok, _msg, f"Added {WL.display_name(_code, None, NAMES_LOOKUP)}.")
            st.session_state.pop("wl_grid_cache", None)
            st.rerun()

    # ── Remove ───────────────────────────────────────────────────────────
    # A ✕ beside each name in the grid below (and on the Research tab's star
    # button). Entries never matched to a ticker have no grid row, so they get
    # their ✕ here instead.
    _unres = [k for k in _wl_entries if k.startswith("_unresolved:")]
    if _unres:
        st.markdown('<div class="fc-note fc-warn">Not matched to a ticker, so no data can be '
                    'shown for: ' + ", ".join(
                        f'<b>{_safe_text(_wl_entries[k].get("name") or k)}</b> '
                        f'<a class="wl-x" href="{_wl_remove_href(k)}" target="_self" '
                        f'title="Remove from the watchlist">✕</a>' for k in _unres)
                    + '. Remove and re-add by picking the company above.</div>',
                    unsafe_allow_html=True)

    if not _wl_entries:
        st.markdown('<div class="info-box">Watchlist empty. Add companies above, or with '
                    '<b>☆ Add to Watchlist</b> on the Research tab.</div>', unsafe_allow_html=True)

    # ── Comparison grid ──────────────────────────────────────────────────
    # One row per company. The figures are the same ones Research shows (the
    # multiples come from _valuation_inputs), so a number here and a number on
    # the company's own page never disagree. Built once per session and held,
    # because it reads several repo files and the estimates log of every
    # watched company; "Refresh data" rebuilds it.
    if _wl_codes:
        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)
        _gnames = [g for g, _ in WG.GROUPS]
        _wc1, _wc2, _wc3, _wc4 = st.columns([3, 1.6, 1.1, 1.1])
        with _wc1:
            _wl_show = st.multiselect("Column groups", _gnames, default=_gnames, key="wl_groups")
        _sort_opts = (["Company", "Mkt cap ¥bn"]
                      + [lbl for g, cols in WG.GROUPS if g in _wl_show for lbl, *_ in cols])
        with _wc2:
            _wl_sort = st.selectbox("Sort by", _sort_opts, key="wl_sort")
        with _wc3:
            st.markdown("<div style='margin-top:1.55rem'></div>", unsafe_allow_html=True)
            _wl_desc = st.toggle("Descending", key="wl_desc")
        with _wc4:
            st.markdown("<div style='margin-top:1.55rem'></div>", unsafe_allow_html=True)
            _wl_bysector = st.toggle("By sector", value=True, key="wl_bysector",
                                     help="Group the rows by sector, with each sector's median "
                                          "across the whole collected universe under it.")

        _wl_key = tuple(sorted(_wl_codes))
        _gc = st.session_state.get("wl_grid_cache")
        if not _gc or _gc.get("key") != _wl_key:
            with st.spinner("Loading forecasts, prices and results for the watchlist…"):
                try:
                    _gc = _watchlist_grid_data(list(_wl_key))
                    _gc["key"] = _wl_key
                    st.session_state.wl_grid_cache = _gc
                except Exception as _ge:
                    print(f"watchlist grid build error: {_ge}")
                    st.error(f"Couldn't load the comparison data: {_ge}")
                    _gc = None
        if _gc:
            # Thresholds for the flags. Session-only: they tune what is
            # flagged, they are not part of any company's thesis.
            _flag_cfg = {**WG.DEFAULTS, **CR.DEFAULTS}
            if st.toggle("Flag thresholds", key="wl_flag_cfg_show"):
                _t1, _t2, _t3, _t4, _t5 = st.columns(5)
                with _t1:
                    _flag_cfg["watch_days"] = st.number_input(
                        "On WATCH for at least (days)", 1, 3650, WG.DEFAULTS["watch_days"], 5,
                        key="wl_cfg_days")
                with _t2:
                    _flag_cfg["rr_hurdle"] = st.number_input(
                        "Reward : risk hurdle", 0.5, 20.0, WG.DEFAULTS["rr_hurdle"], 0.5,
                        key="wl_cfg_rr")
                with _t3:
                    _flag_cfg["near_exit"] = st.number_input(
                        "Near exit within (%)", 1, 50, int(WG.DEFAULTS["near_exit"] * 100), 1,
                        key="wl_cfg_exit") / 100
                with _t4:
                    _flag_cfg["result_window_days"] = st.number_input(
                        "Results reported within (days)", 7, 365,
                        WG.DEFAULTS["result_window_days"], 7, key="wl_cfg_window")
                with _t5:
                    _flag_cfg["cons_move"] = st.number_input(
                        "Cons. revision ≥ (%)", 0.5, 50.0, CR.DEFAULTS["cons_move"] * 100, 0.5,
                        key="wl_cfg_cons",
                        help="OP or EPS consensus (FY1/FY2) moved at least this much since "
                             "the latest result, or over 30 days between results. "
                             f"≥ {CR.DEFAULTS['cons_big'] * 100:.0f}% is marked to act on.") / 100

            _today = now_local().date()
            if "flag_dismissals" not in st.session_state:
                try:
                    st.session_state.flag_dismissals = FD.load_from_github(_ec_repo, _gh_token) or {}
                except Exception as _de:
                    print(f"flag dismissals load error: {_de}")
                    st.session_state.flag_dismissals = {}
            _fd = st.session_state.flag_dismissals
            _hidden = FD.hidden_ids(_fd, _today)
            _logs_map = st.session_state.get("estimates_log_map") or {}
            _rows = []
            for _r in _gc["rows"]:
                _r = dict(_r)
                _ent = _wl_entries.get(_r["code"]) or {}
                _r["name"] = WL.display_name(_r["code"], _ent, NAMES_LOOKUP)
                _r.update(WG.thesis_metrics(_r.get("price"), _ent.get("thesis")))
                _r["added_at"] = _ent.get("added_at")
                _r["thesis_updated"] = _ent.get("thesis_updated")
                _r["news"] = len(st.session_state.watchlist_hits.get(_r["name"]) or [])
                _r["_rr_hurdle"] = _flag_cfg["rr_hurdle"]
                _r["flags"] = WG.decision_flags(_r, _today, _flag_cfg)
                # Has the street moved its numbers? Read against the stock's
                # move vs TOPIX over the same stretch.
                _h = (_gc.get("hist") or {}).get(_r["code"])
                _cf = CR.revision_flag(
                    _r, _logs_map.get(_r["code"]) or [], _today, _flag_cfg,
                    rel_since=(lambda d, _h=_h, _c=_r["code"]: WG.rel_since(
                        _h, _gc.get("tpx") or [], d, (_gc.get("events") or {}).get(_c, [])))
                    if _h else None)
                if _cf:
                    _r["flags"].append(_cf)
                _rows.append(_r)
            _peer = WG.peer_flags(_rows, _today, _flag_cfg)
            for _r in _rows:
                _fl = sorted(_r["flags"] + _peer.get(_r["code"], []),
                             key=lambda f: WG.SEVERITY_ORDER[f["severity"]])
                # Cleared flags leave the list and the grid's Flags column;
                # they are kept in data/flag_dismissals.json (Alert log below).
                _r["flags"], _r["flags_cleared"] = FD.split(_r["code"], _fl, _hidden)
                _r["flags_n"] = len(_r["flags"]) or None

            # ── Decisions waiting ─────────────────────────────────────────
            # Above the grid on purpose: a flag is a decision asked for, and a
            # decision that has to be scrolled to is one that gets deferred.
            _all_flags = sorted(((f, _r) for _r in _rows for f in _r["flags"]),
                                key=lambda t: (WG.SEVERITY_ORDER[t[0]["severity"]],
                                               (t[1].get("name") or "").lower()))
            _n_cleared = sum(len(_r.get("flags_cleared") or []) for _r in _rows)
            if _all_flags:
                _n_act = sum(1 for f, _ in _all_flags if f["severity"] == "act")
                _dh = [f'<div class="wl-decisions"><div class="wl-dec-head">🚩 Decisions waiting · '
                       f'{len(_all_flags)}' + (f' · {_n_act} to act on' if _n_act else '')
                       + (f' · {_n_cleared} cleared' if _n_cleared else '') + '</div>']
                for _f, _r in _all_flags:
                    _dh.append(
                        f'<div class="wl-dec wl-dec-{_f["severity"]}">'
                        f'<span class="wl-chip wl-chip-{_f["severity"]}">{_safe_text(_f["short"])}</span> '
                        f'<a href="{_research_href(_r["code"])}" target="_self">'
                        f'{_safe_text(_r.get("name") or _r["code"])}</a> '
                        f'<span class="fc-na">{_safe_text(_r["code"])}</span> — '
                        f'{_safe_text(_f["text"])}</div>')
                st.markdown("".join(_dh) + '</div>', unsafe_allow_html=True)

                # Clear the ones that are not relevant. Nothing is deleted:
                # each clearing is logged, with the flag's text as it stood.
                _opt = {f'{_r.get("name") or _r["code"]} · {_f["short"]}'
                        + (f' · {_f["text"][:48]}…' if len(_f["text"]) > 48 else f' · {_f["text"]}'):
                        (_f, _r) for _f, _r in _all_flags}
                # A fresh key after each clear resets the picker: popping the
                # old key leaves the cleared item showing in the box.
                _gen = st.session_state.get("wl_clear_gen", 0)
                _k1, _k2, _k3 = st.columns([5, 2.4, 1])
                with _k1:
                    _sel = st.multiselect("Clear alerts", list(_opt), key=f"wl_clear_sel_{_gen}",
                                          placeholder="Clear alerts that are not relevant…",
                                          label_visibility="collapsed")
                with _k2:
                    _note = st.text_input("Why", key=f"wl_clear_note_{_gen}",
                                          label_visibility="collapsed",
                                          placeholder="Why (optional, kept in log)")
                with _k3:
                    if st.button("✓ Clear", key="wl_clear_btn", disabled=not _sel,
                                 use_container_width=True):
                        _by = {}
                        for _lbl in _sel:
                            _f, _r = _opt[_lbl]
                            _by.setdefault(_r["code"], []).append(
                                FD.make_entry(_r["code"], _r.get("name"), _f, _today, _note))
                        _errs = []
                        for _c, _ents in _by.items():
                            st.session_state.flag_dismissals = FD.apply(
                                st.session_state.flag_dismissals, _c, _ents)
                            _ok, _msg = FD.save_via_github(_ec_repo, _gh_token, _c, _ents)
                            if not _ok:
                                _errs.append(f"{_c}: {_msg}")
                        st.session_state.watchlist_flash = (
                            ("warning", "Cleared for this session only — " + "; ".join(_errs))
                            if _errs else ("success", f"Cleared {len(_sel)} alert"
                                           f"{'s' if len(_sel) != 1 else ''} · see Alert log"))
                        st.session_state.wl_clear_gen = _gen + 1
                        st.rerun()
            elif _n_cleared:
                st.markdown(f'<div class="wl-sub" style="margin:0.2rem 0 0.4rem;">🚩 No decisions '
                            f'waiting · {_n_cleared} cleared (Alert log below)</div>',
                            unsafe_allow_html=True)
            else:
                st.markdown('<div class="wl-sub" style="margin:0.2rem 0 0.4rem;">🚩 No decisions '
                            'flagged. Flags need thesis figures (Munger, bear, exit, action, '
                            'review date) or a consensus revision.</div>', unsafe_allow_html=True)

            # ── Alert log ─────────────────────────────────────────────────
            # Two records: what you cleared (and why), and every consensus
            # change the revision flags are drawn from.
            _fd_log = FD.log(st.session_state.flag_dismissals)
            _wl_set = set(_wl_codes)
            with st.expander(f"🗂 Alert log · {len(_fd_log)} cleared · consensus changes",
                             expanded=False):
                import pandas as _pd
                if _fd_log:
                    st.markdown('<div class="wl-sub">Cleared alerts, newest first. A cleared '
                                'alert returns by itself if its trigger changes (new result, '
                                'exit, review date); a 30-day consensus alert after '
                                f'{CR.ROLLING_CLEAR_DAYS}d.</div>', unsafe_allow_html=True)

                    def _status(e):
                        if e.get("restored"):
                            return f"Restored {CR.short_date(e['restored'])}"
                        if not FD.active(e, _today):
                            return f"Lapsed {CR.short_date(e.get('until'))}"
                        return "Cleared" + (f" to {CR.short_date(e['until'])}" if e.get("until") else "")
                    st.dataframe(_pd.DataFrame([{
                        "Cleared": e.get("date", ""), "Company": e.get("name") or e.get("code"),
                        "Flag": e.get("short", ""), "Alert": e.get("text", ""),
                        "Why": e.get("note", ""), "Status": _status(e)} for e in _fd_log]),
                        hide_index=True, use_container_width=True,
                        height=min(36 + 35 * len(_fd_log), 290))
                    _act = {f'{e.get("name") or e.get("code")} · {e.get("short")} · {e.get("date")}': e
                            for e in _fd_log if FD.active(e, _today)}
                    if _act:
                        _r1, _r2 = st.columns([5, 1])
                        with _r1:
                            _rs = st.multiselect("Restore", list(_act),
                                                 key=f"wl_restore_sel_{st.session_state.get('wl_clear_gen', 0)}",
                                                 placeholder="Bring a cleared alert back…",
                                                 label_visibility="collapsed")
                        with _r2:
                            if st.button("↺ Restore", key="wl_restore_btn", disabled=not _rs,
                                         use_container_width=True):
                                for _lbl in _rs:
                                    _e = FD.restored_entry(_act[_lbl], _today)
                                    st.session_state.flag_dismissals = FD.apply(
                                        st.session_state.flag_dismissals, _e["code"], [_e])
                                    FD.save_via_github(_ec_repo, _gh_token, _e["code"], [_e])
                                st.session_state.wl_clear_gen = (
                                    st.session_state.get("wl_clear_gen", 0) + 1)
                                st.rerun()
                else:
                    st.markdown('<div class="wl-sub">No alerts cleared yet.</div>',
                                unsafe_allow_html=True)

                _since = (_today - _timedelta(days=120)).isoformat()
                _chg_rows = []
                for _r in _rows:
                    for _e in CR.change_log(_logs_map.get(_r["code"]) or [], since=_since,
                                            min_chg=_flag_cfg["cons_show"]):
                        _money = (lambda v, m=_e["metric"]: round(v, 1) if m == "eps"
                                  else round(v / 1e9, 1))
                        _chg_rows.append({
                            "Date": _e["date"], "Company": _r.get("name") or _r["code"],
                            "Metric": CR.METRIC_LABEL.get(_e["metric"], _e["metric"])
                                      + (" ¥" if _e["metric"] == "eps" else " ¥bn"),
                            "FY": CR.fy_short(_e["fy"]), "From": _money(_e["old"]),
                            "To": _money(_e["new"]), "Chg %": round(_e["chg"] * 100, 1),
                            "Source": _e["source"]})
                st.markdown(f'<div class="wl-sub" style="margin-top:0.5rem;">Consensus changes '
                            f'≥ {_flag_cfg["cons_show"] * 100:.0f}%, watchlist, last 120 days · '
                            'each source compared only with itself (Yahoo vs your typed Koyfin '
                            'figures)</div>', unsafe_allow_html=True)
                if _chg_rows:
                    _chg_rows.sort(key=lambda x: x["Date"], reverse=True)
                    st.dataframe(_pd.DataFrame(_chg_rows), hide_index=True,
                                 use_container_width=True,
                                 height=min(36 + 35 * len(_chg_rows), 360),
                                 column_config={"Chg %": st.column_config.NumberColumn(format="%+.1f")})
                else:
                    st.markdown('<div class="wl-sub">No consensus changes logged in the window.</div>',
                                unsafe_allow_html=True)

            st.markdown(_watchlist_grid_html(_rows, _gc, _wl_show, _wl_sort, _wl_desc, _wl_bysector),
                        unsafe_allow_html=True)

            _e1, _e2, _e3, _e4 = st.columns([1, 1, 1.2, 3])
            _wl_df = _watchlist_grid_frame(_rows)
            with _e1:
                st.download_button("⬇ CSV", _wl_df.to_csv(index=False).encode("utf-8-sig"),
                                   file_name=f"watchlist_{now_local():%Y%m%d}.csv",
                                   mime="text/csv", use_container_width=True, key="wl_csv")
            with _e2:
                try:
                    import io as _io
                    _xb = _io.BytesIO()
                    _wl_df.to_excel(_xb, index=False, sheet_name="Watchlist")
                    st.download_button("⬇ Excel", _xb.getvalue(),
                                       file_name=f"watchlist_{now_local():%Y%m%d}.xlsx",
                                       mime="application/vnd.openxmlformats-officedocument."
                                            "spreadsheetml.sheet",
                                       use_container_width=True, key="wl_xlsx")
                except Exception as _xe:
                    print(f"watchlist excel export error: {_xe}")
            with _e3:
                if st.button("🔄 Refresh data", use_container_width=True, key="wl_refresh"):
                    st.session_state.pop("wl_grid_cache", None)
                    st.session_state.pop("estimates_log_map", None)
                    st.rerun()
            with _e4:
                st.markdown(f'<div class="wl-sub" style="padding-top:0.4rem;">Built '
                            f'{_gc["built"]:%Y-%m-%d %H:%M}. Prices are the latest daily close; '
                            f'watchlist consensus is refreshed daily (06:30 JST), '
                            f'the wider universe weekly.</div>', unsafe_allow_html=True)

    # ── Thesis figures (typed here) ──────────────────────────────────────
    if _wl_codes:
        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)
        st.markdown('<div class="section-title">✏️ Your thesis figures</div>', unsafe_allow_html=True)
        st.markdown('<div class="wl-sub" style="margin-bottom:1.1rem;">Type straight into the '
                    'table, then press <b>Save thesis figures</b> — nothing is saved until then. '
                    'Munger = the extraordinary-margin-of-safety entry price; Bear = bear-case '
                    'value (the downside reward-to-risk is measured to); Exit = fully valued. '
                    'Clear a cell to remove the figure.</div>', unsafe_allow_html=True)
        import pandas as _pd
        _prices = (st.session_state.get("wl_grid_cache") or {}).get("prices") or {}
        _te_rows = []
        for _c in _wl_codes:
            _t = (_wl_entries.get(_c) or {}).get("thesis") or {}
            _rd = _t.get("review_date")
            try:
                _rd = datetime.strptime(_rd, "%Y-%m-%d").date() if _rd else None
            except (TypeError, ValueError):
                _rd = None
            _te_rows.append({
                "code": _c,
                "Company": WL.display_name(_c, _wl_entries.get(_c), NAMES_LOOKUP),
                "Price ¥": _prices.get(_c),
                "Conviction": _t.get("conviction"),
                "Munger ¥": _t.get("munger_price"),
                "Bear ¥": _t.get("bear_price"),
                "Exit ¥": _t.get("exit_price"),
                "Action": _t.get("action"),
                "Since": _t.get("action_since") or "",
                "Review date": _rd,
                "Note": _t.get("note") or "",
            })
        _te_df = _pd.DataFrame(_te_rows)
        # Numeric columns as floats even when every cell is blank: an all-None
        # column is "object" to pandas, which a NumberColumn will not edit.
        for _col in ("Price ¥", "Conviction", "Munger ¥", "Bear ¥", "Exit ¥"):
            _te_df[_col] = _pd.to_numeric(_te_df[_col], errors="coerce")
        with st.form("wl_thesis_form", border=False):
            _te = st.data_editor(
                _te_df, hide_index=True, num_rows="fixed",
                use_container_width=True, key="wl_thesis_editor",
                disabled=["code", "Company", "Price ¥", "Since"],
                column_config={
                    "code": st.column_config.TextColumn("Code", width="small"),
                    "Price ¥": st.column_config.NumberColumn(format="%.0f", width="small"),
                    "Conviction": st.column_config.NumberColumn(
                        min_value=1, max_value=10, step=1, format="%d", width="small",
                        help="1–10, as in the deep-dive template."),
                    "Munger ¥": st.column_config.NumberColumn(
                        min_value=0.0, format="%.0f",
                        help="Extraordinary-margin-of-safety entry price."),
                    "Bear ¥": st.column_config.NumberColumn(
                        min_value=0.0, format="%.0f",
                        help="Bear-case value: the downside reward-to-risk is measured against."),
                    "Exit ¥": st.column_config.NumberColumn(min_value=0.0, format="%.0f"),
                    "Action": st.column_config.SelectboxColumn(options=list(WL.ACTIONS)),
                    "Since": st.column_config.TextColumn(
                        width="small", help="When the action was last changed — set on save."),
                    "Review date": st.column_config.DateColumn(format="YYYY-MM-DD"),
                    "Note": st.column_config.TextColumn(max_chars=WL.NOTE_MAX, width="large"),
                })
            if st.form_submit_button("💾 Save thesis figures"):
                _upd = {}
                for _rec in _te.to_dict("records"):
                    _upd[_rec["code"]] = {
                        "conviction": _rec.get("Conviction"),
                        "munger_price": _rec.get("Munger ¥"),
                        "bear_price": _rec.get("Bear ¥"),
                        "exit_price": _rec.get("Exit ¥"),
                        "action": _rec.get("Action"),
                        "review_date": _rec.get("Review date"),
                        "note": _rec.get("Note"),
                    }
                _ok, _msg = WL.set_theses(_upd, _ec_repo, _gh_token or "")
                _wl_saved(_ok, _msg, _msg)
                st.rerun()

    # ── Results scorecard ────────────────────────────────────────────────
    # The latest result of every watched company in one table, read off each
    # one's estimates log: did it beat what the street expected going in, what
    # did it do to guidance, how has the street moved since, and did it return
    # cash. Answers "who beat, who raised" without opening each company.
    if _wl_codes:
        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)
        st.markdown('<div class="section-title">📊 Latest results — detail</div>', unsafe_allow_html=True)
        _sc1, _sc2 = st.columns([1.2, 3])
        with _sc1:
            # Each company's *latest* result is what is shown, so a wide default
            # keeps the table full between seasons; narrow it during one.
            _window = st.selectbox("Reported within", ["30 days", "60 days", "90 days", "1 year", "Any time"],
                                   index=3, key="wl_score_window")
        _cache = st.session_state.setdefault("estimates_log_map", {})
        _missing = [c for c in _wl_codes if c not in _cache]
        if _missing:
            with st.spinner(f"Loading the history log for {len(_missing)} compan"
                            f"{'y' if len(_missing) == 1 else 'ies'}…"):
                for _c in _missing:
                    try:
                        _cache[_c] = EL.load_from_github(_ec_repo, _c, _gh_token)
                    except Exception as _e:
                        print(f"estimates log load error {_c}: {_e}")
                        _cache[_c] = []
        _cev = st.session_state.get("capital_events_map")
        if _cev is None:
            try:
                _cev = st.session_state.capital_events_map = load_capital_events(_ec_repo, _gh_token)
            except Exception:
                _cev = {}
        _days = {"30 days": 30, "60 days": 60, "90 days": 90, "1 year": 365}.get(_window)
        _cut = ((now_local().date() - pd.Timedelta(days=_days)).isoformat() if _days else "")
        _names = {c: WL.display_name(c, e, NAMES_LOOKUP) for c, e in load_watchlist_entries().items()}
        _oo_map = st.session_state.get("one_offs_map")
        if _oo_map is None:
            try:
                _oo_map = st.session_state.one_offs_map = OO.load_from_github(_ec_repo, _gh_token)
            except Exception:
                _oo_map = {}
        _rows = []
        for _c in _wl_codes:
            _sm = EL.summarize_latest(_cache.get(_c) or [])
            if not _sm or _sm["date"] < _cut:
                continue
            # OP vs street with logged one-offs taken out, where any were logged.
            _sm["op_vs_street_adj"] = None
            if _sm.get("op_vs_street") is not None and _sm.get("op_quarter") is not None:
                _ps = ("1Q", "2Q", "3Q", "4Q") if _sm["period"] == "FY" else (_sm["period"],)
                _i = OO.impact(_oo_map.get(_c) or [], "operating_profit", _sm["fy"], _ps)
                if _i and _sm["period"] != "FY":
                    _street = _sm["op_quarter"] / (1 + _sm["op_vs_street"])
                    _sm["op_vs_street_adj"] = (_sm["op_quarter"] - _i) / _street - 1
            _bb = next((e for e in (_cev.get(_c) or []) if e.get("type") == "Buyback announced"
                        and e.get("date", "") >= _sm["date"]), None)
            _rows.append((_c, _sm, _bb))
        _rows.sort(key=lambda t: t[1]["date"], reverse=True)

        def _scchip(_v):
            if _v is None:
                return '<span class="fc-na">—</span>'
            return (f'<span class="{"fc-pos" if _v >= 0 else "fc-neg"}">'
                    f'{"▲" if _v >= 0 else "▼"}{abs(_v) * 100:.1f}%</span>')

        if _rows:
            _h = ('<table class="tr-table"><tr><th>Company</th><th>Period</th><th>Reported</th>'
                  '<th>OP vs street</th><th>Sales vs street</th><th>Progress / vs guide</th>'
                  '<th>OP guidance</th><th>Street FY since</th><th>DPS</th><th>Buyback</th></tr>')
            for _c, _sm, _bb in _rows:
                _pg = (_scchip(_sm.get("op_vs_guide")) if _sm["period"] == "FY" else
                       ("—" if _sm.get("op_progress") is None
                        else f'{_sm["op_progress"] * 100:.0f}%'))
                _bbt = ("—" if not _bb else
                        (f'¥{_bb["amount_jpy"] / 1e9:,.0f}bn' if _bb.get("amount_jpy") else "yes")
                        + (f' ({_bb["pct_shares"] * 100:.1f}%)' if _bb.get("pct_shares") else ""))
                _h += (f'<tr><td><a href="?research={_safe_text(_c)}" target="_self">'
                       f'{_safe_text(_names.get(_c, _c))}</a> <span class="fc-na">{_safe_text(_c)}</span></td>'
                       f'<td>{_safe_text(_sm["period"])} {_safe_text(_sm["fy"])}</td>'
                       f'<td>{_safe_text(_sm["date"])}</td>'
                       f'<td>{_scchip(_sm.get("op_vs_street"))}'
                       + (f'<div class="fc-ytd"><small>ADJ</small> {_scchip(_sm["op_vs_street_adj"])}</div>'
                          if _sm.get("op_vs_street_adj") is not None else '') + '</td>'
                       f'<td>{_scchip(_sm.get("sales_vs_street"))}</td><td>{_pg}</td>'
                       f'<td>{_scchip(_sm.get("guide_move"))}</td>'
                       f'<td>{_scchip(_sm.get("street_move"))}</td>'
                       f'<td>{_scchip(_sm.get("dps_move"))}</td><td>{_bbt}</td></tr>')
            st.markdown(_h + '</table><div class="fc-legend"><span>"vs street": against the '
                        'estimate logged the day before (a typed quarterly estimate, or the '
                        'full-year consensus at a full-year result). "Street FY since": how the '
                        'full-year consensus has moved after the result. Enter results on '
                        'Research → Edit → Results day.</span></div>', unsafe_allow_html=True)
        else:
            st.markdown(f'<div class="info-box">No watched company has a result in the log '
                        f'within {_safe_text(_window.lower())}. Reported periods arrive from '
                        f'the filings on each collector run, or from the Results day screen.'
                        f'</div>', unsafe_allow_html=True)

    if st.session_state.watchlist_hits:
        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)
        st.markdown('<div class="section-title">📌 Watchlist Mentions</div>', unsafe_allow_html=True)
        for company, arts in st.session_state.watchlist_hits.items():
            html = '<div style="font-size:0.78rem;font-weight:700;color:#F9A825;letter-spacing:0.07em;text-transform:uppercase;margin:0.5rem 0 0.25rem;">★ ' + company + '</div>'
            for a in arts[:5]:
                title  = a.get("translated_title") or a.get("title","")
                url    = a.get("url","#")
                source = a.get("source","")
                date   = a.get("pub_date","")
                date_p = '<div class="article-meta">' + date + '</div>' if date else ""
                _ca      = a.get("corp_action", "none")
                _ca_meta = CORP_ACTION_META.get(_ca, CORP_ACTION_META["none"])
                _ca_dirn = a.get("action_direction", "neutral")
                _sig_cls = f"signal-{_ca_dirn}" if _ca_dirn in ("positive","negative","mixed","neutral") else "signal-neutral"
                _ca_badge = (
                    f'<span class="{_sig_cls}" style="font-size:0.52rem;padding:0.05rem 0.25rem;">'
                    f'{_ca_meta.get("emoji","")} {_ca_meta.get("label","")}</span> '
                ) if _ca_meta.get("label") else ""
                _co_code = a.get("company_code","")
                _co_badge = f'<span class="signal-company" style="font-size:0.55rem;">{_co_code}</span> ' if _co_code else ""
                html += (
                    '<div class="watchlist-hit">'
                    '<div style="font-size:0.62rem;font-weight:700;color:#F9A825;letter-spacing:0.1em;text-transform:uppercase;margin-bottom:0.15rem;">' + source + '</div>'
                    '<div>' + _ca_badge + _co_badge + '<a href="' + _safe_url(url) + '" target="_blank" style="font-size:0.88rem;font-weight:600;color:#1A1A1A;text-decoration:none;">' + _safe_text(title) + '</a></div>'
                    + date_p + '</div>'
                )
            st.markdown(html, unsafe_allow_html=True)

# ════════════════════════════════════════════════════════════

# ════════════════════════════════════════════════════════════
# TAB — CO FILINGS (TDnet via Yanoshin RSS — most reliable method)
# ════════════════════════════════════════════════════════════
with tab_filings:
    st.markdown('<div class="section-title">📋 Corporate Filings — TDnet Timely Disclosures</div>', unsafe_allow_html=True)
    st.markdown(
        '<div class="info-box">Timely disclosures (適時開示) from the Tokyo Stock Exchange &mdash; '
        'last 24 hours. Where an official English filing exists it is shown directly; Japanese-only filings are '
        'machine-translated. <strong>ENG</strong> / <strong>JPN</strong> open the respective PDFs. '
        'Sourced via <a href="https://webapi.yanoshin.jp/tdnet/" target="_blank" style="color:#8B4513;">Yanoshin TDnet</a> '
        '+ <a href="https://www.release.tdnet.info/index_e.html" target="_blank" style="color:#8B4513;">TSE English disclosures</a>.</div>',
        unsafe_allow_html=True
    )

    if "filings" not in st.session_state:
        st.session_state.filings = []
    if "filings_last_fetch" not in st.session_state:
        st.session_state.filings_last_fetch = None

    # ── Lazy-load mktcap if not already in session (same pattern as Earnings/Screener) ──
    if not st.session_state.get("mktcap_map") and not st.session_state.get("mktcap_load_attempted"):
        st.session_state.mktcap_load_attempted = True
        try:
            _mc = load_mktcap_from_github(_ec_repo, _gh_token)
            if _mc:
                st.session_state.mktcap_map = _mc
                st.session_state.mktcap_load_attempted = False
        except Exception:
            pass

    # ── Controls: keyword · min cap · briefing window · refresh · summarise ──
    col_f1, col_f2, col_f3, col_f4, col_f5 = st.columns([1.8, 0.75, 0.9, 0.75, 0.75])
    with col_f1:
        keyword_filter = st.text_input("Filter by keyword or company:", key="filings_keyword",
                                       placeholder="e.g. Toyota, 決算, dividend")
    with col_f2:
        _fil_mcap_min = st.number_input("Min mkt cap (¥B)", min_value=0, value=0,
                                        step=50, key="filings_mcap_min")
    with col_f3:
        _sum_window = st.selectbox("Briefing window:", ["6h", "12h", "24h"],
                                   index=2, key="filings_sum_window")
    with col_f4:
        st.markdown("<div style='margin-top:1.55rem'>", unsafe_allow_html=True)
        fetch_filings_btn = st.button("🔄 Refresh", key="btn_filings", use_container_width=True)
        st.markdown("</div>", unsafe_allow_html=True)
    with col_f5:
        st.markdown("<div style='margin-top:1.55rem'>", unsafe_allow_html=True)
        _filings_sum_btn = st.button("✨ Summarise", key="btn_filings_sum", use_container_width=True,
                                      help="Summarise filings within the selected briefing window")
        st.markdown("</div>", unsafe_allow_html=True)

    # Auto-load on first visit OR on button click
    if fetch_filings_btn or not st.session_state.filings:
        with st.spinner("Fetching TDnet disclosures (last 24 hours)…"):
            try:
                import requests as _req
                import re as _re
                import datetime as _dtmod
                from datetime import timedelta as _td
                from bs4 import BeautifulSoup as _BS

                # TDnet times are JST and carry no zone, so the window is
                # worked out in JST too — the server itself runs on UTC.
                from zoneinfo import ZoneInfo as _ZI
                _today  = _dtmod.datetime.now(_ZI("Asia/Tokyo")).replace(tzinfo=None)
                _cutoff = _today - _td(hours=24)
                _d_from = _cutoff.strftime("%Y%m%d")
                _d_to   = _today.strftime("%Y%m%d")

                # ── Step 1: fetch English filings from TSE to build a dedup lookup ──
                # Key: (5-digit code, "YYYY-MM-DD HH:MM") → {name_en, title_en, eng_url}
                _en_lookup = {}
                try:
                    _en_ua = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
                    _en_sess = _req.Session()
                    _en_sess.headers.update({"User-Agent": _en_ua})
                    _en_sess.get("https://www.release.tdnet.info/onsf/TDJFSearch_e/I_head", timeout=15)
                    _en_post_url = "https://www.release.tdnet.info/onsf/TDJFSearch_e/TDJFSearch_e"
                    _en_ref      = "https://www.release.tdnet.info/onsf/TDJFSearch_e/I_head"
                    _en_page = 1
                    while _en_page <= 30:  # safety cap at 30 pages (~6 000 filings)
                        _en_resp = _en_sess.post(
                            _en_post_url,
                            data={"t0": _d_from, "t1": _d_to, "q": "", "p": str(_en_page)},
                            headers={"Referer": _en_ref},
                            timeout=20,
                        )
                        _en_soup = _BS(_en_resp.content, "lxml")
                        _en_rows = _en_soup.find_all("tr")[1:]  # skip header row
                        if not _en_rows:
                            break
                        for _en_row in _en_rows:
                            _en_cells = _en_row.find_all("td")
                            if len(_en_cells) < 5:
                                continue
                            # Columns: Date | Code | Name | Sector | Title | XBRL | Notes
                            _en_date_raw = _en_cells[0].get_text(strip=True)  # "2026/04/30 19:00"
                            _en_code     = _en_cells[1].get_text(strip=True)  # "45270"
                            _en_name     = _en_cells[2].get_text(strip=True)
                            _en_title    = _en_cells[4].get_text(strip=True)
                            _en_a        = _en_cells[4].find("a")
                            _en_url      = ""
                            if _en_a and _en_a.get("href"):
                                _h = _en_a["href"]
                                _en_url = ("https://www.release.tdnet.info" + _h
                                           if _h.startswith("/") else _h)
                            try:
                                _en_dt  = _dtmod.datetime.strptime(_en_date_raw, "%Y/%m/%d %H:%M")
                                _en_key = _en_dt.strftime("%Y-%m-%d %H:%M")
                            except Exception:
                                _en_key = _en_date_raw
                            if _en_code and _en_title:
                                # A list per minute: a company often files several
                                # documents at once, each with its own English version.
                                _en_lookup.setdefault((_en_code, _en_key), []).append({
                                    "name_en":  _en_name,
                                    "title_en": _en_title,
                                    "eng_url":  _en_url,
                                })
                        if len(_en_rows) < 200:
                            break
                        _en_page += 1
                except Exception as _en_err:
                    print(f"English TDnet fetch error (non-fatal): {_en_err}")

                # ── Step 2: fetch Japanese filings from Yanoshin (with retry) ──
                _url = f"https://webapi.yanoshin.jp/webapi/tdnet/list/{_d_from}-{_d_to}.html?limit=500"
                _hdrs = {
                    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                                  "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                    "Accept": "text/html,*/*",
                    "Accept-Language": "ja,en;q=0.9",
                }
                import time as _time
                _last_exc = None
                for _attempt in range(3):
                    try:
                        _resp = _req.get(_url, headers=_hdrs, timeout=20)
                        _last_exc = None
                        break
                    except Exception as _exc:
                        _last_exc = _exc
                        if _attempt < 2:
                            _time.sleep(3 * (_attempt + 1))
                # Yanoshin is now the fallback, so its failure only matters if
                # TDnet's own list (step 2b) comes back empty too.
                _soup = _BS(_resp.content if not _last_exc else b"", "lxml")

                _fil_mktcap_map = st.session_state.get("mktcap_map", {})
                filings = []

                def _add_filing(_code, _name, _filing_title, _pdate_str, _pdate_dt, _doc_url):
                    # English versions are paired after both sources are in
                    # (attach_english below), not here.
                    filings.append({
                        "code":     _code,
                        "name":     _name,
                        "title":    _filing_title,
                        "title_en": "",
                        "name_en":  "",
                        "pub_date": _pdate_str,
                        "pub_dt":   _pdate_dt,
                        "doc_url":  _doc_url,
                        "eng_url":  "",
                        "mktcap":   _fil_mktcap_map.get(_code[:4]) if _code else None,
                    })

                for _row in _soup.find_all("tr"):
                    _cells = _row.find_all("td")
                    if len(_cells) < 3:
                        continue

                    # Cell 0: date/time  e.g. "2026-02-25 15:00:00"
                    _pdate_str = _cells[0].get_text(strip=True)
                    _pdate_dt  = None
                    try:
                        _pdate_dt = _dtmod.datetime.strptime(_pdate_str, "%Y-%m-%d %H:%M:%S")
                        _pdate_str = _pdate_dt.strftime("%Y-%m-%d %H:%M")
                    except Exception:
                        try:
                            _pdate_dt = _dtmod.datetime.strptime(_pdate_str[:16], "%Y-%m-%d %H:%M")
                        except Exception:
                            pass

                    # Cell 1: [CODE]CompanyName  e.g. "[19590]クラフティア"
                    _company_raw = _cells[1].get_text(strip=True)
                    _code, _name = "", _company_raw
                    _cm = _re.match(r"\[([^\]]+)\](.*)", _company_raw)
                    if _cm:
                        _code = _cm.group(1).strip()
                        _name = _cm.group(2).strip()

                    # Cell 2: FilingTitle (with link to PDF)
                    _title_cell   = _cells[2]
                    _filing_title = _title_cell.get_text(strip=True)
                    _a_tag  = _title_cell.find("a")
                    _doc_url = ""
                    if _a_tag and _a_tag.get("href"):
                        _href = _a_tag["href"]
                        _rd = _re.search(r"/rd\.php\?(https?://.*)", _href)
                        if _rd:
                            _doc_url = _rd.group(1)
                        elif _href.startswith("http"):
                            _doc_url = _href
                        else:
                            _doc_url = "https://webapi.yanoshin.jp" + _href

                    if not _filing_title:
                        continue

                    _add_filing(_code, _name, _filing_title, _pdate_str, _pdate_dt, _doc_url)

                # ── Step 2b: TDnet's own list for each day in the window ──
                # Yanoshin has run up to a day behind TDnet, so TDnet's list is
                # read too; the dedupe below drops filings both sources carry.
                # Returns [] on any failure, leaving Yanoshin's rows as they were.
                from tdnet import fetch_tdnet_official_day as _tdnet_day
                _n_official = 0
                for _day in sorted({_d_from, _d_to}):
                    for _o in _tdnet_day(_day):
                        try:
                            _o_dt = _dtmod.datetime.strptime(_o["pub_date"], "%Y-%m-%d %H:%M")
                        except ValueError:
                            _o_dt = None
                        _add_filing(_o["code"], _o["name"], _o["title"],
                                    _o["pub_date"], _o_dt, _o["doc_url"])
                        _n_official += 1
                _n_yanoshin = len(filings) - _n_official

                # ── Step 2c: English versions, then English-only filings ──
                # Each English version goes to the filing it translates (by
                # document kind when a company files several in one minute).
                # The TSE English list is live and large caps file there the
                # same day, so what is left over is shown from it, and
                # dedupe_filings drops the leftovers for companies a Japanese
                # source already has that day.
                from tdnet import attach_english as _attach_english
                _en_left = _attach_english(filings, _en_lookup)
                _n_en_only = 0
                for _ec, _ets, _ev in _en_left:
                    try:
                        _e_dt = _dtmod.datetime.strptime(_ets, "%Y-%m-%d %H:%M")
                    except ValueError:
                        continue
                    filings.append({
                        "code": _ec, "name": _ev["name_en"], "title": _ev["title_en"],
                        "title_en": _ev["title_en"], "name_en": _ev["name_en"],
                        "pub_date": _ets, "pub_dt": _e_dt, "doc_url": "",
                        "eng_url": _ev["eng_url"],
                        "mktcap": _fil_mktcap_map.get(_ec[:4]) if _ec else None,
                        "en_only": True,
                    })
                    _n_en_only += 1

                print(f"Reg Filings: {_n_official} rows from TDnet, {_n_yanoshin} from "
                      f"Yanoshin, {_n_en_only} English-only")
                st.session_state.filings_sources = {
                    "TDnet": _n_official, "Yanoshin": _n_yanoshin, "English list only": _n_en_only}
                if not filings and _last_exc:
                    raise _last_exc

                filings = [f for f in filings if f["pub_dt"] and f["pub_dt"] >= _cutoff]

                # ── Deduplicate across the three sources (see dedupe_filings) ──
                from tdnet import dedupe_filings as _dedupe_filings
                filings = _dedupe_filings(filings)

                # ── Step 3: translate only filings with no English match ──
                # One batched call for every missing title and company name
                # (translate.py: Claude first, Google's free endpoint last —
                # Google now sends cloud servers to a CAPTCHA, which is why
                # these had started coming back in Japanese). Ten parallel
                # Google requests per refresh is what tripped that wall.
                import translate as _tr
                _to_translate = [f for f in filings if f["title"] and not f["title_en"]]
                _need_names = [f for f in _to_translate if not f.get("name_en") and f.get("name")]
                _texts = ([f["title"] for f in _to_translate]
                          + [f["name"] for f in _need_names])
                _en = _tr.translate_many(_texts) if _texts else []
                for _f, _t in zip(_to_translate, _en[:len(_to_translate)]):
                    _f["title_en"] = _t or _f["title"]   # display only; nothing stores this
                for _f, _t in zip(_need_names, _en[len(_to_translate):]):
                    _f["name_en"] = _t or _f["name"]

                filings.sort(key=lambda x: x["pub_dt"] or _dt.min, reverse=True)
                st.session_state.filings = filings
                st.session_state.filings_last_fetch = now_local()
                _c = _get_app_cache()
                _c["filings"]             = filings
                _c["filings_last_fetch"]  = st.session_state.filings_last_fetch

            except Exception as e:
                import traceback; print(traceback.format_exc())
                _cached_filings = _get_app_cache().get("filings")
                if _cached_filings:
                    st.session_state.filings = _cached_filings
                    st.warning(f"TDnet fetch failed ({type(e).__name__}) — showing last cached data.")
                else:
                    st.error(f"Error fetching TDnet data: {e}")

    filings = st.session_state.filings
    if st.session_state.filings_last_fetch:
        _en_count = sum(1 for f in filings if f.get("eng_url"))
        _status_parts = [
            "Updated: " + format_local_dt(st.session_state.filings_last_fetch),
            f"{len(filings)} disclosures",
        ]
        if _en_count:
            _status_parts.append(f"{_en_count} with English PDF")
        # Fetched rows per source, before the 24-hour cut and de-duplication:
        # shows at a glance whether TDnet's own list is being read.
        _src = st.session_state.get("filings_sources")
        if _src:
            _status_parts.append("sources: " + ", ".join(f"{k} {v}" for k, v in _src.items()))
        st.markdown(
            '<div style="font-size:0.7rem;color:#9B8B7A;margin-bottom:0.4rem;">'
            + " · ".join(_status_parts) + "</div>",
            unsafe_allow_html=True
        )

    # ── Apply keyword filter ──
    kw = (keyword_filter or "").strip().lower()
    if kw:
        filings = [f for f in filings if kw in (f.get("name_en") or f.get("name","")).lower()
                   or kw in (f.get("title_en") or f.get("title","")).lower()
                   or kw in f.get("code","").lower()]

    # ── Apply market cap filter (unified: affects both table and briefing) ──
    _mcap_min = int(st.session_state.get("filings_mcap_min", 0) or 0)
    if _mcap_min > 0:
        filings = [f for f in filings if f.get("mktcap") and f["mktcap"] >= _mcap_min]

    if not filings:
        st.markdown('<div class="empty-state">No filings found. Click <strong>🔄 Refresh</strong> to fetch disclosures.</div>', unsafe_allow_html=True)
    else:
        # ── AI summary: user-selected window ──
        from datetime import datetime as _dt3, timedelta as _td3
        from zoneinfo import ZoneInfo as _ZI3
        _win_hours = {"6h": 6, "12h": 12, "24h": 24}
        _win_label = st.session_state.get("filings_sum_window", "24h")
        if _win_label not in _win_hours:   # a 36h-60h choice from before the 24h window
            _win_label = "24h"
        # Filing times are JST without a zone; compare in JST, not server UTC.
        _win_ago   = (_dt3.now(_ZI3("Asia/Tokyo")).replace(tzinfo=None)
                      - _td3(hours=_win_hours[_win_label]))
        filings_win = [f for f in filings if f.get("pub_dt") and f["pub_dt"].replace(tzinfo=None) >= _win_ago]
        _win_pool   = sorted(
            (filings_win or filings),
            key=lambda f: f.get("mktcap") or 0,
            reverse=True,
        )[:200]
        # Dedup by (company code, resolved link) — the same filing sometimes shows
        # up as more than one entry (e.g. an English match reused across nearby
        # postings) and would otherwise let the AI cite the identical document
        # twice under two different [N] numbers, showing as a duplicate link
        # pill in the rendered briefing. Only merge when there's an actual
        # shared link; entries with no link at all aren't touched.
        _seen_filing_links = set()
        filing_articles = []
        for f in _win_pool:
            _f_url = f.get("eng_url") or (f.get("doc_url", "") if f.get("doc_url", "").startswith("https://www.release.tdnet") else "")
            _link_key = (f.get("code", ""), _f_url)
            if _f_url and _link_key in _seen_filing_links:
                continue
            if _f_url:
                _seen_filing_links.add(_link_key)
            filing_articles.append({
                "title":            f.get("title_en") or f.get("title", ""),
                "source":           (f.get("name_en") or f.get("name", "")) + (f" (¥{f['mktcap']:,.0f}B)" if f.get("mktcap") else ""),
                "url":              _f_url,
                "pub_date":         f.get("pub_date", ""),
                "pub_dt":           None,
                "translated_title": f.get("title_en") or f.get("title", ""),
                "original_title":   f.get("title", ""),
            })
        # The model no longer changes with the size of the pool — both branches
        # read the same kind of filing and want the same judgment — but a heavy
        # day still doubles the cap, and 200 filings need the deeper coverage.
        _briefing_model      = models.SUMMARY_MODEL_DEEP
        _briefing_max_tokens = models.SUMMARY_MAX_TOKENS_DEEP
        _briefing_cap        = 200 if len(filing_articles) > 100 else 100
        render_ai_summary(
            filing_articles,
            f"TDnet corporate filings — last {_win_label}",
            "summary_filings",
            max_articles=_briefing_cap,
            _override_btn=_filings_sum_btn,
            model=_briefing_model,
            max_tokens=_briefing_max_tokens,
            prompt_extra=(
                "Articles are sorted by company market cap (largest first), shown in brackets after each company name. "
                "Weight your coverage accordingly — the opening paragraph and early thematic clusters should lead with the largest-cap companies. "
                "Work down through mid-cap and smaller companies as coverage allows."
            ),
        )
        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)

        # ── Table ──
        table_html = """
        <div style="overflow-x:auto;margin-top:0.4rem;">
        <table class="filings-table">
        <thead>
          <tr>
            <th style="width:56px">Code</th>
            <th style="width:90px">Company</th>
            <th>Title</th>
            <th style="width:56px">Date</th>
            <th style="width:60px">PDF</th>
          </tr>
        </thead>
        <tbody>
        """
        for f in filings:
            _display_title = f.get("title_en") or f.get("title", "")
            _orig_title    = f.get("title", "")
            _orig_note     = (f'<div style="font-size:0.65rem;color:#9B8B7A;margin-top:2px;">{_orig_title}</div>'
                              if _orig_title and _orig_title != _display_title else "")
            # PDF links: prefer English, show Japanese as secondary
            _eng_url = f.get("eng_url", "")
            _jpn_url = f.get("doc_url", "")
            if _eng_url:
                _pdf_cell = (f'<a href="{_eng_url}" target="_blank" style="color:#8B4513;font-size:0.75rem;font-weight:600;">ENG ↗</a>'
                             + (f'<br><a href="{_jpn_url}" target="_blank" style="color:#9B8B7A;font-size:0.68rem;">JPN</a>' if _jpn_url else ""))
            elif _jpn_url:
                _pdf_cell = f'<a href="{_jpn_url}" target="_blank" style="color:#8B4513;font-size:0.75rem;font-weight:600;">PDF ↗</a>'
            else:
                _pdf_cell = "—"
            # Split pub_date "2026-04-15 09:30" into date + time lines
            _pub = f.get("pub_date", "")
            if " " in _pub:
                _pub_date, _pub_time = _pub.split(" ", 1)
            else:
                _pub_date, _pub_time = _pub, ""
            _date_cell = (f'<span style="white-space:nowrap;">{_pub_date}</span>'
                          + (f'<br><span style="color:#9B8B7A;">{_pub_time}</span>' if _pub_time else ""))
            table_html += (
                "<tr>"
                f'<td style="font-family:monospace;font-size:0.75rem;white-space:nowrap;">{f.get("code","")}</td>'
                f'<td style="font-size:0.75rem;font-weight:600;overflow-wrap:break-word;max-width:90px;">{f.get("name_en") or f.get("name","")}</td>'
                f'<td style="font-size:0.8rem;">{_display_title}{_orig_note}</td>'
                f'<td style="font-size:0.72rem;color:#9B8B7A;">{_date_cell}</td>'
                f'<td style="text-align:center;">{_pdf_cell}</td>'
                "</tr>"
            )
        table_html += "</tbody></table></div>"
        st.markdown(table_html, unsafe_allow_html=True)

# TAB — RESEARCH
# ════════════════════════════════════════════════════════════
with tab_research:
    st.markdown('<div class="section-title">🔎 Research — Company Filing &amp; Link Library</div>', unsafe_allow_html=True)
    # What this tab is stays with the empty state below, where it is read once
    # and answers the only question there is at that point. Repeating it above
    # a company that is already on screen costs eight lines of the fold on
    # every visit to tell the reader something they have already acted on.

    # A message queued right before st.rerun() (e.g. from the add/delete-link
    # actions below) doesn't reliably reach the browser — the rerun cuts the
    # script off before it's flushed. Queuing it here in session_state and
    # showing it on the NEXT full run (then clearing it) is the reliable
    # cross-rerun "flash message" pattern.
    _research_flash = st.session_state.pop("research_flash", None)
    if _research_flash:
        _flash_level, _flash_msg = _research_flash
        getattr(st, _flash_level)(_flash_msg)

    _edinet_api_key = get_secret("EDINET_API_KEY")
    if not _edinet_api_key:
        st.markdown(
            '<div class="empty-state" style="margin-bottom:0.6rem;">⚠️ <strong>EDINET_API_KEY</strong> not found in '
            'Streamlit Secrets — EDINET document downloads are disabled (free registration at '
            '<a href="https://disclosure2.edinet-fsa.go.jp/" target="_blank">disclosure2.edinet-fsa.go.jp</a>). '
            'TDnet filings and your own links still work below.</div>',
            unsafe_allow_html=True
        )

    # ── Lazy-load the EDINET index + research links once per app process ──
    # These two are the largest structures the app holds, so they go through
    # _shared() rather than st.session_state -- see the note on _shared().
    def _build_edinet_idx():
        try:
            return edinet_index_by_company(load_edinet_filings_from_github(_ec_repo, _gh_token))
        except Exception as _e:
            print(f"EDINET index load error: {_e}")
            return {}

    def _build_tdnet_idx():
        try:
            _tidx = {}
            for _r in load_tdnet_filings_from_github(_ec_repo, _gh_token):
                _tidx.setdefault(_r.get("Code", ""), []).append(_r)
            return _tidx
        except Exception as _e:
            print(f"TDnet index load error: {_e}")
            return {}

    st.session_state.edinet_filings_idx = _shared("edinet_idx", _build_edinet_idx)
    st.session_state.tdnet_filings_idx = _shared("tdnet_idx", _build_tdnet_idx)

    if "research_links_map" not in st.session_state:
        try:
            st.session_state.research_links_map = load_links_from_github(_ec_repo, _gh_token)
        except Exception as _e:
            st.session_state.research_links_map = {}
            print(f"Research links load error: {_e}")

    _edinet_idx = st.session_state.edinet_filings_idx
    _tdnet_idx  = st.session_state.tdnet_filings_idx
    _links_map  = st.session_state.research_links_map

    # A rejected token makes GitHub answer 404 for every file in a public repo,
    # so the notes below would otherwise tell the reader to run backfill actions
    # that cannot fix anything. gh_read detects it by retrying anonymously; say
    # so here, once, above the symptoms it causes.
    _tok_warn = gh_read.token_warning()
    if _tok_warn:
        st.markdown(
            '<div class="fc-note fc-warn">⚠️ ' + _safe_text(_tok_warn) + '</div>',
            unsafe_allow_html=True)

    if not _edinet_idx:
        st.markdown(
            '<div style="font-size:0.68rem;color:#9B8B7A;margin-bottom:0.2rem;">'
            'ℹ️ EDINET index is empty — run the one-time "Backfill EDINET Filings" GitHub Action after adding '
            'EDINET_API_KEY as a repo secret; the daily job keeps it current after that.</div>',
            unsafe_allow_html=True
        )
    if not _tdnet_idx:
        st.markdown(
            '<div style="font-size:0.68rem;color:#9B8B7A;margin-bottom:0.4rem;">'
            'ℹ️ TDnet index is empty (this is where earnings summaries / tanshin come from) — run the one-time '
            '"Backfill TDnet Filings" GitHub Action; no API key needed for this one. The daily job keeps it '
            'current after that.</div>',
            unsafe_allow_html=True
        )

    # ── Company search ──────────────────────────────────────────────────
    @st.cache_data
    def _research_company_options():
        opts = [f"{code} — {name}" for code, name in NAMES_LOOKUP.items() if code and name]
        return sorted(opts, key=lambda s: s.split(" — ", 1)[1].lower())

    # Arriving from an Earnings row's magnifier. Setting a widget's session_state
    # key before the widget is constructed is how Streamlit preselects one; the
    # param is consumed rather than left in the URL, so a later manual choice is
    # not overwritten on every rerun.
    _req_code = str(st.query_params.get("research", "")).strip()
    if _req_code:
        _hit = next((_o for _o in _research_company_options()
                     if _o.startswith(f"{_req_code} — ")), None)
        if _hit:
            st.session_state.research_company_sel = _hit
        del st.query_params["research"]

    _sel = st.selectbox(
        "Search company (name or 4-digit code):", options=_research_company_options(),
        index=None, placeholder="Start typing a company name or code…", key="research_company_sel",
    )

    if not _sel:
        st.markdown(
            '<div class="empty-state">Search for a company above to see its filing &amp; link '
            'library.</div>'
            '<div class="info-box">Every company here comes with its statutory <strong>EDINET</strong> '
            'filings (the last two years, older ones on request, covering every filing type — annual and quarterly '
            'reports, extraordinary reports, large-shareholding and tender-offer filings), its '
            '<strong>TDnet</strong> timely disclosures (earnings summaries/tanshin, dividends, '
            'guidance revisions), forecasts and consensus where they have been '
            'collected, and your own curated links: IR pages, presentations, transcripts, '
            'shareholder-meeting materials. <strong>JP PDF</strong> / <strong>EN Doc</strong> each '
            'attempt a fetch — EDINET doesn\'t reliably flag in advance which filings have an '
            'English version, so a "not available" result for EN just means this particular filing '
            'doesn\'t have one.</div>',
            unsafe_allow_html=True
        )
    else:
        _rcode   = _sel.split(" — ", 1)[0]
        _rname   = NAMES_LOOKUP.get(_rcode, _sel)
        _rsector = SECTOR_LOOKUP.get(_rcode, "")
        _rmcap   = st.session_state.get("mktcap_map", {}).get(_rcode)

        _hdr_col1, _hdr_col2 = st.columns([5, 1.4])
        # The two facts you want before reading anything else about a name:
        # when it next reports, and how it has done against the index. Both are
        # already collected for the Earnings tab, which renders *after* this one
        # (tab_research at ~3207, tab_earnings at ~5600), so on a first paint its
        # state is still empty. Load them here behind their own sentinel, the way
        # the price map already is, and through _shared() so two tabs do not each
        # pay for it.
        if not st.session_state.get("research_ec_attempted"):
            st.session_state.research_ec_attempted = True
            try:
                st.session_state.perf_3m_map = _shared(
                    "perf_3m_map", lambda: load_3m_perf_from_github(_ec_repo, _gh_token)
                ) or st.session_state.get("perf_3m_map") or {}
                st.session_state.earnings_cal = _shared(
                    "earnings_cal", lambda: load_earnings_cal_from_github(_ec_repo, _gh_token)
                ) or st.session_state.get("earnings_cal") or []
            except Exception as _ee:
                print(f"Research header cross-link load error: {_ee}")

        def _next_results(code: str):
            """The company's next scheduled announcement, or None. The calendar
            holds past dates too, so this filters rather than taking the first."""
            _today = datetime.now().strftime("%Y-%m-%d")
            _future = sorted(
                (_e.get("announcement_date") or "")
                for _e in (st.session_state.get("earnings_cal") or [])
                if _e.get("code") == code and (_e.get("announcement_date") or "") >= _today)
            return _future[0] if _future else None

        with _hdr_col1:
            _mcap_str   = f" · ¥{_rmcap:,.0f}B" if _rmcap else ""
            _sector_str = _safe_text(_rsector) if _rsector else ""
            _nxt = _next_results(_rcode)
            _p3m = (st.session_state.get("perf_3m_map") or {}).get(_rcode)
            _meta = []
            if _nxt:
                _meta.append(f'📅 next results {_safe_text(_nxt)}')
            if _p3m is not None:
                _meta.append(
                    f'<span style="color:{"#1B7F4F" if _p3m >= 0 else "#B3261E"};">'
                    f'{_p3m:+.1f}% vs TOPIX 3M</span>')
            if gloomberg_link(_rcode):
                # Opens the holding or watchlist entry in Gloomberg, which
                # says so if the company is in neither.
                _meta.append(f'<a href="{_safe_text(gloomberg_link(_rcode))}" target="_blank" '
                             'style="color:#8B4513;">↗ Gloomberg</a>')
            st.markdown(
                f'<div style="font-size:1.1rem;font-weight:700;color:#2B2420;">{_safe_text(_rname)} '
                f'<span style="font-family:monospace;font-weight:400;font-size:0.85rem;color:#9B8B7A;">({_rcode})</span></div>'
                f'<div style="font-size:0.75rem;color:#9B8B7A;">{_sector_str}{_mcap_str}</div>'
                + (f'<div style="font-size:0.72rem;color:#9B8B7A;margin-top:2px;">'
                   + " · ".join(_meta) + '</div>' if _meta else ''),
                unsafe_allow_html=True
            )
        with _hdr_col2:
            # A toast alone was easy to miss — it disappears in a few seconds
            # and leaves no trace on screen. Checking membership up front lets
            # the button itself carry the state permanently (not just right
            # after clicking it), and the rerun after a click hands the result
            # to the same flash-message banner every other action here uses,
            # so a failed durable write is not silently swallowed either.
            if _rcode in load_watchlist_codes():
                # Filled star = on the list; the label says what a click does.
                if st.button("★ Remove from Watchlist", key=f"research_wl_{_rcode}",
                             use_container_width=True,
                             help="On your watchlist. Click to remove it (its thesis "
                                  "figures go with it)."):
                    _wl_ok, _wl_msg = WL.remove_many([_rcode], _ec_repo, _gh_token or "")
                    st.session_state.watchlist_save_result = (_wl_ok, _wl_msg)
                    st.session_state.pop("wl_grid_cache", None)
                    st.session_state.research_flash = (
                        ("success", f"Removed {_rname} from the watchlist.") if _wl_ok
                        else ("warning", f"Removed for this session only — {_wl_msg}"))
                    st.rerun()
            elif st.button("☆ Add to Watchlist", key=f"research_wl_{_rcode}", use_container_width=True):
                # By code, not name: two listed companies can share a name.
                _wl_ok, _wl_msg = add_to_watchlist(_rcode, _ec_repo, _gh_token or "",
                                                   NAMES_LOOKUP)
                st.session_state.watchlist_save_result = (_wl_ok, _wl_msg)
                st.session_state.research_flash = (
                    ("success", f"Added {_rname} to the watchlist.") if _wl_ok
                    else ("warning", f"Added for this session only — {_wl_msg}"))
                st.rerun()

        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)

        def _toggle_section(label: str, state_key: str, default: bool = False) -> bool:
            """Collapsible section header using a plain-character arrow instead
            of st.expander's built-in icon font — that font silently falls back
            to raw ligature text (e.g. "keyboard_arrow_right") if it fails to
            load client-side, which isn't something this app controls. Returns
            whether the section's body should render.

            Sections start closed apart from the forecast panel, which is
            what the tab is usually opened for. Opening any of the others is a
            choice about the company on screen — a long EDINET history is worth
            unfolding for some names and not others — and the state key is
            shared across companies, so whatever is left open reopens on the
            next search."""
            st.session_state.setdefault(state_key, default)
            with st.container(key=f"research_section_toggle_{state_key}"):
                _arrow = "▾" if st.session_state[state_key] else "▸"
                if st.button(f"{_arrow}  {label}", key=f"{state_key}_btn", use_container_width=True):
                    st.session_state[state_key] = not st.session_state[state_key]
                    st.rerun()  # so the arrow reflects the new state immediately, not one click late
            return st.session_state[state_key]

        # ── Forecasts, consensus & valuation ──────────────────────────────
        # Company guidance (J-Quants, filed) beside street consensus (yfinance,
        # weekly job), with multiples recomputed here against the daily close so
        # they stay current between collector runs. Sources: fundamentals.py,
        # collect_consensus.py, .github/workflows/weekly_consensus.yml.

        def _fnum(val, dp=1, suffix="", scale=1.0):
            """Display formatting only. Never feed these strings into an export —
            a spreadsheet needs the raw number (see fundamentals.export_rows)."""
            if val is None:
                return '<span class="fc-na">—</span>'
            try:
                return f"{val / scale:,.{dp}f}{suffix}"
            except (TypeError, ValueError):
                return '<span class="fc-na">—</span>'

        def _yy(fy_label: str) -> str:
            """"FY2027" -> "27". The tiles are 118px wide; the century is not
            what anyone is reading them for."""
            return fy_label[-2:] if fy_label else "—"

        def _pct(val, dp=1):
            return '<span class="fc-na">—</span>' if val is None else f"{val * 100:,.{dp}f}%"

        _SRC_TAG = {"jquants": ("A", "auto — J-Quants filing"),
                    "yfinance": ("A", "auto — Yahoo/LSEG consensus"),
                    "typed": ("T", "typed by you"), "manual": ("T", "typed by you"),
                    "jquants:nonconsolidated":
                        ("P", "parent company only (単体), not the group — "
                              "J-Quants had no consolidated figure for this "
                              "line, so this is the holding company on its own"),
                    "derived": ("D", "derived here — full-year guidance minus the "
                                     "first half; not a figure the company files"),
                    "derived:ratio": ("D", "derived here from the two filed figures "
                                           "in this same column"),
                    "derived:quarter": ("D", "derived here — the difference between two "
                                             "filed cumulative figures; companies file the "
                                             "YTD, not the quarter on its own"),
                    "derived:street": ("D", "derived here with a street figure in it — a "
                                            "street YTD or full year less the quarters "
                                            "before it, or street quarters summed"),
                    "derived:guidance": ("D", "implied by full-year company guidance less "
                                              "the quarters already filed")}

        def _src_mark(source: str) -> str:
            """A one-letter provenance mark, so a number's origin is visible in
            the table rather than buried in a column nobody reads."""
            if not source:
                return ""
            if source.startswith("screenshot"):
                letter, title = "S", f"from your screenshot ({source.split(':', 1)[-1]})"
            elif source.startswith("typed:"):
                letter, title = "T", f"typed by you — source: {source.split(':', 1)[1]}"
            else:
                letter, title = _SRC_TAG.get(source, ("A", source))
            cls = {"A": "a", "S": "s", "T": "t", "D": "d", "P": "p"}[letter]
            return (f'<span class="fc-src fc-src-{cls}" '
                    f'title="{_safe_text(title)}">{letter}</span>')

        # Short labels on purpose: the column headers already cost width, and
        # these read the same at a glance on a phone.
        #
        # (metric, label, scale, decimals, kind). "flow" rows are yen amounts
        # over a period and add up across halves; "ratio" rows are derived
        # percentages that do not, and are rendered under their own separator
        # below the money rows. fundamentals.profile_rows() relabels and drops
        # rows per presentation profile — a bank has no operating profit line,
        # and its top line is ordinary income, not net sales.
        _FC_BASE_ROWS = [("net_sales", "Net sales", 1e9, 1, "flow"),
                         ("operating_profit", "Op. profit", 1e9, 1, "flow"),
                         ("ordinary_profit", "Ord. profit", 1e9, 1, "flow"),
                         ("net_profit", "Net profit", 1e9, 1, "flow"),
                         ("eps", "EPS ¥", 1.0, 1, "flow"),
                         ("dps", "DPS ¥", 1.0, 1, "flow")]

        # Derived, never collected: the arithmetic of two figures already in
        # the same column. Shown for financial issuers, where return on equity
        # and the payout ratio are what a P/E is standing in for anyway.
        # Deliberately NOT here: CET1, solvency margin, ESR — see
        # fundamentals.CAPITAL_DISCLAIMER. No feed carries them, and a proxied
        # capital ratio is worse than none.
        _FC_RATIO_ROWS = [("roe", "ROE %", 1.0, 1, "ratio"),
                          ("payout", "Payout %", 1.0, 1, "ratio")]

        # 進捗率 — year to date over the full year. The first figure the market
        # quotes off a Japanese quarterly result, and the reason the collector
        # now keeps the cumulative quarterly filings it used to discard. Shown
        # for every issuer, not just financials: it is how a result is read.
        _FC_PROGRESS_ROW = ("progress", "Progress %", 1.0, 0, "ratio")

        # Kept for the code paths that only need the money rows in their
        # original order (the typed-override editor seeds from it).
        _FC_ROWS = _FC_BASE_ROWS

        def _fc_rows(profile: str, with_ratios: bool = True, with_progress: bool = False):
            """The row set for one company, labelled for its profile."""
            rows = list(fund.profile_rows(profile, _FC_BASE_ROWS))
            if with_ratios and profile in fund.FINANCIAL_PROFILES:
                rows += _FC_RATIO_ROWS
            if with_progress:
                rows.append(_FC_PROGRESS_ROW)
            return rows

        def _full_year(get, year):
            """The denominator a progress rate divides by: the company's own
            guidance for a year still running, or the reported actual for one
            that has closed. Returns a callable, because it is needed per
            metric."""
            def pick(metric):
                return (get(metric, year, "company")
                        if get(metric, year, "company") is not None
                        else get(metric, year, "actual"))
            return pick

        def _ratio_cell(metric, get, year, basis, bps, split=None):
            """ROE and payout for one (year, basis) cell, or None.

            Both are derived from figures in that same column, so a cell only
            has a value where the column has the inputs — a street column with
            no DPS estimate has no payout ratio, and says so with a dash.

            A detected stock split empties them: EPS restated onto the new
            share count over a book value struck on the old one is wrong by the
            split factor, and so is a dividend summed across the boundary."""
            if split:
                return None
            eps = get("eps", year, basis)
            if metric == "roe":
                return None if (eps is None or not bps or bps <= 0) else eps / bps
            dps = get("dps", year, basis)
            return None if (dps is None or eps is None or eps <= 0) else dps / eps

        # ── One table: quarters beside the years they roll into ──────────
        # Each fiscal year is a run of columns: its quarters on their own
        # (1Q–4Q), then the annual columns (reported, 1H guidance, implied 2H,
        # full-year guidance, what is left to earn, street). Under each money
        # line sit its margin, YoY and QoQ in a smaller, coloured face, and a
        # quarter cell carries its year to date as a second, quieter line —
        # so the quarter, the cumulative figure and how both moved are read
        # off one grid. The quarterly arithmetic is fundamentals.quarter_breakdown.
        _Q_LABEL = {"q1": "1Q", "q2": "2Q", "q3": "3Q", "q4": "4Q"}
        # The first half as a column of its own: 1Q + 2Q, i.e. the year to
        # date at 2Q — reported, or estimated where 2Q is still a street
        # estimate. Treated like a quarter column everywhere except QoQ.
        _H1 = "ytd_2q"
        # The second half the same way: 3Q + 4Q, whatever each of them is —
        # reported, a street estimate, or what guidance leaves for 4Q. Beside
        # it, "2H co." is what the company's own full-year guidance implies.
        _H2 = "h2"
        _QLIKE = {**_Q_LABEL, _H1: "1H", _H2: "2H"}
        _QN = {"q1": 1, "q2": 2, "q3": 3, "q4": 4, _H1: 2, _H2: 4}
        _Q_HELP = {"q1": "First quarter",
                   "q2": "Second quarter on its own (YTD 2Q less 1Q); the small line "
                         "under it is YTD",
                   "q3": "Third quarter on its own (YTD 3Q less YTD 2Q); the small line "
                         "under it is YTD",
                   "q4": "Fourth quarter on its own — the full year less YTD 3Q"}
        _Q_DERIVED_MARK = {"derived": "derived:quarter", "street_derived": "derived:street",
                           "company_derived": "derived:guidance"}
        _MARGIN_LABEL = {"operating_profit": "OP margin", "ordinary_profit": "margin",
                         "net_profit": "margin"}

        def _chg_html(_v, _both):
            """A change, coloured by direction. "n/m" where both figures exist
            but the base is a loss or zero — a percentage off a negative base
            reads the wrong way round."""
            if _v is None:
                return ('<span class="fc-na" title="Not meaningful: the base period is a '
                        'loss or zero">n/m</span>' if _both else '')
            return (f'<span class="{"fc-pos" if _v >= 0 else "fc-neg"}">'
                    f'{_v * 100:+,.1f}%</span>')

        def _fc_render(ctx: dict):
            _years, _get, _src = ctx["years"], ctx["get"], ctx["src"]
            _vals, _fundrow = ctx["vals"], ctx["fundrow"]
            _profile = ctx.get("profile", "general")
            _split = ctx.get("split_factor")
            _revs = ctx.get("revisions") or {}
            _bps = _vals.get("bps")

            # Two choices, both remembered across companies: how many years get
            # their quarters opened out (every quarter of every year is a wide
            # table), and whether the margin / growth lines are shown under
            # each figure or folded away to read the money lines alone.
            with st.container(key="fc_view_row"):
                _vc1, _vc2, _vc3, _ = st.columns([2.1, 1, 1, 1.4])
                with _vc1:
                    _q_mode = st.radio(
                        "Quarters", ["Latest 2 years", "All years", "Off"], horizontal=True,
                        key="research_fc_quarters")
                with _vc2:
                    _show_growth = st.checkbox(
                        "Margins & growth", value=True, key="research_fc_growth")
                with _vc3:
                    # Street estimates for quarters already reported are kept,
                    # not deleted; they are hidden unless asked for.
                    _show_past = st.checkbox(
                        "Past street est.", value=False, key="research_fc_past_est")

            _ROWS = _fc_rows(_profile, with_progress=True)
            _MONEY_ROWS = [r for r in _ROWS if r[4] == "flow"]
            _Q_METRICS = [r[0] for r in _MONEY_ROWS if r[0] != "dps"]
            _std = fund.accounting_standard(_fundrow.get("doc_type", ""))

            _shown = list(_years)
            _actual_years = {_y for _y in _shown
                             if any(_get(_m, _y, "actual") is not None for _m, *_ in _MONEY_ROWS)}
            _fc_years = [_y for _y in _shown if _y not in _actual_years]
            _y1 = _fc_years[0] if _fc_years else ""
            _y2 = _fc_years[1] if len(_fc_years) > 1 else ""
            _y3 = _fc_years[2] if len(_fc_years) > 2 else ""
            _fy_ends = fund.fy_end_dates(_shown, _fundrow.get("fy_end", ""),
                                         _fundrow.get("fy_end_next", ""))

            # Quarter figures for every year on screen and the one before each,
            # which is what a YoY on the earliest column is measured against.
            _bd = {}

            def _qb(_m, _y):
                if (_m, _y) not in _bd:
                    _d = (fund.quarter_breakdown(_get, _m, _y)
                          if (_y and _m in _Q_METRICS) else {})
                    if "q3" in _d and "q4" in _d:
                        _d[_H2] = (_d["q3"][0] + _d["q4"][0],
                                   fund._combine_kind(_d["q3"][1], _d["q4"][1]), None)
                    _bd[(_m, _y)] = _d
                return _bd[(_m, _y)]

            def _qv(_m, _y, _p):
                if _m == "dps" and _p == _H1:
                    # The interim (2Q) dividend: DPS is a rate, not a flow, so
                    # it has no quarters, but the half-year instalment is real.
                    return _get("dps", _y, "company_h1")
                return (_qb(_m, _y).get(_p) or (None, "", None))[0]

            _q_years = [_y for _y in _shown
                        if any(_p in _qb(_m, _y) for _m in _Q_METRICS for _p in fund.QUARTER_PERIODS)]
            if _q_mode == "Off":
                _q_years = []
            elif _q_mode == "Latest 2 years":
                _q_years = _q_years[-2:]

            def _reported_ytd(_y, _n):
                """Year to date through quarter n, where it is reported."""
                for _m in ("operating_profit", "ordinary_profit", "net_profit", "net_sales"):
                    _e = _qb(_m, _y).get(fund.YTD_PERIODS[_n - 1])
                    if _e and _e[1] in ("actual", "derived"):
                        return _m, _e[0]
                return None, None

            def _progress(_y, _n):
                """進捗率 at quarter n: the reported year to date over the full
                year — guidance for a year still running, the actual for one
                that has closed. Operating profit where the issuer files one,
                else the first profit line it does."""
                if _n >= 4:
                    return None
                _m, _ytd = _reported_ytd(_y, _n)
                if _m is None:
                    return None
                _den = (_get(_m, _y, "company") if _get(_m, _y, "company") is not None
                        else _get(_m, _y, "actual"))
                return _ytd / _den if _den else None

            def _h1_reported(_y):
                """The first half has been reported: 1Q + 2Q are filed (or
                typed as reported) for at least one profit line."""
                return _reported_ytd(_y, 2)[0] is not None

            def _cell(_m, _y, _b):
                """Annual-column value for a row, derived for the ratio and
                synthetic columns."""
                if _m == "progress":
                    return None
                if _b == "company_h1" and _h1_reported(_y):
                    # Once the half is reported, its guidance has nothing left
                    # to say that the 1H A column beside it does not.
                    return None
                if _m in ("roe", "payout"):
                    return None if _b == "company_h2" else _ratio_cell(
                        _m, _get, _y, _b, _bps, _split)
                if _b == "company_h2":
                    # What the company's full-year guidance leaves for the
                    # second half: the year less the reported first half, or
                    # less its own first-half guidance until that is reported.
                    _e = _qb(_m, _y).get(_H1)
                    _h1 = (_e[0] if (_e and _e[1] in ("actual", "derived")) else
                           _get("dps", _y, "company_h1") if _m == "dps" else
                           _get(_m, _y, "company_h1"))
                    return fund.implied_h2(_get(_m, _y, "company"), _h1)
                return _get(_m, _y, _b)

            # Where the street's revenue estimate is measuring something other
            # than the filed top line — Yahoo publishes net revenue for a bank
            # against the tanshin's gross ordinary income — the cell carries
            # "n/c" instead of a number.
            _actual_top = next((_get("net_sales", _y, "actual") for _y in _shown
                                if _get("net_sales", _y, "actual") is not None), None)
            _suppress_street_top = _profile in fund.FINANCIAL_PROFILES and any(
                fund.revenue_basis_mismatch(_actual_top, _get("net_sales", _y, "consensus"))
                for _y in _shown)

            def _blocked(_m, _b):
                return (_m == "net_sales" and _b == "consensus"
                        and _suppress_street_top)

            # Columns per year, in the order the year happens: 1Q, 2Q, the
            # first half (and its guidance, until the half is reported), 3Q,
            # 4Q, the second half (3Q + 4Q) and what guidance implies for it,
            # then the full-year block (reported, guidance, street). A column
            # appears only where something is in it, so a year still running
            # reads 1QA, 2QA, 1HA, 3QE, ... without gaps.
            _ANNUAL = ["actual", "company_h1", "company_h2", "company", "consensus"]
            _SEQ = ["q1", "q2", _H1, "company_h1", "q3", "q4", _H2, "company_h2",
                    "actual", "company", "consensus"]
            _FY_BLOCK = {"actual", "company", "consensus"}
            _cols = {}
            for _y in _shown:
                _qs = ([_p for _p in fund.QUARTER_PERIODS
                        if any(_p in _qb(_m, _y) for _m in _Q_METRICS)]
                       if _y in _q_years else [])
                if "q2" in _qs and any(_H1 in _qb(_m, _y) for _m in _Q_METRICS):
                    _qs.append(_H1)
                if "q4" in _qs and any(_H2 in _qb(_m, _y) for _m in _Q_METRICS):
                    _qs.append(_H2)
                _an = [_b for _b in _ANNUAL
                       if any(_cell(_m, _y, _b) is not None for _m, *_ in _ROWS)]
                if _qs or _an:
                    _cols[_y] = [_b for _b in _SEQ if _b in _qs or _b in _an]

            def _q_status(_y, _p):
                """"A" where every figure in a quarter column is reported, "E"
                where none is, "A/E" for a column that mixes them (2Q sales
                typed as reported, 2Q profit still an estimate)."""
                _k = {("A" if _e[1] in ("actual", "derived") else "E")
                      for _m in _Q_METRICS for _e in [_qb(_m, _y).get(_p)] if _e}
                return "A/E" if len(_k) > 1 else (_k.pop() if _k else "")
            _shown = [_y for _y in _shown if _y in _cols]
            _basis_label = {"actual": "Actual", "company_h1": "1H co.",
                            "company_h2": "2H co.", "company": "Co. FY",
                            "consensus": "Street", **_QLIKE}
            _basis_help = {"actual": "Reported full year, as filed",
                           "company_h1": "Company guidance — first half. Shown only "
                                         "until the half is reported.",
                           "company_h2": "Second half implied by company guidance — "
                                         "Co. FY less the reported 1H (before the half is "
                                         "reported: less the 1H guidance). Derived here; "
                                         "not a figure the company files. Compare with "
                                         "2H to its left.",
                           "company": "Company guidance — full year",
                           "consensus": "Street consensus — full year", **_Q_HELP,
                           _H1: "First half — 1Q + 2Q (YTD at 2Q). "
                                "DPS here is the interim (2Q) dividend.",
                           _H2: "Second half — 3Q + 4Q as shown. Where those are "
                                "estimates, this is what they add up to; compare with "
                                "2H co., what guidance implies."}
            _has_nc = any(_src(_m, _y, _b) == "jquants:nonconsolidated"
                          for _m, *_ in _MONEY_ROWS for _y in _shown
                          for _b in _cols.get(_y, ()))

            _first_cols = [(_y, _i) for _y in _shown for _i in range(len(_cols[_y]))][:2]

            def _edge(_y, _i, _b):
                """Rules between years, and a lighter one where a year's
                quarters and halves give way to its full-year block. The
                first two columns also open their hover notes rightwards: a
                note opening leftwards there would be cut off."""
                _tl = " fc-tl" if (_y, _i) in _first_cols else ""
                if _i == 0:
                    return " fc-ystart" + _tl
                _prev = _cols[_y][_i - 1]
                return (" fc-annstart" if (_b in _FY_BLOCK and _prev not in _FY_BLOCK) else "") + _tl

            cells = ['<div class="fc-cell fc-h fc-metric fc-span2">Metric</div>']
            for _y in _shown:
                _short = fund.fy_end_short(_fy_ends.get(_y, ""), _safe_text(_y))
                cells.append(f'<div class="fc-cell fc-h fc-grp fc-yhead" '
                             f'style="grid-column:span {len(_cols[_y])};" '
                             f'title="{_safe_text(_y)}">{_safe_text(_short)}</div>')
            for _y in _shown:
                for _i, _b in enumerate(_cols[_y]):
                    _qs_ = _q_status(_y, _b) if _b in _QLIKE else ""
                    _hcls = ((" fc-qh fc-cons" if _qs_ == "E" else " fc-qh") if _b in _QLIKE else
                             " fc-cons" if _b == "consensus" else
                             " fc-derived" if _b == "company_h2" else "")
                    _htitle = _basis_help[_b] + (
                        {"A": " — reported", "E": " — estimate",
                         "A/E": " — some lines reported, some estimates"}.get(_qs_, ""))
                    cells.append(f'<div class="fc-cell fc-h fc-sub{_hcls}{_edge(_y, _i, _b)}" '
                                 f'title="{_safe_text(_htitle)}">'
                                 f'{_safe_text(_basis_label[_b])}'
                                 + (f'<span class="fc-ae">{_qs_}</span>' if _qs_ else '')
                                 + '</div>')

            def _line(_label, _render, _cls=""):
                """One row: its label, then a cell per column from _render,
                which returns (extra classes, inner html). `_cls` marks the
                whole row — a money line, or one of the lines under it."""
                _rc = " fc-mrow" if "fc-mrow" in _cls else ""
                _row = [(_y, _i, _b) + tuple(_render(_y, _b))
                        for _y in _shown for _i, _b in enumerate(_cols[_y])]
                # A margin / YoY / QoQ line with nothing in any column is a
                # blank strip of table — QoQ under a line with no quarters.
                if "fc-subrow" in _cls and not any(str(_h).strip() for *_, _h in _row):
                    return
                cells.append(f'<div class="fc-cell fc-metric{_cls}">{_label}</div>')
                for _y, _i, _b, _xc, _html in _row:
                    cells.append(f'<div class="fc-cell fc-num{_edge(_y, _i, _b)}{_rc}{_xc}">'
                                 f'{_html}</div>')

            def _quarter_html(_m, _y, _p, _scale, _dp):
                _v, _k, _bs = _qb(_m, _y).get(_p) or (None, "", None)
                if _v is None:
                    return "", '<span class="fc-na">—</span>'
                _mark = _src(_m, _y, _bs) if _bs else _Q_DERIVED_MARK.get(_k, "")
                _cls = (" fc-cons" if _k in ("street", "street_derived")
                        else " fc-derived" if _k == "company_derived" else " fc-actual")
                # A reported quarter against the street figure typed for it.
                _chip = ""
                _st = (fund.quarter_street(_get, _m, _y, _p)
                       if _k in ("actual", "derived") else None)
                if _st and _st > 0:
                    _g = _v / _st - 1
                    _chip = (f'<span class="fc-delta {"u" if _g >= 0 else "d"}" '
                             f'title="{"▲ Beat" if _g >= 0 else "▼ Missed"} the street: '
                             f'reported {_fnum(_v, _dp, "", _scale)} vs the street estimate '
                             f'of {_fnum(_st, _dp, "", _scale)} typed for this period before '
                             f'the result — {_g * 100:+.1f}%. Not a YoY change (that is the '
                             f'YoY line below).">'
                             f'{"▲" if _g >= 0 else "▼"}{abs(_g) * 100:.0f}%</span>')
                _html = _fnum(_v, _dp, "", _scale) + _src_mark(_mark) + _chip
                if _show_past and _st:
                    _html += (f'<div class="fc-ytd fc-pastest" title="The street estimate for this '
                              f'quarter, as typed before the result">est. '
                              f'{_fnum(_st, _dp, "", _scale)}</div>')
                # The year to date as a second, quieter line on 3Q (1Q is its
                # own YTD, 2Q's is the 1H column beside it — or under 2Q where
                # that column is not shown — and 4Q's is the full year).
                if _p == "q3" or (_p == "q2" and _H1 not in _cols.get(_y, ())):
                    _ytd = _qb(_m, _y).get(f"ytd_{_p[1]}q")
                    if _ytd:
                        _html += (f'<div class="fc-ytd" title="YTD thru '
                                  f'{_Q_LABEL[_p]}"><small>YTD</small> '
                                  f'{_fnum(_ytd[0], _dp, "", _scale)}</div>')
                return _cls, _html

            def _annual_html(_m, _y, _b, _kind, _scale, _dp):
                if _blocked(_m, _b):
                    return (" fc-cons fc-nc",
                            '<span title="Not comparable. Yahoo&#39;s revenue estimate for '
                            'this issuer is net revenue; the filed figure beside it is gross '
                            'ordinary income.">n/c</span>')
                _v = _cell(_m, _y, _b)
                _cls = (" fc-cons" if _b == "consensus" else
                        " fc-actual" if _b == "actual" else
                        " fc-derived" if _b == "company_h2" else "")
                if _kind == "ratio":
                    return (" fc-rrow" + _cls, _pct(_v, _dp)
                            + (_src_mark("derived:ratio") if _v is not None else ""))
                if _b == "consensus":
                    # Street against guidance, past 5%, and silenced by a split
                    # (the "gap" would then be the split factor).
                    _gap = None if _split else fund.guidance_gap(
                        _get(_m, _y, "company"), _get(_m, _y, "consensus"))
                    _chip = ('' if _gap is None else
                             f'<span class="fc-delta {"u" if _gap > 0 else "d"}" '
                             f'title="Street vs company guidance: the street&#39;s '
                             f'{_fnum(_v, _dp, "", _scale)} is {abs(_gap) * 100:.0f}% '
                             f'{"above" if _gap > 0 else "below"} the company&#39;s '
                             f'{_fnum(_get(_m, _y, "company"), _dp, "", _scale)}. Shown only '
                             f'where the gap is 5% or more.">{_gap * 100:+.0f}%</span>')
                    return _cls, (_fnum(_v, _dp, "", _scale)
                                  + _src_mark(_src(_m, _y, "consensus")) + _chip)
                _mark = ("derived" if (_b == "company_h2" and _v is not None)
                         else _src(_m, _y, _b))
                # How far this guidance has moved since the company first filed it.
                _rev = (fund.revision_move(_revs.get((_y, _m))) if _b == "company" else None)
                _rchip = ('' if not _rev else
                          f'<span class="fc-delta {"u" if _rev[0] > 0 else "d"}" '
                          f'title="{"▲" if _rev[0] > 0 else "▼"} Guidance {_rev[1]} '
                          f'{abs(_rev[0]) * 100:.0f}% since the company first filed it on '
                          f'{_safe_text(_revs[(_y, _m)].get("first_as_of", ""))} '
                          f'({_revs[(_y, _m)].get("revisions", 0)} revision(s)). '
                          f'Not a YoY change (that is the YoY line below).">'
                          f'{"▲" if _rev[0] > 0 else "▼"}{abs(_rev[0]) * 100:.0f}%</span>')
                return _cls, _fnum(_v, _dp, "", _scale) + _src_mark(_mark) + _rchip

            def _figure(_m, _y, _b):
                """The number a margin or growth line is computed from."""
                if _b in _QLIKE:
                    if _m == "dps" and not _h1_reported(_y):
                        return None
                    return _qv(_m, _y, _b)
                return _cell(_m, _y, _b)

            def _prior(_m, _y, _b):
                """What a column is compared with a year earlier: the same
                quarter; the same half; for a full-year figure, the prior
                year's reported number, else the prior year's figure on the
                same basis — street against street two years out."""
                _py = fund.prior_fy(_y)
                if _b in _QLIKE:
                    return _qv(_m, _py, _b)
                if _b == "company_h1":
                    return _qv(_m, _py, "ytd_2q")
                if _b == "company_h2":
                    _f, _h = _get(_m, _py, "actual"), _qv(_m, _py, "ytd_2q")
                    return None if (_f is None or _h is None) else _f - _h
                _a = _get(_m, _py, "actual")
                return _a if _a is not None else _get(_m, _py, _b)

            # Progress % only shows on reported quarter columns; with none on
            # screen it would leave a "Derived" heading over nothing.
            if not any(_progress(_y, _QN[_b]) is not None
                       for _y in _shown for _b in _cols[_y] if _b in _QLIKE):
                _ROWS = [_r for _r in _ROWS if _r[0] != "progress"]

            _ratio_started = False
            for _m, _label, _scale, _dp, _kind in _ROWS:
                if _kind == "ratio" and not _ratio_started:
                    _ratio_started = True
                    _rgroup = ("Returns" if any(_r[0] in ("roe", "payout") for _r in _ROWS)
                               else "Derived")
                    _line(_rgroup, lambda _y, _b: (" fc-rgroup", ""), " fc-rgroup")

                if _m == "progress":
                    # Only on reported quarter columns: 進捗率 is how far the
                    # year to date has come, and a forecast quarter has no
                    # year to date to measure.
                    _line(_safe_text(_label), lambda _y, _b: (
                        (" fc-rrow", _pct(_progress(_y, _QN[_b]), 0)
                         if _progress(_y, _QN[_b]) is not None else "")
                        if _b in _QLIKE else (" fc-rrow", "")), " fc-rrow")
                    continue

                if _kind == "ratio":
                    _line(_safe_text(_label), lambda _y, _b, _m=_m, _kind=_kind, _sc=_scale, _d=_dp: (
                        (" fc-rrow", "") if _b in _QLIKE
                        else _annual_html(_m, _y, _b, _kind, _sc, _d)), " fc-rrow")
                    continue

                def _interim_dps_html(_y, _b, _d):
                    """DPS under the 1H column: the interim dividend, once the
                    half is reported (before that it sits under 1H co.)."""
                    _v = _qv("dps", _y, _b) if (_b == _H1 and _h1_reported(_y)) else None
                    if _v is None:
                        return "", ""
                    return (" fc-actual",
                            f'<span title="Interim (2Q) dividend per share">'
                            f'{_fnum(_v, _d, "", 1.0)}</span>'
                            + _src_mark(_src("dps", _y, "company_h1")))

                _line(_safe_text(_label), lambda _y, _b, _m=_m, _kind=_kind, _sc=_scale, _d=_dp: (
                    (_interim_dps_html(_y, _b, _d) if _m == "dps" else
                     ("", "") if _m not in _Q_METRICS else _quarter_html(_m, _y, _b, _sc, _d))
                    if _b in _QLIKE else _annual_html(_m, _y, _b, _kind, _sc, _d)),
                      " fc-mrow")

                # One-offs: what was added back, and the figure after it. Where a
                # logged item touches this line in a reported column on screen,
                # two lines follow it — "One-off adj." (the amount taken out,
                # with each item and its note in the hover bubble) and the
                # adjusted figure, with its own beat/miss against the street
                # estimate for the quarter and its YoY on the same basis.
                _oo = ctx.get("one_offs") or []
                if _oo and _m in ("operating_profit", "ordinary_profit", "net_profit"):
                    def _oo_periods(_b):
                        return ((_Q_LABEL[_b],) if _b in _Q_LABEL else
                                ("1Q", "2Q") if _b == _H1 else
                                ("3Q", "4Q") if _b == _H2 else
                                ("1Q", "2Q", "3Q", "4Q") if _b == "actual" else None)

                    def _imp(_y, _b, _m=_m):
                        _ps = _oo_periods(_b)
                        return OO.impact(_oo, _m, _y, _ps) if _ps else 0.0

                    if any(_imp(_y, _b) and _figure(_m, _y, _b) is not None
                           for _y in _shown for _b in _cols[_y]):
                        _short = {"operating_profit": "OP", "ordinary_profit": "ord. profit",
                                  "net_profit": "net profit"}[_m]

                        def _adjline(_y, _b, _m=_m, _sc=_scale, _d=_dp):
                            _i = _imp(_y, _b)
                            if not _i or _figure(_m, _y, _b) is None:
                                return " fc-sub-cell", ""
                            _tip = OO.bubble_text(_oo, _m, _y, _oo_periods(_b), _i)
                            return (" fc-sub-cell fc-exoo",
                                    f'<span class="fc-bubble" title="{_safe_text(_tip)}">'
                                    f'{-_i / _sc:+,.{_d}f} 💬</span>')

                        def _adjusted(_y, _b, _m=_m, _sc=_scale, _d=_dp):
                            _i, _v = _imp(_y, _b), _figure(_m, _y, _b)
                            if not _i or _v is None:
                                return " fc-sub-cell", ""
                            _a = _v - _i
                            _html = f'<b>{_fnum(_a, _d, "", _sc)}</b>'
                            _st = (fund.quarter_street(_get, _m, _y, _b) if _b in _QLIKE
                                   else None)
                            if _st and _st > 0:
                                _g = _a / _st - 1
                                _html += (f'<span class="fc-delta {"u" if _g >= 0 else "d"}" '
                                          f'title="{"▲" if _g >= 0 else "▼"} Adjusted figure '
                                          f'{"beat" if _g >= 0 else "missed"} the street: '
                                          f'{_fnum(_a, _d, "", _sc)} vs the street estimate of '
                                          f'{_fnum(_st, _d, "", _sc)} — {_g * 100:+.1f}%">'
                                          f'{"▲" if _g >= 0 else "▼"}{abs(_g) * 100:.0f}%</span>')
                            _py = fund.prior_fy(_y)
                            _pv = _figure(_m, _py, _b)
                            if _pv is not None and _show_growth:
                                _pv -= _imp(_py, _b)
                                _html += (f'<div class="fc-ytd" title="Adjusted vs the prior '
                                          f'year adjusted the same way"><small>YoY</small> '
                                          f'{_chg_html(fund.change(_a, _pv), True)}</div>')
                            return " fc-sub-cell fc-exoo", _html

                        _line("One-off adj.", _adjline, " fc-subrow fc-exoo")
                        _line(f"Adj. {_short}", _adjusted, " fc-subrow fc-exoo fc-adj")

                if not _show_growth:
                    continue

                if _m in _MARGIN_LABEL:
                    def _margin(_y, _b, _m=_m):
                        _v, _s = _figure(_m, _y, _b), _figure("net_sales", _y, _b)
                        if _v is None or not _s or _s <= 0:
                            return " fc-sub-cell", ""
                        return " fc-sub-cell fc-margin", f"{_v / _s * 100:.1f}%"
                    _line(_MARGIN_LABEL[_m], _margin, " fc-subrow fc-margin")

                if _m in ("eps", "dps") and _split:
                    continue

                def _yoy(_y, _b, _m=_m):
                    _v, _pv = _figure(_m, _y, _b), _prior(_m, _y, _b)
                    _html = _chg_html(fund.change(_v, _pv), _v is not None and _pv is not None)
                    # Under 2Q / 3Q, the year to date's own YoY, matching the
                    # YTD line under the figure above.
                    if _b == "q3" or (_b == "q2" and _H1 not in _cols.get(_y, ())):
                        _yb = f"ytd_{_b[1]}q"
                        _yv, _ypv = _qv(_m, _y, _yb), _qv(_m, fund.prior_fy(_y), _yb)
                        if _yv is not None:
                            _html += (f'<div class="fc-ytd" title="YTD vs the same '
                                      f'period last year"><small>YTD</small> '
                                      + (_chg_html(fund.change(_yv, _ypv), _ypv is not None)
                                         or '<span class="fc-na">—</span>') + '</div>')
                    return " fc-sub-cell", _html
                _line("YoY", _yoy, " fc-subrow")

                if _m == "dps" or not any(_b in _Q_LABEL for _c in _cols.values() for _b in _c):
                    continue

                def _qoq(_y, _b, _m=_m):
                    if _b not in _Q_LABEL:
                        return " fc-sub-cell", ""
                    _v = _qv(_m, _y, _b)
                    _py, _pp = ((fund.prior_fy(_y), "q4") if _b == "q1"
                                else (_y, f"q{int(_b[1]) - 1}"))
                    _pv = _qv(_m, _py, _pp)
                    return " fc-sub-cell", _chg_html(fund.change(_v, _pv),
                                                     _v is not None and _pv is not None)
                _line("QoQ", _qoq, " fc-subrow")

            _ncols = sum(len(_cols[_y]) for _y in _shown)
            st.markdown(
                '<div class="fc-tablewrap"><div class="fc-table" '
                f'style="--fc-cols:{_ncols};">'
                # title= becomes data-tip=: the browser's own tooltip waits a
                # second or more (and some browsers drop it), leaving only the
                # "?" cursor; the CSS one in .fc-table shows at once.
                + "".join(cells).replace(' title="', ' data-tip="') + '</div></div>'
                '<div class="fc-legend">'
                '<span><i class="fc-key fc-key-a"></i>reported</span>'
                '<span><i class="fc-key fc-key-s"></i>street</span>'
                '<span><i class="fc-key fc-key-d"></i>derived / implied</span>'
                '<span title="Automatically fetched"><b class="fc-src fc-src-a">A</b> auto</span>'
                '<span title="Typed in"><b class="fc-src fc-src-t">T</b> typed</span>'
                '<span title="Read from a screenshot"><b class="fc-src fc-src-s">S</b> screenshot</span>'
                '<span title="Arithmetic on other figures, not filed">'
                '<b class="fc-src fc-src-d">D</b> derived</span>'
                + ('<span title="Parent-only (単体) — no consolidated figure filed">'
                   '<b class="fc-src fc-src-p">P</b> parent only</span>' if _has_nc else '')
                + (f'<span>basis: {_safe_text(_std)}</span>' if _std else '')
                + '<span>¥bn except per-share · small grey line = YTD</span>'
                '<span>▲▼ beat / miss vs Street (quarters) · revision since first filed '
                '(Co. FY) · gap to guidance ≥5% (Street) · hover for numbers</span></div>',
                unsafe_allow_html=True)


            # ── What the company's own record says about its guidance ──
            # Two readings that only exist because the history is now collected,
            # and both are findings rather than explanations, so they sit under
            # the table rather than folding away with the notes.
            _reads = []

            # 1. Does this management guide low and revise up? The reputation
            #    belongs to the population; whether it fits this company is in
            #    its own filings.
            _cons = fund.conservatism(_revs)
            if _cons:
                _dir = ("raises" if _cons["raised"] > _cons["cut"]
                        else "cuts" if _cons["cut"] > _cons["raised"] else "leaves")
                _reads.append(
                    f'<span class="fc-read"><b>Guidance record</b> '
                    f'{_cons["raised"]} raised / {_cons["cut"]} cut / '
                    f'{_cons["unchanged"]} unchanged across {_cons["years"]} '
                    f'year{"s" if _cons["years"] > 1 else ""}'
                    + (f' · median {_cons["median_move"] * 100:+.0f}%'
                       if abs(_cons["median_move"]) >= 0.005 else '')
                    + (' · <em>too few years to call a habit</em>' if _cons["thin"]
                       else f' · this management typically {_dir} its opening number')
                    + '</span>')

            # 2. Is the progress rate actually behind, or just seasonal? Only
            #    years reporting the *same* quarter are comparable — Q1 against
            #    Q3 would be arithmetic, not a comparison.
            # The newest quarter the year still running has reported, against
            # the same quarter in every other year the store holds — not just
            # the years on screen, since the collector keeps three of actuals.
            _prog_year, _qn = None, None
            for _y in reversed(_shown):
                if _y in _actual_years:
                    continue
                _qn = next((_n for _n in (3, 2, 1) if _progress(_y, _n) is not None), None)
                if _qn:
                    _prog_year = _y
                    break
            if _prog_year:
                _q = f"ytd_{_qn}q"
                _this = _progress(_prog_year, _qn)
                _all_fy = sorted({_k[1] for _k in (ctx.get("allmap") or {})
                                  if len(_k) == 3 and _k[1]})
                _priors = [_p for _p in (_progress(_y, _qn) for _y in _all_fy
                                         if _y < _prog_year)
                           if _p is not None]
                _rank = fund.progress_rank(_this, _priors)
                if _rank:
                    _reads.append(
                        f'<span class="fc-read"><b>Progress at {_q[-2:].upper()}</b> '
                        f'{_this * 100:.0f}% vs '
                        + " / ".join(f"{_p * 100:.0f}%" for _p in _rank["priors"])
                        + f' in the {_rank["n_prior"]} prior year'
                        f'{"s" if _rank["n_prior"] > 1 else ""} — '
                        # "range" only means something with more than one point
                        # behind it; with a single prior year, say so plainly.
                        + (("ahead of" if _rank["ahead_of"] else "behind")
                           + " last year" if _rank["n_prior"] == 1 else
                           ("ahead of" if _rank["ahead_of"] == _rank["n_prior"]
                            else "behind" if _rank["ahead_of"] == 0 else "inside")
                           + " its own range")
                        + '. Two or three years is a read, not a '
                          'distribution.</span>')

            # 3. Is the share count actually falling? A buyback announcement is
            #    a press release; a lower share count is the thing itself. Shown
            #    against treasury stock because shares repurchased and parked
            #    rather than cancelled still sit in the count.
            _allmap = ctx.get("allmap") or {}
            _sh = sorted(
                ((_fy, _e.get("value")) for (_mt, _fy, _bs), _e in _allmap.items()
                 if _mt == "shares" and _bs == "actual" and _e.get("value")),
                key=lambda t: t[0])
            if len(_sh) >= 2:
                _first_y, _first_v = _sh[0]
                _last_y, _last_v = _sh[-1]
                _chg = (_last_v - _first_v) / _first_v
                _tr = (_allmap.get(("treasury", _last_y, "actual")) or {}).get("value")
                _reads.append(
                    f'<span class="fc-read"><b>Share count</b> '
                    f'{_last_v / 1e6:,.0f}m, {_chg * 100:+.1f}% since {_first_y}'
                    + (f' · treasury {_tr / 1e6:,.0f}m '
                       f'({_tr / _last_v * 100:.1f}% of shares held back, not cancelled)'
                       if _tr else '')
                    + ('' if abs(_chg) >= 0.005 else
                       ' · <em>flat — any buyback has been offset or parked</em>')
                    + '</span>')

            # 4. Can you get out? Sizing a position without knowing this is the
            #    gap that mattered most: a thin name needs a higher hurdle and a
            #    smaller position, and that judgement should not depend on
            #    remembering to go and look the volume up.
            _liq = fund.liquidity_read(ctx.get("liquidity") or {})
            if _liq:
                _adv_m = _liq["adv_jpy"] / 1e6
                _reads.append(
                    f'<span class="fc-read"><b>Liquidity</b> '
                    + (f'¥{_adv_m / 1000:.1f}bn' if _adv_m >= 1000 else f'¥{_adv_m:,.0f}m')
                    + f' traded on a median day ({_safe_text(_liq["tier"])}) · '
                    + (f'{_liq["days"]:.1f} days' if _liq["days"] and _liq["days"] >= 1
                       else f'under a day')
                    + f' to exit ¥100m at {_liq["participation"] * 100:.0f}% of volume — '
                    + _liq["hurdle"]
                    + (f' · <em>{_liq["obs"]} observation'
                       f'{"s" if _liq["obs"] != 1 else ""} over {_liq["span_days"]} days — '
                       f'a thin sample</em>' if _liq["thin_sample"] else '')
                    + '</span>')

            # 5. What the share price has actually done when the yen moved, as
            #    against the translation sensitivity a company chooses to
            #    disclose. The two disagreeing is the interesting case.
            _fxb = fund.fx_beta_read(ctx.get("fx_beta") or {})
            if _fxb:
                _reads.append(
                    f'<span class="fc-read"><b>FX behaviour</b> '
                    + _fxb["verdict"]
                    + f' · beta {_fxb["beta"]:+.2f} vs USD/JPY, r&sup2; {_fxb["r2"]:.2f} '
                      f'over {_fxb["obs"]} observation{"s" if _fxb["obs"] != 1 else ""}'
                    + ' · <em>measured from the share price, not from the '
                      'company&rsquo;s disclosed sensitivity</em></span>')

            # 6. How much of the yen's move since guidance was set the company
            #    has not yet recognised. This is the payoff of the extraction --
            #    and the one read that has to carry its caveats on screen,
            #    because it is the easiest to mistake for a revised forecast.
            _fx_ent = (ctx.get("fx_assumptions") or {})
            _spot = {k: v for k, v in (ctx.get("spot") or {}).items() if v}
            _gap = {}
            for _gy in reversed(_shown):
                _gap = fx_store.fx_gap(_fx_ent.get(_gy) or {}, _spot)
                if _gap:
                    break
            if _gap:
                _bn = _gap["impact_jpy"] / 1e9
                _reads.append(
                    f'<span class="fc-read"><b>FX vs guidance</b> guidance assumes '
                    f'{_gap["pair"]} {_gap["assumed"]:.1f}, spot {_gap["spot"]:.1f} — '
                    f'a {_gap["move_yen"]:+.1f} yen move the company&rsquo;s own sensitivity '
                    f'puts at <strong>¥{_bn:+,.1f}bn</strong> of full-year operating profit. '
                    + '<em>' + _safe_text("; ".join(_gap["caveats"])) + '. '
                    + _safe_text(_gap["verdict"].capitalize()) + '.</em></span>')

            # 7. What management keeps not answering. One briefing's evasion
            #    rate is noise; the same topic going unanswered across three
            #    consecutive briefings is where they do not want to be pinned
            #    down, and that is usually where the risk is.
            _qa = qa_extract.across_events(ctx.get("qa_events") or [])
            if _qa:
                _reads.append(
                    f'<span class="fc-read"><b>What is not answered</b> '
                    f'{_qa["evaded"]} of {_qa["questions"]} questions deflected or left '
                    f'unanswered across {_qa["events"]} briefing'
                    f'{"s" if _qa["events"] != 1 else ""} '
                    f'({_qa["evasion_rate"] * 100:.0f}%)'
                    + (' · <b>recurring: ' + _safe_text(", ".join(_qa["recurring"])) + '</b>'
                       if _qa["recurring"] else '')
                    + (f' · <em>{_qa["questions"]} questions is too few to read a rate '
                       f'from</em>' if _qa["thin"] else '')
                    + (' · <em>read from the company&rsquo;s own Q&amp;A summaries, which are '
                       'edited before publication</em>' if not _qa["verbatim_events"] else '')
                    + '</span>')

            # The reads are drawn further down, in one chip row with the
            # valuation multiples, after any warning that must stay in view.

            # A missing API key is a broken pipeline the reader has to act
            # on, so it stays on screen unconditionally. Everything that used
            # to sit here as a foldable "how to read this table" explanation
            # has been removed — the column headers and source-letter legend
            # carry what a reader needs, and the rest was read once and then
            # in the way.
            _run = st.session_state.get("consensus_run") or {}
            _no_guidance_at_all = all(
                _get(m, y, "company") is None for m, *_ in _MONEY_ROWS for y in _shown)
            _warn_html = ""
            if _no_guidance_at_all and _run.get("jquants_key_rejected"):
                _warn_html = (
                    '<div class="fc-note fc-warn">Company guidance is missing for every company: '
                    'the last collector run had its <code>JQUANTS_API_KEY</code> rejected '
                    '(<em>invalid or expired</em>). Refresh the secret under <em>Settings → Secrets '
                    'and variables → Actions</em> and re-run <em>Weekly Consensus and '
                    'Fundamentals</em>. Consensus and the balance sheet below come from Yahoo and '
                    'are unaffected.</div>')
            elif _no_guidance_at_all and _run and not _run.get("jquants_key_present", True):
                _warn_html = (
                    '<div class="fc-note fc-warn">Company guidance is missing for every company, '
                    'not just this one: the last collector run had no <code>JQUANTS_API_KEY</code>. '
                    'Add it under <em>Settings → Secrets and variables → Actions</em> and re-run '
                    '<em>Weekly Consensus and Fundamentals</em>. Consensus and the balance sheet '
                    'below come from Yahoo and are unaffected.</div>')

            # A stock split straddling the filing and the share price is the
            # one condition that makes every per-share multiple below wrong by
            # a known factor, so it is stated on screen rather than folded away.
            if _split:
                _ratio_txt = (f"{_split:g}-for-1" if _split >= 1
                              else f"1-for-{1 / _split:g}")
                _warn_html += (
                    '<div class="fc-note fc-warn"><strong>Stock split detected '
                    f'({_safe_text(_ratio_txt)}).</strong> The share count the company used to '
                    'strike its guidance EPS differs from the filed share count by that factor, '
                    'so the per-share figures and the share price are on opposite sides of a '
                    'split. <strong>P/E, dividend yield, ROE and the guidance-vs-street chip are '
                    'suppressed</strong> rather than shown wrong by the factor. The ¥ amounts in '
                    'the table are unaffected. Type the adjusted per-share figures in below to '
                    'restore the multiples.</div>')

            if _warn_html:
                st.markdown(_warn_html, unsafe_allow_html=True)

            _is_fin = _profile in fund.FINANCIAL_PROFILES
            _tiles = [
                ("Price", _fnum(ctx["price"], 0), "close"),
                ("Market cap", _fnum(ctx["mcap"], 1, "B", 1e9), "¥"),
                (f"P/E {_yy(_y1)} co.", _fnum(_vals.get("pe_fy1_company"), 1, "×"), "guidance EPS"),
                (f"P/E {_yy(_y1)} st.", _fnum(_vals.get("pe_fy1_consensus"), 1, "×"), "street EPS"),
                (f"P/E {_yy(_y2)} st.", _fnum(_vals.get("pe_fy2_consensus"), 1, "×"), "street EPS"),
            ] + ([
                (f"P/E {_yy(_y3)} st.", _fnum(_vals.get("pe_fy3_consensus"), 1, "×"), "street EPS"),
            ] if _y3 else []) + [
                # The book value's vintage, not just its size. A company that
                # has restated its balance sheet onto a new accounting standard
                # since this snapshot was taken has a P/B here that is struck
                # on the superseded book — for an insurer moving to IFRS that
                # is a difference of tens of per cent, and nothing else on the
                # panel would show it.
                ("P/B", _fnum(_vals.get("pb"), 2, "×"),
                 "BPS " + (f"{_vals['bps']:,.0f}" if _vals.get("bps") else "—")
                 + (f" @ {_fundrow['as_of'][:7]}" if _fundrow.get("as_of") else "")),
            ] + ([
                # Financial issuers: return on equity and the payout ratio in
                # place of the two enterprise-value tiles, which have no
                # meaning when "debt" is the funding base. Equity/assets is the
                # accounting ratio the company itself files — never a Basel or
                # solvency figure, which no source here carries.
                (f"ROE {_yy(_y1)} co.", _pct(_vals.get("roe_fy1_company")), "guidance EPS ÷ BPS"),
                (f"Payout {_yy(_y1)}", _pct(_vals.get("payout_fy1_company"), 0), "guidance DPS ÷ EPS"),
                ("Equity/assets", _pct(_vals.get("equity_to_assets"), 1), "accounting, not Basel"),
            ] if _is_fin else [
                ("EV/EBITDA", _fnum(_vals.get("ev_ebitda"), 1, "×"),
                 _fundrow.get("ebitda_basis") or "no EBITDA"),
                ("Net debt", _fnum(_vals.get("net_debt"), 1, "B", 1e9), "¥ debt − cash"),
                (f"ROE {_yy(_y1)} co.", _pct(_vals.get("roe_fy1_company")), "guidance EPS ÷ BPS"),
            ]) + [
                ("Div yield", _pct(_vals.get("yield_fy1_company"), 2), "guidance DPS"),
                ("EPS growth", _pct(_vals.get("eps_growth")),
                 f"{_yy(_y1)}→{_yy(_y2)}"),
                ("PEG", _fnum(_vals.get("peg"), 2), "cons. P/E ÷ growth"),
            ]
            # The one tile whose label could be misread as something it is not,
            # so it carries the full sentence rather than the three-word sub.
            _tile_help = {"Equity/assets": fund.CAPITAL_DISCLAIMER}
            # Folded: the summary card above carries the headline multiples,
            # so the full set opens on demand rather than filling the screen.
            _more = ('<details class="fc-chip fc-more"><summary><b>All valuation multiples</b> '
                     'P/E, P/B, EV/EBITDA, ROE, yield, PEG</summary>'
                     '<div class="fc-vgrid">' + "".join(
                f'<div class="fc-vcell"'
                + (f' title="{_safe_text(_tile_help[k])}"' if k in _tile_help else '')
                + f'><span class="fc-k">{_safe_text(k)}</span>'
                f'<span class="fc-v">{v}</span><span class="fc-vsub">{_safe_text(sub)}</span></div>'
                for k, v, sub in _tiles) + '</div></details>')
            st.markdown(_chipify(_reads, extra=[_more]), unsafe_allow_html=True)

        def _fc_exports(_rcode, _rname, _fc_map):
            """Copy / CSV / Excel as a row of small chips under the tiles.

            They used to share a fold with the editing tools, which hid a
            one-click action behind the panel's heaviest section, and they
            were full-width buttons the size of a section header for what is
            a footnote action. The row is laid out by CSS on its keyed
            container (st-key-fc_export_row_), not st.columns, so the chips
            size to their labels and sit on the tiles' right edge."""
            _rows = fund.export_rows(_rcode, _rname, _fc_map)
            with st.container(key=f"fc_export_row_{_rcode}"):
                st.markdown('<div class="fc-export-label">Export</div>',
                            unsafe_allow_html=True)
                # A popover rather than a toggle that pushes the page down:
                # st.code ships its own copy button, and tab-separated text
                # pastes into Sheets/Excel as columns with no import dialog.
                with st.popover("⧉ Copy"):
                    st.code(fund.to_tsv(_rows), language=None)
                    st.markdown(
                        '<div class="fc-note">Copy, then paste straight into Google Sheets or Excel. '
                        'These are raw numbers, not the formatted figures above, so the sheet can '
                        'compute on them.</div>', unsafe_allow_html=True)
                st.download_button("⬇ CSV", data=fund.to_csv_bytes(_rows),
                                    file_name=f"{_rcode}_consensus.csv", mime="text/csv",
                                    key=f"fc_csv_{_rcode}")
                st.download_button("⬇ Excel", data=fund.to_xlsx_bytes(_rows),
                                    file_name=f"{_rcode}_consensus.xlsx",
                                    mime="application/vnd.openxmlformats-officedocument."
                                         "spreadsheetml.sheet",
                                    key=f"fc_xlsx_{_rcode}")

        def _fc_typed(_rcode, _rname, _years, _fc_map, _profile="general"):
            """Type any cell in the table by hand, or correct a collected one.

            The screenshot reader below covers the terminal case; this covers
            the rest of them — a broker PDF, a number off a call, a figure the
            street has that Yahoo does not publish at all (operating profit,
            net profit and DPS have no consensus side on Japanese names). It
            writes to the same override store, so a typed value and a read one
            behave identically everywhere downstream.

            Deleting a row does not blank the cell: it drops the override so
            the collected number shows through again. A row with nothing
            collected behind it simply disappears."""
            # Money rows only, and labelled for this company's profile: the
            # ratio rows are derived from the cells around them, so there is
            # nothing to type into them, and a bank's top line is offered as
            # "Ordinary income" because that is what the panel above calls it.
            #
            # _label_of still covers *every* base metric, not just the ones the
            # profile shows. A bank that somehow has an operating-profit
            # override must stay editable — otherwise the one row you would
            # want to delete is the one row the grid cannot show.
            _typed_rows = _fc_rows(_profile, with_ratios=False)
            _label_of = {m: lbl for m, lbl, *_ in _FC_BASE_ROWS}
            _label_of.update({m: lbl for m, lbl, *_ in _typed_rows})
            _metric_of = {lbl: m for m, lbl in _label_of.items()}
            # company_h1 is in the store for 760-odd rows (it feeds the interim
            # strip under the table), so it needs an option of its own —
            # seeding a selectbox with a value outside its options is what
            # would silently blank those rows on the first edit.
            # The quarterly street bases feed the quarterly table only. Both
            # the single quarter and the year to date are offered because a
            # broker's "2Q" may be either; the table converts between them
            # using the quarters around it.
            _basis_label = {"actual": "Actual (reported)", "company": "Company guidance",
                            "consensus": "Street consensus",
                            "company_h1": "Company guidance (H1)",
                            "actual_q1": "Actual 1Q (quarter)",
                            "actual_q2": "Actual 2Q (quarter)",
                            "actual_q3": "Actual 3Q (quarter)",
                            "actual_q4": "Actual 4Q (quarter)",
                            "ytd_2q": "Actual YTD 2Q (cumulative, as filed)",
                            "ytd_3q": "Actual YTD 3Q (cumulative, as filed)",
                            "consensus_q1": "Street 1Q (quarter)",
                            "consensus_q2": "Street 2Q (quarter)",
                            "consensus_q3": "Street 3Q (quarter)",
                            "consensus_q4": "Street 4Q (quarter)",
                            "consensus_ytd_2q": "Street YTD 2Q (1H cumulative)",
                            "consensus_ytd_3q": "Street YTD 3Q (cumulative)"}
            _basis_of = {v: k for k, v in _basis_label.items()}
            _manual_now = st.session_state.consensus_manual_map.get(_rcode, {})

            st.markdown(
                '<div class="fc-note">Type a value straight into the grid, or correct one that '
                'was collected. Add a row with the <strong>+</strong> at the bottom, delete one to '
                'put the collected number back. Absolute figures are in <strong>¥bn</strong> '
                '(so 153.4 means ¥153.4bn); EPS and DPS are in yen per share.<br>'
                '<strong>Quarters:</strong> pick <strong>Actual</strong> for a reported quarter the '
                'data has not caught up with yet, or <strong>Street</strong> for an estimate — '
                'either <em>1Q–4Q (quarter)</em> for that quarter on its own, or <em>YTD 2Q / 3Q '
                '(cumulative)</em> from the start of the year, as the tanshin prints it. Use the '
                'fiscal year the quarter belongs to (the Sep-2026 quarter of a March year-end '
                'company is FY2027). Nothing is stored until you save.</div>', unsafe_allow_html=True)

            # Seeded from what the table is showing, not from the override store
            # alone — the point is to edit the panel you are looking at, and a
            # collected value you retype has to start from the collected number.
            _order = {m: i for i, (m, *_) in enumerate(_FC_BASE_ROWS)}
            _border = {b: i for i, b in enumerate(_basis_label)}
            # Collected year-to-date figures run to dozens of rows per company,
            # so they are seeded only where you have typed over one — that is
            # the row you might want to delete. Typing a new one is a + row.
            _all_keys = [k for k in _fc_map
                         if len(k) == 3 and k[0] in _order and k[2] in _basis_label
                         and (not k[2].startswith("ytd_")
                              or fund.manual_key(*k) in _manual_now)]

            def _src_of(_k):
                return fund.source_label(_fc_map[_k].get("source", "")) or None

            # Street estimates for quarters already reported: kept in the store
            # (the beat/miss and the track record read them) but hidden from
            # the grid unless asked for. Hidden rows are outside the grid, so
            # a save cannot read them as deleted.
            _getm = lambda m, y, b: (_fc_map.get((m, y, b)) or {}).get("value")
            _rep_q = {}

            def _quarter_reported(_y, _n):
                if (_y, _n) not in _rep_q:
                    _rep_q[(_y, _n)] = any(
                        (fund.quarter_breakdown(_getm, _m, _y).get(f"q{_n}") or (None, ""))[1]
                        in ("actual", "derived") for _m in fund.INTERIM_METRICS)
                return _rep_q[(_y, _n)]

            def _past_estimate(_k):
                _b = _k[2]
                if not _b.startswith("consensus_"):
                    return False
                return _quarter_reported(_k[1], fund.basis_period(_b))

            _n_past = sum(1 for k in _all_keys if _past_estimate(k))
            _show_past_est = st.checkbox(
                f"Show street estimates for periods already reported ({_n_past} hidden)"
                if _n_past else "Show street estimates for periods already reported",
                value=False, key=f"fc_typed_past_{_rcode}", disabled=not _n_past)
            if not _show_past_est:
                _all_keys = [k for k in _all_keys if not _past_estimate(k)]

            # ── Filter and sort ─────────────────────────────────────────
            # Filters are per company (a year list belongs to one company);
            # the sort is a habit, so it carries across companies.
            _NO_SRC = "(none given)"
            _fk = f"fc_typed_f_{_rcode}"
            with st.container(key=f"fc_typed_filters_{_rcode}"):
                _f1, _f2, _f3, _f4, _f5 = st.columns([1.3, 1.1, 1.3, 1.3, 1.1])
                with _f1:
                    _f_metric = st.multiselect(
                        "Metric", sorted({_label_of[k[0]] for k in _all_keys},
                                         key=lambda l: _order.get(_metric_of.get(l), 99)),
                        key=f"{_fk}_metric", placeholder="All")
                with _f2:
                    _f_fy = st.multiselect(
                        "FY", sorted({k[1] for k in _all_keys}, reverse=True),
                        key=f"{_fk}_fy", placeholder="All")
                with _f3:
                    _f_kind = st.multiselect(
                        "Type", ["Actual", "Company guidance", "Street"],
                        key=f"{_fk}_kind", placeholder="All")
                with _f4:
                    _f_src = st.multiselect(
                        "Source", sorted({_src_of(k) or _NO_SRC for k in _all_keys}),
                        key=f"{_fk}_src", placeholder="All")
                with _f5:
                    _sort = st.selectbox(
                        "Sort", ["Newest first", "Oldest first", "By metric", "Last updated"],
                        key="research_fc_typed_sort")

            _seed_keys = sorted(
                (k for k in _all_keys
                 if (not _f_metric or _label_of[k[0]] in _f_metric)
                 and (not _f_fy or k[1] in _f_fy)
                 and (not _f_kind or fund.basis_kind(k[2]) in _f_kind)
                 and (not _f_src or (_src_of(k) or _NO_SRC) in _f_src)),
                key=lambda k: fund.grid_sort_key(k, _sort, _order, _border,
                                                 _fc_map[k].get("as_of", "")))
            _filtered = len(_seed_keys) < len(_all_keys)
            _rows = [{
                "metric": _label_of[_m],
                "fiscal_year": _y,
                "basis": _basis_label.get(_b, _b),
                "value_bn_or_yen": (_fc_map[(_m, _y, _b)]["value"] if _m in ("eps", "dps")
                                    else _fc_map[(_m, _y, _b)]["value"] / 1e9),
                "source": _src_of((_m, _y, _b)),
                "updated": (_fc_map[(_m, _y, _b)].get("as_of") or "")[:10] or None,
            } for _m, _y, _b in _seed_keys]

            # The years offered: the one still running and the two after it,
            # plus the last reported year (to correct an actual) and any year
            # already in the grid — a selectbox seeded with a value outside
            # its options blanks the row on the first edit.
            _fy_all = sorted({k[1] for k in _fc_map if len(k) == 3
                              and str(k[1]).startswith("FY") and str(k[1])[2:].isdigit()})
            _fy_rep = [y for y in _fy_all
                       if any((m, y, "actual") in _fc_map for m in fund.METRICS)]
            _fy_live = next((y for y in _fy_all if y not in _fy_rep), None)
            if _fy_live is None:
                _fy_live = (f"FY{int(_fy_rep[-1][2:]) + 1}" if _fy_rep
                            else f"FY{now_local().year}")
            _fy_n = int(_fy_live[2:])
            # Newest first, matching the grid.
            _fy_options = sorted({f"FY{_fy_n + i}" for i in range(3)}
                                 | set(_fy_rep[-1:])
                                 | {k[1] for k in _all_keys}, reverse=True)
            _source_options = list(fund.SOURCE_CHOICES) + sorted(
                {_src_of(k) for k in _all_keys if _src_of(k)} - set(fund.SOURCE_CHOICES))

            # Offer the profile's rows first, then any metric already present
            # on this company that the profile does not show — a selectbox
            # seeded with a value outside its options blanks the row on edit.
            _metric_options = [lbl for _, lbl, *_ in _typed_rows]
            for _k in _all_keys:
                if _label_of[_k[0]] not in _metric_options:
                    _metric_options.append(_label_of[_k[0]])

            # A + row starts on what the filter is narrowed to, so adding
            # "OP, FY2028" rows under that filter needs no re-picking.
            _new_fy = _f_fy[0] if len(_f_fy) == 1 else _fy_live
            _new_metric = _f_metric[0] if len(_f_metric) == 1 else None

            st.markdown(
                f'<div class="fc-note">Showing <strong>{len(_rows)}</strong> of '
                f'{len(_all_keys)} rows'
                + (' — <strong>filtered</strong>. Saving only touches the rows shown; '
                   'rows hidden by the filter are left as they are.' if _filtered else '.')
                + ' Changing a filter or the sort clears unsaved edits, so save first.</div>',
                unsafe_allow_html=True)

            _nonce = st.session_state.get(f"fc_typed_nonce_{_rcode}", 0)
            # The view is part of the key: a grid redrawn with different rows
            # under the same key would apply its pending edits to the wrong ones.
            _view = abs(hash((tuple(_f_metric), tuple(_f_fy), tuple(_f_kind),
                              tuple(_f_src), _sort, _show_past_est))) % 10**8
            _edited = _editor(
                _rows, key=f"fc_typed_{_rcode}_{_nonce}_{_view}", hide_index=True,
                num_rows="dynamic", use_container_width=True,
                column_config={
                    "metric": st.column_config.SelectboxColumn(
                        "Metric", options=_metric_options, required=True,
                        default=_new_metric),
                    "fiscal_year": st.column_config.SelectboxColumn(
                        "FY", options=_fy_options, width="small", required=True,
                        default=_new_fy,
                        help="The fiscal year the figure belongs to. Offered: the year "
                             "still running and the two after it, and the last reported "
                             "year for correcting an actual."),
                    "basis": st.column_config.SelectboxColumn(
                        "Basis", options=list(_basis_label.values()), required=True),
                    "value_bn_or_yen": st.column_config.NumberColumn(
                        "Value (¥bn, or ¥ for per-share)", format="%.2f"),
                    "source": st.column_config.SelectboxColumn(
                        "Source", options=_source_options, width="small",
                        help="Where the figure comes from. Shown on the T mark in the "
                             "table. Leave empty if you'd rather not say."),
                    "updated": st.column_config.TextColumn(
                        "Updated", disabled=True, width="small",
                        help="When this figure was last typed or collected."),
                })

            _t1, _t2 = st.columns([1.4, 2])
            with _t1:
                _save = st.button("💾 Save typed values", key=f"fc_typedsave_{_rcode}",
                                  use_container_width=True)
            with _t2:
                if st.button("Reset grid", key=f"fc_typedreset_{_rcode}",
                             use_container_width=True):
                    st.session_state[f"fc_typed_nonce_{_rcode}"] = _nonce + 1
                    st.rerun()

            if not _save:
                return

            # Rows come back in the grid's own vocabulary; the planner works in
            # the store's. See fundamentals.plan_typed_overrides — the logic
            # lives there so it can be tested without a browser.
            _entries, _removed, _bad = fund.plan_typed_overrides(
                [{"metric": _metric_of.get(_r.get("metric"), ""),
                  "fiscal_year": _r.get("fiscal_year"),
                  "basis": _basis_of.get(_r.get("basis"), ""),
                  "value": _r.get("value_bn_or_yen"),
                  "source": _r.get("source") or ""} for _r in _edited],
                _seed_keys, _fc_map, _manual_now, now_local().date().isoformat())

            # Every exit below reruns, which throws away anything drawn now, so
            # the notes travel in the flash the top of the tab already renders.
            def _flash(_level, _msg):
                st.session_state.research_flash = (
                    _level, " ".join([_msg] + _bad) if _bad else _msg)
                st.session_state[f"fc_typed_nonce_{_rcode}"] = _nonce + 1
                st.rerun()

            if not _entries and not _removed:
                _flash("warning" if _bad else "info", "No changes to save.")

            _block = st.session_state.consensus_manual_map.setdefault(_rcode, {})
            _block.update({_k: dict(_v) for _k, _v in _entries.items()})
            _log_add(_rcode, EL.rows_from_manual(_entries, now_local().date().isoformat()))
            for _k in _removed:
                _block.pop(_k, None)
            _ok, _msg = fund.save_manual_overrides(_ec_repo, _gh_token, _rcode,
                                                   _entries, remove=_removed)
            _flash("success" if _ok and not _bad else "warning",
                   _msg if _ok else f"Applied for this session, but not saved: {_msg}")

        # ── Estimates log, capital events: loaders shared by the screens below ──
        # The log is one small CSV per company, read once per session per
        # company. What this session saves is added to the cached copy as well
        # as committed, because raw.githubusercontent.com serves a cached file
        # for a few minutes and a value that vanished on the next rerun would
        # read as a failed save.

        def _log_for(_code: str) -> list:
            _cache = st.session_state.setdefault("estimates_log_map", {})
            if _code not in _cache:
                try:
                    _cache[_code] = EL.load_from_github(_ec_repo, _code, _gh_token)
                except Exception as _e:
                    print(f"estimates log load error {_code}: {_e}")
                    _cache[_code] = []
            return _cache[_code]

        def _log_add(_code: str, _rows: list):
            _cache = st.session_state.setdefault("estimates_log_map", {})
            _cache[_code] = EL.merge(_cache.get(_code) or [], _rows)

        def _events_for(_code: str) -> list:
            if "capital_events_map" not in st.session_state:
                try:
                    st.session_state.capital_events_map = CE.load_from_github(_ec_repo, _gh_token)
                except Exception as _e:
                    print(f"capital events load error: {_e}")
                    st.session_state.capital_events_map = {}
            return st.session_state.capital_events_map.get(_code, [])

        def _save_events(_code: str, _upsert=(), _remove=()):
            st.session_state.capital_events_map = CE.apply(
                st.session_state.get("capital_events_map") or {}, _code, _upsert, _remove)
            return CE.save_via_github(_ec_repo, _gh_token, _code, list(_upsert), list(_remove))

        def _live_fy(_fc_map: dict) -> tuple:
            """(year still running, [reported years]) from the panel's map."""
            _fy_all = sorted({k[1] for k in _fc_map if len(k) == 3
                              and str(k[1]).startswith("FY") and str(k[1])[2:].isdigit()})
            _rep = [y for y in _fy_all
                    if any((m, y, "actual") in _fc_map for m in fund.METRICS)]
            _live = next((y for y in _fy_all if y not in _rep), None)
            if _live is None:
                _live = f"FY{int(_rep[-1][2:]) + 1}" if _rep else f"FY{now_local().year}"
            return _live, _rep

        def _chg(_new, _old):
            if _new is None or _old is None or _old <= 0:
                return None
            return _new / _old - 1

        def _editor_rows(_rows: list, _cols: list):
            """Rows for st.data_editor. An empty list gives a grid with no
            columns to type into, so an empty one goes in as a frame that
            carries its columns."""
            return _rows if _rows else pd.DataFrame(columns=_cols)

        def _records(_ed) -> list:
            """st.data_editor's result as a list of dicts with blanks as None,
            whether it was given a list or a frame."""
            if isinstance(_ed, pd.DataFrame):
                _ed = _ed.to_dict("records")
            return [{k: (None if (isinstance(v, float) and v != v) else v)
                     for k, v in r.items()} for r in _ed]

        def _pending(_base, _key: str) -> list:
            """A grid as it will come back from its editor this run: the rows it
            was given with what has been typed so far applied. Read before the
            grid is drawn, so worked-out columns can sit in the same grid and
            move as you type (Streamlit keeps a fixed-row keyed editor's edits
            when only its values change)."""
            _stt = st.session_state.get(_key) or {}
            _out = [dict(r) for r in _records(_base)]
            for _i, _chgs in (_stt.get("edited_rows") or {}).items():
                _i = int(_i)
                if 0 <= _i < len(_out):
                    _out[_i].update(_chgs)
            _del = {int(i) for i in (_stt.get("deleted_rows") or [])}
            _out = [r for i, r in enumerate(_out) if i not in _del]
            return _out + [dict(r) for r in (_stt.get("added_rows") or [])]

        def _pct_txt(_v):
            """A signed change as text for a grid cell, or a dash."""
            return "—" if _v is None else f'{"▲" if _v >= 0 else "▼"}{abs(_v) * 100:.1f}%'

        def _styled(_rows: list, _num_cols, _txt_cols):
            """Rows for a results-day grid as a styled frame: fixed column types
            (so the grid keeps its identity, and what is typed, as the worked-out
            columns change), and the worked-out text columns in green or red."""
            _df = pd.DataFrame(_rows)
            for _c in _num_cols:
                if _c in _df:
                    _df[_c] = pd.to_numeric(_df[_c], errors="coerce").astype("float64")
            for _c in _txt_cols:
                if _c in _df:
                    _df[_c] = _df[_c].fillna("—").astype(str)

            def _tone(_v):
                _v = str(_v)
                if _v.startswith(("▲", "Above")):
                    return "color: #2E7D32"
                if _v.startswith(("▼", "Below")):
                    return "color: #C62828"
                return ""
            return (_df.style.map(_tone, subset=[c for c in _txt_cols if c in _df])
                    .format(na_rep=""))

        def _chip(_v, _dp=1, _title=""):
            """A signed change as a coloured chip, or a dash."""
            if _v is None:
                return '<span class="fc-na">—</span>'
            return (f'<span class="{"fc-pos" if _v >= 0 else "fc-neg"}"'
                    + (f' title="{_safe_text(_title)}"' if _title else '')
                    + f'>{"▲" if _v >= 0 else "▼"}{abs(_v) * 100:.{_dp}f}%</span>')

        def _bn(_v, _metric="operating_profit"):
            if _v is None:
                return '<span class="fc-na">—</span>'
            return (f"{_v:,.1f}" if _metric in ("eps", "dps") else f"{_v / 1e9:,.1f}")

        def _shares_now(_fc_map: dict, _fundrow: dict) -> tuple:
            """(shares in issue, treasury) from the newest reported year, for a
            buyback's % of shares."""
            _yrs = sorted({k[1] for k in _fc_map if len(k) == 3 and k[0] == "shares"})
            if _yrs:
                _y = _yrs[-1]
                return ((_fc_map.get(("shares", _y, "actual")) or {}).get("value"),
                        (_fc_map.get(("treasury", _y, "actual")) or {}).get("value"))
            return _fundrow.get("shares"), None

        # ── Results day ───────────────────────────────────────────────────
        def _fc_results_day(_rcode, _rname, _fc_map, _profile, _fundrow):
            """Everything a result changes, entered in one place: the reported
            figures, the full-year guidance, the dividend, and any buyback —
            with the readout against what was expected going in shown as you
            type. Saves to the same override store as the grid (so the table
            updates) and to the estimates log and capital-events store (so the
            track record below can look back at it)."""
            _log = _log_for(_rcode)
            _events = _events_for(_rcode)
            _get = lambda m, y, b: (_fc_map.get((m, y, b)) or {}).get("value")
            _live, _rep = _live_fy(_fc_map)
            _fy_opts = sorted({_live} | set(_rep[-1:]), reverse=True)

            # The quarter most likely being entered: the first one the year
            # still running has not reported.
            def _has(_y, _n):
                return any(_get(m, _y, f"ytd_{_n}q") is not None
                           or _get(m, _y, f"actual_q{_n}") is not None
                           for m in RD.LINES)
            _next_q = next((p for n, p in enumerate(RD.PERIODS[:3], 1)
                            if not _has(_live, n)), "FY")

            st.markdown(
                '<div class="fc-note">Enter a result the day it comes out. Type what was '
                'reported and any new guidance; the readout compares it with what the street '
                'and the company expected <em>going in</em> (read from the history log, as it '
                'stood the day before). Blank cells are left as they are. One save stores '
                'the figures, the guidance, the dividend and any buyback.</div>',
                unsafe_allow_html=True)
            _c1, _c2, _c3, _c4, _c5 = st.columns([1, 0.8, 1.1, 1.7, 1.2])
            with _c1:
                _fy = st.selectbox("FY", _fy_opts, key=f"rd_fy_{_rcode}")
            with _c2:
                _period = st.selectbox("Period", list(RD.PERIODS),
                                       index=list(RD.PERIODS).index(_next_q),
                                       key=f"rd_period_{_rcode}")
            with _c3:
                _date = st.date_input("Reported on", value=now_local().date(),
                                      key=f"rd_date_{_rcode}").isoformat()
            with _c4:
                _mode = st.radio("Enter figures as",
                                 ["YTD (as the tanshin prints)", "Single quarter"],
                                 horizontal=True, key=f"rd_mode_{_rcode}",
                                 disabled=_period == "FY")
            with _c5:
                _source = st.selectbox("Source", [""] + list(fund.SOURCE_CHOICES),
                                       index=1 + list(fund.SOURCE_CHOICES).index("Company data"),
                                       format_func=lambda s: s or "(none given)",
                                       key=f"rd_src_{_rcode}")
            _single = _mode == "Single quarter" and _period != "FY"
            _n = RD.PERIODS.index(_period) + 1
            _basis = RD.reported_basis(_period, _single)
            _gfy = RD.guidance_fy(_fy, _period)

            def _going_in(_m, _y, _b):
                """The figure as it stood before the results day — from the log,
                else from the panel where the log has nothing yet (marked)."""
                _v = EL.value_before(_log, _m, _y, _b, _date)
                if _v is not None:
                    return _v, False
                _c = _get(_m, _y, _b)
                return _c, _c is not None

            _rows_def = [r for r in _fc_rows(_profile, with_ratios=False) if r[0] in RD.LINES]
            _unit = lambda m: 1.0 if m in ("eps", "dps") else 1e9
            _grid, _meta, _flag_now = [], {}, False
            for _m, _lbl, *_ in _rows_def:
                if _n < 4:
                    _st, _f1 = _going_in(_m, _fy, f"consensus_q{_n}")
                else:
                    _st, _f1 = _going_in(_m, _fy, "consensus")
                _gd, _f2 = _going_in(_m, _fy, "company")
                _h1, _f3 = (_going_in(_m, _fy, "company_h1") if _n == 2 else (None, False))
                _flag_now = _flag_now or _f1 or _f2 or _f3
                _prev_ytd = (None if _n == 1 else
                             _get(_m, _fy, f"ytd_{_n - 1}q") if _n < 4 else _get(_m, _fy, "ytd_3q"))
                if _prev_ytd is None and 1 < _n < 4:
                    _qb = fund.quarter_breakdown(_get, _m, _fy).get(f"ytd_{_n - 1}q")
                    _prev_ytd = _qb[0] if _qb and _qb[1] in ("actual", "derived") else None
                _held = _get(_m, _fy, _basis)
                _meta[_m] = {"street": _st, "guide": _gd, "h1": _h1, "prev_ytd": _prev_ytd}
                _row = {"metric": _lbl,
                        "street": None if _st is None else _st / _unit(_m),
                        "guide": None if _gd is None else _gd / _unit(_m)}
                if _n == 2:
                    _row["h1"] = None if _h1 is None else _h1 / _unit(_m)
                _row["reported"] = None if _held is None else _held / _unit(_m)
                _grid.append(_row)
            _lbl_to_m = {lbl: m for m, lbl, *_ in _rows_def}

            _nonce = st.session_state.get(f"rd_nonce_{_rcode}", 0)
            _vkey = f"{_fy}_{_period}_{_single}_{_date}_{_nonce}"
            _rep_key = f"rd_rep_{_rcode}_{_vkey}"
            _oo_key = f"rd_oo_{_rcode}_{_vkey}"

            # One-offs in this result. Their grid sits below the figures, but
            # what is typed there is read first, so the figures grid can carry
            # the adjusted lines alongside the reported ones.
            _oo_period = "4Q" if _n == 4 else _period
            _oo_all = _one_offs_for(_rcode)
            _oo_here = [e for e in _oo_all if e.get("fy") == _fy and e.get("period") == _oo_period]
            _oo_grid = [{"id": e.get("id"), "item": e.get("item", ""), "note": e.get("note", ""),
                         "line": OO.LINE_LABEL.get(e.get("line"), OO.LINE_LABEL["extraordinary"]),
                         "amount_bn": float(e.get("amount_jpy") or 0) / 1e9,
                         "np_bn": (None if e.get("np_amount_jpy") in (None, "")
                                   else float(e["np_amount_jpy"]) / 1e9)} for e in _oo_here]
            _oo_base = _editor_rows(_oo_grid, ["id", "item", "note", "line", "amount_bn", "np_bn"])
            _line_of = {v: k for k, v in OO.LINE_LABEL.items()}
            # Item and after-tax are no longer asked for; an entry that had
            # them keeps them, read back from the store by id.
            _was = {e.get("id"): e for e in _oo_here}

            def _oo_entries(_rows) -> list:
                return [{"id": r.get("id"), "fy": _fy, "period": _oo_period,
                         "line": _line_of.get(r.get("line"), "operating"),
                         "item": (_was.get(r.get("id")) or {}).get("item", ""),
                         "note": r.get("note") or "",
                         "amount_jpy": float(r["amount_bn"]) * 1e9,
                         "np_amount_jpy": (_was.get(r.get("id")) or {}).get("np_amount_jpy")}
                        for r in _records(_rows) if r.get("amount_bn") is not None]

            # What the adjusted lines take out: this period's items as typed,
            # plus earlier periods' logged items for the year to date.
            _oo_before = [e for e in _oo_all if e.get("fy") == _fy and e.get("period") in
                          ("1Q", "2Q", "3Q", "4Q")[:_n - 1]]
            _prior = fund.prior_fy(_fy)

            def _readout(_r: dict, _oo_new: list):
                """The worked-out figures for one line of the figures grid as it
                is typed: the quarter and year to date, against the street,
                last year and guidance — and the same with this result's
                one-offs taken out. Yen; changes as fractions."""
                _m = _lbl_to_m.get(_r.get("metric"))
                _v = _r.get("reported")
                if not _m or _v is None:
                    return None
                # The going-in figures as they stand in the grid, typed-over
                # values included, so the readout moves as they are corrected.
                _md = dict(_meta[_m])
                for _col in RD.GOING_IN:
                    if _col in _r:
                        _md[_col] = (None if _r.get(_col) is None
                                     else float(_r[_col]) * _unit(_m))
                _v = float(_v) * _unit(_m)
                if _n == 4:
                    _ytd, _q = _v, (None if _md["prev_ytd"] is None else _v - _md["prev_ytd"])
                elif _single:
                    _q = _v
                    _ytd = _v if _n == 1 else (None if _md["prev_ytd"] is None
                                               else _md["prev_ytd"] + _v)
                else:
                    _ytd = _v
                    _q = _v if _n == 1 else (None if _md["prev_ytd"] is None
                                             else _v - _md["prev_ytd"])
                _ly = (fund.quarter_breakdown(_get, _m, _prior).get(f"q{_n}") or (None,))[0]
                _o = {"m": _m, "q": _q, "ytd": _ytd,
                      "vs": RD.vs_consensus(_ytd if _n == 4 else _q, _md["street"]),
                      "yoy": _chg(_q, _ly),
                      "prog": ((_ytd / _md["guide"])
                               if (_n < 4 and _ytd is not None and _md["guide"]) else None),
                      "vg": _chg(_ytd, _md["guide"]) if _n == 4 else None,
                      "vh": _chg(_ytd, _md["h1"]) if _n == 2 else None,
                      "oo": None, "adj_q": None, "adj_ytd": None, "adj_vs": None}
                # The same line with this result's one-offs taken out — what
                # decides whether the quarter actually beat.
                _iq = OO.impact(_oo_new, _m, _fy, (_oo_period,))
                if _iq:
                    _iy = _iq + OO.impact(_oo_before, _m, _fy, ("1Q", "2Q", "3Q"))
                    _o["oo"] = _iq
                    _o["adj_q"] = None if _q is None else _q - _iq
                    _o["adj_ytd"] = None if _ytd is None else _ytd - _iy
                    _o["adj_vs"] = RD.vs_consensus(_o["adj_ytd"] if _n == 4 else _o["adj_q"],
                                                   _md["street"])
                return _o

            def _per(_v, _m):
                return None if _v is None else _v / _unit(_m)

            def _read_txt(_vc):
                return "—" if not _vc else _vc[0].capitalize()

            def _vs_txt(_vc):
                return _pct_txt(_vc[1] if _vc else None)

            # The grid as typed so far (this run's edits applied), worked out
            # and written back into the same grid as read-only columns.
            _oo_typed = _oo_entries(_pending(_oo_base, _oo_key))
            _reads = [_readout(_r, _oo_typed) for _r in _pending(_grid, _rep_key)]
            _NUM_OUT = ("q", "ytd", "oo", "adj_q", "adj_ytd")
            _TXT_OUT = ("vs_st", "read", "adj_vs", "adj_read", "yoy", "vs_guide", "vs_h1")
            _show = []
            for _b, _o in zip(_grid, _reads):
                _o = _o or {}
                _m = _lbl_to_m.get(_b["metric"])
                _show.append({**_b,
                              **{k: _per(_o.get(k), _m) for k in _NUM_OUT},
                              "vs_st": _vs_txt(_o.get("vs")), "read": _read_txt(_o.get("vs")),
                              "adj_vs": _vs_txt(_o.get("adj_vs")) if _o.get("oo") else "—",
                              "adj_read": _read_txt(_o.get("adj_vs")) if _o.get("oo") else "—",
                              "yoy": _pct_txt(_o.get("yoy")),
                              "vs_guide": (_pct_txt(_o.get("vg")) if _n == 4 else
                                           "—" if _o.get("prog") is None
                                           else f'{_o["prog"] * 100:.0f}%'),
                              "vs_h1": _pct_txt(_o.get("vh"))})
            _has_oo = any(_o and _o.get("oo") for _o in _reads)

            st.markdown(f'<div class="fc-qhead">1 · Reported — {_safe_text(_period)} '
                        f'{_safe_text(_fy)}</div>', unsafe_allow_html=True)
            _what = ("full year" if _n == 4 else
                     f"single quarter {_period}" if _single else
                     f"YTD thru {_period}")
            _vs_what = "FY" if _n == 4 else "quarter"
            _cfg = {
                "metric": st.column_config.TextColumn("Line", disabled=True),
                "street": st.column_config.NumberColumn(
                    "Street est." + (" FY" if _n == 4 else f" {_period} (quarter)"),
                    format="%.2f",
                    help="What the street expected for this period going in. Type or correct "
                         "it here; it is saved dated the day before the result."),
                "guide": st.column_config.NumberColumn(
                    f"Co. guidance {_fy}", format="%.2f",
                    help="Full-year company guidance going in. A correction is saved dated the "
                         "day before the result; new guidance given with the result goes in "
                         "section 2."),
                "h1": st.column_config.NumberColumn(
                    "Co. 1H guidance", format="%.2f",
                    help="First-half company guidance going in, saved dated the day before."),
                "reported": st.column_config.NumberColumn(
                    f"Reported {_what}", format="%.2f",
                    help="¥bn, or ¥ per share for EPS. Leave blank to skip a line."),
                "q": st.column_config.NumberColumn("Quarter", format="%.2f", disabled=True),
                "ytd": st.column_config.NumberColumn("YTD", format="%.2f", disabled=True),
                "vs_st": st.column_config.TextColumn(
                    f"vs street ({_vs_what})", disabled=True,
                    help=f"Reported {'full year' if _n == 4 else 'quarter'} against the "
                         "street's estimate going in."),
                "read": st.column_config.TextColumn(
                    "Read", disabled=True,
                    help=f"Above / in line / below the street — in line is within "
                         f"±{RD.INLINE_BAND * 100:.0f}%."),
                "oo": st.column_config.NumberColumn(
                    "One-offs", format="%.2f", disabled=True,
                    help="This result's one-offs on the line (typed in the grid below; "
                         "− = loss)."),
                "adj_q": st.column_config.NumberColumn("Adj. quarter", format="%.2f",
                                                       disabled=True),
                "adj_ytd": st.column_config.NumberColumn("Adj. YTD", format="%.2f",
                                                         disabled=True),
                "adj_vs": st.column_config.TextColumn(f"Adj. vs street ({_vs_what})",
                                                      disabled=True),
                "adj_read": st.column_config.TextColumn(
                    "Adj. read", disabled=True,
                    help="The read with this result's one-offs taken out — what decides "
                         "whether it actually beat."),
                "yoy": st.column_config.TextColumn("YoY (qtr)", disabled=True),
                "vs_guide": st.column_config.TextColumn(
                    "vs co. guidance" if _n == 4 else "Progress vs FY guide", disabled=True),
                "vs_h1": st.column_config.TextColumn("vs 1H guide", disabled=True),
            }
            _order = (["metric", "street", "guide"] + (["h1"] if _n == 2 else [])
                      + ["reported"]
                      # The derived column that just repeats what was typed is left out:
                      # YTD is dropped when YTD (or FY) is typed, Quarter when the single
                      # quarter is; at 1Q both equal the input. The other one is derived
                      # (the quarter vs the street; at FY, 4Q on its own) and stays.
                      + ([] if _n == 1 else ["ytd"] if _single else ["q"])
                      + ["vs_st", "read"]
                      + (["oo", "adj_q"] + (["adj_ytd"] if _n > 1 else [])
                         + ["adj_vs", "adj_read"] if _has_oo else [])
                      + ["yoy", "vs_guide"] + (["vs_h1"] if _n == 2 else []))
            _ed = _records(_editor(
                _styled(_show, _NUM_OUT + ("street", "guide", "h1", "reported"), _TXT_OUT),
                key=_rep_key, hide_index=True, **_BLANK_KW, use_container_width=True, num_rows="fixed",
                column_config=_cfg, column_order=_order))
            if _flag_now:
                st.markdown('<div class="fc-note">Some "going in" figures come from the panel '
                            'as it is now, not the log — the log has no earlier value for them '
                            'yet.</div>', unsafe_allow_html=True)

            # One-offs in this result — typed alongside the figures, because the
            # extraordinaries are only known once the tanshin is out. Seeded
            # with anything already logged for this period, so this is also
            # where those are corrected. They show up in the grid above.
            st.markdown(f'<div class="fc-qhead">One-offs in this result — {_safe_text(_oo_period)} '
                        f'{_safe_text(_fy)}</div>', unsafe_allow_html=True)
            _oo_ed = _editor(
                _oo_base, key=_oo_key, hide_index=True, **_BLANK_KW, num_rows="dynamic",
                use_container_width=True, column_order=["line", "amount_bn", "note"],
                column_config={
                    "line": st.column_config.SelectboxColumn(
                        "Where it lands", options=list(OO.LINE_LABEL.values()), required=True,
                        default=OO.LINE_LABEL["operating"],
                        help="In OP: taken out of OP and every line below. Below OP: OP is "
                             "left alone and only the lines below are adjusted."),
                    "amount_bn": st.column_config.NumberColumn(
                        "Impact ¥bn (− = loss)", format="%.2f",
                        help="The pre-tax effect on profit: a loss negative, a gain positive."),
                    "note": st.column_config.TextColumn(
                        "Note (shown on hover)", width="large",
                        help="What it is — e.g. 'GaN writedown'. Shown in the bubble on the "
                             "One-off adj. line."),
                })
            _oo_new = _oo_entries(_oo_ed)

            # The headline for the save message, from the grid as it came back.
            _summary_bits = []
            for _r in _ed:
                _o = _readout(_r, _oo_new)
                if not _o or _o["m"] != "operating_profit":
                    continue
                if _o["vs"]:
                    _summary_bits.append(f"OP {_o['vs'][0]} the street ({_o['vs'][1] * 100:+.1f}%)")
                if _o["adj_vs"]:
                    _summary_bits.append(f"adjusted for one-offs, OP {_o['adj_vs'][0]} "
                                         f"({_o['adj_vs'][1] * 100:+.1f}%)")
                if _o["prog"] is not None:
                    _summary_bits.append(f"OP progress {_o['prog'] * 100:.0f}%")

            # 2 · Guidance
            st.markdown(f'<div class="fc-qhead">2 · Full-year guidance — {_safe_text(_gfy)}'
                        + (' (next year, first given with this result)' if _n == 4 else '')
                        + '</div>', unsafe_allow_html=True)
            _g_rows_def = [r for r in _fc_rows(_profile, with_ratios=False) if r[0] in RD.GUIDE_LINES]
            _g_lbl_to_m = {lbl: m for m, lbl, *_ in _g_rows_def}
            # The street's full-year number for the same year, as it stood the
            # day before — what a raise or cut is judged against.
            _g_cons, _flag_cons = {}, False
            for _m, _lbl, *_ in _g_rows_def:
                _cv, _f4 = _going_in(_m, _gfy, "consensus")
                _g_cons[_m] = _cv
                _flag_cons = _flag_cons or _f4
            _g_grid = [{"metric": _lbl,
                        "previous": (None if _get(_m, _gfy, "company") is None
                                     else _get(_m, _gfy, "company") / _unit(_m)),
                        "consensus": (None if _g_cons[_m] is None
                                      else _g_cons[_m] / _unit(_m)),
                        "new": None} for _m, _lbl, *_ in _g_rows_def]
            _g_key = f"rd_guide_{_rcode}_{_vkey}"

            def _g_read(_r: dict):
                """(change vs current guidance, vs consensus, compared on new?) for
                one guidance line as typed. Against consensus it is the new
                number where one is typed, else the current one — so the gap
                going in shows too."""
                _new, _prev = _r.get("new"), _r.get("previous")
                _c = (_chg(float(_new), float(_prev))
                      if _new is not None and _prev is not None else None)
                _is_new = _new is not None
                _vc = RD.vs_consensus(_new if _is_new else _prev, _r.get("consensus"))
                return _c, _vc, _is_new

            _g_show = []
            for _b, _r in zip(_g_grid, _pending(_g_grid, _g_key)):
                _c, _vc, _is_new = _g_read(_r)
                _g_show.append({**_b, "chg": _pct_txt(_c) if _c else "—",
                                "vs_cons": _vs_txt(_vc),
                                "g_read": ("—" if not _vc else
                                           f"{_vc[0].capitalize()} — {'new' if _is_new else 'current'}")})
            _g_ed = _records(_editor(
                _styled(_g_show, ("previous", "consensus", "new"), ("chg", "vs_cons", "g_read")),
                key=_g_key, hide_index=True, **_BLANK_KW, use_container_width=True, num_rows="fixed",
                column_order=["metric", "previous", "consensus", "new", "chg", "vs_cons", "g_read"],
                column_config={
                    "metric": st.column_config.TextColumn("Line", disabled=True),
                    "previous": st.column_config.NumberColumn("Current guidance", disabled=True,
                                                              format="%.2f"),
                    "consensus": st.column_config.NumberColumn(
                        f"Street consensus {_gfy}", format="%.2f",
                        help="The street's full-year estimate going in (as it stood the day "
                             "before). Type or correct it here; it is saved dated the day "
                             "before the result."),
                    "new": st.column_config.NumberColumn(
                        "New guidance", format="%.2f",
                        help="Only if it changed. DPS is the annual dividend per share; a "
                             "change here is also logged as a dividend event."),
                    "chg": st.column_config.TextColumn(
                        "Change", disabled=True, help="New guidance against current guidance."),
                    "vs_cons": st.column_config.TextColumn(
                        "vs consensus", disabled=True,
                        help="New guidance where typed, else current guidance, against the "
                             "street's full-year number going in."),
                    "g_read": st.column_config.TextColumn(
                        "Read", disabled=True,
                        help=f"Above / in line / below consensus — in line is within "
                             f"±{RD.INLINE_BAND * 100:.0f}%. 'new' or 'current' says which "
                             "guidance was compared."),
                }))
            _g_moves, _g_vs = [], {}
            for _r in _g_ed:
                if not _g_lbl_to_m.get(_r.get("metric")):
                    continue
                _c, _vc, _is_new = _g_read(_r)
                if _c:
                    _g_moves.append((_r["metric"], _c))
                if _vc and _is_new:
                    _g_vs[_r["metric"]] = _vc
            if _flag_cons:
                st.markdown('<div class="fc-note">Some consensus figures come from the panel as '
                            'it is now — the log has no earlier value for them yet.</div>',
                            unsafe_allow_html=True)

            # 3 · Buyback
            st.markdown('<div class="fc-qhead">3 · Buyback</div>', unsafe_allow_html=True)
            _sugg = CE.suggestions(_tdnet_idx.get(_rcode, []), _rcode, _events)
            if _sugg:
                st.markdown('<div class="fc-note">TDnet notices not yet logged: ' + " · ".join(
                    f'{_safe_text(s["date"])} <b>{_safe_text(s["type"])}</b> — '
                    f'<a href="{_safe_text(s["url"])}" target="_blank">'
                    f'{_safe_text((s["title_en"] or s["title"])[:70])}</a>' for s in _sugg[:4])
                    + '</div>', unsafe_allow_html=True)
            _bb = st.checkbox("A buyback was announced with these results",
                              key=f"rd_bb_{_rcode}_{_vkey}")
            _buyback = None
            if _bb:
                _b1, _b2, _b3, _b4 = st.columns([1, 1, 1, 2])
                with _b1:
                    _amt = st.number_input("Up to ¥bn", min_value=0.0, step=10.0,
                                           key=f"rd_bb_amt_{_rcode}_{_vkey}")
                with _b2:
                    _shm = st.number_input("Up to m shares", min_value=0.0, step=1.0,
                                           key=f"rd_bb_sh_{_rcode}_{_vkey}")
                with _b3:
                    _until = st.date_input("Until", value=None, key=f"rd_bb_until_{_rcode}_{_vkey}")
                with _b4:
                    _bnote = st.text_input("Note", key=f"rd_bb_note_{_rcode}_{_vkey}",
                                           placeholder="e.g. ToSTNeT-3, to be cancelled")
                _so, _tr = _shares_now(_fc_map, _fundrow)
                _pct = CE.pct_of_shares(_shm * 1e6 if _shm else None, _so, _tr)
                if _pct:
                    st.markdown(f'<div class="fc-note">{_pct * 100:.2f}% of shares in issue '
                                f'excluding treasury stock.</div>', unsafe_allow_html=True)
                _att = [s for s in _sugg if s["type"] == "Buyback announced"]
                _buyback = {"amount_bn": _amt or None, "shares_m": _shm or None,
                            "until": _until.isoformat() if _until else "", "note": _bnote,
                            "tdnet_title": _att[0]["title"] if _att else ""}

            if not st.button("💾 Save results", key=f"rd_save_{_rcode}_{_vkey}",
                             type="primary"):
                return
            _so, _tr = _shares_now(_fc_map, _fundrow)
            _entries, _new_events, _ = RD.plan(
                _rcode, _fy, _period, _single,
                {_lbl_to_m[r["metric"]]: r.get("reported") for r in _ed if r["metric"] in _lbl_to_m},
                {_g_lbl_to_m[r["metric"]]: r.get("new") for r in _g_ed if r["metric"] in _g_lbl_to_m},
                _fc_map, _date, _source, _buyback, _events, _so, _tr)
            # Typed-over going-in figures, dated the day before the result.
            _gi_shown = {_lbl_to_m[r["metric"]]: {c: r.get(c) for c in RD.GOING_IN}
                         for r in _grid if r["metric"] in _lbl_to_m}
            _gi_typed = {_lbl_to_m[r["metric"]]: {c: r.get(c) for c in RD.GOING_IN if c in r}
                         for r in _ed if r["metric"] in _lbl_to_m}
            _gi_entries, _gi_log = RD.plan_going_in(
                _fy, _period, _gi_typed, _gi_shown,
                {_g_lbl_to_m[r["metric"]]: r.get("new") for r in _g_ed if r["metric"] in _g_lbl_to_m},
                _date, _source)
            for _k, _v in _gi_entries.items():
                _entries.setdefault(_k, _v)
            _gc_entries = RD.plan_fy_consensus(
                _gfy, {_g_lbl_to_m[r["metric"]]: r.get("consensus") for r in _g_ed
                       if r["metric"] in _g_lbl_to_m},
                {_g_lbl_to_m[r["metric"]]: r.get("consensus") for r in _g_grid
                 if r["metric"] in _g_lbl_to_m},
                _date, _source)
            for _k, _v in _gc_entries.items():
                _entries.setdefault(_k, _v)
            # One-offs typed for this period replace what was logged for it.
            _oo_save, _pool = [], list(_oo_all)
            for _e in _oo_new:
                _e = dict(_e, date=_date, source=fund.typed_source(_source))
                _e["id"] = _e.get("id") or CE.new_id(_rcode, _date, "one-off", _pool)
                _pool.append(_e)
                _oo_save.append(_e)
            _oo_kept = {e["id"] for e in _oo_save}
            _oo_drop = [e["id"] for e in _oo_here if e.get("id") not in _oo_kept]
            def _sig(e):
                return (e.get("item") or "", e.get("note") or "", e.get("line"),
                        round(float(e.get("amount_jpy") or 0)),
                        None if e.get("np_amount_jpy") in (None, "") else round(float(e["np_amount_jpy"])))
            _oo_changed = bool(_oo_drop) or ({_sig(e) for e in _oo_save} != {_sig(e) for e in _oo_here})
            if _gi_log:
                _log_add(_rcode, _gi_log)
                EL.append_via_github(_ec_repo, _gh_token, _rcode, _gi_log)
            if not _entries and not _new_events and not _oo_changed and not _gi_log:
                st.session_state.research_flash = ("info", "Nothing new to save.")
                st.rerun()
            if _oo_changed:
                st.session_state.one_offs_map = CE.apply(
                    st.session_state.get("one_offs_map") or {}, _rcode, _oo_save, _oo_drop)
                _ok3, _m3 = OO.save_via_github(_ec_repo, _gh_token, _rcode, _oo_save, _oo_drop)
            _msgs = []
            if _entries:
                st.session_state.consensus_manual_map.setdefault(_rcode, {}).update(
                    {k: dict(v) for k, v in _entries.items()})
                _log_add(_rcode, EL.rows_from_manual(_entries, now_local().date().isoformat()))
                _ok, _m1 = fund.save_manual_overrides(_ec_repo, _gh_token, _rcode, _entries)
                _msgs.append(_m1 if _ok else f"Figures applied for this session, not saved: {_m1}")
            if _new_events:
                _ok2, _m2 = _save_events(_rcode, _new_events)
                _msgs.append(_m2 if _ok2 else f"Events kept for this session, not saved: {_m2}")
            if _oo_changed:
                _msgs.append(f"One-offs: {_m3}" if _ok3
                             else f"One-offs kept for this session, not saved: {_m3}")
            _lead = ("; ".join(_summary_bits) + ". ") if _summary_bits else ""
            _lead += "".join(f"{_l} guidance {'raised' if _c > 0 else 'cut'} "
                             f"{abs(_c) * 100:.1f}%"
                             + (f" ({_g_vs[_l][0]} consensus, {_g_vs[_l][1] * 100:+.1f}%)"
                                if _l in _g_vs else "") + ". " for _l, _c in _g_moves)
            st.session_state.research_flash = ("success", _lead + " ".join(_msgs))
            st.session_state[f"rd_nonce_{_rcode}"] = _nonce + 1
            st.rerun()

        # ── Results notes ─────────────────────────────────────────────────
        # Your own read of each result: the numbers, and what it says about
        # the quarters ahead. One note per result, kept as a diary.

        def _notes_for(_code: str) -> list:
            if "results_notes_map" not in st.session_state:
                try:
                    st.session_state.results_notes_map = RN.load_from_github(_ec_repo, _gh_token)
                except Exception as _e:
                    print(f"results notes load error: {_e}")
                    st.session_state.results_notes_map = {}
            return st.session_state.results_notes_map.get(_code, [])

        def _note_default(_rcode, _fc_map) -> str:
            """The result a note is most likely about: the next one once its
            date has come, else the last one reported."""
            _get = lambda m, y, b: (_fc_map.get((m, y, b)) or {}).get("value")
            _live, _ = _live_fy(_fc_map)
            _nxt = _next_results(_rcode)
            _today = now_local().date().isoformat()
            _nq = FW.next_quarter(_get, _live, "operating_profit")
            if _nq and _nxt and _nxt <= _today:
                return RN.label(_live, "FY" if _nq["period"] == "4Q" else _nq["period"])
            _lq = FW.last_reported_quarter(_get, _live, "operating_profit")
            if _lq:
                return RN.label(_lq[0], "FY" if _lq[1] == 4 else f"{_lq[1]}Q")
            return RN.label(_live, "1Q")

        def _note_html(_e: dict) -> str:
            return f'<div class="rn-body">{_safe_text(RN.text_of(_e))}</div>'

        def _fc_notes(_rcode, _fc_map):
            _notes = _notes_for(_rcode)
            _live, _ = _live_fy(_fc_map) if _fc_map else (f"FY{now_local().year}", [])
            _opts = RN.options(_live)
            _def = _note_default(_rcode, _fc_map) if _fc_map else _opts[0]
            for _e in _notes:
                _l = RN.label(_e.get("fy", ""), _e.get("period", ""))
                if _l not in _opts:
                    _opts.append(_l)
            if _def not in _opts:
                _opts.insert(0, _def)
            with st.container(key=f"research_notes_{_rcode}"):
                _c1, _c2, _ = st.columns([1.1, 1, 2.4])
                with _c1:
                    _sel = st.selectbox("Result", _opts, index=_opts.index(_def),
                                        key=f"rn_sel_{_rcode}")
                _fy, _per = RN.parse_label(_sel)
                _cur = RN.find(_notes, _fy, _per) or {}
                _nonce = st.session_state.get(f"rn_nonce_{_rcode}", 0)
                _k = f"{_rcode}_{_fy}_{_per}_{_nonce}"
                with _c2:
                    _d = st.date_input(
                        "Reported on",
                        value=(pd.Timestamp(_cur["date"]).date() if _cur.get("date")
                               else now_local().date()),
                        key=f"rn_date_{_k}")
                _txt = st.text_area(
                    "Note — the numbers and what they say about the quarters ahead",
                    value=RN.text_of(_cur), height=170, key=f"rn_txt_{_k}",
                    placeholder="The numbers: beat / miss and why, margins, segments, "
                                "one-offs, cash flow, what surprised you.\n"
                                "Forward-looking: guidance and how conservative it looks, "
                                "what management said about next quarter, what to watch, "
                                "what would change your view.")
                _b1, _b2, _ = st.columns([1, 1, 3.4])
                _save = _b1.button("💾 Save note", key=f"rn_save_{_k}",
                                   use_container_width=True)
                _del = _b2.button("Delete", key=f"rn_del_{_k}", disabled=not _cur,
                                  use_container_width=True)
            if _save or _del:
                _today = now_local().date().isoformat()
                _entry = None if _del else RN.make_entry(
                    _rcode, _fy, _per, _txt, _d.isoformat() if _d else _today, _today)
                _up = [_entry] if _entry else []
                _rm = [] if _entry else [RN.note_id(_rcode, _fy, _per)]
                st.session_state.results_notes_map = RN.apply(
                    st.session_state.get("results_notes_map") or {}, _rcode, _up, _rm)
                _ok, _msg = RN.save_via_github(_ec_repo, _gh_token, _rcode, _up, _rm)
                st.session_state.research_flash = (
                    "success" if _ok else "warning",
                    (f"Note {'saved' if _entry else 'deleted'} for {_sel}." if _ok
                     else f"Note not saved to GitHub — {_msg}"))
                st.session_state[f"rn_nonce_{_rcode}"] = _nonce + 1
                st.rerun()

            _others = [e for e in _notes
                       if (e.get("fy"), e.get("period")) != (_fy, _per)]
            if _others:
                st.markdown(
                    '<div class="fc-qhead">Earlier notes</div><div class="rn-list">' + "".join(
                        f'<details class="rn-item"><summary><b>'
                        f'{_safe_text(RN.label(e.get("fy", ""), e.get("period", "")))}</b> '
                        f'<span class="rn-date">{_safe_text(e.get("date", ""))}</span> '
                        f'{_safe_text(RN.preview(e))}</summary>{_note_html(e)}</details>'
                        for e in _others) + '</div>', unsafe_allow_html=True)

        # ── Track record ──────────────────────────────────────────────────
        def _fc_history(_rcode, _rname, _fc_map, _profile, _fundrow):
            """What the log says about this company over time: each result
            against what was expected going in, every step its guidance and the
            street's numbers took, and what it has done with its cash."""
            _log = _log_for(_rcode)
            _events = _events_for(_rcode)
            if not _log and not _events:
                st.markdown('<div class="empty-state">Nothing logged for this company yet. The '
                            'next collector run starts its history; results entered on the '
                            '<em>Results day</em> screen are logged as soon as they are saved.'
                            '</div>', unsafe_allow_html=True)
                return

            # 1 · Results against expectations
            _rec = EL.results_record(_log)[:8]
            _oo_c = _one_offs_for(_rcode)

            def _adj_vs(_e, _o):
                """Under the reported beat/miss, the same comparison with logged
                one-offs taken out — a quarter that missed on the reported
                figure can have beaten on what recurs."""
                _fy4 = _e["period"] == "FY"
                _ps = ("1Q", "2Q", "3Q", "4Q") if _fy4 else (_e["period"],)
                _i = OO.impact(_oo_c, "operating_profit", _e["fy"], _ps)
                _base = _o.get("ytd") if _fy4 else _o.get("quarter")
                _st = _o.get("street_fy") if _fy4 else _o.get("street_q")
                if not _i or _base is None or not _st:
                    return ""
                _tip = "\n".join(OO.describe(x) for x in
                                  OO.items_for(_oo_c, "operating_profit", _e["fy"], _ps))
                return (f'<div class="fc-ytd" title="{_safe_text(_tip)}"><small>ADJ</small> '
                        f'{_chip(_chg(_base - _i, _st))}</div>')
            st.markdown('<div class="fc-qhead">Results against expectations</div>',
                        unsafe_allow_html=True)
            if _rec:
                _h = ('<table class="tr-table"><tr><th>Period</th><th>Reported</th>'
                      '<th>Sales (qtr)</th><th>vs street</th><th>OP (qtr)</th><th>vs street</th>'
                      '<th>OP margin</th><th>Progress / vs guide</th>'
                      '<th>OP guidance on the day</th></tr>')
                for _e in _rec:
                    _s = _e["lines"].get("net_sales") or {}
                    _o = _e["lines"].get("operating_profit") or {}
                    _fy4 = _e["period"] == "FY"
                    _marg = (_o.get("quarter") / _s.get("quarter")
                             if (_o.get("quarter") is not None and _s.get("quarter")) else None)
                    _pg = (_chip(_o.get("vs_guide_fy"), _title="Full year vs company guidance "
                                                               "the day before")
                           if _fy4 else ("—" if _o.get("progress") is None
                                         else f'{_o["progress"] * 100:.0f}%'))
                    _gm = _o.get("guide_move")
                    _gtxt = (_chip(_gm) + f' <span class="fc-na">→ {_bn(_o.get("guide_after"))}</span>'
                             if _gm is not None else
                             (f'new {_bn(_o.get("guide_after"))}' if (_fy4 and _o.get("guide_after"))
                              else '<span class="fc-na">unchanged</span>'))
                    _has_oo = any(o.get("fy") == _e["fy"] and (_e["period"] == "FY"
                                                               or o.get("period") == _e["period"])
                                  for o in _one_offs_for(_rcode))
                    _h += (f'<tr><td><b>{_safe_text(_e["period"])}</b> {_safe_text(_e["fy"])}'
                           + (' <span class="fv-oo" title="One-off logged for this period — see '
                              'One-offs &amp; anomalies">⚑</span>' if _has_oo else '')
                           + '</td>'
                           f'<td>{_safe_text(_e["date"])}</td>'
                           f'<td>{_bn(_s.get("quarter"))}</td>'
                           f'<td>{_chip(_s.get("vs_street_fy") if _fy4 else _s.get("vs_street_q"))}</td>'
                           f'<td>{_bn(_o.get("quarter"))}</td>'
                           f'<td>{_chip(_o.get("vs_street_fy") if _fy4 else _o.get("vs_street_q"))}'
                           + _adj_vs(_e, _o) + '</td>'
                           f'<td>{"—" if _marg is None else f"{_marg * 100:.1f}%"}</td>'
                           f'<td>{_pg}</td><td>{_gtxt}</td></tr>')
                st.markdown(_h + '</table><div class="fc-legend"><span>¥bn. "vs street" is '
                            'against the estimate logged the day before: a typed quarterly '
                            'estimate for a quarter, the full-year consensus for a full year. '
                            'A dash means none was logged in time.</span></div>',
                            unsafe_allow_html=True)
            else:
                st.markdown('<div class="fc-note">No reported periods in the log yet — they '
                            'arrive from the filings on the next collector run.</div>',
                            unsafe_allow_html=True)

            # 2 · Revisions
            st.markdown('<div class="fc-qhead">Guidance and street revisions</div>',
                        unsafe_allow_html=True)
            _opts = {lbl: m for m, lbl, *_ in _fc_rows(_profile, with_ratios=False)}
            _sel = st.columns([1, 3])[0].selectbox(
                "Line", list(_opts), key=f"tr_metric_{_rcode}",
                index=min(1, len(_opts) - 1), label_visibility="collapsed")
            _m = _opts[_sel]

            def _steps_html(_steps):
                _out = []
                for _d, _v, _c in _steps:
                    _out.append(f'{_bn(_v, _m)} <span class="fc-na">({_safe_text(_d[2:])})</span>'
                                + ('' if _c is None else ' ' + _chip(_c)))
                return ' → '.join(_out)

            _g = EL.revisions(_log, _m, "company")
            _s = EL.revisions(_log, _m, "consensus")
            # The street's quarter estimates, per quarter, each with its steps.
            _sq = {_n: EL.revisions(_log, _m, f"consensus_q{_n}") for _n in (1, 2, 3, 4)}
            _fys = sorted(set(_g) | set(_s) | {y for v in _sq.values() for y in v},
                          reverse=True)[:4]

            def _q_html(_y):
                return "<br>".join(f'<b>{_n}Q</b> {_steps_html(_sq[_n][_y])}'
                                   for _n in (1, 2, 3, 4) if _sq[_n].get(_y))

            if _fys:
                _h = ('<table class="tr-table tr-steps"><tr><th>FY</th><th>Company guidance</th>'
                      '<th>Street (full year)</th><th>Street (quarter)</th></tr>')
                for _y in _fys:
                    _h += (f'<tr><td><b>{_safe_text(_y)}</b></td>'
                           f'<td>{_steps_html(_g.get(_y, [])) or "—"}</td>'
                           f'<td>{_steps_html(_s.get(_y, [])) or "—"}</td>'
                           f'<td>{_q_html(_y) or "—"}</td></tr>')
                st.markdown(_h + '</table>', unsafe_allow_html=True)
            else:
                st.markdown('<div class="fc-note">No guidance or street figures logged for this '
                            'line.</div>', unsafe_allow_html=True)

            # 3 · Capital returns
            st.markdown('<div class="fc-qhead">Capital returns</div>', unsafe_allow_html=True)
            _reads = []
            for _d, _y, _old, _new, _c in EL.dividend_changes(_log)[:4]:
                _reads.append(f'<span class="fc-read"><b>DPS {_safe_text(_y)}</b> '
                              f'{_old:g} → {_new:g} {_chip(_c)} on {_safe_text(_d)}</span>')
            _trend = CE.share_count_trend(_log)
            if len(_trend) >= 2:
                (_d0, _s0, _t0), (_d1, _s1, _t1) = _trend[0], _trend[-1]
                _out0 = _s0 - (_t0 or 0)
                _out1 = _s1 - (_t1 or 0)
                _reads.append(
                    f'<span class="fc-read"><b>Shares outstanding</b> (ex-treasury) '
                    f'{_out1 / 1e6:,.0f}m, {_chip(_chg(_out1, _out0))} since {_safe_text(_d0)} · '
                    f'issued {_chip(_chg(_s1, _s0))}'
                    + (f' · treasury {(_t1 or 0) / 1e6:,.0f}m' if _t1 is not None else '')
                    + ' <em>— a fall in issued shares means cancelled; a fall only ex-treasury '
                      'means bought and held</em></span>')
            if _reads:
                st.markdown(_chipify(_reads),
                            unsafe_allow_html=True)
            if _events:
                _h = ('<table class="tr-table"><tr><th>Date</th><th>Event</th><th>Size</th>'
                      '<th>% of shares</th><th>Until</th><th>Note</th>'
                      '<th>Shares out since</th></tr>')
                for _e in _events[:12]:
                    _size = " · ".join(x for x in (
                        f'¥{_e["amount_jpy"] / 1e9:,.1f}bn' if _e.get("amount_jpy") else "",
                        f'{_e["shares"] / 1e6:,.1f}m sh' if _e.get("shares") else "",
                        (f'DPS {_e["dps_old"]:g} → {_e["dps_new"]:g}'
                         if _e.get("dps_new") is not None and _e.get("dps_old") is not None else ""),
                        (f'bought ¥{_e["cum_amount_jpy"] / 1e9:,.1f}bn so far'
                         if _e.get("cum_amount_jpy") else ""),
                        (f'{_e["cum_shares"] / 1e6:,.1f}m sh so far'
                         if _e.get("cum_shares") and not _e.get("cum_amount_jpy") else ""))
                        if x) or "—"
                    # Progress as a share of the authorisation it belongs to.
                    if _e.get("type") == "Buyback progress":
                        _auth = next((a for a in _events if a.get("type") == "Buyback announced"
                                      and a.get("date", "") <= _e.get("date", "")), None)
                        if _auth and _auth.get("amount_jpy") and _e.get("cum_amount_jpy"):
                            _size += f' ({_e["cum_amount_jpy"] / _auth["amount_jpy"] * 100:.0f}% done)'
                    # What the share count did after the announcement.
                    _before = [t for t in _trend if t[0] <= _e.get("date", "")]
                    _after = _trend[-1] if _trend else None
                    _since = "—"
                    if _before and _after and _after[0] > _before[-1][0]:
                        _b = _before[-1][1] - (_before[-1][2] or 0)
                        _a = _after[1] - (_after[2] or 0)
                        _since = _chip(_chg(_a, _b), 2)
                    _pcts = (f'{_e["pct_shares"] * 100:.2f}%' if _e.get("pct_shares") else "—")
                    _h += (f'<tr><td>{_safe_text(_e.get("date", ""))}</td>'
                           f'<td><b>{_safe_text(_e.get("type", ""))}</b></td><td>{_size}</td>'
                           f'<td>{_pcts}</td>'
                           f'<td>{_safe_text(_e.get("until", "") or "—")}</td>'
                           f'<td>{_safe_text(_e.get("note", ""))}</td><td>{_since}</td></tr>')
                st.markdown(_h + '</table>', unsafe_allow_html=True)

            # 4 · Log or correct an event by hand
            with st.expander("Log or correct a capital-return event"):
                _fc_events_editor(_rcode, _fc_map, _fundrow)

        def _fc_events_editor(_rcode, _fc_map, _fundrow):
            _events = _events_for(_rcode)
            _sugg = CE.suggestions(_tdnet_idx.get(_rcode, []), _rcode, _events)
            if _sugg:
                st.markdown('<div class="fc-note"><b>From TDnet, not yet logged</b> — 📄 Read '
                            'fills in the size or the progress from the notice; or fill the row '
                            'added below by hand.</div>', unsafe_allow_html=True)
                for _i, _sg in enumerate(_sugg[:6]):
                    _k1, _k2 = st.columns([5, 1])
                    with _k1:
                        st.markdown(f'<div class="fc-note">{_safe_text(_sg["date"])} '
                                    f'<b>{_safe_text(_sg["type"])}</b> — '
                                    f'<a href="{_safe_text(_sg["url"])}" target="_blank">'
                                    f'{_safe_text((_sg["title_en"] or _sg["title"])[:80])}</a></div>',
                                    unsafe_allow_html=True)
                    with _k2:
                        _rd = _read_notice_ui(_rcode, _sg, f"ce_{_rcode}_{_i}")
                    if _rd:
                        _ev = NR.to_event(_rd, _rcode, _sg["date"], _sg["title"], _events)
                        if not _ev:
                            st.markdown('<div class="fc-note">Not a buyback notice by its '
                                        'content.</div>', unsafe_allow_html=True)
                            continue
                        _bb = _rd.get("buyback") or {}
                        _bits = [x for x in (
                            f'authorised ¥{_bb["authorised_amount_jpy"] / 1e9:,.1f}bn'
                            if _bb.get("authorised_amount_jpy") else "",
                            f'{_bb["authorised_shares"] / 1e6:,.1f}m shares'
                            if _bb.get("authorised_shares") else "",
                            f'to {_bb["period_end"]}' if _bb.get("period_end") else "",
                            f'bought so far ¥{_bb["cumulative_amount_jpy"] / 1e9:,.1f}bn'
                            if _bb.get("cumulative_amount_jpy") else "",
                            f'{_bb["cumulative_shares"] / 1e6:,.2f}m shares'
                            if _bb.get("cumulative_shares") else "",
                            f'as of {_bb["as_of"]}' if _bb.get("as_of") else "") if x]
                        st.markdown(f'<div class="fc-note">Read as <b>{_safe_text(_ev["type"])}</b>: '
                                    f'{_safe_text(", ".join(_bits) or "no figures stated")}</div>',
                                    unsafe_allow_html=True)
                        if st.button("Add to the log", key=f"ce_add_{_rcode}_{_i}"):
                            _so, _tr = _shares_now(_fc_map, _fundrow)
                            if _ev.get("shares"):
                                _ev["pct_shares"] = CE.pct_of_shares(_ev["shares"], _so, _tr)
                            _ok, _msg = _save_events(_rcode, [_ev])
                            st.session_state.research_flash = ("success" if _ok else "warning", _msg)
                            st.rerun()
            _so, _tr = _shares_now(_fc_map, _fundrow)
            _rows = [{"id": _e.get("id"), "date": _e.get("date"), "type": _e.get("type"),
                      "amount_bn": (_e.get("amount_jpy") or 0) / 1e9 or None,
                      "shares_m": (_e.get("shares") or 0) / 1e6 or None,
                      "dps_old": _e.get("dps_old"), "dps_new": _e.get("dps_new"),
                      "until": _e.get("until") or None, "note": _e.get("note") or "",
                      "source": fund.source_label(_e.get("source", "")) or None,
                      "tdnet_title": _e.get("tdnet_title") or ""} for _e in _events]
            _rows += [{"id": None, "date": s["date"], "type": s["type"], "amount_bn": None,
                       "shares_m": None, "dps_old": None, "dps_new": None, "until": None,
                       "note": "", "source": "Company data", "tdnet_title": s["title"]}
                      for s in _sugg]
            _nonce = st.session_state.get(f"ce_nonce_{_rcode}", 0)
            _ed = _editor(
                _editor_rows(_rows, ["id", "date", "type", "amount_bn", "shares_m", "dps_old", "dps_new",
                              "until", "note", "source", "tdnet_title"]),
                key=f"ce_{_rcode}_{_nonce}", hide_index=True, num_rows="dynamic",
                use_container_width=True,
                column_order=["date", "type", "amount_bn", "shares_m", "dps_old", "dps_new",
                              "until", "note", "source"],
                column_config={
                    "date": st.column_config.TextColumn("Date", help="YYYY-MM-DD, announced",
                                                        required=True),
                    "type": st.column_config.SelectboxColumn("Event", options=list(CE.EVENT_TYPES),
                                                             required=True),
                    "amount_bn": st.column_config.NumberColumn("¥bn", format="%.1f"),
                    "shares_m": st.column_config.NumberColumn("m shares", format="%.2f"),
                    "dps_old": st.column_config.NumberColumn("DPS was", format="%.1f"),
                    "dps_new": st.column_config.NumberColumn("DPS now", format="%.1f"),
                    "until": st.column_config.TextColumn("Until"),
                    "note": st.column_config.TextColumn("Note"),
                    "source": st.column_config.SelectboxColumn(
                        "Source", options=list(fund.SOURCE_CHOICES)),
                })
            if not st.button("💾 Save events", key=f"ce_save_{_rcode}_{_nonce}"):
                return
            _today = now_local().date().isoformat()
            _upsert, _seen = [], set()
            _pool = list(_events)
            for _r in _records(_ed):
                if not _r.get("date") or not _r.get("type"):
                    continue
                _ev = {"date": str(_r["date"])[:10], "type": _r["type"],
                       "amount_jpy": (_r.get("amount_bn") or 0) * 1e9 or None,
                       "shares": (_r.get("shares_m") or 0) * 1e6 or None,
                       "pct_shares": CE.pct_of_shares((_r.get("shares_m") or 0) * 1e6 or None,
                                                      _so, _tr),
                       "dps_old": _r.get("dps_old"), "dps_new": _r.get("dps_new"),
                       "until": _r.get("until") or "", "note": _r.get("note") or "",
                       "source": fund.typed_source(_r.get("source")),
                       "tdnet_title": _r.get("tdnet_title") or "", "logged_at": _today}
                _ev["id"] = _r.get("id") or CE.new_id(_rcode, _ev["date"], _ev["type"], _pool)
                _pool.append(_ev)
                _seen.add(_ev["id"])
                _upsert.append(_ev)
            _remove = [e["id"] for e in _events if e.get("id") not in _seen]
            _ok, _msg = _save_events(_rcode, _upsert, _remove)
            st.session_state.research_flash = ("success" if _ok else "warning", _msg)
            st.session_state[f"ce_nonce_{_rcode}"] = _nonce + 1
            st.rerun()

        # ── Forward view: summary card, flags, charts ─────────────────────
        # The top of the forecast panel answers the forward questions first —
        # what is the next result up against, where does the year stand
        # against guidance and the street, what is the stock paying for it —
        # and raises the flags that change how to read those numbers. The
        # detail they are drawn from stays in the table and sections below.

        def _price_history_for(_code: str) -> list:
            """[(date, close)] weekly, from data/price_history.csv (shared)."""
            def _load():
                _st, _txt = gh_read.raw_get(_ec_repo, "data/price_history.csv", _gh_token)
                _out = {}
                if _st == 200 and _txt:
                    import csv as _csv
                    import io as _io
                    for _r in _csv.DictReader(_io.StringIO(_txt)):
                        try:
                            _out.setdefault(_r["code"], []).append((_r["date"], float(_r["close"])))
                        except (KeyError, ValueError):
                            continue
                return _out
            if "price_history_map" not in st.session_state:
                try:
                    st.session_state.price_history_map = _shared("price_history_map", _load) or {}
                except Exception as _e:
                    print(f"price history load error: {_e}")
                    st.session_state.price_history_map = {}
            return st.session_state.price_history_map.get(_code, [])

        def _one_offs_for(_code: str) -> list:
            if "one_offs_map" not in st.session_state:
                try:
                    st.session_state.one_offs_map = OO.load_from_github(_ec_repo, _gh_token)
                except Exception as _e:
                    print(f"one-offs load error: {_e}")
                    st.session_state.one_offs_map = {}
            return st.session_state.one_offs_map.get(_code, [])

        def _main_metric(_get, _years) -> str:
            """The profit line the summary and charts are drawn on: operating
            profit where the issuer files it, else the first one it does."""
            for _m in ("operating_profit", "ordinary_profit", "net_profit"):
                if any(_get(_m, _y, _b) is not None for _y in _years
                       for _b in ("actual", "company", "ytd_1q")):
                    return _m
            return "operating_profit"

        def _progress_usual(_get, _m, _fy, _n, _years):
            """(this year's progress at quarter n, the median of prior years')
            from the panel's own map — so it works before the log has history."""
            _g = _get(_m, _fy, "company")
            _ytd = (fund.quarter_breakdown(_get, _m, _fy).get(fund.YTD_PERIODS[_n - 1])
                    or (None, ""))
            _this = (_ytd[0] / _g) if (_g and _ytd[0] is not None
                                       and _ytd[1] in ("actual", "derived")) else None
            _pri = []
            for _y in _years:
                if _y >= _fy:
                    continue
                _a = _get(_m, _y, "actual")
                _p = (fund.quarter_breakdown(_get, _m, _y).get(fund.YTD_PERIODS[_n - 1]) or (None,))[0]
                # Skip a year whose later quarters lost money: its "progress"
                # runs past 100% and is no guide to the usual pace.
                if _a and _a > 0 and _p is not None and 0 < _p / _a <= 1:
                    _pri.append(_p / _a)
            _pri.sort()
            return _this, (_pri[len(_pri) // 2] if _pri else None)

        def _ordinal(_n: int) -> str:
            return f"{_n}{'th' if 10 <= _n % 100 <= 20 else {1: 'st', 2: 'nd', 3: 'rd'}.get(_n % 10, 'th')}"

        def _fv_col(_items: list) -> str:
            """A forward-view column: the label and headline figure as they
            are, and every line under them as one bulleted list."""
            _head = [i for i in _items if not i.startswith("<li")]
            _li = [i for i in _items if i.startswith("<li")]
            return "".join(_head) + (f'<ul class="fv-ul">{"".join(_li)}</ul>' if _li else "")

        def _flag_html(_f: dict) -> str:
            _icon = {"good": "▲", "bad": "▼", "warn": "⚑", "info": "●"}.get(_f.get("tone"), "●")
            return (f'<details class="fv-flag fv-{_safe_text(_f.get("tone", "info"))}">'
                    f'<summary>{_icon} {_safe_text(_f.get("title", ""))}</summary>'
                    f'<div>{_f.get("detail_html") or _safe_text(_f.get("detail", ""))}</div></details>')

        # ── Balance sheet & cash flow ─────────────────────────────────────
        # Net cash against equity and market cap, operating cash flow less
        # capex, and ROE on average shareholders' equity. See financials.py
        # for where each number comes from and what it is not.

        def _fin_for(_rcode, _fc_map, _vi, _fundrow):
            """(summary, typed, hist, latest) with typed values applied."""
            if "fin_history_map" not in st.session_state:
                try:
                    st.session_state.fin_history_map = _shared(
                        "fin_history_map",
                        lambda: FIN.load_from_github(_ec_repo, _gh_token)) or {}
                except Exception as _e:
                    print(f"financials history load error: {_e}")
                    st.session_state.fin_history_map = {}
            _hist = dict(st.session_state.fin_history_map.get(_rcode, {}))
            # Until the collector has written a history for this company, the
            # snapshot still holds the cash flow of the filing it was taken
            # from — a full-year tanshin's is that year's, a 2Q one's is H1.
            _dt = str(_fundrow.get("doc_type") or "")
            _fe = str(_fundrow.get("fy_end") or "")
            if not _hist and _fundrow.get("cfo") is not None and _fe[:4].isdigit():
                if _dt.startswith("FY"):
                    _hist[(f"FY{int(_fe[:4]) - 1}", "FY")] = {
                        "cfo": _fundrow.get("cfo"), "cash": _fundrow.get("cash"),
                        "sh_equity": FIN.latest_balance(_fundrow).get("sh_equity"),
                        "sources": "cfo=jquants:CFO;cash=jquants:CashEq"}
                elif _dt.startswith("2Q"):
                    _hist[(f"FY{_fe[:4]}", "H1")] = {"cfo": _fundrow.get("cfo"),
                                                    "sources": "cfo=jquants:CFO"}
            _manual = (st.session_state.get("consensus_manual_map") or {}).get(_rcode, {})
            _hist, _latest, _typed = FIN.apply_manual(_hist, FIN.latest_balance(_fundrow), _manual)

            def _by_fy(_m):
                return {k[1]: (e or {}).get("value") for k, e in _fc_map.items()
                        if len(k) == 3 and k[0] == _m and k[2] == "actual"}
            _sum = FIN.summary(_hist, _latest, _vi.get("mcap"),
                               _by_fy("net_profit"), _by_fy("net_sales"))
            return _sum, _typed, _hist, _latest

        def _fin_headline(_s, _vals) -> str:
            """One line for the forward card: net cash and FCF yield."""
            _bits = []
            if _s.get("net_cash") is not None:
                _nc = _s["net_cash"]
                _bits.append(f'{"Net cash" if _nc >= 0 else "Net debt"} '
                             f'¥{abs(_nc) / 1e9:,.1f}bn'
                             + (f' ({abs(_s["nc_to_mcap"]) * 100:.0f}% of mkt cap)'
                                if _s.get("nc_to_mcap") is not None else ''))
            if _s.get("fcf_yield") is not None:
                _bits.append(f'FCF yield {_s["fcf_yield"] * 100:.1f}%')
            _roe = next((y["roe"] for y in reversed(_s.get("years") or []) if y.get("roe")), None)
            if _roe is not None:
                _bits.append(f'ROE {_roe * 100:.0f}%')
            elif _vals.get("roe_fy1_company") is not None:
                _bits.append(f'ROE fwd {_vals["roe_fy1_company"] * 100:.0f}%')
            return " · ".join(_bits)

        def _fc_balance(_rcode, _fc_map, _vi, _fundrow):
            """The balance-sheet and cash-flow table: up to four full years,
            the newest first half, and the latest balance sheet."""
            if _vi.get("profile") in fund.NO_ENTERPRISE_VALUE:
                return
            _s, _typed, _hist, _latest = _fin_for(_rcode, _fc_map, _vi, _fundrow)
            _yrs = _s["years"]
            _h1 = _s.get("h1")
            _cols = ([("FY", y["fy"]) for y in _yrs]
                     + ([("H1", _h1["fy"])] if _h1 else []) + [("L", "latest")])

            def _src(_fy, _per, _f):
                if (_fy, _per, _f) in _typed:
                    return ("T", "typed by you")
                _row = _hist.get((_fy, _per)) or {}
                _m = dict(p.split("=", 1) for p in str(_row.get("sources") or "").split(";") if "=" in p)
                _v = _m.get(_f, "")
                if _v.startswith("yfinance"):
                    return ("Y", "Yahoo Finance — secondary source")
                return ("", "")

            def _cell(_v, _kind="bn", _mark=("", "")):
                if _v is None:
                    return '<td class="fc-na">—</td>'
                if _kind == "pct":
                    _t = f"{_v * 100:,.0f}%" if abs(_v) >= 0.1 else f"{_v * 100:,.1f}%"
                elif _kind == "x":
                    _t = f"{_v:,.1f}×"
                else:
                    _t = f"{_v / 1e9:,.1f}"
                _neg = ' class="fc-neg"' if (_kind != "x" and _v < 0) else ''
                _sup = (f'<sup class="bs-src bs-{_mark[0].lower()}" title="{_mark[1]}">{_mark[0]}</sup>'
                        if _mark[0] else '')
                return f'<td{_neg}>{_t}{_sup}</td>'

            _yr = {y["fy"]: y for y in _yrs}

            def _val(_c, _f):
                _per, _fy = _c
                if _per == "L":
                    return {"cash": _s["cash"], "debt": _s["debt"], "net_cash": _s["net_cash"],
                            "sh_equity": _s["sh_equity"], "nc_to_equity": _s["nc_to_equity"],
                            "nc_to_mcap": _s["nc_to_mcap"],
                            "roe": _vi["vals"].get("roe_fy1_company")}.get(_f)
                if _per == "H1":
                    return _h1.get(_f)  # balances at the half-year end, flows for six months
                _y = _yr.get(_fy) or {}
                if _f == "nc_to_equity":
                    return (_y["net_cash"] / _y["sh_equity"]
                            if _y.get("net_cash") is not None and _y.get("sh_equity") else None)
                return _y.get(_f)

            def _mark(_c, _f):
                _per, _fy = _c
                if _per == "L" and _f == "roe":
                    return ("F", "forward: guidance EPS ÷ book value per share")
                if _f not in FIN.FIELDS:
                    return ("", "")
                if _per == "L":
                    return (("T", "typed by you") if ("latest", "", _f) in _typed
                            else ("Y", "Yahoo Finance — secondary source") if _f == "debt"
                            else ("", ""))
                return _src(_fy, "H1" if _per == "H1" else "FY", _f)

            _ROWS = [("grp", "Balance sheet"),
                     ("cash", "Cash & equivalents", "bn"), ("debt", "Interest-bearing debt", "bn"),
                     ("net_cash", "Net cash", "bn"), ("sh_equity", "Shareholders' equity", "bn"),
                     ("nc_to_equity", "Net cash / equity", "pct"),
                     ("nc_to_mcap", "Net cash / mkt cap", "pct"),
                     ("grp", "Cash flow"),
                     ("cfo", "Operating cash flow", "bn"), ("capex", "Capex", "bn"),
                     ("dep_amort", "D&A", "bn"),
                     ("fcf", "Free cash flow", "bn"), ("fcf_margin", "FCF margin", "pct"),
                     ("cash_conv", "OCF / net profit", "x"), ("capex_to_da", "Capex / D&A", "x"),
                     ("grp", "Returns"),
                     ("roe", "ROE", "pct")]
            _head = ('<tr><th></th>' + "".join(
                f'<th>{"Latest" if p == "L" else ("1H " + fy) if p == "H1" else fy}</th>'
                for p, fy in _cols) + '</tr>')
            _body = []
            for _r in _ROWS:
                if _r[0] == "grp":
                    _body.append(f'<tr class="bs-grp"><td colspan="{len(_cols) + 1}">{_r[1]}</td></tr>')
                    continue
                _f, _lbl, _kind = _r
                _vals_r = [_val(c, _f) for c in _cols]
                if all(v is None for v in _vals_r):
                    continue
                _body.append(f'<tr><th>{_lbl}</th>'
                             + "".join(_cell(v, _kind, _mark(c, _f)) for c, v in zip(_cols, _vals_r))
                             + '</tr>')
            _as_of = _latest.get("as_of") or ""
            _note = []
            if not any(y.get("capex") is not None for y in _yrs):
                _note.append("Capex arrives with the next weekly collection (Yahoo); "
                             "type it under Edit → Balance sheet & cash flow meanwhile.")
            st.markdown(
                '<details class="fc-chip fc-more bs-wrap" open><summary><b>Balance sheet &amp; cash flow</b> '
                + _safe_text(_fin_headline(_s, _vi["vals"]) or "¥bn") + '</summary>'
                '<div class="bs-scroll"><table class="bs-table">' + _head + "".join(_body)
                + '</table></div>'
                '<div class="bs-foot">¥bn. Latest = balance sheet as filed '
                + (f'{_safe_text(_as_of)} ' if _as_of else '')
                + '· ROE on average shareholders\' equity '
                '(<sup class="bs-src bs-f">F</sup> forward: guidance EPS ÷ BPS) '
                '· FCF = operating cash flow − capex · 1H is six months '
                '· <sup class="bs-src bs-y">Y</sup> Yahoo (debt usually includes leases) '
                '<sup class="bs-src bs-t">T</sup> typed'
                + ('' if not _note else ' · <em>' + _safe_text(" ".join(_note)) + '</em>')
                + '</div></details>', unsafe_allow_html=True)

        def _fc_typed_fin(_rcode, _fc_map, _vi, _fundrow):
            """Type or correct cash, debt, equity, operating cash flow, capex
            and D&A — one grid, periods across, ¥bn."""
            _s, _typed, _hist, _latest = _fin_for(_rcode, _fc_map, _vi, _fundrow)
            _fys = sorted({fy for (fy, p) in _hist if p == "FY"})[-4:]
            _live, _rep = _live_fy(_fc_map)
            # The reported years too, so capex can be typed for a year the
            # collector has not reached yet.
            _fys = sorted(set(_fys) | set(_rep[-3:]))[-4:]
            _cols = ["Latest"] + [FIN.period_col(fy, "FY") for fy in reversed(_fys)]
            # The half being reported now — the year still running — not the
            # newest half already in the data, which after a collection is a
            # year old (1H FY2026 while FY2027's first half is coming out), so
            # a figure typed there landed on last year's half and never showed.
            _cols.insert(1, FIN.period_col(_live, "H1"))
            _before = {}
            for _f in FIN.TYPEABLE:
                for _c in _cols:
                    _fy, _per = FIN.period_key(_c)
                    _v = (_latest.get(_f) if _fy == FIN.LATEST
                          else (_hist.get((_fy, _per)) or {}).get(_f))
                    _before[(_f, _c)] = None if _v is None else round(_v / 1e9, 3)
            st.markdown(
                '<div class="fc-note">¥bn. Capex is the one figure no filed feed carries — type it '
                'from the tanshin cash-flow statement (有形固定資産の取得による支出, plus '
                '無形固定資産 if you include software). <strong>Latest</strong> is the newest balance '
                'sheet (cash, debt, equity only — cash-flow figures need a period); <strong>1H</strong> '
                'takes the half-year-end balance sheet and six months of cash flow. Type every '
                'cell you want, then Save once. A typed cell wins over the collected one; '
                'clear it to put the collected number back.</div>', unsafe_allow_html=True)
            _df = pd.DataFrame([{**{"Item": FIN.LABELS[_f]},
                                 **{_c: _before[(_f, _c)] for _c in _cols}}
                                for _f in FIN.TYPEABLE])
            # Numbers throughout: a period with nothing collected yet (the half
            # being reported) is otherwise an all-None object column.
            _df[_cols] = _df[_cols].astype("float64")
            _nonce = st.session_state.get(f"fin_typed_nonce_{_rcode}", 0)
            # A form, so typing into a cell does not rerun the page. Outside one,
            # every cell committed reran this whole tab — several seconds — and
            # a figure typed, or a Save pressed, while that rerun was still
            # going could be lost: it read as "my inputs do not save". In a
            # form every cell goes in together when Save is pressed.
            with st.form(key=f"fin_typed_form_{_rcode}_{_nonce}", border=False):
                _ed = _editor(
                    _df, key=f"fin_typed_{_rcode}_{_nonce}", hide_index=True,
                    use_container_width=True, num_rows="fixed",
                    column_config={"Item": st.column_config.TextColumn("Item", disabled=True),
                                   **{_c: st.column_config.NumberColumn(_c, format="%.1f")
                                      for _c in _cols}})
                _go = st.form_submit_button("💾 Save")
            if not _go:
                return
            _lab = {v: k for k, v in FIN.LABELS.items()}
            _after = {}
            for _r in _records(_ed):
                _f = _lab.get(_r.get("Item"))
                for _c in _cols:
                    _after[(_f, _c)] = _r.get(_c)
            _manual_now = st.session_state.consensus_manual_map.get(_rcode, {})
            _entries, _removed, _ignored = FIN.plan_grid(_before, _after, _manual_now,
                                                         now_local().date().isoformat())
            st.session_state[f"fin_typed_nonce_{_rcode}"] = _nonce + 1
            _skip = ("" if not _ignored else
                     " Not saved — a cash-flow figure needs a period, so type it under "
                     "1H or a fiscal year, not Latest: "
                     + ", ".join(f"{FIN.LABELS[f]} ({c})" for f, c in _ignored) + ".")
            if not _entries and not _removed:
                st.session_state.research_flash = (
                    "warning" if _ignored else "info", ("No changes to save." + _skip).strip())
                st.rerun()
            _block = st.session_state.consensus_manual_map.setdefault(_rcode, {})
            _block.update(_entries)
            for _k in _removed:
                _block.pop(_k, None)
            _ok, _msg = fund.save_manual_overrides(_ec_repo, _gh_token, _rcode,
                                                   _entries, remove=_removed)
            _what = "; ".join([f"saved {FIN.describe_key(k)} {v['value'] / 1e9:,.1f}"
                               for k, v in sorted(_entries.items())]
                              + [f"cleared {FIN.describe_key(k)}" for k in _removed])
            st.session_state.research_flash = (
                "success" if (_ok and not _ignored) else "warning",
                (f"Balance sheet & cash flow: {_what}." + _skip) if _ok
                else f"Applied for this session ({_what}), but not saved to GitHub: {_msg}" + _skip)
            st.rerun()

        def _rev_li(_rv, _metric):
            """'Street revised ▲3.7% on 14 Dec (51.1 → 53.0, Koyfin)' — the
            latest step the street's figure took."""
            return (f'<li class="fv-s">Street revised {_chip(_rv["chg"])} on '
                    f'{_safe_text(CR.short_date(_rv["date"]))} '
                    f'<span class="fv-muted">({_bn(_rv["old"], _metric)} → {_bn(_rv["new"], _metric)}, '
                    f'{_safe_text(_rv["source"])}; previous {_safe_text(CR.short_date(_rv["prev_date"]))})'
                    f'</span></li>')

        def _fc_forward(_rcode, _rname, _fc_map, _vi, _fundrow):
            _get, _years = _vi["get"], sorted({k[1] for k in _fc_map if len(k) == 3 and k[1]})
            _vals = _vi["vals"]
            _log = _log_for(_rcode)
            _events = _events_for(_rcode)
            _oo = _one_offs_for(_rcode)
            _live, _rep = _live_fy(_fc_map)
            _mm = _main_metric(_get, _years)
            _mlabel = {"operating_profit": "OP", "ordinary_profit": "Ord. profit",
                       "net_profit": "Net profit"}[_mm]
            _today = now_local().date().isoformat()
            _nxt = _next_results(_rcode)
            _days = ((pd.Timestamp(_nxt) - pd.Timestamp(_today)).days if _nxt else None)

            # Column 1 — the next quarter.
            _nq = FW.next_quarter(_get, _live, _mm)
            _when = (("On " + _safe_text(_nxt)
                      + ("" if _days is None else " · Today" if _days == 0
                         else f" · In {_days} day{'s' if _days != 1 else ''}"
                         if _days > 0 else f" · {-_days} day{'s' if _days != -1 else ''} ago"))
                     if _nxt else "Date not in the calendar yet")
            _c1 = ['<div class="fv-k">Next result</div>',
                   f'<div class="fv-v">{_safe_text(_nq["period"] + " " + _live) if _nq else "—"}</div>',
                   f'<li class="fv-s">{_when}</li>']
            # The last reported quarter, reported and ex one-offs: the base a
            # QoQ is read from, and the beat/miss the next result follows.
            _lq = FW.last_reported_quarter(_get, _live, _mm)
            _lq_imp = (OO.impact(_oo, _mm, _lq[0], (f"{_lq[1]}Q",)) if _lq else 0.0)
            _lq_adj = (_lq[2] - _lq_imp) if (_lq and _lq_imp) else None
            if _nq and _nq.get("street") is not None:
                _st_n = _nq["street"]
                _qoq = _chg(_st_n, _lq[2]) if _lq else None
                _qoq_adj = _chg(_st_n, _lq_adj) if _lq_adj is not None else None
                # YoY against last year's same quarter, ex its one-offs too.
                _ly_imp = OO.impact(_oo, _mm, fund.prior_fy(_live), (_nq["period"],))
                _yoy_adj = (_chg(_st_n, _nq["last_year"] - _ly_imp)
                            if (_ly_imp and _nq.get("last_year") is not None) else None)
                _c1.append(f'<li class="fv-s">Street {_mlabel} <b>{_bn(_st_n)}</b></li>')
                _qrev = CR.last_revision(_log, _mm, _live, f'consensus_q{_nq["period"][0]}')
                if _qrev:
                    _c1.append(_rev_li(_qrev, _mm))
                _c1.append('<li class="fv-s">Needs '
                           + (f'{_chip(_nq["yoy"])} YoY' if _nq.get("yoy") is not None else 'YoY n/a')
                           + (f' <span class="fv-muted">(ex one-offs {_chip(_yoy_adj)})</span>'
                              if _yoy_adj is not None else '')
                           + ' · '
                           + (f'{_chip(_qoq)} QoQ' if _qoq is not None else 'QoQ n/a')
                           + (f' <span class="fv-muted">(vs adj. {_lq[1]}Q {_chip(_qoq_adj)})</span>'
                              if _qoq_adj is not None else '')
                           + '</li>')
            else:
                _c1.append('<li class="fv-s fv-muted">No quarterly Street estimate typed '
                           '— add one under Edit to get a beat/miss.</li>')
            # The last result against the street — reported, and ex one-offs.
            _lq_st = (fund.quarter_street(_get, _mm, _lq[0], f"q{_lq[1]}") if _lq else None)
            _rep_vs = _chg(_lq[2], _lq_st) if (_lq and _lq_st) else None
            _adj_vs = _chg(_lq_adj, _lq_st) if (_lq_adj is not None and _lq_st) else None
            if _lq:
                _c1.append(f'<li class="fv-s">Last: {_lq[1]}Q '
                           + (f'{"beat" if _rep_vs >= 0 else "missed"} Street {_chip(_rep_vs)}'
                              if _rep_vs is not None else 'no Street estimate typed')
                           + (f' · <b>Ex one-offs {"beat" if _adj_vs >= 0 else "missed"} '
                              f'{_chip(_adj_vs)}</b>' if _adj_vs is not None else '')
                           + '</li>')

            # Column 2 — this year against guidance and the street.
            _frev = CR.last_revision(_log, _mm, _live, "consensus")
            _g = _get(_mm, _live, "company")
            _s = _get(_mm, _live, "consensus")
            _c2 = [f'<div class="fv-k">This year · {_safe_text(_live)}</div>',
                   f'<div class="fv-v">{_mlabel} guidance {_bn(_g, _mm) if _g is not None else "—"}</div>']
            if _s is not None and _g:
                _c2.append(f'<li class="fv-s">Street {_bn(_s, _mm)} · {_chip(_s / _g - 1)} vs guidance</li>')
                if _frev:
                    _c2.append(_rev_li(_frev, _mm))
            else:
                _eg, _es = _get("eps", _live, "company"), _get("eps", _live, "consensus")
                if _eg and _es is not None:
                    _c2.append(f'<li class="fv-s">Street EPS {_es:,.0f} vs guidance {_eg:,.0f} '
                               f'· {_chip(_es / _eg - 1)}</li>')
            _qn = next((_n for _n in (3, 2, 1)
                        if _progress_usual(_get, _mm, _live, _n, _years)[0] is not None), None)
            if _qn:
                _this, _usual = _progress_usual(_get, _mm, _live, _qn, _years)
                _c2.append(f'<li class="fv-s">Progress at {_qn}Q: <b>{_this * 100:.0f}%</b>'
                           + (f' vs usual {_usual * 100:.0f}%' if _usual is not None else '') + '</li>')
            _revs = (st.session_state.get("guidance_history") or {}).get(_rcode, {})
            _r = fund.revision_move(_revs.get((_live, _mm)))
            if _r:
                _c2.append(f'<li class="fv-s">Guidance {_r[1]} {_chip(_r[0])} since first given</li>')

            # Column 3 — what the stock pays for it.
            _pe_now = _vals.get("pe_fy1_consensus") or _vals.get("pe_fy1_company")
            _c3 = ['<div class="fv-k">Valuation</div>',
                   f'<div class="fv-v">P/E {_fnum(_vals.get("pe_fy1_consensus"), 1, "×")} '
                   f'<span class="fv-muted">/ {_fnum(_vals.get("pe_fy2_consensus"), 1, "×")}</span></div>',
                   '<li class="fv-s">Street FY1 / FY2 · On guidance '
                   f'{_fnum(_vals.get("pe_fy1_company"), 1, "×")}</li>',
                   f'<li class="fv-s">Yield {_pct(_vals.get("yield_fy1_company"), 2)} · '
                   f'P/B {_fnum(_vals.get("pb"), 2, "×")}'
                   + (f' · EV/EBITDA {_fnum(_vals.get("ev_ebitda"), 1, "×")}'
                      if _vals.get("ev_ebitda") else '') + '</li>']
            if _vi.get("profile") not in fund.NO_ENTERPRISE_VALUE:
                _fh = _fin_headline(_fin_for(_rcode, _fc_map, _vi, _fundrow)[0], _vals)
                if _fh:
                    _c3.append(f'<li class="fv-s">{_safe_text(_fh)}</li>')
            _peh = [p for _, p, _ in FW.pe_history(_price_history_for(_rcode), _log, "company")
                    if p and p > 0][-52:]
            if len(_peh) >= 8 and _vals.get("pe_fy1_company"):
                _cur = _vals["pe_fy1_company"]
                _rank = sum(1 for p in _peh if p <= _cur) / len(_peh)
                _c3.append(f'<li class="fv-s">P/E on guidance: {min(_peh):.1f}–{max(_peh):.1f}× over '
                           f'{len(_peh)} weeks · Now at the {_ordinal(round(_rank * 100))} '
                           'percentile</li>')

            # Flags.
            _flags = []
            if _vi.get("split_factor"):
                _flags.append({"tone": "bad", "title": "Stock split — per-share figures suppressed",
                               "detail": "A split sits between the filed share count and the price; "
                                         "P/E and yield are blanked until the per-share figures are "
                                         "restated."})
            if _rep_vs is not None and _adj_vs is not None and (_rep_vs >= 0) != (_adj_vs >= 0):
                _items = "; ".join(OO.describe(e, _mm) for e in
                                   OO.items_for(_oo, _mm, _lq[0], (f"{_lq[1]}Q",)))
                _flags.append({
                    "tone": "good" if _adj_vs >= 0 else "warn",
                    "title": (f"{_lq[1]}Q missed street, beat ex one-offs" if _adj_vs >= 0
                              else f"{_lq[1]}Q beat street only on one-offs"),
                    "detail": (f"Reported {_mlabel} {_bn(_lq[2])} vs street {_bn(_lq_st)} "
                               f"({_rep_vs * 100:+.1f}%); ex one-offs {_bn(_lq_adj)} "
                               f"({_adj_vs * 100:+.1f}%). {_items}.")})
            # Judged on the year to date ex one-offs.
            _rq_n = (_lq[1] if (_lq and _lq[0] == _live and _lq[1] < 4) else None)
            _rq = FW.raise_quality(_log, _live, _mm, OO.impact(
                _oo, _mm, _live, tuple(f"{i}Q" for i in range(1, (_rq_n or 0) + 1))))
            if _rq:
                _flags.append(_rq)
            _gs = FW.guidance_stance({m: _get(m, _live, "company") for m in fund.METRICS},
                                     {m: _get(m, _live, "consensus") for m in fund.METRICS},
                                     fund.conservatism(_revs))
            if _gs:
                _flags.append(_gs)
            _auth = [e for e in _events if e.get("type") == "Buyback announced"]
            _unread = sum(1 for s in CE.suggestions(_tdnet_idx.get(_rcode, []), _rcode, _events)
                          if s["type"] == "Buyback progress"
                          and (not _auth or s["date"] >= _auth[-1].get("date", "")))
            _bb = FW.buyback_status(_events, _today, _nxt or "", _unread)
            if _bb:
                _flags.append(_bb)
            elif _unread:
                _flags.append({"tone": "info", "title": f"{_unread} buyback notice(s) not logged",
                               "detail": "TDnet has buyback notices for this company that are not "
                                         "in the log. Read them under Track record → Log or "
                                         "correct a capital-return event."})
            # Your own note on the latest result, one click away.
            _rn = sorted(_notes_for(_rcode), key=lambda e: (e.get("date", ""), e.get("id", "")))
            if _rn:
                _flags.append({"tone": "info",
                               "title": "📝 Your note: " + RN.label(_rn[-1].get("fy", ""),
                                                                   _rn[-1].get("period", "")),
                               "detail_html": _note_html(_rn[-1])})
            _res = EL.results_dates(_log)
            _cand = [c for c in OO.tdnet_candidates(_tdnet_idx.get(_rcode, []), _rcode, _oo, _res)
                     if c["date"] >= (pd.Timestamp(_today) - pd.Timedelta(days=150)).date().isoformat()]
            _recent_oo = [e for e in _oo if e.get("fy") == _live]
            if _recent_oo or _cand:
                _flags.append({"tone": "warn",
                               "title": "One-offs this year" if _recent_oo else
                                        f"{len(_cand)} one-off notice(s) on TDnet",
                               "detail": ("; ".join(f'{e.get("period")}: {e.get("item")} '
                                                    f'{_bn(float(e.get("amount_jpy") or 0))}'
                                                    for e in _recent_oo[:3])
                                          or "; ".join(f'{c["date"]} {c["kind"]}' for c in _cand[:3]))
                                         + ". See One-offs & anomalies below; logged items show "
                                           "as an 'ex one-offs' line in the table."})

            st.markdown(
                '<div class="fv-card"><div class="fv-grid">'
                + "".join(f'<div class="fv-col">{_fv_col(_c)}</div>' for _c in (_c1, _c2, _c3))
                + '</div>'
                + ('<div class="fv-flags">' + "".join(_flag_html(f) for f in _flags) + '</div>'
                   if _flags else '')
                + '</div>', unsafe_allow_html=True)
            _fc_charts(_rcode, _fc_map, _vi, _mm, _mlabel, _log)

        def _fc_charts(_rcode, _fc_map, _vi, _mm, _mlabel, _log):
            """Three small charts: the quarters, the year's path, the multiple."""
            import altair as alt
            _get = _vi["get"]
            _years = sorted({k[1] for k in _fc_map if len(k) == 3 and k[1]
                             and str(k[1]).startswith("FY")})
            _live, _rep = _live_fy(_fc_map)
            _KIND = {"actual": "Reported", "derived": "Reported", "street": "Street est.",
                     "street_derived": "Street est.", "company": "Guidance-implied",
                     "company_derived": "Guidance-implied"}
            _COL = alt.Scale(domain=["Reported", "Street est.", "Guidance-implied"],
                             range=["#8B5E3C", "#D9B98F", "#9DB3C8"])
            _qrows = []
            for _y in [y for y in _years if y <= _live][-3:]:
                _bd = fund.quarter_breakdown(_get, _mm, _y)
                _bs = fund.quarter_breakdown(_get, "net_sales", _y)
                for _n in (1, 2, 3, 4):
                    _e = _bd.get(f"q{_n}")
                    if not _e:
                        continue
                    _sv = (_bs.get(f"q{_n}") or (None,))[0]
                    _qrows.append({"q": f"{_n}Q '{_y[-2:]}", "order": f"{_y}{_n}",
                                   "value": _e[0] / 1e9, "kind": _KIND.get(_e[1], "Reported"),
                                   "margin": (_e[0] / _sv * 100) if _sv else None})
            _c1, _c2, _c3 = st.columns(3)
            _cfg = dict(height=190)
            with _c1:
                st.markdown(f'<div class="fv-ch">{_mlabel} by quarter, ¥bn · margin %</div>',
                            unsafe_allow_html=True)
                if _qrows:
                    _df = pd.DataFrame(_qrows)
                    # An explicit order: a layered chart ignores a sort field.
                    _x = alt.X("q:N", sort=list(_df.sort_values("order")["q"]), title=None,
                               axis=alt.Axis(labelAngle=0, labelFontSize=9))
                    _bars = alt.Chart(_df).mark_bar(cornerRadiusTopLeft=2, cornerRadiusTopRight=2).encode(
                        x=_x, y=alt.Y("value:Q", title=None, axis=alt.Axis(labelFontSize=9)),
                        color=alt.Color("kind:N", scale=_COL, legend=alt.Legend(
                            orient="bottom", title=None, labelFontSize=9, symbolSize=60)),
                        tooltip=[alt.Tooltip("q:N", title="Quarter"),
                                 alt.Tooltip("value:Q", title="¥bn", format=",.1f"),
                                 alt.Tooltip("kind:N", title="")])
                    _line = alt.Chart(_df.dropna(subset=["margin"])).mark_line(
                        point=alt.OverlayMarkDef(size=18), color="#1B4F72", strokeWidth=1.5).encode(
                        x=_x, y=alt.Y("margin:Q", title=None,
                                      axis=alt.Axis(labelFontSize=9, orient="right", format=".0f")),
                        tooltip=[alt.Tooltip("margin:Q", title="Margin %", format=".1f")])
                    st.altair_chart(alt.layer(_bars, _line).resolve_scale(y="independent")
                                    .properties(**_cfg), use_container_width=True)
                else:
                    st.markdown('<div class="fv-muted">No quarterly figures yet.</div>',
                                unsafe_allow_html=True)
            with _c2:
                st.markdown(f'<div class="fv-ch">{_mlabel} by year: reported, and every '
                            f'guidance / street revision</div>', unsafe_allow_html=True)
                _prows = []
                for _y in _years[-5:]:
                    _a = _get(_mm, _y, "actual")
                    if _a is not None:
                        _prows.append({"fy": _y, "value": _a / 1e9, "series": "Reported",
                                       "date": "", "latest": True})
                    for _basis, _ser in (("company", "Guidance"), ("consensus", "Street")):
                        _st = EL.series(_log, _mm, _y, _basis)
                        if not _st and _get(_mm, _y, _basis) is not None:
                            _st = [("", _get(_mm, _y, _basis), "")]
                        for _i, (_d, _v, _) in enumerate(_st):
                            if _v is not None:
                                _prows.append({"fy": _y, "value": _v / 1e9, "series": _ser,
                                               "date": _d, "latest": _i == len(_st) - 1})
                if _prows:
                    _df = pd.DataFrame(_prows)
                    _base = alt.Chart(_df).encode(x=alt.X("fy:N", title=None,
                                                          axis=alt.Axis(labelAngle=0, labelFontSize=9)))
                    _bars = _base.transform_filter(alt.datum.series == "Reported").mark_bar(
                        color="#8B5E3C", opacity=0.85, size=22).encode(
                        y=alt.Y("value:Q", title=None, axis=alt.Axis(labelFontSize=9)),
                        tooltip=[alt.Tooltip("fy:N"), alt.Tooltip("value:Q", title="Reported ¥bn",
                                                                  format=",.1f")])
                    _pts = _base.transform_filter(alt.datum.series != "Reported").mark_point(
                        filled=True).encode(
                        y="value:Q",
                        color=alt.Color("series:N", scale=alt.Scale(domain=["Guidance", "Street"],
                                                                    range=["#1B4F72", "#C77C2E"]),
                                        legend=alt.Legend(orient="bottom", title=None,
                                                          labelFontSize=9)),
                        shape=alt.Shape("series:N", scale=alt.Scale(domain=["Guidance", "Street"],
                                                                    range=["circle", "diamond"]),
                                        legend=None),
                        size=alt.condition(alt.datum.latest, alt.value(70), alt.value(22)),
                        opacity=alt.condition(alt.datum.latest, alt.value(1), alt.value(0.45)),
                        tooltip=[alt.Tooltip("fy:N"), alt.Tooltip("series:N", title=""),
                                 alt.Tooltip("value:Q", title="¥bn", format=",.1f"),
                                 alt.Tooltip("date:N", title="As of")])
                    st.altair_chart(alt.layer(_bars, _pts).properties(**_cfg),
                                    use_container_width=True)
            with _c3:
                st.markdown('<div class="fv-ch">Forward P/E — on guidance and on the street, '
                            'weekly</div>', unsafe_allow_html=True)
                _ph = _price_history_for(_rcode)
                _pe = ([{"date": d, "pe": p, "basis": "On guidance"}
                        for d, p, _ in FW.pe_history(_ph, _log, "company")]
                       + [{"date": d, "pe": p, "basis": "On street"}
                          for d, p, _ in FW.pe_history(_ph, _log, "consensus")])
                _pe = [r for r in _pe if 0 < r["pe"] < 200]
                if len(_pe) >= 4:
                    _df = pd.DataFrame(_pe)
                    st.altair_chart(alt.Chart(_df).mark_line(strokeWidth=1.6).encode(
                        x=alt.X("date:T", title=None, axis=alt.Axis(labelFontSize=9, format="%b %y")),
                        y=alt.Y("pe:Q", title=None, scale=alt.Scale(zero=False),
                                axis=alt.Axis(labelFontSize=9, format=".0f")),
                        color=alt.Color("basis:N", scale=alt.Scale(domain=["On guidance", "On street"],
                                                                   range=["#1B4F72", "#C77C2E"]),
                                        legend=alt.Legend(orient="bottom", title=None,
                                                          labelFontSize=9)),
                        tooltip=[alt.Tooltip("date:T", format="%Y-%m-%d"),
                                 alt.Tooltip("basis:N", title=""),
                                 alt.Tooltip("pe:Q", title="P/E", format=".1f")])
                        .properties(**_cfg), use_container_width=True)
                else:
                    st.markdown('<div class="fv-muted">Not enough weekly prices and EPS '
                                'history yet.</div>', unsafe_allow_html=True)

        def _chipify(_reads: list, extra=()) -> str:
            """The long read-outs as one row of short chips that open to the
            full sentence. A read is '<span class="fc-read"><b>Label</b> text</span>';
            the chip shows the label and the text up to its first ' · ' or
            ' — ', and the whole of it when opened."""
            import re as _re
            _out = []
            for _r in _reads:
                _m = _re.match(r'<span class="fc-read"><b>(.*?)</b>(.*)</span>$', _r, _re.S)
                if not _m:
                    _out.append(_r)
                    continue
                _label, _body = _m.group(1), _m.group(2).strip()
                _short = _re.split(r" · | — |\. ", _body, maxsplit=1)[0]
                _plain = _re.sub(r"<[^>]+>", "", _short).strip()
                if len(_plain) > 60:
                    _short = _safe_text(_plain[:58].rstrip() + "…")
                _out.append(f'<details class="fc-chip"><summary><b>{_label}</b> {_short}</summary>'
                            f'<div>{_body}</div></details>')
            return '<div class="fc-chips">' + "".join(_out + list(extra)) + '</div>'

        # ── One-offs & anomalies ──────────────────────────────────────────
        def _read_notice_ui(_rcode, _sugg: dict, _key: str):
            """A '📄 Read' button for one TDnet notice: fetch the PDF, read it
            with notice_reader, keep the reading in session for review."""
            _res_key = f"nr_{_key}"
            if st.button("📄 Read", key=f"nr_btn_{_key}",
                         help="Fetch this notice and read its numbers with Claude. "
                              "You review the result before anything is saved."):
                _api_key = get_secret("ANTHROPIC_API_KEY")
                if not _api_key:
                    st.session_state.research_flash = (
                        "warning", "ANTHROPIC_API_KEY is not set in Streamlit Secrets.")
                    st.rerun()
                try:
                    _bytes = fetch_document_bytes(_sugg["url"])
                    st.session_state[_res_key] = NR.read_notice(_bytes, _api_key, _rcode,
                                                                _sugg.get("title", ""))
                except Exception as _e:
                    st.session_state.research_flash = ("warning", f"Could not read the notice: {_e}")
                st.rerun()
            return st.session_state.get(_res_key)

        def _fc_one_offs(_rcode, _fc_map, _vi):
            _oo = _one_offs_for(_rcode)
            _log = _log_for(_rcode)
            _get = _vi["get"] if _vi else (lambda m, y, b: (_fc_map.get((m, y, b)) or {}).get("value"))
            _years = sorted({k[1] for k in _fc_map if len(k) == 3 and str(k[1]).startswith("FY")})
            _res = EL.results_dates(_log)
            _cand = OO.tdnet_candidates(_tdnet_idx.get(_rcode, []), _rcode, _oo, _res)
            _flags = OO.numeric_flags(_get, _years)
            st.markdown('<div class="fc-note">Items that make a quarter look better or worse than '
                        'the business underneath it. Logged items show in the forecast table as an '
                        '<b>ex one-offs</b> line, with YoY on that basis. Net profit moves by the '
                        'after-tax amount where you give one, else by the pre-tax amount less an '
                        'assumed 30% tax.</div>', unsafe_allow_html=True)

            if _flags:
                st.markdown('<div class="fc-qhead">Worth a look — from the numbers</div>'
                            + '<div class="fv-flags">' + "".join(
                                _flag_html({"tone": "warn", "title": f["title"], "detail": f["detail"]})
                                for f in _flags[:6]) + '</div>', unsafe_allow_html=True)

            if _cand:
                st.markdown('<div class="fc-qhead">TDnet notices not yet logged</div>',
                            unsafe_allow_html=True)
                for _i, _c in enumerate(_cand[:6]):
                    _k1, _k2 = st.columns([5, 1])
                    with _k1:
                        st.markdown(f'<div class="fc-note">{_safe_text(_c["date"])} '
                                    f'<b>{_safe_text(_c["kind"])}</b>'
                                    + (f' · lands in {_safe_text(_c["period"])} {_safe_text(_c["fy"])}'
                                       if _c["period"] else '')
                                    + f' — <a href="{_safe_text(_c["url"])}" target="_blank">'
                                      f'{_safe_text((_c["title_en"] or _c["title"])[:80])}</a></div>',
                                    unsafe_allow_html=True)
                    with _k2:
                        _rd = _read_notice_ui(_rcode, _c, f"oo_{_rcode}_{_i}")
                    if _rd and _rd.get("one_offs"):
                        st.markdown('<div class="fc-note">Read: ' + "; ".join(
                            f'{_safe_text(o["item"])} {o["amount_jpy"] / 1e9:+,.1f}bn '
                            f'({_safe_text(OO.LINE_LABEL[o["line"]])}, {_safe_text(o["period"])})'
                            for o in _rd["one_offs"]) + '</div>', unsafe_allow_html=True)
                        if st.button("Add these to the log", key=f"oo_add_{_rcode}_{_i}"):
                            _new, _pool = [], list(_oo)
                            for o in _rd["one_offs"]:
                                _e = {"fy": _c["fy"], "period": _c["period"] or "",
                                      "line": o["line"], "item": o["item"],
                                      "amount_jpy": o["amount_jpy"], "np_amount_jpy": None,
                                      "date": _c["date"], "source": "typed:Company data",
                                      "tdnet_title": _c["title"]}
                                _e["id"] = CE.new_id(_rcode, _c["date"], "one-off", _pool)
                                _pool.append(_e)
                                _new.append(_e)
                            st.session_state.one_offs_map = CE.apply(
                                st.session_state.get("one_offs_map") or {}, _rcode, _new)
                            _ok, _msg = OO.save_via_github(_ec_repo, _gh_token, _rcode, _new)
                            st.session_state.research_flash = (
                                "success" if _ok else "warning",
                                _msg + ("" if _c["period"] else " Set the period for each in the "
                                                                "grid below."))
                            st.rerun()
                    elif _rd:
                        st.markdown('<div class="fc-note">The notice states no one-off amounts.'
                                    + (f' {_safe_text(_rd.get("notes", ""))}' if _rd.get("notes") else '')
                                    + '</div>', unsafe_allow_html=True)

            st.markdown('<div class="fc-qhead">Logged one-offs</div>', unsafe_allow_html=True)
            _live, _ = _live_fy(_fc_map)
            _fy_opts = sorted(set(_years[-3:]) | {_live} | {e.get("fy") for e in _oo if e.get("fy")},
                              reverse=True)
            _rows = [{"id": e.get("id"), "fy": e.get("fy"), "period": e.get("period"),
                      "line": OO.LINE_LABEL.get(e.get("line"), OO.LINE_LABEL["extraordinary"]),
                      "item": e.get("item", ""), "note": e.get("note", ""),
                      "amount_bn": (float(e.get("amount_jpy") or 0) / 1e9),
                      "np_bn": (None if e.get("np_amount_jpy") in (None, "")
                                else float(e["np_amount_jpy"]) / 1e9),
                      "source": fund.source_label(e.get("source", "")) or None,
                      "tdnet_title": e.get("tdnet_title", "")} for e in _oo]
            _nonce = st.session_state.get(f"oo_nonce_{_rcode}", 0)
            _ed = _editor(
                _editor_rows(_rows, ["id", "fy", "period", "line", "item", "note", "amount_bn", "np_bn",
                              "source", "tdnet_title"]),
                key=f"oo_{_rcode}_{_nonce}", hide_index=True, num_rows="dynamic",
                use_container_width=True,
                column_order=["fy", "period", "line", "amount_bn", "note", "source"],
                column_config={
                    "fy": st.column_config.SelectboxColumn("FY", options=_fy_opts, required=True,
                                                           default=_live),
                    "period": st.column_config.SelectboxColumn("Quarter",
                                                               options=["1Q", "2Q", "3Q", "4Q"],
                                                               required=True),
                    "line": st.column_config.SelectboxColumn(
                        "Where it lands", options=list(OO.LINE_LABEL.values()), required=True,
                        default=OO.LINE_LABEL["operating"],
                        help="In OP: taken out of OP and every line below. Below OP: OP is "
                             "left alone and only the lines below are adjusted."),
                    "note": st.column_config.TextColumn(
                        "Note (shown on hover)", width="large",
                        help="What it is — e.g. 'GaN writedown'. Shown in the bubble on the "
                             "One-off adj. line."),
                    "amount_bn": st.column_config.NumberColumn(
                        "Impact ¥bn (− = loss)", format="%.2f", required=True,
                        help="The pre-tax effect on profit: a loss negative, a gain positive."),
                    "np_bn": st.column_config.NumberColumn(
                        "After-tax ¥bn", format="%.2f",
                        help="Optional. Left blank, 70% of the pre-tax amount is used."),
                    "source": st.column_config.SelectboxColumn("Source",
                                                               options=list(fund.SOURCE_CHOICES)),
                })
            if st.button("💾 Save one-offs", key=f"oo_save_{_rcode}_{_nonce}"):
                _line_of = {v: k for k, v in OO.LINE_LABEL.items()}
                _upsert, _seen, _pool = [], set(), list(_oo)
                _was = {e.get("id"): e for e in _oo}
                for _r in _records(_ed):
                    if not _r.get("fy") or not _r.get("period") or _r.get("amount_bn") is None:
                        continue
                    _prev = _was.get(_r.get("id")) or {}
                    _e = {"fy": _r["fy"], "period": _r["period"],
                          "line": _line_of.get(_r.get("line"), "operating"),
                          "item": _prev.get("item", ""), "note": _r.get("note") or "",
                          "amount_jpy": float(_r["amount_bn"]) * 1e9,
                          "np_amount_jpy": _prev.get("np_amount_jpy"),
                          "date": now_local().date().isoformat(),
                          "source": fund.typed_source(_r.get("source")),
                          "tdnet_title": _r.get("tdnet_title") or ""}
                    _e["id"] = _r.get("id") or CE.new_id(_rcode, _e["date"], "one-off", _pool)
                    _pool.append(_e)
                    _seen.add(_e["id"])
                    _upsert.append(_e)
                _remove = [e["id"] for e in _oo if e.get("id") not in _seen]
                st.session_state.one_offs_map = CE.apply(
                    st.session_state.get("one_offs_map") or {}, _rcode, _upsert, _remove)
                _ok, _msg = OO.save_via_github(_ec_repo, _gh_token, _rcode, _upsert, _remove)
                st.session_state.research_flash = ("success" if _ok else "warning", _msg)
                st.session_state[f"oo_nonce_{_rcode}"] = _nonce + 1
                st.rerun()

        def _fc_qa(_rcode, _rname):
            """Read a Q&A document, classify each exchange, review, save findings.

            What management declines to answer is a fact about the business, and
            it is nowhere in the numbers. See qa_extract.py."""
            st.markdown(
                '<div class="fc-note">The most informative moment in a briefing is often the '
                'question that gets asked twice and answered neither time. Attach the '
                '<strong>質疑応答</strong> or transcript and each exchange is classified — answered, '
                'partial, deflected, declined, unanswered — with the quoted span that justifies it. '
                '<strong>Only the findings are stored, never the document.</strong></div>',
                unsafe_allow_html=True)

            _api_key = get_secret("ANTHROPIC_API_KEY")
            _saved = [(i, _l) for i, _l in
                      enumerate((st.session_state.get("research_links_map") or {}).get(_rcode, []))
                      if _l.get("doc_type") in ("Transcript", "Q&A") and _l.get("url")]
            _choices = ["Upload a file", "Paste a URL"] + (
                ["Use a saved transcript / Q&A link"] if _saved else [])
            _how = st.radio("Source", _choices, horizontal=True,
                            key=f"qa_how_{_rcode}", label_visibility="collapsed")
            _src_name, _src_url, _pdf = "", "", b""

            if _how == "Upload a file":
                _up = st.file_uploader("Transcript or Q&A (PDF)", type=["pdf"],
                                       key=f"qa_up_{_rcode}", label_visibility="collapsed")
                if _up:
                    _src_name, _pdf = _up.name, _up.getvalue()
            elif _how == "Paste a URL":
                _src_url = st.text_input("PDF URL", key=f"qa_url_{_rcode}",
                                         placeholder="https://…/qa.pdf")
            else:
                _pick = st.selectbox(
                    "Saved document", options=[i for i, _ in _saved],
                    format_func=lambda i: (dict(_saved)[i].get("title")
                                           or dict(_saved)[i].get("url", ""))[:90],
                    key=f"qa_pick_{_rcode}")
                _src_url = dict(_saved).get(_pick, {}).get("url", "")

            if _src_url and st.button("⬇️ Fetch that document", key=f"qa_fetch_{_rcode}"):
                try:
                    st.session_state[f"qa_bytes_{_rcode}"] = fetch_document_bytes(
                        _src_url, max_bytes=fx_extract.MAX_PDF_BYTES)
                    st.session_state[f"qa_name_{_rcode}"] = (
                        _src_url.rsplit("/", 1)[-1] or "document.pdf")
                except Exception as _fe:
                    st.warning(f"Could not fetch that document: {_fe}")
            if not _pdf:
                _pdf = st.session_state.get(f"qa_bytes_{_rcode}") or b""
                _src_name = st.session_state.get(f"qa_name_{_rcode}", "")

            if _pdf:
                _ok, _problems = fx_extract.validate_pdf(_src_name, _pdf)
                if not _ok:
                    st.warning(" · ".join(_problems))
                else:
                    _est = qa_extract.estimate_cost(_pdf, _api_key)
                    st.markdown(
                        f'<div class="fc-note">{_safe_text(_src_name)} — '
                        f'about ${_est["usd"]:.2f} ({_est["input_tokens"]:,} input tokens, '
                        + ('counted by the API' if _est["measured"] else 'estimated')
                        + f'), using <code>{qa_extract.MODEL}</code>.</div>',
                        unsafe_allow_html=True)

            _qres_key = f"qa_res_{_rcode}"
            if st.button("🗣️ Read this Q&A", key=f"qa_go_{_rcode}",
                         disabled=not (_pdf and _api_key)):
                with st.spinner("Reading the exchange…"):
                    try:
                        st.session_state[_qres_key] = qa_extract.extract_from_pdf(
                            _pdf, _api_key, _rcode, _rname)
                    except Exception as _xe:
                        st.session_state.pop(_qres_key, None)
                        st.error(f"Could not read that document: {_xe}")
            if not _api_key:
                st.markdown('<div class="fc-note">ANTHROPIC_API_KEY is not set in Streamlit '
                            'Secrets, so documents cannot be read.</div>',
                            unsafe_allow_html=True)

            _qres = st.session_state.get(_qres_key)
            if _qres:
                _sum = qa_extract.summarise(_qres["exchanges"])
                # The document kind decides what an empty result means, so it
                # is stated before the numbers rather than after them.
                if _qres["document_kind"] == "company_summary":
                    st.markdown(
                        '<div class="fc-note">This is the <strong>company&rsquo;s own summary</strong> '
                        'of the Q&amp;A (質疑応答要旨), not a verbatim transcript. The evasion has '
                        'usually been edited out before publication, so a low count here says more '
                        'about the disclosure than about the answers. Look for a verbatim '
                        'transcript if one exists.</div>', unsafe_allow_html=True)
                elif _qres["document_kind"] == "unclear":
                    st.markdown('<div class="fc-note">Could not tell whether this is a verbatim '
                                'transcript or the company&rsquo;s summary of one — weigh the '
                                'result accordingly.</div>', unsafe_allow_html=True)
                if _sum:
                    st.markdown(
                        f'**{_sum["total"]} question(s)** · '
                        f'{_sum["counts"]["answered"]} answered · '
                        f'{_sum["counts"]["partial"]} partial · '
                        f'{_sum["counts"]["deflected"]} deflected · '
                        f'{_sum["counts"]["declined"]} declined openly · '
                        f'{_sum["counts"]["unanswered"]} unanswered'
                        + (f'  \n*{_sum["total"]} questions is too few to read a rate from.*'
                           if _sum["thin"] else
                           f'  \n{_sum["evasion_rate"] * 100:.0f}% deflected or unanswered.'))
                    st.markdown(
                        '<div class="fc-note">An open “we do not disclose that” counts as '
                        '<strong>declined</strong>, not as evasion — refusing openly is a different '
                        'act from appearing to answer while not doing so.</div>',
                        unsafe_allow_html=True)
                if _qres["exchanges"]:
                    _frame(pd.DataFrame(_qres["exchanges"])[
                        ["topic", "classification", "question", "evidence_quote",
                         "answered_by", "why", "page_number"]],
                        hide_index=True, use_container_width=True)
                else:
                    st.markdown('<div class="fc-note">No question-and-answer exchanges found in '
                                'this document.</div>', unsafe_allow_html=True)
                if _qres["unreadable"]:
                    _frame(pd.DataFrame(_qres["unreadable"]), hide_index=True,
                                 use_container_width=True)
                _label = st.text_input("Event label", value=_qres.get("event_label", ""),
                                       key=f"qa_label_{_rcode}",
                                       help="Saving again under the same label replaces that "
                                            "event rather than stacking a second copy.")
                if st.button("💾 Save these findings", key=f"qa_save_{_rcode}"):
                    _ok2, _msg = qa_extract.save_event(
                        _ec_repo, _gh_token or "", _rcode,
                        {"event_label": _label, "document_kind": _qres["document_kind"],
                         "summary": _sum, "exchanges": _qres["exchanges"],
                         "source": {"name": _src_name, "url": _src_url}})
                    st.toast("Saved." if _ok2 else f"Not saved — {_msg}")
                    if _ok2:
                        st.session_state.pop(_qres_key, None)
                        _get_app_cache()["qa_findings"] = None

        def _fc_fx(_rcode, _rname, _years):
            """Read a results deck's FX assumptions and sensitivity, review, save.

            On demand and one company at a time: there is no batch job and no
            standing cost. See fx_extract.py for why the model choice matters
            here more than the price difference does."""
            st.markdown(
                '<div class="fc-note">Japanese issuers state the rate their guidance assumes '
                '(<strong>前提為替レート</strong>), and many state a sensitivity beside it '
                '(<strong>感応度</strong>) — what a one-yen move does to full-year operating profit. '
                'Neither is in any data feed; both are in the results deck. Attach it, or paste a '
                'link to it, and it is read in one pass. <strong>Nothing is saved until you '
                'review it.</strong></div>',
                unsafe_allow_html=True)

            _api_key = get_secret("ANTHROPIC_API_KEY")
            _src_name, _src_url, _pdf = "", "", b""

            # Three ways to the same bytes: a presentation already saved for this
            # company, a pasted URL, or an upload. The first is there because
            # the link library usually already has the deck.
            _saved = [(i, _l) for i, _l in
                      enumerate((st.session_state.get("research_links_map") or {}).get(_rcode, []))
                      if _l.get("doc_type") == "Presentation" and _l.get("url")]
            _choices = ["Upload a file", "Paste a URL"] + (
                ["Use a saved presentation link"] if _saved else [])
            _how = st.radio("Source", _choices, horizontal=True,
                            key=f"fx_how_{_rcode}", label_visibility="collapsed")

            if _how == "Upload a file":
                _up = st.file_uploader("Results presentation (PDF)", type=["pdf"],
                                       key=f"fx_up_{_rcode}", label_visibility="collapsed")
                if _up:
                    _src_name, _pdf = _up.name, _up.getvalue()
            elif _how == "Paste a URL":
                _src_url = st.text_input("PDF URL", key=f"fx_url_{_rcode}",
                                         placeholder="https://…/presentation.pdf")
            else:
                _pick = st.selectbox(
                    "Saved presentation",
                    options=[i for i, _ in _saved],
                    format_func=lambda i: (dict(_saved)[i].get("title")
                                           or dict(_saved)[i].get("url", ""))[:90],
                    key=f"fx_pick_{_rcode}")
                _src_url = dict(_saved).get(_pick, {}).get("url", "")

            if _src_url and st.button("⬇️ Fetch that document", key=f"fx_fetch_{_rcode}"):
                try:
                    # Already used by the IR scanner to pull a document by URL
                    # with a size cap; today its bytes only ever go into a ZIP.
                    # Returns bytes, and its own 40MB cap is above what the
                    # API accepts, so cap at the API's limit instead and fail
                    # on the download rather than after paying for a request.
                    _bytes = fetch_document_bytes(
                        _src_url, max_bytes=fx_extract.MAX_PDF_BYTES)
                    st.session_state[f"fx_bytes_{_rcode}"] = _bytes
                    st.session_state[f"fx_name_{_rcode}"] = (
                        _src_url.rsplit("/", 1)[-1] or "document.pdf")
                except Exception as _fe:
                    st.warning(f"Could not fetch that document: {_fe}")
            if not _pdf:
                _pdf = st.session_state.get(f"fx_bytes_{_rcode}") or b""
                _src_name = st.session_state.get(f"fx_name_{_rcode}", "")

            if _pdf:
                _ok, _problems = fx_extract.validate_pdf(_src_name, _pdf)
                if not _ok:
                    st.warning(" · ".join(_problems))
                else:
                    _est = fx_extract.estimate_cost(_pdf, _api_key)
                    _pages = _est.get("pages") or 0
                    st.markdown(
                        f'<div class="fc-note">{_safe_text(_src_name)} — '
                        f'{len(_pdf) / 1048576:.1f} MB'
                        + (f', about {_pages} pages' if _pages else '')
                        + f'. Cost of this read: <strong>about ${_est["usd"]:.2f}</strong> '
                        f'({_est["input_tokens"]:,} input tokens, '
                        + ('counted by the API' if _est["measured"]
                           else 'estimated from the page count')
                        + f'), using <code>{fx_extract.MODEL}</code>.</div>',
                        unsafe_allow_html=True)

            _res_key = f"fx_res_{_rcode}"
            _go = st.button("💴 Read FX assumptions", key=f"fx_go_{_rcode}",
                            disabled=not (_pdf and _api_key), use_container_width=False)
            if not _api_key:
                st.markdown('<div class="fc-note">ANTHROPIC_API_KEY is not set in Streamlit '
                            'Secrets, so documents cannot be read.</div>',
                            unsafe_allow_html=True)
            if _go and _pdf:
                with st.spinner("Reading the deck…"):
                    try:
                        st.session_state[_res_key] = fx_extract.extract_from_pdf(
                            _pdf, _api_key, _rcode, _rname)
                    except Exception as _xe:
                        st.session_state.pop(_res_key, None)
                        st.error(f"Could not read that document: {_xe}")

            _res = st.session_state.get(_res_key)
            if _res:
                _fy = st.text_input("Fiscal year these apply to",
                                    value=_res.get("fiscal_year") or (_years[-1] if _years else ""),
                                    key=f"fx_fy_{_rcode}",
                                    help="Keyed by year on purpose: the assumption is revised "
                                         "during the year, and guidance has to be read against "
                                         "the rate that guidance actually assumed.")
                if _res["assumptions"]:
                    st.markdown("**Assumed rates**")
                    _frame(pd.DataFrame(_res["assumptions"]), hide_index=True,
                                 use_container_width=True)
                else:
                    st.markdown('<div class="fc-note">No assumed rate found in this document. '
                                'That is a normal outcome, not a failure — try the full results '
                                'presentation rather than the tanshin.</div>',
                                unsafe_allow_html=True)
                if _res["sensitivities"]:
                    st.markdown("**Disclosed sensitivity** (yen of operating profit per ¥1 move)")
                    _frame(pd.DataFrame(_res["sensitivities"]), hide_index=True,
                                 use_container_width=True)
                else:
                    st.markdown('<div class="fc-note">No sensitivity disclosed. Many issuers '
                                'publish an assumed rate and no sensitivity at all — this is the '
                                'company telling you something, not a gap in the read.</div>',
                                unsafe_allow_html=True)
                if _res["unreadable"]:
                    st.markdown("**Could not be read with confidence** — check these pages yourself")
                    _frame(pd.DataFrame(_res["unreadable"]), hide_index=True,
                                 use_container_width=True)
                if _res.get("notes"):
                    st.markdown(f'<div class="fc-note">{_safe_text(_res["notes"])}</div>',
                                unsafe_allow_html=True)
                st.markdown(
                    '<div class="fc-note">Page numbers and quotes are <strong>reported by the '
                    'model</strong>, not verified by the API — citations and a strict output '
                    'schema cannot both be used on one request. Spot-check a couple before you '
                    'rely on them.</div>', unsafe_allow_html=True)
                if st.button("💾 Save these figures", key=f"fx_save_{_rcode}"):
                    _ok2, _msg = fx_store.save_entry(
                        _ec_repo, _gh_token or "", _rcode, _fy,
                        {"assumptions": _res["assumptions"],
                         "sensitivities": _res["sensitivities"],
                         "notes": _res.get("notes", ""),
                         "source": {"name": _src_name, "url": _src_url}})
                    st.toast("Saved." if _ok2 else f"Not saved — {_msg}")
                    if _ok2:
                        st.session_state.pop(_res_key, None)
                        _get_app_cache()["fx_assumptions"] = None

        def _fc_screenshots(_rcode, _rname, _years):
            """Attach terminal screenshots, have them read, review, then save.

            The whole flow exists because Koyfin and its peers have no API and
            their vendor licence bars exporting estimates — but nothing stops
            you reading your own screen. See consensus_vision.py."""
            st.markdown(
                '<div class="fc-note">Terminals like Koyfin have no API, and estimates are the one '
                'data class their vendor licence keeps out of exports. Screenshot what you see '
                'instead. Attach as many captures as it takes — they are read <strong>together</strong> '
                'in one pass, so a header in one and the figures in another still join up.</div>',
                unsafe_allow_html=True)

            _files = st.file_uploader(
                "Screenshots", type=["png", "jpg", "jpeg", "webp", "gif"],
                accept_multiple_files=True, key=f"fc_shots_{_rcode}",
                label_visibility="collapsed",
                help=f"PNG, JPG, WebP or GIF. Up to {consensus_vision.MAX_IMAGES} "
                     f"images, {consensus_vision.MAX_IMAGE_BYTES // (1024 * 1024)}MB each.")

            _parse_key = f"fc_parse_{_rcode}"
            _api_key = get_secret("ANTHROPIC_API_KEY")

            # What this parse will cost, before it is paid for. An image is
            # billed by area — 28×28-pixel patches, one token each — so the
            # figure is known exactly from the attachments themselves.
            _images = [{"name": f.name, "media_type": f.type, "data": f.getvalue()}
                       for f in (_files or [])]
            if _images:
                _est = consensus_vision.estimate_cost(_images)
                st.markdown(
                    f'<div class="fc-note">Cost of this read: '
                    f'<strong>{_safe_text(consensus_vision.format_cost(_est))}</strong>. '
                    'Cropping to just the table before you attach it is what makes that '
                    'smaller — a full-screen capture costs several times a cropped one, '
                    'and is harder to read besides.</div>',
                    unsafe_allow_html=True)

            _c1, _c2 = st.columns([1.4, 2])
            with _c1:
                _go = st.button(f"🔎 Read {len(_files or [])} screenshot(s)",
                                 key=f"fc_readbtn_{_rcode}",
                                 disabled=not _files, use_container_width=True)
            with _c2:
                if not _api_key:
                    st.markdown('<div class="fc-note">ANTHROPIC_API_KEY is not set in Streamlit '
                                'Secrets, so screenshots cannot be read. Use the '
                                '<strong>Type or correct values</strong> tab instead — it needs no '
                                'API key and writes to the same place.</div>',
                                unsafe_allow_html=True)

            if _go:
                if not _api_key:
                    st.error("ANTHROPIC_API_KEY not found in Streamlit Secrets.")
                else:
                    try:
                        with st.spinner(f"Reading {len(_images)} screenshot(s)…"):
                            st.session_state[_parse_key] = consensus_vision.extract_from_images(
                                _images, _api_key, code=_rcode, name=_rname)
                    except Exception as _ve:
                        st.session_state.pop(_parse_key, None)
                        st.error(f"Couldn't read those screenshots: {_ve}")

            _parsed = st.session_state.get(_parse_key)
            if not _parsed:
                return

            _cells = _parsed.get("cells") or []
            if _cells:
                st.markdown(
                    f'<div class="fc-note"><strong>Review before saving.</strong> '
                    f'{len(_cells)} value(s) read. Correct anything wrong, untick anything you '
                    'do not want — nothing is stored until you save.</div>',
                    unsafe_allow_html=True)
                _editor_rows = [{
                    "save": True,
                    "metric": c["metric"],
                    "fiscal_year": c["fiscal_year"],
                    "basis": c["basis"],
                    # Shown in the units the panel uses, so a wrong order of
                    # magnitude is obvious against the rows above.
                    "value_bn_or_yen": (c["value"] if c["metric"] in ("eps", "dps")
                                        else c["value"] / 1e9),
                    "printed_unit": c.get("printed_unit", ""),
                    "analysts": c.get("n_analysts"),
                    "from_image": c.get("from_image", ""),
                } for c in _cells]
                _edited = _editor(
                    _editor_rows, key=f"fc_editor_{_rcode}", hide_index=True,
                    use_container_width=True,
                    column_config={
                        "save": st.column_config.CheckboxColumn("Save", width="small"),
                        "value_bn_or_yen": st.column_config.NumberColumn(
                            "Value (¥bn, or ¥ for per-share)", format="%.2f"),
                        "fiscal_year": st.column_config.TextColumn("FY", width="small"),
                        "basis": st.column_config.SelectboxColumn(
                            "Basis", options=["consensus", "company"], width="small"),
                        "printed_unit": st.column_config.TextColumn("As printed", disabled=True),
                        "from_image": st.column_config.TextColumn("From", disabled=True),
                    },
                )
            else:
                _edited = []
                st.markdown('<div class="fc-note">No values could be read from those '
                            'screenshots.</div>', unsafe_allow_html=True)

            for _note in (_parsed.get("unreadable") or []):
                st.warning(f"Not read: {_note}")

            _s1, _s2 = st.columns([1.4, 2])
            with _s1:
                _save = st.button("💾 Save as overrides", key=f"fc_save_{_rcode}",
                                   disabled=not _edited, use_container_width=True)
            with _s2:
                if st.button("Discard", key=f"fc_discard_{_rcode}", use_container_width=True):
                    st.session_state.pop(_parse_key, None)
                    st.rerun()

            if _save:
                _shot_names = ",".join(sorted({r.get("from_image", "") for r in _edited
                                               if r.get("from_image")})) or "screenshot"
                _entries = {}
                for _r in _edited:
                    if not _r.get("save"):
                        continue
                    _m, _fy = _r.get("metric"), str(_r.get("fiscal_year") or "").strip()
                    _v = _r.get("value_bn_or_yen")
                    if not _m or not _fy or _v is None:
                        continue
                    _yen = float(_v) if _m in ("eps", "dps") else float(_v) * 1e9
                    _entries[fund.manual_key(_m, _fy, _r.get("basis") or "consensus")] = {
                        "value": _yen,
                        "unit": "jpy" if _m in ("eps", "dps") else "jpy_abs",
                        "source": f"screenshot:{_shot_names}",
                        "as_of": now_local().date().isoformat(),
                    }
                if not _entries:
                    st.session_state.research_flash = ("warning", "Nothing ticked — nothing saved.")
                else:
                    st.session_state.consensus_manual_map.setdefault(_rcode, {}).update(_entries)
                    _log_add(_rcode, EL.rows_from_manual(_entries, now_local().date().isoformat()))
                    _ok, _msg = fund.save_manual_overrides(_ec_repo, _gh_token, _rcode, _entries)
                    st.session_state.research_flash = (
                        ("success", f"Saved {len(_entries)} override(s).") if _ok
                        else ("warning", f"Applied for this session, but not saved: {_msg}"))
                    st.session_state.pop(_parse_key, None)
                st.rerun()

        # ── Panel ─────────────────────────────────────────────────────────
        if not st.session_state.consensus_load_attempted:
            st.session_state.consensus_load_attempted = True
            try:
                # Shared across sessions: rebuilt weekly by the collector and
                # only ever read here. The manual override map and the run
                # manifest stay per-session -- the first is written from the UI,
                # and the second is small enough not to matter.
                st.session_state.consensus_map    = _shared(
                    "consensus_map", lambda: fund.load_consensus_from_github(_ec_repo, _gh_token))
                st.session_state.fundamentals_map = _shared(
                    "fundamentals_map", lambda: fund.load_fundamentals_from_github(_ec_repo, _gh_token))
                st.session_state.jpx400_map       = _shared(
                    "jpx400_map", lambda: fund.load_universe_from_github(_ec_repo, _gh_token))
                st.session_state.guidance_history = _shared(
                    "guidance_history", lambda: fund.load_guidance_history_from_github(_ec_repo, _gh_token))
                st.session_state.liquidity_map = _shared(
                    "liquidity_map", lambda: fund.load_liquidity_from_github(_ec_repo, _gh_token))
                st.session_state.fx_beta_map = _shared(
                    "fx_beta_map", lambda: fund.load_fx_beta_from_github(_ec_repo, _gh_token))
                st.session_state.fx_assumptions = _shared(
                    "fx_assumptions", lambda: fx_store.load_from_github(_ec_repo, _gh_token))
                st.session_state.qa_findings = _shared(
                    "qa_findings", lambda: qa_extract.load_from_github(_ec_repo, _gh_token))
                st.session_state.consensus_manual_map = fund.load_manual_from_github(_ec_repo, _gh_token)
                st.session_state.consensus_run        = fund.load_run_manifest_from_github(_ec_repo, _gh_token)
                st.session_state.consensus_loaded_ts  = now_local()
            except Exception as _ce:
                print(f"Consensus load error: {_ce}")

        # The Screener tab owns the price map but renders *after* this one, so on
        # a first paint it is still empty. Load it here behind its own sentinel
        # rather than reordering the tabs.
        if not st.session_state.research_prices_map and not st.session_state.research_prices_attempted:
            st.session_state.research_prices_attempted = True
            try:
                st.session_state.research_prices_map = _shared(
                    "prices_map", lambda: load_prices_from_github(_ec_repo, _gh_token))
            except Exception as _pe:
                print(f"Research price load error: {_pe}")

        _fc_map = fund.apply_manual_overrides(
            st.session_state.consensus_map.get(_rcode, {}),
            st.session_state.consensus_manual_map.get(_rcode, {}))
        _fundrow = st.session_state.fundamentals_map.get(_rcode, {})
        _in_400 = _rcode in (st.session_state.jpx400_map or {})

        if _fc_map or _in_400:
            if _toggle_section("📈 Forecasts, consensus & valuation",
                               "research_forecast_open", default=True):
                if not _fc_map:
                    st.markdown(
                        '<div class="empty-state">In the JPX-Nikkei 400, but no forecast data '
                        'collected yet — run the <strong>Weekly Consensus and Fundamentals</strong> '
                        'action (it needs a JQUANTS_API_KEY repo secret).</div>',
                        unsafe_allow_html=True)
                else:
                    # The price the panel values at: the latest close, or one typed
                    # in the "Value at another price" popover for a what-if. Read
                    # from the widget's state here, drawn below the summary card.
                    # Not saved; the Watchlist and Valuation Screen keep the close.
                    _pxk = f"research_px_{_rcode}"
                    _close = (st.session_state.research_prices_map or {}).get(_rcode)
                    _pd = _price_date(_rcode)
                    _px_in = st.session_state.get(_pxk) or None
                    _vi = _valuation_inputs(_rcode, _rmcap, _px_in)
                    _price, _shares, _mcap = _vi["price"], _vi["shares"], _vi["mcap"]
                    _years, _get, _src = _vi["years"], _vi["get"], _vi["src"]
                    _profile, _split_factor = _vi["profile"], _vi["split_factor"]
                    _close_txt = ((f"¥{_close:,.0f}" + (f" on {_safe_text(_pd)}" if _pd else ""))
                                  if _close else "")

                    # A what-if price is never hidden: while one is set, it is
                    # stated above every figure it changes.
                    if _px_in:
                        _dv = (_px_in / _close - 1) if _close else None
                        with st.container(key="research_px_active"):
                            _w1, _w2 = st.columns([5, 1], vertical_alignment="center")
                            with _w1:
                                st.markdown(
                                    f'<div class="fc-note fc-warn">Valued at <b>¥{_px_in:,.0f}</b> — your '
                                    f'price, not the close'
                                    + (f' ({_dv * 100:+.1f}% vs the close of {_close_txt})' if _dv is not None else '')
                                    + '.</div>', unsafe_allow_html=True)
                            with _w2:
                                st.button("↺ Reset to close", key=f"{_pxk}_reset",
                                          on_click=lambda k=_pxk: st.session_state.update({k: None}))

                    # Forward view first: the summary card, its flags and the
                    # three charts. The full table follows as the detail.
                    _fc_forward(_rcode, _rname, _fc_map, _vi, _fundrow)

                    with st.container(key="research_px_row"):
                        _sp, _pc = st.columns([4, 1])
                        with _pc:
                            with st.popover("¥ Value at another price"):
                                with st.container(key="research_px_pop"):
                                    _l, _r = st.columns([1, 1.15], vertical_alignment="center")
                                    with _l:
                                        st.markdown('<div class="px-label">Value at price ¥</div>',
                                                    unsafe_allow_html=True)
                                    with _r:
                                        st.number_input(
                                            "Value at price ¥", min_value=0.0, value=None, step=10.0,
                                            format="%.0f", key=_pxk, label_visibility="collapsed",
                                            placeholder=(f"{_close:,.0f}" if _close else "price"))
                                    st.markdown(
                                        '<div class="fc-note">'
                                        + (f'Valued at the latest close {_close_txt}' if _close
                                           else 'No close on file')
                                        + '; market cap = that price × shares outstanding. Type a '
                                          'price to see every multiple in this panel at it. Not saved.'
                                          '</div>', unsafe_allow_html=True)

                    _fc_render({
                        "one_offs": _one_offs_for(_rcode),
                        "years": _years, "get": _get, "src": _src,
                        "vals": _vi["vals"],
                        "fundrow": _fundrow, "price": _price, "mcap": _mcap,
                        "profile": _profile, "split_factor": _split_factor,
                        "revisions": (st.session_state.get("guidance_history") or {}).get(_rcode, {}),
                        "liquidity": (st.session_state.get("liquidity_map") or {}).get(_rcode, {}),
                        "fx_beta": (st.session_state.get("fx_beta_map") or {}).get(_rcode, {}),
                        "fx_assumptions": (st.session_state.get("fx_assumptions") or {}).get(_rcode, {}),
                        "qa_events": (st.session_state.get("qa_findings") or {}).get(_rcode, []),
                        # Live spot from the Markets tab's own fetch, keyed the
                        # way fx_store expects. Empty until that tab has run,
                        # which is the correct behaviour: no spot, no flag.
                        "spot": {
                            "USD/JPY": ((st.session_state.get("market_data") or {})
                                        .get("forex", {}).get("usdjpy", {}) or {}).get("price"),
                            "EUR/JPY": ((st.session_state.get("market_data") or {})
                                        .get("forex", {}).get("eurjpy", {}) or {}).get("price"),
                            "CNY/JPY": ((st.session_state.get("market_data") or {})
                                        .get("forex", {}).get("cnyjpy", {}) or {}).get("price"),
                        },
                        # The table shows a handful of years; the collector keeps
                        # three of actuals. A share-count trend wants all of them.
                        "allmap": _fc_map,
                    })
                    # Exporting is one click on what is already on screen, so
                    # it stays out in the open; editing gets a fold of its own.
                    _fc_balance(_rcode, _fc_map, _vi, _fundrow)
                    _fc_exports(_rcode, _rname, _fc_map)
                    # Folded away by default. Filling gaps is occasional work
                    # — it is the table and the multiples the panel is opened
                    # for — and a data-editor grid plus a file uploader below
                    # them is most of a screen the reader has to scroll past
                    # every time to reach the sections beneath.
                    if _toggle_section("🛠️  Edit", "research_fc_edit_open"):
                        # Two ways into the same override store. Typing is first
                        # because it always works — the screenshot reader needs an
                        # API key, and half of what is missing here is a single
                        # figure that is faster typed than captured.
                        # Results day first: on the day a company reports,
                        # it is the one screen that takes everything the
                        # result changes. The grid stays for corrections.
                        _edit_box = st.container(key="research_edit_tabs")
                        _tab_rd, _tab_type, _tab_bs, _tab_shot, _tab_fx, _tab_qa = _edit_box.tabs(
                            ["📋 Results day", "✏️ Type or correct values",
                             "🏦 Balance sheet & cash flow",
                             "📸 Read a screenshot", "💴 Read FX assumptions",
                             "🗣️ Read a Q&A"])
                        with _tab_rd:
                            _fc_results_day(_rcode, _rname, _fc_map, _profile, _fundrow)
                        with _tab_type:
                            _fc_typed(_rcode, _rname, _years, _fc_map, _profile)
                        with _tab_bs:
                            _fc_typed_fin(_rcode, _fc_map, _vi, _fundrow)
                        with _tab_shot:
                            _fc_screenshots(_rcode, _rname, _years)
                        with _tab_fx:
                            _fc_fx(_rcode, _rname, _years)
                        with _tab_qa:
                            _fc_qa(_rcode, _rname)

        # ── Results notes ─────────────────────────────────────────────────
        # Closed by default; the count says whether there is anything inside.
        _n_rn = len(_notes_for(_rcode))
        if _toggle_section(f"📝 Results notes{f' ({_n_rn})' if _n_rn else ''}",
                           "research_notes_open"):
            _fc_notes(_rcode, _fc_map or {})

        # ── Track record ──────────────────────────────────────────────────
        # Read off the estimates log and the capital-events store: how each
        # result compared with what was expected going in, every revision,
        # and what the company has done with its cash.
        if _toggle_section("🕰️ Track record — results, revisions & capital returns",
                           "research_history_open"):
            # The profile is worked out here rather than borrowed from the
            # forecast section, which may be folded away and never have run.
            _fc_history(_rcode, _rname, _fc_map or {},
                        _valuation_inputs(_rcode)["profile"] if _fc_map else "general",
                        _fundrow or {})

        # ── One-offs & anomalies ──────────────────────────────────────────
        # What makes a quarter unrepresentative: logged items (which drive the
        # table's "ex one-offs" line), TDnet notices announcing one, and
        # quarters whose numbers look out of line with the company's history.
        if _fc_map:
            _n_oo = len(_one_offs_for(_rcode))
            if _toggle_section(f"⚠️ One-offs & anomalies{f' ({_n_oo} logged)' if _n_oo else ''}",
                               "research_oneoffs_open"):
                _fc_one_offs(_rcode, _fc_map, _valuation_inputs(_rcode))

        # ── Management, board & ownership ───────────────────────────────
        # Read out of the yuho on a button press (yuho_extract.py), with the
        # 5%-rule filings and the AGM vote beside it (holders_extract.py).
        # Nothing here runs by itself: the yuho is annual, so one press per
        # company per year, and the card says when a newer filing exists.
        def _yuho_for(_code: str) -> list:
            if "yuho_map" not in st.session_state:
                try:
                    st.session_state.yuho_map = YX.load_from_github(_ec_repo, _gh_token)
                except Exception as _e:
                    print(f"yuho extracts load error: {_e}")
                    st.session_state.yuho_map = {}
            return st.session_state.yuho_map.get(_code, [])

        def _holders_for(_code: str) -> list:
            if "holders_map" not in st.session_state:
                try:
                    st.session_state.holders_map = HX.load_from_github(_ec_repo, _gh_token)
                except Exception as _e:
                    print(f"holders/votes load error: {_e}")
                    st.session_state.holders_map = {}
            return st.session_state.holders_map.get(_code, [])

        def _ybn(_v, _dp=1):
            return "—" if not _v else f"¥{_v / 1e9:,.{_dp}f}bn"

        def _ym(_v):
            return "—" if not _v else f"¥{_v / 1e6:,.0f}m"

        def _pct_or_dash(_v, _dp=1):
            return "—" if _v is None else f"{_v * 100:.{_dp}f}%"

        def _pct2(_v):
            """A percentage already in percent, two places, or a dash."""
            return "—" if _v is None else f"{_v:.2f}%"

        def _plain_num(_v):
            return f"{_v:,.0f}" if float(_v).is_integer() else f"{_v:,.1f}"

        def _fc_people(_rcode, _rname, _fc_map, _fundrow):
            _idx_rows = _edinet_idx.get(_rcode, [])
            _entries = _yuho_for(_rcode)
            _latest = _entries[0] if _entries else None
            _filings = YX.yuho_filings(_idx_rows, _rcode)
            _newest = _filings[0] if _filings else None
            _price = (st.session_state.get("research_prices_map") or {}).get(_rcode)
            _vi = _valuation_inputs(_rcode) if _fc_map else {}
            _mcap = _vi.get("mcap") if _vi else None
            _equity = FIN.latest_balance(_fundrow or {}).get("sh_equity")
            _last_capex = _last_da = None
            if _fc_map and _vi:
                try:
                    _, _, _hist, _ = _fin_for(_rcode, _fc_map, _vi, _fundrow)
                    _fy_rows = sorted((k, v) for k, v in _hist.items() if k[1] == "FY")
                    if _fy_rows:
                        _lr = _fy_rows[-1][1]
                        _last_capex = abs(_lr.get("capex")) if _lr.get("capex") else None
                        _last_da = _lr.get("dep_amort")
                except Exception as _e:
                    print(f"capex history read error: {_e}")

            # ── The card ──────────────────────────────────────────────
            def _nm(_jp, _en):
                """A name as printed, with its romanisation where the read gave one."""
                return (_safe_text(_jp) + (f' <span class="yx-sub">{_safe_text(_en)}</span>' if _en else ''))

            def _bullets(_items):
                _items = [i for i in _items if i]
                if _items:
                    st.markdown('<ul class="yx-list">' + "".join(f'<li>{i}</li>' for i in _items)
                                + '</ul>', unsafe_allow_html=True)

            if _latest:
                _secs = _latest.get("sections") or {}
                _stale = bool(_newest and _newest.get("DocID") != _latest.get("doc_id")
                              and (_newest.get("PeriodEnd") or "") > (_latest.get("period_end") or ""))
                st.markdown(
                    f'<div class="fc-qhead">From the {_safe_text(_latest["fy"])} yuho '
                    f'(filed {_safe_text(_latest["date"])}) · read {_safe_text(_latest.get("read_on", ""))}'
                    + (f' · <span class="fc-neg">a newer yuho ({_safe_text(YX.fy_label(_newest["PeriodEnd"]))}, '
                       f'filed {_safe_text((_newest.get("SubmitDateTime") or "")[:10])}) is in the index — '
                       f're-read below</span>' if _stale else '') + '</div>', unsafe_allow_html=True)

                # Board, then management
                _osec = _secs.get("officers") or {}
                _brd, _mgmt, _subs = YX.board_and_management(_osec)
                _fyy = int(_latest["fy"][2:]) if _latest.get("fy", "").startswith("FY") else None
                _asof = _latest.get("date") or ""

                def _age_txt(_o):
                    _a = YX.age_of(_o, _asof)
                    return "—" if not _a else (f"{_a[0]}" if _a[1] else f"~{_a[0]}")

                def _title_txt(_o):
                    _en, _jp = _o.get("title_en") or "", _o.get("title") or ""
                    return (_safe_text(_en) + (f' <span class="yx-sub">{_safe_text(_jp)}</span>' if _jp else '')
                            if _en else _safe_text(_jp))

                def _joined_txt(_o):
                    _j = _o.get("joined_company_year") or 0
                    return (f'{_j} ({_fyy - _j}y)' if _j and _fyy else (str(_j) if _j else "—"))

                st.markdown('<div class="fc-qhead">Board of directors'
                            + (f' — {len(_brd)}' if _brd else '') + '</div>', unsafe_allow_html=True)
                _bullets([_safe_text(b) for b in YX.bias_points(_latest, _price)])
                if _brd:
                    _h = ('<table class="tr-table tr-steps"><tr><th>Name</th><th>Title</th><th>Age</th>'
                          '<th>Joined</th><th>Director since</th><th>Background</th><th>Career</th>'
                          '<th>Shares</th></tr>')
                    for _o in _brd:
                        _tags = ", ".join(YX._TAG_LABEL.get(t, t) for t in _o["background_tags"][:4])
                        _sh = (f'{_o["shares_held"]:,}'
                               + (f'<br><span class="yx-sub">¥{_o["shares_held"] * _price / 1e6:,.0f}m</span>'
                                  if _price and _o["shares_held"] else '')
                               if _o["shares_held"] else "—")
                        _flag = " ".join(k for k, v in (("CEO", _o["is_ceo"]), ("Chair", _o["is_chair"]),
                                                        ("CFO", _o["is_cfo"])) if v)
                        _h += (f'<tr><td><b>{_nm(_o["name"], _o.get("name_en"))}</b>'
                               + (f'<br><span class="fc-pastest">{_flag}</span>' if _flag else '')
                               + ('<br><span class="fc-na">outside</span>' if _o["outside"] else '')
                               + f'</td><td>{_title_txt(_o)}</td><td>{_age_txt(_o)}</td>'
                               f'<td>{_joined_txt(_o)}</td><td>{_o["director_since_year"] or "—"}</td>'
                               f'<td>{_safe_text(_tags) or "—"}</td>'
                               f'<td>{_safe_text(_o.get("career_summary") or "") or "—"}</td>'
                               f'<td style="text-align:right">{_sh}</td></tr>')
                    st.markdown(_h + '</table>', unsafe_allow_html=True)
                    if _subs:
                        st.markdown('<div class="fc-note">Substitute director (not on the board): '
                                    + " · ".join(_nm(o["name"], o.get("name_en")) for o in _subs)
                                    + '</div>', unsafe_allow_html=True)
                else:
                    st.markdown('<div class="fc-note fc-warn">No board in this read. Re-read the yuho '
                                'below.</div>', unsafe_allow_html=True)

                st.markdown('<div class="fc-qhead">Senior management (executive officers not on the board)'
                            + (f' — {len(_mgmt)}' if _mgmt else '') + '</div>', unsafe_allow_html=True)
                if _mgmt:
                    _h = ('<table class="tr-table tr-steps"><tr><th>Name</th><th>Title</th><th>Age</th>'
                          '<th>Joined</th><th>Career</th></tr>')
                    for _o in _mgmt:
                        _h += (f'<tr><td><b>{_nm(_o["name"], _o.get("name_en"))}</b></td>'
                               f'<td>{_title_txt(_o)}</td><td>{_age_txt(_o)}</td><td>{_joined_txt(_o)}</td>'
                               f'<td>{_safe_text(_o.get("career_summary") or "") or "—"}</td></tr>')
                    st.markdown(_h + '</table>', unsafe_allow_html=True)
                    if not any(YX.age_of(_o, _asof) for _o in _mgmt):
                        st.markdown('<div class="fc-note">The yuho lists executive officers who are not '
                                    'directors by name and title only, so their ages are not given.</div>',
                                    unsafe_allow_html=True)
                else:
                    st.markdown('<div class="fc-note">None listed in this read'
                                + (' — re-read the yuho to pick up executive officers.' if _brd else '.')
                                + '</div>', unsafe_allow_html=True)

                # Cross-shareholdings
                _ch = YX.cross_holdings_read(_latest, _mcap, _equity)
                _chs = _secs.get("cross_holdings") or {}
                if _ch:
                    st.markdown('<div class="fc-qhead">Cross-shareholdings</div>', unsafe_allow_html=True)
                    _items = [f"<b>{_ch['issues']} issues</b>, book value <b>{_ybn(_ch['total_jpy'])}</b>",
                              f"{_pct_or_dash(_ch['pct_mcap'])} of market cap · "
                              f"{_pct_or_dash(_ch['pct_equity'], 0)} of shareholders' equity"]
                    if _ch["named"]:
                        _items.append(f"{_ch['mutual']} of the {_ch['named']} named issuers hold this "
                                      "company's shares in return")
                        _items.append(f"{_ch['vague_purpose']} of {_ch['named']} held for a generic "
                                      "\"business relationship\"; "
                                      f"{_ch['named'] - _ch['vague_purpose']} with a specific or "
                                      "quantified rationale")
                    _items.append("Reduction commitment: <b>" + ("stated" if _ch["reduction_stated"] else "none stated") + "</b>")
                    _items += [f"Policy: {_safe_text(b)}" for b in YX.policy_bullets(_chs)]
                    _bullets(_items)
                    if _chs.get("issues"):
                        _h = ('<table class="tr-table tr-steps"><tr><th>Issuer</th><th>Book ¥bn</th>'
                              '<th>Purpose</th><th>Mutual</th><th>Change</th></tr>')
                        for _x in _chs["issues"][:12]:
                            _h += (f'<tr><td>{_nm(_x.get("name_en") or _x["name"], _x["name"] if _x.get("name_en") else "")}</td>'
                                   f'<td style="text-align:right">{_x["book_value_jpy"] / 1e9:,.1f}</td>'
                                   f'<td>{_safe_text(_x["purpose"])}</td>'
                                   f'<td>{"yes" if _x["holds_our_shares"] else "—"}</td>'
                                   f'<td>{_safe_text(_x["change"])}</td></tr>')
                        st.markdown(_h + '</table>', unsafe_allow_html=True)
                        if len(_chs["issues"]) > 12:
                            st.markdown(f'<div class="fc-note">Largest 12 of {len(_chs["issues"])} named.</div>',
                                        unsafe_allow_html=True)

                # Capex
                _cx = YX.capex_read(_latest, _last_capex, _last_da)
                _cxs = _secs.get("capex") or {}
                if _cx:
                    st.markdown('<div class="fc-qhead">Capex — last year and the plan</div>',
                                unsafe_allow_html=True)
                    _items = [f"Spent last year: <b>{_ybn(_cx['actual_jpy'])}</b>"
                              + (f" across {len(_cxs.get('actual_by_segment') or [])} segments"
                                 if _cxs.get("actual_by_segment") else "")]
                    if _cx["lines"]:
                        _pl = (f"Plan: <b>{_ybn(_cx['plan_total_jpy'])}</b> over {_cx['lines']} "
                               f"line{'s' if _cx['lines'] != 1 else ''}; {_ybn(_cx['plan_paid_jpy'])} paid, "
                               f"<b>{_ybn(_cx['remaining_jpy'])} remaining</b>")
                        if _cx["remaining_vs_actual"] is not None:
                            _pl += f" = {_cx['remaining_vs_actual']:.1f}× last year's capex"
                        if _cx["remaining_vs_da"] is not None:
                            _pl += f", {_cx['remaining_vs_da']:.1f}× D&A"
                        _items.append(_pl)
                    else:
                        _items.append("Plan: <b>no significant new-facility plan stated</b>")
                    if _cxs.get("funding_summary"):
                        _items.append(f"Funding: {_safe_text(_cxs['funding_summary'])}")
                    if _cxs.get("notes"):
                        _items.append(_safe_text(_cxs["notes"]))
                    _bullets(_items)
                    if _cxs.get("actual_by_segment"):
                        _h = ('<table class="tr-table tr-steps"><tr><th>Segment</th><th>Spent ¥bn</th>'
                              '<th>On what</th></tr>')
                        for _sg in _cxs["actual_by_segment"]:
                            _h += (f'<tr><td>{_safe_text(_sg["segment"])}</td>'
                                   f'<td style="text-align:right">{_sg["amount_jpy"] / 1e9:,.1f}</td>'
                                   f'<td>{_safe_text(_sg["what"])}</td></tr>')
                        st.markdown(_h + '</table>', unsafe_allow_html=True)
                    if _cxs.get("plan"):
                        _h = ('<table class="tr-table tr-steps"><tr><th>Site</th><th>Segment</th><th>What</th>'
                              '<th>Planned ¥bn</th><th>Paid</th><th>Finish</th><th>Funding</th></tr>')
                        for _p in _cxs["plan"]:
                            _h += (f'<tr><td>{_safe_text(_p["site"])}'
                                   + (f' <span class="fc-na">{_safe_text(_p["location"])}</span>' if _p["location"] else '')
                                   + f'</td><td>{_safe_text(_p["segment"])}</td><td>{_safe_text(_p["description"])}'
                                   + (f' <span class="fc-na">{_safe_text(_p["capacity_note"])}</span>' if _p["capacity_note"] else '')
                                   + f'</td><td style="text-align:right">{_p["planned_total_jpy"] / 1e9:,.1f}</td>'
                                   f'<td style="text-align:right">{_p["paid_to_date_jpy"] / 1e9:,.1f}</td>'
                                   f'<td>{_safe_text(_p["finish"])}</td><td>{_safe_text(_p["funding"])}</td></tr>')
                        st.markdown(_h + '</table>', unsafe_allow_html=True)

                # Director pay
                _pay = _secs.get("exec_pay") or {}
                if _pay.get("by_class") or _pay.get("individuals"):
                    _tot = sum(c["total_jpy"] for c in (_pay.get("by_class") or []))
                    st.markdown('<div class="fc-qhead">Director pay'
                                + (f' — {_ym(_tot)} in total' if _tot else '') + '</div>',
                                unsafe_allow_html=True)
                    _h = ('<table class="tr-table"><tr><th>Class</th><th>Total ¥m</th><th>People</th>'
                          '<th>Avg ¥m</th><th>Fixed</th><th>Performance</th><th>Stock</th></tr>')
                    for _c in _pay.get("by_class") or []:
                        _n_ = _c["headcount"] or 0
                        _h += (f'<tr><td>{_safe_text(_c["class_name"])}</td>'
                               f'<td>{_c["total_jpy"] / 1e6:,.0f}</td><td>{_n_ or "—"}</td>'
                               f'<td>{(_c["total_jpy"] / _n_ / 1e6):,.0f}</td>' if _n_ else
                               f'<tr><td>{_safe_text(_c["class_name"])}</td>'
                               f'<td>{_c["total_jpy"] / 1e6:,.0f}</td><td>—</td><td>—</td>')
                        _h += "".join(f'<td>{(v / 1e6):,.0f}</td>' if v else '<td>—</td>'
                                      for v in (_c["fixed_jpy"], _c["performance_jpy"], _c["stock_jpy"]))
                        _h += '</tr>'
                    for _ind in _pay.get("individuals") or []:
                        _h += (f'<tr class="tr-adj"><td>{_nm(_ind["name"], _ind.get("name_en"))} '
                               f'<span class="fc-na">{_safe_text(_ind["title"])}</span></td>'
                               f'<td>{_ind["total_jpy"] / 1e6:,.0f}</td><td colspan="5" style="text-align:left">'
                               'named individually (¥100m or more)</td></tr>')
                    st.markdown(_h + '</table>', unsafe_allow_html=True)
                    _bullets([_safe_text(b) for b in YX.policy_bullets(_pay)])

                if _latest.get("errors"):
                    st.markdown('<div class="fc-note fc-warn">Sections that could not be read: '
                                + " · ".join(f'{_safe_text(k)} — {_safe_text(v[:120])}'
                                             for k, v in _latest["errors"].items())
                                + '. Re-read to try again.</div>', unsafe_allow_html=True)

            # ── Reading a yuho: fetch first (numbers, free), then read ───
            st.markdown('<div class="fc-qhead">Read a yuho</div>', unsafe_allow_html=True)
            if not _filings:
                st.markdown('<div class="fc-note">No 有価証券報告書 for this company in the EDINET '
                            'index yet.</div>', unsafe_allow_html=True)
                return
            _api_key = get_secret("ANTHROPIC_API_KEY")
            _read_ids = {e.get("doc_id") for e in _entries}
            _pick = st.selectbox(
                "Which yuho", options=[f["DocID"] for f in _filings[:4]],
                format_func=lambda d: next(
                    (f'{YX.fy_label(f["PeriodEnd"])} — filed {(f.get("SubmitDateTime") or "")[:10]}'
                     + (' (already read)' if d in _read_ids else '')
                     for f in _filings if f["DocID"] == d), d),
                key=f"yx_pick_{_rcode}", label_visibility="collapsed")
            _filing = next(f for f in _filings if f["DocID"] == _pick)
            _pkey = f"yx_prep_{_rcode}_{_pick}"
            _c1, _c2 = st.columns([1, 3])
            with _c1:
                if st.button("⬇️ Fetch the filing", key=f"yx_fetch_{_rcode}_{_pick}",
                             disabled=not _edinet_api_key, use_container_width=True):
                    with st.spinner("Fetching the tagged data from EDINET…"):
                        try:
                            _zip = YX.fetch_csv_zip(_pick, _edinet_api_key)
                            st.session_state[_pkey] = YX.prepare(
                                _zip, (_filing.get("SubmitDateTime") or "")[:10])
                        except Exception as _fe:
                            st.session_state.pop(_pkey, None)
                            st.warning(f"Could not fetch that filing: {_fe}")
            with _c2:
                if not _edinet_api_key:
                    st.markdown('<div class="fc-note">EDINET_API_KEY is not set in Streamlit Secrets, '
                                'so filings cannot be fetched.</div>', unsafe_allow_html=True)
                else:
                    st.markdown('<div class="fc-note">Step 1 fetches the filing (no AI, no cost) and '
                                'shows what it has; step 2 reads the board, cross-holdings, the capex '
                                'plan and pay, and saves the card. Only the extracted figures are '
                                'stored, never the document.</div>', unsafe_allow_html=True)
            _prep = st.session_state.get(_pkey)
            if _prep:
                _nblk = len(_prep.get("catalog") or [])
                _unmatched = [c for c in (_prep.get("catalog") or []) if not c["kind"]][:6]
                _board = _prep.get("officers") or {}
                _nboard = len(_board.get("officers") or [])
                _model_board = (not _nboard) and bool(_prep["blocks"].get("officers"))
                _found = [k for k in sorted(_prep["blocks"]) if k not in ("major_shareholders", "share_status")]
                st.markdown('<div class="fc-note">Sections found: '
                            + (", ".join(_found).replace("_", " ") or "none")
                            + f' (of {_nblk} text blocks in the filing). '
                            + (f'<b>Board: {_nboard} officers parsed from the table, no AI.</b>' if _nboard else
                               '<b>Board: the officers section is plain text in this filing, so the model '
                               'reads it</b> (a fraction of a cent on Haiku).' if _model_board else
                               '<b>No officers section found.</b>')
                            + (' Largest blocks not taken for any section: ' + ", ".join(
                                f'{_safe_text(c["label"] or c["element"])} ({c["chars"]:,} chars)'
                                for c in _unmatched) + '.' if _unmatched and len(_found) < 4 else '')
                            + '</div>', unsafe_allow_html=True)
                _m1, _m2 = st.columns([1.2, 2])
                with _m1:
                    _model = st.selectbox(
                        "Model", list(YX.MODEL_CHOICES),
                        format_func=lambda m: f"{m.replace('claude-', '')}  (${models.price(m)[0]:g} / "
                                              f"${models.price(m)[1]:g} per MTok)",
                        key=f"yx_model_{_rcode}", label_visibility="collapsed",
                        help="What reads the sections. Haiku reads a table against a fixed schema "
                             "well; pick a larger one if a read looks wrong.")
                with _m2:
                    _summ_on = st.checkbox(
                        "English career summaries and romanised names for the board (Haiku, well under 1¢)",
                        value=True, key=f"yx_summ_{_rcode}", disabled=not _nboard)
                _est = YX.estimate_cost(_prep["blocks"], _model, include_officers=_model_board)
                _jobs = _est["jobs"]
                st.markdown(f'<div class="fc-note">Reading {", ".join(_jobs).replace("_", " ") or "nothing"} '
                            f'is about ${_est["usd"]:.3f} ({_est["input_tokens"]:,} input tokens, estimated) '
                            f'on <code>{_model}</code>.</div>', unsafe_allow_html=True)
                if not _api_key:
                    st.markdown('<div class="fc-note">ANTHROPIC_API_KEY is not set in Streamlit '
                                'Secrets, so the sections cannot be read; a parsed board can still be '
                                'saved.</div>', unsafe_allow_html=True)
                if st.button(f"🏛️ Read and save (~${_est['usd']:.2f})",
                             key=f"yx_go_{_rcode}_{_pick}", type="primary",
                             disabled=not (_nboard or (_api_key and _jobs))):
                    _status = st.status("Reading the yuho…", expanded=True)
                    _secs, _errs, _use = {}, {}, {"input": 0, "output": 0, "usd": 0.0}
                    if _api_key and _jobs:
                        _secs, _errs, _use = YX.read_blocks(
                            _prep["blocks"], _api_key, _rcode, _rname,
                            progress=lambda k: _status.write(f"Reading {k.replace('_', ' ')}…"),
                            model=_model, include_officers=_model_board)
                    if _nboard:
                        if _summ_on and _api_key:
                            _status.write("English career summaries…")
                            try:
                                _board, _u2 = YX.summarise_careers(_board, _api_key, _rcode, _rname)
                                for _k in ("input", "output", "usd"):
                                    _use[_k] += _u2.get(_k, 0)
                            except Exception as _xe:
                                _errs["career_summaries"] = str(_xe)[:300]
                        _secs["officers"] = _board
                    _entry = YX.build_entry(_filing, _prep, _secs, _errs, _use,
                                            now_local().date().isoformat(), _model)
                    _ok, _m = YX.save_via_github(_ec_repo, _gh_token, _rcode, _entry)
                    st.session_state.yuho_map = CE.apply(st.session_state.get("yuho_map") or {},
                                                         _rcode, [_entry], ())
                    st.session_state.pop(_pkey, None)
                    _status.update(label="Done", state="complete", expanded=False)
                    _nb = len((_secs.get("officers") or {}).get("officers") or [])
                    _msg = (f"Saved the {_entry['fy']} yuho: board of {_nb}"
                            + (f", {', '.join(k.replace('_', ' ') for k in _secs if k != 'officers')}"
                               if len([k for k in _secs if k != 'officers']) else "")
                            + f" (${_use['usd']:.3f}). "
                            + (f"Could not read: {', '.join(_errs)}. " if _errs else "")
                            + (_m if _ok else f"Kept for this session, not saved: {_m}"))
                    st.session_state.research_flash = ("success" if _ok else "warning", _msg)
                    st.rerun()

            # ── 5%-rule filings ───────────────────────────────────────
            _lh = HX.large_holding_rows(_idx_rows, _rcode)
            _stored = {e["id"]: e for e in _holders_for(_rcode)}
            for _r in _lh:
                _s = _stored.get(_r["id"])
                if _s:
                    _r.update({k: _s.get(k) for k in ("pct", "prev_pct", "purpose")})
            if _lh:
                _summ = HX.holders_summary(_lh)
                _gen = [r for r in _lh if not r["special"]]
                _act = [s for s in _summ if s["activist"]]
                st.markdown('<div class="fc-qhead">5% holders — '
                            f'{len(_summ)} filer{"s" if len(_summ) != 1 else ""}, '
                            f'{len({r["holder"] for r in _gen})} general (non-特例)'
                            + (f', <span class="fc-neg">{len(_act)} activist</span>' if _act else '')
                            + '</div>', unsafe_allow_html=True)
                _h = ('<table class="tr-table tr-steps"><tr><th>Holder</th><th>Latest</th><th>Filings</th>'
                      '<th>Filer type</th><th>%</th><th>Prev %</th><th>Purpose</th></tr>')
                for _s in _summ[:15]:
                    _h += (f'<tr><td>{_safe_text(_s["holder"])}'
                           + (f' <span class="fc-neg">{_safe_text(_s["activist"])}</span>' if _s["activist"] else '')
                           + f'</td><td>{_safe_text(_s["latest"])} ({_safe_text(_s["latest_kind"])})</td>'
                           f'<td style="text-align:right">{_s["filings"]}</td>'
                           f'<td>{"passive (特例)" if _s["special"] else "general"}</td>'
                           f'<td style="text-align:right">{_pct2(_s["pct"])}</td>'
                           f'<td style="text-align:right">{_pct2(_s["prev_pct"])}</td>'
                           f'<td>{_safe_text(HX.purpose_read(_s["purpose"]) or "")}</td></tr>')
                st.markdown(_h + '</table>', unsafe_allow_html=True)
                _todo = [r for r in _gen if r.get("pct") is None][:12]
                if _todo and _edinet_api_key:
                    if st.button(f"📥 Read % and purpose for {len(_todo)} general filing"
                                 f"{'s' if len(_todo) != 1 else ''} (no AI)",
                                 key=f"hx_lh_{_rcode}"):
                        _new = []
                        with st.spinner("Fetching the filings…"):
                            for _r in _todo:
                                try:
                                    _rows = YX.parse_csv_zip(YX.fetch_csv_zip(_r["doc_id"], _edinet_api_key))
                                    _p = HX.parse_large_holding(_rows)
                                except Exception as _fe:
                                    print(f"5% filing {_r['doc_id']}: {_fe}")
                                    continue
                                _new.append({"id": _r["id"], "date": _r["date"], "holder": _r["holder"],
                                             "kind": _r["kind"], "special": _r["special"],
                                             "pct": _p["pct"], "prev_pct": _p["prev_pct"],
                                             "purpose": _p["purpose"], "event_date": _p["event_date"]})
                        if _new:
                            _ok, _m = HX.save_via_github(_ec_repo, _gh_token, _rcode, _new)
                            st.session_state.holders_map = CE.apply(
                                st.session_state.get("holders_map") or {}, _rcode, _new, ())
                            st.session_state.research_flash = (
                                "success" if _ok else "warning",
                                f"Read {len(_new)} of {len(_todo)} filings. "
                                + (_m if _ok else f"Kept for this session, not saved: {_m}"))
                        else:
                            st.session_state.research_flash = ("warning", "None of the filings could be read.")
                        st.rerun()
                elif _todo:
                    st.markdown('<div class="fc-note">Percentages need the filings themselves '
                                '(EDINET_API_KEY).</div>', unsafe_allow_html=True)
            else:
                # Rows collected before the index recorded whose shares a filing
                # is about cannot answer this, so say from when it can.
                _since = _shared("edinet_subjects_since", lambda: subjects_since(
                    r for rows in _edinet_idx.values() for r in rows))
                st.markdown('<div class="fc-qhead">5% holders — '
                            + (f'no filing about this company since {_safe_text(_since)}' if _since else
                               'not collected yet: run the "Backfill EDINET Filings" GitHub Action once')
                            + '</div>', unsafe_allow_html=True)

            # ── The AGM vote ──────────────────────────────────────────
            _agms = sorted([e for e in _holders_for(_rcode) if e["id"].startswith("agm_")],
                           key=lambda e: e.get("fy", ""), reverse=True)
            _offs = ((_latest or {}).get("sections") or {}).get("officers", {}).get("officers") or []
            if _agms:
                _a = _agms[0]
                _prior = _agms[1] if len(_agms) > 1 else None
                _rd = HX.agm_read(_a, _offs, _prior)
                _bits = [f'{_a.get("agm_date") or _a.get("date")}', f'{_rd.get("n", 0)} resolutions']
                if _rd.get("ceo"):
                    _n, _p = _rd["ceo"]
                    _cls = "fc-neg" if _p < HX.LOW_APPROVAL else "fc-pos"
                    _bits.append(f'CEO {_safe_text(_n)} <span class="{_cls}">{_p:.1f}%</span>'
                                 + (f' (prior {_rd["ceo_prior"]:.1f}%)' if _rd.get("ceo_prior") else ''))
                if _rd.get("median") is not None:
                    _bits.append(f'median director {_rd["median"]:.1f}%')
                if _rd.get("weakest"):
                    _bits.append(f'weakest {_safe_text(_rd["weakest"][0])} {_rd["weakest"][1]:.1f}%')
                if _rd.get("shareholder_proposals"):
                    _bits.append(f'{len(_rd["shareholder_proposals"])} shareholder proposal'
                                 f'{"s" if len(_rd["shareholder_proposals"]) != 1 else ""}')
                st.markdown(f'<div class="fc-qhead">AGM vote {_safe_text(_a["fy"])} — ' + " · ".join(_bits)
                            + '</div>', unsafe_allow_html=True)
                if _rd.get("low"):
                    st.markdown('<div class="fc-note fc-warn">Under '
                                f'{HX.LOW_APPROVAL:.0f}%: ' + " · ".join(
                                    f'{_safe_text(n)} {p:.1f}%' for n, p in _rd["low"]) + '</div>',
                                unsafe_allow_html=True)
                if _rd.get("drops"):
                    st.markdown('<div class="fc-note fc-warn">Down 5+ points on last year: ' + " · ".join(
                        f'{_safe_text(n)} {a:.1f}% → {b:.1f}%' for n, a, b in _rd["drops"]) + '</div>',
                        unsafe_allow_html=True)
                _prior_by = HX.prior_lookup(_prior)
                _h = ('<table class="tr-table tr-steps"><tr><th>Resolution</th><th>Candidate / item</th>'
                      '<th>For %</th><th>Prior</th><th>Result</th></tr>')
                for _r in _a.get("resolutions") or []:
                    _pp = HX.prior_pct(_prior_by, _r["person_name"]) if _r["person_name"] else None
                    _cls = ("fc-neg" if _r["approval_pct"] and _r["approval_pct"] < HX.LOW_APPROVAL else "")
                    _h += (f'<tr><td>{_safe_text(_r["number"])}'
                           + (' <span class="fc-neg">shareholder proposal</span>' if _r["proposed_by_shareholder"] else '')
                           + f'</td><td>{_nm(_r["person_name"], _r.get("person_name_en")) if _r["person_name"] else _safe_text(_r["title"])}</td>'
                           f'<td style="text-align:right" class="{_cls}">'
                           f'{_r["approval_pct"]:.1f}%</td>'
                           f'<td style="text-align:right">{"—" if _pp is None else format(_pp, ".1f") + "%"}</td>'
                           f'<td>{"passed" if _r["passed"] else "rejected"}</td></tr>')
                st.markdown(_h + '</table>', unsafe_allow_html=True)
            _pe_for_agm = (_newest or {}).get("PeriodEnd") or (_latest or {}).get("period_end")
            _agm_fy = YX.fy_label(_pe_for_agm) if _pe_for_agm else ""
            _cands = HX.agm_candidates(_idx_rows, _rcode, _pe_for_agm) if _pe_for_agm else []
            _have = {e["fy"] for e in _agms}
            if _cands and _agm_fy and _agm_fy not in _have:
                st.markdown(f'<div class="fc-note">{len(_cands)} extraordinary report'
                            f'{"s" if len(_cands) != 1 else ""} filed in the AGM window after '
                            f'{_safe_text(_pe_for_agm)}: ' + " · ".join(
                                f'{(c.get("SubmitDateTime") or "")[:10]}' for c in _cands)
                            + '.</div>', unsafe_allow_html=True)
                if st.button(f"🗳️ Read the {_agm_fy} AGM vote", key=f"hx_agm_{_rcode}_{_agm_fy}",
                             disabled=not (_edinet_api_key and _api_key)):
                    _found = None
                    with st.spinner("Looking for the voting results…"):
                        for _c in _cands:
                            try:
                                _rows = YX.parse_csv_zip(YX.fetch_csv_zip(_c["DocID"], _edinet_api_key))
                            except Exception as _fe:
                                print(f"extraordinary report {_c['DocID']}: {_fe}")
                                continue
                            _txt = HX.vote_text(_rows)
                            if _txt:
                                _found = (_c, _txt)
                                break
                    if not _found:
                        st.session_state.research_flash = (
                            "warning", "None of those reports carries a voting table.")
                        st.rerun()
                    with st.spinner("Reading the vote…"):
                        try:
                            _agm = HX.extract_agm(_found[1], _api_key, _rcode, _rname)
                        except Exception as _xe:
                            st.session_state.research_flash = ("warning", f"Could not read the vote: {_xe}")
                            st.rerun()
                    _entry = {"id": f"agm_{_agm_fy}", "fy": _agm_fy,
                              "date": (_found[0].get("SubmitDateTime") or "")[:10],
                              "doc_id": _found[0]["DocID"], "agm_date": _agm["agm_date"],
                              "resolutions": _agm["resolutions"], "notes": _agm["notes"],
                              "usage": _agm.get("usage", {}),
                              "read_on": now_local().date().isoformat()}
                    _ok, _m = HX.save_via_github(_ec_repo, _gh_token, _rcode, [_entry])
                    st.session_state.holders_map = CE.apply(
                        st.session_state.get("holders_map") or {}, _rcode, [_entry], ())
                    st.session_state.research_flash = (
                        "success" if _ok else "warning",
                        f"Read {len(_agm['resolutions'])} resolutions. "
                        + (_m if _ok else f"Kept for this session, not saved: {_m}"))
                    st.rerun()
            elif not _cands and not _agms:
                st.markdown('<div class="fc-qhead">AGM vote — no extraordinary report in the AGM window'
                            + (f' after {_safe_text(_pe_for_agm)}' if _pe_for_agm else '') + '</div>',
                            unsafe_allow_html=True)

        def _fc_shashi(_rcode, _which):
            """One of the three The社史 sections. Fetched on first open, held in
            memory for a day (st.cache_data), never stored. A section that
            cannot be read says so and leaves the rest of the tab alone."""
            try:
                with st.spinner("Fetching from The社史…"):
                    _b = _shashi_bundle(_rcode)
            except Exception as _e:
                print(f"the-shashi {_rcode}: {_e}")
                st.markdown('<div class="fc-note fc-warn">The社史 could not be reached just now. '
                            'Close and reopen this section to try again.</div>', unsafe_allow_html=True)
                return
            if not _b:
                st.markdown('<div class="fc-note">The社史 has not published this company.</div>',
                            unsafe_allow_html=True)
                return
            try:
                {"research_shashi_gov_open": _sx_governance,
                 "research_shashi_own_open": _sx_ownership,
                 "research_shashi_seg_open": _sx_segments}[_which](_rcode, _b)
            except Exception as _e:
                # The API's schema "may change without notice"; a section that
                # no longer parses must not take the Research tab down with it.
                print(f"the-shashi {_rcode} {_which}: {type(_e).__name__}: {_e}")
                st.markdown('<div class="fc-note fc-warn">This section could not be read from '
                            'The社史 — its format may have changed. '
                            f'<a href="{_safe_text(SX.page_url(_b, "top"))}" target="_blank">'
                            'Open the page ↗</a></div>', unsafe_allow_html=True)

        def _sx_source(_b, _page, _extra=""):
            _comp = _b.get("company") or {}
            st.markdown(
                f'<div class="fc-note">Source: The社史 (the-shashi.com), read from annual securities '
                f'reports and EDINET filings · updated {_safe_text(_comp.get("updated", ""))} · '
                f'fetched live, not stored · <a href="{_safe_text(SX.page_url(_b, _page))}" '
                f'target="_blank">open on The社史 ↗</a>{_extra}</div>', unsafe_allow_html=True)

        def _sx_en(_texts):
            """A function giving the English for each of `_texts`: the fixed
            names in shashi.EN first, then one batched translate.py call
            (cached by text for the process). Untranslated text stays as is."""
            import translate as _tr
            _todo = list(dict.fromkeys(t for t in _texts if t and SX.en(t) == t
                                       and _tr.needs_translation(t)))
            _out = {}
            if _todo:
                try:
                    _out = {t: e for t, e in zip(_todo, _tr.translate_many(_todo)) if e}
                except Exception as _e:
                    print(f"the-shashi translate: {_e}")
            return lambda t: SX.en(t) if SX.en(t) != t else (_out.get(t) or t)

        def _sx_jp(_jp, _en):
            """English, with the Japanese as filed beneath it when they differ."""
            return (_safe_text(_en) + (f'<br><span class="yx-sub">{_safe_text(_jp)}</span>'
                                       if _jp and _jp != _en else ''))

        def _sx_pct(_v, _dp=1):
            return "—" if _v is None else f"{_v:.{_dp}f}%"

        def _sx_bullets(_items):
            _items = [i for i in _items if i]
            if _items:
                st.markdown('<ul class="yx-list">' + "".join(f"<li>{i}</li>" for i in _items)
                            + "</ul>", unsafe_allow_html=True)

        _SX_AX = dict(labelFontSize=9)
        _SX_LEG = dict(orient="bottom", title=None, labelFontSize=9, symbolSize=60)

        def _sx_governance(_rcode, _b):
            import altair as alt
            _g = SX.board_rows(_b)
            if not _g["rows"]:
                st.markdown('<div class="fc-note">No board in The社史 for this company.</div>',
                            unsafe_allow_html=True)
                return
            _tr = _sx_en([r["specialty"] for r in _g["rows"]] + [r["first_career"] for r in _g["rows"]])
            _price = (st.session_state.get("research_prices_map") or {}).get(_rcode)

            _pts = [_safe_text(p) for p in SX.governance_points(_g)]
            _under = [(r["romaji"] or r["name"], m[:4], v) for r in _g["rows"]
                      for m, v in zip(_g["meetings"], r["votes"]) if v is not None and v < SX.LOW_APPROVAL]
            if _under:
                _pts.append(f'<span class="fc-neg">Under {SX.LOW_APPROVAL:.0f}% in an AGM on file: '
                            + " · ".join(f"{_safe_text(n)} {v:.1f}% ({y})" for n, y, v in _under)
                            + "</span>")
            _sx_bullets(_pts)

            _yrs = [m[:4] for m in _g["meetings"]]
            _h = ('<table class="tr-table tr-steps"><tr><th>Name</th><th>Role</th><th>Background</th>'
                  '<th>First employer</th><th>Shares</th>' + "".join(f'<th>AGM {y}</th>' for y in _yrs)
                  + (f'<th>Pay {_safe_text(_g["pay_fy"])}</th>' if _g["pay_fy"] else '') + '</tr>')
            for r in _g["rows"]:
                _sh = "—"
                if r["shares"]:
                    _sh = (f'{r["shares"]:,}' + (f'<br><span class="yx-sub">¥{r["shares"] * _price / 1e6:,.0f}m'
                                                  f'</span>' if _price else ''))
                _vt = "".join(
                    f'<td style="text-align:right" class="{"fc-neg" if v is not None and v < SX.LOW_APPROVAL else ""}">'
                    f'{_sx_pct(v)}</td>' for v in r["votes"])
                _bg = (_safe_text(", ".join(r["tags"])) or "—") + (
                    f'<br><span class="yx-sub">{_safe_text(_tr(r["specialty"]))}</span>' if r["specialty"] else '')
                _h += (f'<tr><td><b>{_safe_text(r["name"])}</b>'
                       + (f' <span class="yx-sub">{_safe_text(r["romaji"])}</span>' if r["romaji"] else '')
                       + f'<br><span class="{"fc-pastest" if r["exec"] else "fc-na"}">'
                         f'{"executive" if r["exec"] else "non-executive"}</span></td>'
                       f'<td>{_safe_text(r["role"])}</td><td>{_bg}</td>'
                       f'<td>{_sx_jp(r["first_career"], _tr(r["first_career"])) or "—"}</td>'
                       f'<td style="text-align:right">{_sh}</td>{_vt}'
                       + (f'<td style="text-align:right">{"—" if not r["pay"] else "¥{:,}m".format(r["pay"])}</td>'
                          if _g["pay_fy"] else '') + '</tr>')
            st.markdown(_h + '</table>', unsafe_allow_html=True)

            _c1, _c2 = st.columns(2)
            with _c1:
                st.markdown(f'<div class="fv-ch">AGM approval by director, % for — one dot each; '
                            f'line at {SX.LOW_APPROVAL:.0f}%</div>', unsafe_allow_html=True)
                _vr = [{"agm": m[:4], "name": r["romaji"] or r["name"], "for": v}
                       for r in _g["rows"] for m, v in zip(_g["meetings"], r["votes"]) if v is not None]
                if _vr:
                    _df = pd.DataFrame(_vr)
                    _lo = min(70.0, float(_df["for"].min()) - 2)
                    _ys = alt.Scale(domain=[_lo, 100], zero=False, nice=False)
                    _dots = alt.Chart(_df).mark_circle(size=46, opacity=0.8).encode(
                        x=alt.X("agm:N", title=None, axis=alt.Axis(labelAngle=0, **_SX_AX)),
                        xOffset=alt.XOffset("name:N"),
                        y=alt.Y("for:Q", title=None, scale=_ys, axis=alt.Axis(**_SX_AX)),
                        color=alt.condition(alt.datum["for"] < SX.LOW_APPROVAL,
                                            alt.value("#C62828"), alt.value("#8B5E3C")),
                        tooltip=[alt.Tooltip("name:N", title="Director"), alt.Tooltip("agm:N", title="AGM"),
                                 alt.Tooltip("for:Q", title="% for", format=".1f")])
                    _rule = alt.Chart(pd.DataFrame({"y": [SX.LOW_APPROVAL]})).mark_rule(
                        color="#C62828", strokeDash=[3, 3], strokeWidth=1).encode(y=alt.Y("y:Q", scale=_ys))
                    st.altair_chart(alt.layer(_rule, _dots).properties(height=190), use_container_width=True)
                else:
                    st.markdown('<div class="fv-muted">No AGM votes on file.</div>', unsafe_allow_html=True)
            with _c2:
                _ps = SX.pay_series(_b)
                st.markdown(f'<div class="fv-ch">{_safe_text(_ps["label"])}</div>', unsafe_allow_html=True)
                if _ps["rows"]:
                    _df = pd.DataFrame(_ps["rows"])
                    _parts = ["fixed", "bonus", "share awards", "retirement", "other"]
                    st.altair_chart(alt.Chart(_df).mark_bar(
                        cornerRadiusTopLeft=2, cornerRadiusTopRight=2, size=18).encode(
                        x=alt.X("fy:N", title=None, sort=sorted(_df["fy"].unique(), key=SX.fy_num),
                                axis=alt.Axis(labelAngle=0, **_SX_AX)),
                        y=alt.Y("sum(value):Q", title=None, axis=alt.Axis(**_SX_AX)),
                        color=alt.Color("part:N", scale=alt.Scale(
                            domain=_parts, range=["#8B5E3C", "#D9B98F", "#9DB3C8", "#1B4F72", "#B0A798"]),
                            legend=alt.Legend(**_SX_LEG)),
                        order=alt.Order("po:Q"),
                        tooltip=[alt.Tooltip("fy:N"), alt.Tooltip("part:N", title=""),
                                 alt.Tooltip("value:Q", title="¥m", format=",.0f")]).transform_calculate(
                        po=f"indexof({_parts}, datum.part)").properties(height=190), use_container_width=True)
                else:
                    st.markdown('<div class="fv-muted">No pay disclosed.</div>', unsafe_allow_html=True)
            _sx_source(_b, "executives", " · backgrounds are The社史's summaries; tags are the Digest's, "
                                         "the same labels as the yuho read above")

        def _sx_ownership(_rcode, _b):
            import altair as alt
            from datetime import date as _date, timedelta as _td
            _mix = SX.ownership_mix(_b)
            _th = SX.top_holders(_b)
            _lh = SX.large_holdings(_b, (_date.today() - _td(days=730)).isoformat())
            _tr = _sx_en([r["name"] for r in _th["rows"]] + [r["filer"] for r in _lh])
            _fys = sorted({r["fy"] for r in _mix}, key=SX.fy_num)
            _by = {(r["fy"], r["group"]): r["pct"] for r in _mix}
            _order = ["Foreign", "Financial inst.", "Other corporates", "Individuals"]
            _pts = []
            if len(_fys) > 1:
                _ln = []
                for _grp in _order:
                    _a, _z = _by.get((_fys[0], _grp)), _by.get((_fys[-1], _grp))
                    if _a is not None and _z is not None:
                        _d = _z - _a
                        _ln.append(f'{_grp} {_a:.1f}% → {_z:.1f}% <span class="'
                                   f'{"fc-pos" if _d > 0 else "fc-neg" if _d < 0 else ""}">({_d:+.1f}pt)</span>')
                _pts.append(f'{_fys[0]} → {_fys[-1]}: ' + " · ".join(_ln))
            for r in _lh:
                _f = _safe_text(SX.short_filer(r["filer"]) if r["activist"] else _tr(r["filer"]))
                if r["activist"]:
                    _pts.append(f'<span class="fc-neg">Activist on the register: {_f} '
                                f'{_sx_pct(r["pct"], 2)} (filed {r["date"]})</span>')
                elif r["prev"] is not None and r["pct"] is not None and abs(r["pct"] - r["prev"]) >= 5:
                    _pts.append(f'Large move: {_f} {_sx_pct(r["prev"], 2)} → {_sx_pct(r["pct"], 2)} '
                                f'(filed {r["date"]})')
                elif r["prev"] is None and (r["pct"] or 0) >= 15:
                    _pts.append(f'New holder of {_sx_pct(r["pct"], 2)}: {_f} (filed {r["date"]})')
            for _n, _p, _then in SX.left_top10(_b):
                _pts.append(f'Left the top ten since {_then}: {_safe_text(_tr(_n))} ({_sx_pct(_p, 2)} then)')
            for _fy, _grp, _x, _y, _z in SX.mix_anomalies(_mix):
                _pts.append(f'<span class="fc-neg">Check {_fy} against the yuho: {_grp} {_x:.1f}% → '
                            f'{_y:.1f}% → {_z:.1f}% — a one-year swing that reverses looks like a '
                            f'mis-read register</span>')
            _sx_bullets(_pts)

            _c1, _c2 = st.columns([1, 1.25])
            with _c1:
                st.markdown('<div class="fv-ch">Ownership by holder type, % of shares, by fiscal year</div>',
                            unsafe_allow_html=True)
                _rows = [r for r in _mix if r["group"] in _order]
                if _rows:
                    _df = pd.DataFrame(_rows)
                    st.altair_chart(alt.Chart(_df).mark_bar(size=16).encode(
                        x=alt.X("fy:N", title=None, sort=_fys, axis=alt.Axis(labelAngle=0, **_SX_AX)),
                        y=alt.Y("pct:Q", title=None, stack="zero", scale=alt.Scale(domain=[0, 100]),
                                axis=alt.Axis(**_SX_AX)),
                        color=alt.Color("group:N", sort=_order, scale=alt.Scale(
                            domain=_order, range=["#1B4F72", "#8B5E3C", "#D9B98F", "#9DB3C8"]),
                            legend=alt.Legend(**_SX_LEG)),
                        order=alt.Order("go:Q"),
                        tooltip=[alt.Tooltip("fy:N"), alt.Tooltip("group:N", title=""),
                                 alt.Tooltip("pct:Q", title="%", format=".1f")]).transform_calculate(
                        go=f"indexof({_order}, datum.group)").properties(height=230), use_container_width=True)
                else:
                    st.markdown('<div class="fv-muted">No register breakdown on file.</div>',
                                unsafe_allow_html=True)
            with _c2:
                if _th["rows"]:
                    st.markdown(f'<div class="fv-ch">Top ten holders, {_th["fy"]} register, change on '
                                f'{_th["then"]}</div>', unsafe_allow_html=True)
                    _h = ('<table class="tr-table tr-steps"><tr><th>#</th><th>Holder</th><th>Type</th>'
                          '<th>%</th><th>Δ</th></tr>')
                    for r in _th["rows"]:
                        _d = None if (r["then"] is None or r["pct"] is None) else r["pct"] - r["then"]
                        _cls = "" if _d is None else "fc-pos" if _d > 0.05 else "fc-neg" if _d < -0.05 else ""
                        _h += (f'<tr><td>{r["rank"]}</td><td>{_sx_jp(r["name"], _tr(r["name"]))}</td>'
                               f'<td><span class="yx-sub">{_safe_text(r["type"])}</span></td>'
                               f'<td style="text-align:right">{_sx_pct(r["pct"], 2)}</td>'
                               f'<td style="text-align:right" class="{_cls}">'
                               f'{"new" if _d is None else f"{_d:+.2f}"}</td></tr>')
                    st.markdown(_h + '</table>', unsafe_allow_html=True)

            st.markdown('<div class="fc-qhead">5%-rule filings, last 24 months — latest per filer'
                        + (f' — {len(_lh)}' if _lh else '') + '</div>', unsafe_allow_html=True)
            if _lh:
                _h = ('<table class="tr-table tr-steps"><tr><th>Filed</th><th>Filer</th><th>Holding</th>'
                      '<th>Prior</th><th>Change</th><th></th></tr>')
                for r in _lh:
                    _ch = None if (r["prev"] is None or r["pct"] is None) else r["pct"] - r["prev"]
                    _h += (f'<tr><td>{r["date"]}</td><td>{_sx_jp(r["filer"], _tr(r["filer"]))}</td>'
                           f'<td style="text-align:right">{_sx_pct(r["pct"], 2)}</td>'
                           f'<td style="text-align:right">{_sx_pct(r["prev"], 2)}</td>'
                           f'<td style="text-align:right" class="{"" if _ch is None else "fc-pos" if _ch > 0 else "fc-neg"}">'
                           f'{"new" if _ch is None else f"{_ch:+.2f}pt"}</td>'
                           f'<td>{"<span class=fc-neg>known activist</span>" if r["activist"] else ""}</td></tr>')
                st.markdown(_h + '</table>', unsafe_allow_html=True)
            else:
                st.markdown('<div class="fc-note">No 5%-rule filings in the last 24 months.</div>',
                            unsafe_allow_html=True)
            _sx_source(_b, "shareholders", " · “known activist” is the Digest's own list (shashi.ACTIVISTS): "
                                           "The社史 leaves each filing's stated purpose blank")

        def _sx_segments(_rcode, _b):
            import altair as alt
            _sg = SX.segment_table(_b)
            if not _sg["rows"]:
                st.markdown('<div class="fc-note">No segment results in The社史 for this company.</div>',
                            unsafe_allow_html=True)
                return
            _rm = SX.region_mix(_b)
            _tr = _sx_en([r["segment"] for r in _sg["rows"]] + [r["region"] for r in _rm["rows"]])
            _u = _sg.get("unit")
            _bn = lambda v: SX.to_bn(v, _u)      # noqa: E731
            _f1 = lambda v: "—" if v is None else f"{v:,.1f}"      # noqa: E731
            _h = (f'<table class="tr-table"><tr><th>Segment, {_safe_text(_sg["fy"])}</th><th>Sales ¥bn</th>'
                  f'<th>% of sales</th><th>OP ¥bn</th><th>% of OP</th><th>OP margin</th>'
                  f'<th>Margin {_safe_text(_sg["base"] or "")}</th><th>Sales CAGR 5y</th></tr>')
            for r in _sg["rows"]:
                _m, _m5 = r["margin"], r["margin5"]
                _mc = ("" if _m is None or _m5 is None else
                       "fc-pos" if _m > _m5 + 0.5 else "fc-neg" if _m < _m5 - 0.5 else "")
                _h += (f'<tr><td><b>{_safe_text(_tr(r["segment"]))}</b>'
                       + (f' <span class="yx-sub">{_safe_text(r["segment"])}</span>'
                          if _tr(r["segment"]) != r["segment"] else '')
                       + f'</td><td>{_f1(_bn(r["sales"]))}</td><td>{_sx_pct(r["s_share"])}</td>'
                       f'<td>{_f1(_bn(r["profit"]))}</td><td>{_sx_pct(r["p_share"])}</td>'
                       f'<td class="{_mc}">{_sx_pct(_m)}</td><td>{_sx_pct(_m5)}</td>'
                       f'<td>{"—" if r["cagr5"] is None else "{:+.1f}%".format(r["cagr5"])}</td></tr>')
            _ts = sum(r["sales"] or 0 for r in _sg["rows"])
            _tp = sum(r["profit"] or 0 for r in _sg["rows"]) + (_sg["adj"] or 0)
            _h += (f'<tr><td><span class="yx-sub">Eliminations / corporate</span></td><td></td><td></td>'
                   f'<td>{_f1(_bn(_sg["adj"]))}</td><td></td><td></td><td></td><td></td></tr>'
                   f'<tr><td><b>Group</b></td><td><b>{_f1(_bn(_ts))}</b></td><td></td>'
                   f'<td><b>{_f1(_bn(_tp))}</b></td><td></td>'
                   f'<td><b>{_sx_pct(_tp / _ts * 100 if _ts else None)}</b></td><td></td><td></td></tr>')
            st.markdown(_h + '</table>', unsafe_allow_html=True)

            _c1, _c2 = st.columns(2)
            _pal = ["#8B5E3C", "#1B4F72", "#D9B98F", "#9DB3C8", "#B0A798", "#C77C2E", "#5C4033", "#3D5266"]
            with _c1:
                st.markdown('<div class="fv-ch">Operating profit by segment, ¥bn, by fiscal year</div>',
                            unsafe_allow_html=True)
                _ops = SX.segment_op_series(_b)
                if _ops:
                    _df = pd.DataFrame(_ops)
                    _df["seg"] = _df["segment"].map(_tr)
                    _segs = list(dict.fromkeys([_tr(r["segment"]) for r in _sg["rows"]] + list(_df["seg"])))
                    st.altair_chart(alt.Chart(_df).mark_bar(size=16).encode(
                        x=alt.X("fy:N", title=None, sort=sorted(_df["fy"].unique(), key=SX.fy_num),
                                axis=alt.Axis(labelAngle=0, **_SX_AX)),
                        y=alt.Y("sum(op):Q", title=None, axis=alt.Axis(**_SX_AX)),
                        color=alt.Color("seg:N", sort=_segs, scale=alt.Scale(
                            domain=_segs, range=(_pal * 3)[:len(_segs)]), legend=alt.Legend(**_SX_LEG)),
                        tooltip=[alt.Tooltip("fy:N"), alt.Tooltip("seg:N", title=""),
                                 alt.Tooltip("op:Q", title="OP ¥bn", format=",.1f")]).properties(height=190),
                        use_container_width=True)
            with _c2:
                st.markdown('<div class="fv-ch">Sales by region, % of total, by fiscal year</div>',
                            unsafe_allow_html=True)
                if _rm["rows"]:
                    _df = pd.DataFrame(_rm["rows"])
                    _rest = {"その他": "Rest of world"} if _rm["note"] else {}
                    _df["rg"] = _df["region"].map(lambda x: _rest.get(x) or _tr(x))
                    _ro = [x for x in dict.fromkeys(["Japan", "North America", "US", "Asia", "Europe", "Other",
                                                     "Rest of world"] + list(_df["rg"])) if x in set(_df["rg"])]
                    st.altair_chart(alt.Chart(_df).mark_bar(size=16).encode(
                        x=alt.X("fy:N", title=None, sort=sorted(_df["fy"].unique(), key=SX.fy_num),
                                axis=alt.Axis(labelAngle=0, **_SX_AX)),
                        y=alt.Y("pct:Q", title=None, stack="zero", scale=alt.Scale(domain=[0, 100]),
                                axis=alt.Axis(**_SX_AX)),
                        color=alt.Color("rg:N", sort=_ro, scale=alt.Scale(
                            domain=_ro, range=(_pal * 3)[:len(_ro)]), legend=alt.Legend(**_SX_LEG)),
                        order=alt.Order("ro:Q"),
                        tooltip=[alt.Tooltip("fy:N"), alt.Tooltip("rg:N", title=""),
                                 alt.Tooltip("pct:Q", title="%", format=".1f")]).transform_calculate(
                        ro=f"indexof({_ro}, datum.rg)").properties(height=190), use_container_width=True)
                else:
                    st.markdown('<div class="fv-muted">No regional breakdown on file.</div>',
                                unsafe_allow_html=True)
            _std = _sg["standards"]
            _notes = [n for n in (
                ("Accounting basis: " + ", ".join(f"{s} from {f}" for f, s in _std)
                 + " — years either side of a change are not like-for-like") if len(_std) > 1 else "",
                _rm["note"]) if n]
            _sx_source(_b, "segment", "".join(f" · {_safe_text(n)}" for n in _notes))

        _n_yx = len(_yuho_for(_rcode))
        _yx_tail = f" ({_n_yx} yuho{'s' if _n_yx != 1 else ''} read)" if _n_yx else ""
        if _toggle_section("🏛️ Management, board & ownership" + _yx_tail, "research_people_open"):
            _fc_people(_rcode, _rname, _fc_map or {}, _fundrow or {})

        # ── The社史: governance history, ownership register, segments ─────
        # Ten years of what the section above reads one yuho at a time, from
        # the-shashi.com's free API (shashi.py). Its files say "redistribution
        # is prohibited" and this repository is public, so they are fetched
        # only when one of these sections is opened, held in memory for a day,
        # and never written anywhere; every section names the source and links
        # to the page. The section above stays the reference for the capex
        # plan, the cross-holdings and the newest yuho.
        for _sx_key, _sx_label in (
                ("research_shashi_gov_open",
                 "🏛️ Governance history — backgrounds, AGM votes & pay, 10 years (The社史)"),
                ("research_shashi_own_open",
                 "🧾 Ownership register — holder mix, top ten & 5% filings (The社史)"),
                ("research_shashi_seg_open",
                 "📊 Segment snapshot — sales & profit by segment and region (The社史)")):
            if _toggle_section(_sx_label, _sx_key):
                _fc_shashi(_rcode, _sx_key)

        # ── Assemble the unified item list ──────────────────────────────
        _items = []
        # Filings from before the window held in memory, fetched when ticked.
        _older = {"edinet": [], "tdnet": []}
        if st.session_state.get(f"research_older_{_rcode}"):
            try:
                with st.spinner("Fetching older filings…"):
                    _older = _shared(f"older_filings_{_rcode}", lambda: {
                        "edinet": load_older_edinet_filings(_ec_repo, _rcode, _gh_token),
                        "tdnet": load_older_tdnet_filings(_ec_repo, _rcode, _gh_token)})
            except Exception as _oe:
                st.warning(f"Couldn't fetch the older filings: {_oe}")
        for _f in _edinet_idx.get(_rcode, []) + _older["edinet"]:
            _items.append({
                "date":       (_f.get("SubmitDateTime") or "")[:10],
                "type_label": doc_type_label(_f.get("DocTypeCode", "")),
                "source":     "edinet",
                "title":      _f.get("DocDescriptionEN") or _f.get("DocDescription") or doc_type_label(_f.get("DocTypeCode", "")),
                "filer":      _f.get("FilerName", ""),
                "doc_id":     _f.get("DocID", ""),
                "holding":    holding_note(_f, _rcode),
            })
        # TDnet: the persisted ~2-year index is the primary source; merge in
        # anything from this session's live Reg Filings tab fetch that isn't
        # in it yet (fresher than the last daily collector run), deduped by
        # (doc url or title) so the same disclosure isn't listed twice.
        _tdnet_seen_keys = set()
        for _f in _tdnet_idx.get(_rcode, []) + _older["tdnet"]:
            _tkey = _f.get("DocUrl") or _f.get("Title", "")
            _tdnet_seen_keys.add(_tkey)
            _items.append({
                "date":       (_f.get("PubDateTime") or "")[:10],
                "type_label": classify_tdnet_title(_f.get("Title", "")),
                "source":     "tdnet",
                "title":      _f.get("TitleEN") or _f.get("Title", ""),
                "url_en":     _f.get("EngUrl", ""),
                "url_jp":     _f.get("DocUrl", ""),
            })
        for _f in st.session_state.get("filings", []):
            if _f.get("code") != _rcode:
                continue
            _tkey = _f.get("doc_url") or _f.get("title", "")
            if _tkey in _tdnet_seen_keys:
                continue
            _items.append({
                "date":       (_f.get("pub_date") or "")[:10],
                "type_label": classify_tdnet_title(_f.get("title", "")),
                "source":     "tdnet",
                "title":      _f.get("title_en") or _f.get("title", ""),
                "url_en":     _f.get("eng_url", ""),
                "url_jp":     _f.get("doc_url", ""),
            })
        # Filing titles still in Japanese — saved while Google's free endpoint
        # was refusing the collectors, or by a run without the API key — are
        # translated here in one call. translate.py caches by text for the
        # life of the process, so a rerun of this tab does not ask again.
        import translate as _tr
        _ja_items = [_it for _it in _items if _tr.needs_translation(_it.get("title"))]
        if _ja_items:
            for _it, _en in zip(_ja_items, _tr.translate_many([_it["title"] for _it in _ja_items])):
                if _en:
                    _it["title"] = _en
        # After the translation, so a holder's name is not sent through it.
        for _it in _items:
            if _it.get("holding"):
                _it["title"] = f'{_it["title"]} — {_it["holding"]}'
        for _li, _lk in enumerate(_links_map.get(_rcode, [])):
            _lk_title = _lk.get("title") or _lk.get("url", "")
            _lk_period = _lk.get("period_label") or ""
            if _lk_period and _lk_period not in _lk_title:
                _lk_title = f"{_lk_title} ({_lk_period})"
            _items.append({
                "date":       _lk.get("date") or "",
                "type_label": _lk.get("doc_type") or "Other",
                "source":     "custom",
                "title":      _lk_title,
                "url":        _lk.get("url", ""),
                "link_index": _li,
            })

        # ── Filings and saved links ──────────────────────────────────────
        # Collapsible like every other section here: for a company with a long
        # EDINET history this list runs to hundreds of rows, and it should not
        # be the thing standing between the reader and the sections below it.
        if _toggle_section(f"📄 Filings & documents ({len(_items)})",
                           "research_filings_open"):
            # ── Sort / filter / show-limit controls ──────────────────────────
            with st.container(key="research_filter_row"):
                _fc1, _fc2, _fc3 = st.columns([1.2, 1.6, 0.9])
                with _fc1:
                    _sort_mode = st.radio("Sort by:", ["Date (newest first)", "Document type"],
                                           horizontal=True, key=f"research_sort_{_rcode}")
                with _fc2:
                    _type_opts = sorted(set(it["type_label"] for it in _items))
                    _type_filter = st.multiselect("Filter by type:", options=_type_opts, key=f"research_typef_{_rcode}")
                with _fc3:
                    _show_opts = ["20", "30", "50", "80", "All"]
                    _show_choice = st.selectbox("Show:", options=_show_opts, index=2, key=f"research_show_{_rcode}")

            st.checkbox("Include filings more than two years old", key=f"research_older_{_rcode}",
                        help="Every filing collected is kept. The app holds the last two years "
                             "in memory and fetches older ones when this is ticked.")

            # A company can rack up hundreds of EDINET filings alone, so "show
            # the N most recent" is applied on a date-descending view regardless
            # of the chosen display sort — "most recent" always means by date.
            _filtered = [it for it in _items if not _type_filter or it["type_label"] in _type_filter]
            _filtered.sort(key=lambda it: it["date"] or "", reverse=True)
            _total_count = len(_filtered)
            if _show_choice != "All":
                _filtered = _filtered[:int(_show_choice)]
            if _sort_mode == "Document type":
                _filtered.sort(key=lambda it: (it["type_label"], it["date"] or ""), reverse=False)

            _count_note = f"{len(_filtered)} of {_total_count} item(s)" if len(_filtered) < _total_count else f"{_total_count} item(s)"
            st.markdown(
                f'<div style="font-size:0.7rem;color:#9B8B7A;margin-bottom:0.3rem;">{_count_note}</div>',
                unsafe_allow_html=True
            )

            if not _filtered:
                st.markdown(
                    '<div class="empty-state">No filings or links yet for this company. Add one below, or check '
                    'back once the EDINET index has run.</div>', unsafe_allow_html=True
                )

            _edinet_doc_cache = _get_app_cache().setdefault("edinet_docs", {})
            _badge_cls_map = {"edinet": "research-type-edinet", "tdnet": "research-type-tdnet",
                               "custom": "research-type-custom"}

            with st.container(key="research_items_list"):
                st.markdown(
                    '<div class="research-item-row research-item-header-row">'
                    '<span class="research-date research-col-header">Date</span>&nbsp; '
                    '<span class="research-col-header">Type · Title</span>'
                    '</div>',
                    unsafe_allow_html=True
                )

                for _ri, it in enumerate(_filtered):
                    with st.container(key=f"research_item_row_{_ri}"):
                        # Actions first in the DOM, floated right by CSS, so the
                        # title text that follows wraps around them — that's what
                        # puts JP/EN at the end of the title instead of on a line
                        # of their own. Nesting them in one container keeps their
                        # own left-to-right order (JP then EN) intact.
                        with st.container(key=f"research_item_actions_{_ri}"):
                            if it["source"] == "edinet":
                                _doc_id = it["doc_id"]
                                if not _edinet_api_key:
                                    st.markdown('<span class="research-no-doc">key required</span>',
                                                unsafe_allow_html=True)
                                else:
                                    # EDINET's own englishDocFlag on the list endpoint isn't
                                    # reliable enough to gate on, so both JP and EN are always
                                    # offered as an attempt — a missing document just resolves
                                    # to a calm "not available" note instead of an error.
                                    for _doc_type, _label, _fname_suffix, _mime in (
                                        (2, "JP", "jp.pdf", "application/pdf"),
                                        (4, "EN", "en.zip", "application/zip"),
                                    ):
                                        _cache_key = (_doc_id, _doc_type)
                                        _unavail_key = (_doc_id, _doc_type, "unavailable")
                                        _bytes = _edinet_doc_cache.get(_cache_key)
                                        if _bytes is None and not _edinet_doc_cache.get(_unavail_key):
                                            if st.button(_label, key=f"edinet_fetch_{_doc_type}_{_doc_id}"):
                                                # Outcomes go through the flash + rerun path
                                                # rather than st.info/st.error here: this
                                                # container is a narrow floated strip, and a
                                                # full-width alert box inside it would blow
                                                # the row's layout apart.
                                                try:
                                                    _edinet_doc_cache[_cache_key] = fetch_edinet_document_bytes(
                                                        _doc_id, _doc_type, _edinet_api_key)
                                                except DocumentNotAvailable:
                                                    _edinet_doc_cache[_unavail_key] = True
                                                    st.session_state.research_flash = (
                                                        "info", f"No {_label} document available for this filing.")
                                                except Exception as _dl_e:
                                                    st.session_state.research_flash = (
                                                        "error", f"Fetch failed: {_dl_e}")
                                                st.rerun()
                                        elif _edinet_doc_cache.get(_unavail_key):
                                            st.markdown(
                                                f'<span class="research-no-doc">no {_label.lower()}</span>',
                                                unsafe_allow_html=True)
                                        if _edinet_doc_cache.get(_cache_key) is not None:
                                            # Icon-only: the fetched state has to fit the
                                            # same right-hand gutter as the JP/EN pair it
                                            # replaces, and the tooltip carries the label.
                                            st.download_button(
                                                "💾", data=_edinet_doc_cache[_cache_key],
                                                file_name=f"{_rcode}_{_doc_id}_{_fname_suffix}", mime=_mime,
                                                key=f"edinet_save_{_doc_type}_{_doc_id}",
                                                help=f"Save the {_label} document",
                                            )
                            elif it["source"] == "tdnet":
                                # JP before EN, matching the EDINET pair above —
                                # a TDnet disclosure (e.g. a merger notice) used
                                # to list EN first, the one row in the list that
                                # broke the app's own left-to-right convention.
                                _tl = []
                                if it.get("url_jp"):
                                    _tl.append(f'<a href="{_safe_url(it["url_jp"])}" target="_blank" '
                                               f'class="research-link">JP</a>')
                                if it.get("url_en"):
                                    _tl.append(f'<a href="{_safe_url(it["url_en"])}" target="_blank" '
                                               f'class="research-link">EN</a>')
                                if _tl:
                                    st.markdown(" ".join(_tl), unsafe_allow_html=True)
                            else:  # custom link
                                st.markdown(
                                    f'<a href="{_safe_url(it["url"])}" target="_blank" '
                                    f'class="research-link">Open ↗</a>',
                                    unsafe_allow_html=True
                                )
                                if st.button("🗑", key=f"research_del_{_rcode}_{it['link_index']}",
                                              help="Remove this link"):
                                    _ok, _msg = delete_link(_ec_repo, _gh_token, _rcode, it["link_index"])
                                    _links_map.get(_rcode, []).pop(it["link_index"])
                                    st.session_state.research_flash = (
                                        ("success", "Link removed.") if _ok
                                        else ("warning", f"Removed from view, but not saved: {_msg}")
                                    )
                                    st.rerun()

                        st.markdown(
                            f'<div class="research-item-row">'
                            f'<span class="research-date">{_safe_text(it["date"] or "—")}</span>&nbsp; '
                            f'<span class="research-type-badge {_badge_cls_map[it["source"]]}">'
                            f'{_safe_text(it["type_label"])}</span>&nbsp; '
                            f'<span class="research-title">{_safe_text(it["title"])}</span>'
                            f'</div>',
                            unsafe_allow_html=True
                        )

            # ── Export current list ─────────────────────────────────────────
            if _filtered:
                _md_lines = [f"# {_rname} ({_rcode}) — Research Links", ""]
                for it in _filtered:
                    _md_lines.append(f"- **{it['date'] or '—'}** · {it['type_label']} — {it['title']}")
                st.download_button(
                    "⬇ Export list as Markdown", data="\n".join(_md_lines),
                    file_name=f"{_rcode}_research_links.md", mime="text/markdown",
                    key=f"research_export_{_rcode}",
                )

        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)

        # ── IR page & documents ───────────────────────────────────────────
        # One section for one URL. Finding the company's IR page, remembering
        # it, and pulling documents off it used to be three separate places on
        # this tab — a link button in the header, a scanner, and a bookmark
        # form below it — with the URL that ties all three together retyped or
        # hunted down again at each one.
        #
        # EDINET/TDnet only carry statutory filings — transcripts, Q&A notes,
        # and presentation decks generally only exist on the company's own IR
        # site. The scan is best-effort (see ir_scanner.py), not a reliable
        # universal scraper — every IR site is laid out differently and some
        # are JS-rendered SPAs this can't see at all.
        _scan_key = f"ir_scan_results_{_rcode}"
        # A saved "IR Page" bookmark pre-fills the box — that is the whole
        # point of saving one, and it makes a repeat scan a single click.
        _saved_ir_pages = [l["url"] for l in _links_map.get(_rcode, []) if l.get("doc_type") == "IR Page" and l.get("url")]
        _scan_url_default = "\n".join(dict.fromkeys(_saved_ir_pages))
        if _toggle_section("🔗 IR page & documents", "research_irscan_open"):
            st.markdown(
                '<div style="font-size:0.72rem;color:#9B8B7A;margin-bottom:0.4rem;">'
                'One box, three things to do with it. <strong>Scan</strong> reads the page and '
                'lists the transcripts, Q&amp;A notes, presentations and similar documents on it '
                'to pick from. <strong>Save as IR page</strong> remembers the URL for this '
                'company, so the box comes back pre-filled. If the documents live on more than one '
                'page, put one URL per line — they are scanned together and merged into one '
                'ordered list. A document-library sub-page scans better than a whole IR index. Best-effort: not every site can be read this way, '
                'and guessed titles and types are worth a glance before saving.</div>',
                unsafe_allow_html=True
            )
            _scan_col1, _scan_col2, _scan_col3 = st.columns([3.2, 1, 1.4])
            with _scan_col1:
                _scan_url = st.text_area("Page URL(s)", value=_scan_url_default,
                                          placeholder="https://…/ir/library/  (one URL per line)",
                                          key=f"ir_scan_url_{_rcode}", label_visibility="collapsed",
                                          height=68)
            _scan_urls = [u.strip() for u in _scan_url.replace(",", "\n").splitlines() if u.strip()]
            with _scan_col2:
                _scan_clicked = st.button("🔍 Scan", key=f"ir_scan_btn_{_rcode}",
                                          use_container_width=True,
                                          help="Read this page and list the documents on it")
            with _scan_col3:
                _bookmark_clicked = st.button(
                    "🔖 Save as IR page", key=f"ir_bookmark_btn_{_rcode}",
                    use_container_width=True,
                    help="Remember this URL for this company. Nothing else to fill in — "
                         "an IR page is identified by its address.")

            # Where the page already is, and — since the answer is usually
            # "nowhere yet" the first time — how to go find it. Both on one
            # line: this is signposting, not content.
            _ir_query = f'"{_rname}" investor relations'
            _ir_search_url = f"https://www.google.com/search?q={_ir_query.replace(' ', '+')}"
            st.markdown(
                '<div style="font-size:0.68rem;color:#9B8B7A;margin:-0.1rem 0 0.5rem;">'
                + (f'🔖 Saved: <a href="{_safe_url(_saved_ir_pages[-1])}" target="_blank" '
                   f'class="research-link">open ↗</a> '
                   f'<span style="color:#B0A798;">· remove it from '
                   f'<em>Filings &amp; documents</em> above</span> · '
                   if _saved_ir_pages else 'No IR page saved for this company yet · ')
                + f'<a href="{_safe_url(_ir_search_url)}" target="_blank" '
                  f'class="research-link">find on google ↗</a></div>',
                unsafe_allow_html=True
            )

            if _bookmark_clicked:
                _new_ir_urls = [u for u in dict.fromkeys(_scan_urls) if u not in _saved_ir_pages]
                if not _scan_urls or not all(u.startswith("http") for u in _scan_urls):
                    st.error("Put the IR page URL(s) in the box above first (http(s)://…), one per line.")
                elif not _new_ir_urls:
                    st.session_state.research_flash = ("info", "Those IR pages are already saved.")
                    st.rerun()
                else:
                    # No title and no date asked for. An IR page is identified
                    # by its address, the two fields the old form wanted were a
                    # tax on the one action here anyone repeats, and the saved-
                    # links list already falls back to the URL for a blank title.
                    _ok, _msg = True, ""
                    for _u in _new_ir_urls:
                        _ir_entry = {"title": "", "url": _u,
                                     "doc_type": "IR Page", "date": "",
                                     "added_at": now_local().isoformat()}
                        _links_map.setdefault(_rcode, []).append(_ir_entry)
                        _ok1, _msg1 = save_link(_ec_repo, _gh_token, _rcode, _ir_entry)
                        if not _ok1:
                            _ok, _msg = False, _msg1
                    st.session_state.research_flash = (
                        ("success", "IR page saved — this box will be pre-filled next time." if len(_new_ir_urls) == 1
                         else f"{len(_new_ir_urls)} IR pages saved — this box will be pre-filled next time.") if _ok
                        else ("warning", f"Saved for this session, but not permanently: {_msg}")
                    )
                    st.rerun()

            if _scan_clicked:
                if not _scan_urls or not all(u.startswith("http") for u in _scan_urls):
                    st.error("Please enter valid URL(s) starting with http(s)://, one per line")
                else:
                    try:
                        # Tell the scanner when this company's fiscal year
                        # closes, so a "(2025.12)" in a document title resolves
                        # to the right quarter. The page's own section headings
                        # override this where it has any; this is what stops a
                        # December- or February-close company from being read
                        # on the March calendar most of the market uses.
                        _scan_fye = fund.fy_end_month(
                            (st.session_state.get("fundamentals_map") or {})
                            .get(_rcode, {}).get("fy_end"))
                        _parts, _scan_errs = [], []
                        with st.spinner("Scanning page…" if len(_scan_urls) == 1 else f"Scanning {len(_scan_urls)} pages…"):
                            for _u in dict.fromkeys(_scan_urls):
                                try:
                                    _parts.append(scan_page_for_documents(_u, fy_end_month=_scan_fye))
                                except Exception as _pe:
                                    _scan_errs.append(f"{_u} ({_pe})")
                        if not _parts:
                            raise RuntimeError("; ".join(_scan_errs))
                        if len(_parts) == 1:
                            _merged = _parts[0]
                        else:
                            # Merge: dedupe by URL, then order by period (newest
                            # first, undated last). Page order is meaningless
                            # across pages, so page_order is left blank and the
                            # grouping falls back to period arithmetic.
                            _seen, _items = set(), []
                            for _part in _parts:
                                for _r in _part:
                                    if _r["url"] not in _seen:
                                        _seen.add(_r["url"])
                                        _items.append(dict(_r))
                            _items.sort(key=lambda r: r.get("period_sort") or "", reverse=True)
                            _items.sort(key=lambda r: not r.get("period_sort"))
                            for _n, _r in enumerate(_items):
                                _r["page_index"] = _n
                            _merged = ScanResults(
                                _items,
                                truncated=any(getattr(_p, "truncated", False) for _p in _parts),
                                limit=getattr(_parts[0], "limit", len(_items)),
                                fy_end_month=getattr(_parts[0], "fy_end_month", None),
                                fy_offset=getattr(_parts[0], "fy_offset", 0),
                                fy_calendar_source=getattr(_parts[0], "fy_calendar_source", "default"),
                                page_order="")
                        st.session_state[_scan_key] = _merged
                        if _scan_errs:
                            st.warning("Couldn't read: " + "; ".join(_scan_errs))
                        if not st.session_state[_scan_key]:
                            st.info("No document-like links found on that page.")
                    except Exception as _scan_e:
                        st.session_state.pop(_scan_key, None)
                        st.error(f"Couldn't scan that page: {_scan_e}")

            _scan_results = st.session_state.get(_scan_key)
            if _scan_results:
                _pick_key = lambda i: f"ir_scan_pick_{_rcode}_{i}"
                _n_files = sum(1 for r in _scan_results if r.get("kind") == "file")
                _n_pages = len(_scan_results) - _n_files

                _sum_col, _opt_col = st.columns([2, 1.4])
                with _sum_col:
                    st.markdown(
                        f'<div style="font-size:0.72rem;color:#9B8B7A;margin:0.3rem 0;">'
                        f'Found <strong>{_n_files}</strong> downloadable file(s)'
                        + (f' and <strong>{_n_pages}</strong> link(s) to other pages '
                           f'&mdash; not files, they open another page on the site'
                           if _n_pages else '')
                        + '</div>',
                        unsafe_allow_html=True
                    )
                with _opt_col:
                    _show_pages = st.checkbox(
                        f"Also show {_n_pages} link(s) to other pages", key=f"ir_scan_showpages_{_rcode}",
                        help="Links that open another HTML page instead of downloading a document — "
                             "usually an index, an archive, or a per-quarter landing page. They can't be "
                             "put in a ZIP; the useful move is to open one and scan that URL in turn.",
                    ) if _n_pages else False

                # A scan that stopped at the cap is an *incomplete* answer, and
                # silently returning a short list reads as "that's all there is".
                if getattr(_scan_results, "truncated", False):
                    st.warning(
                        f"Stopped after {getattr(_scan_results, 'limit', len(_scan_results))} links — this page "
                        "lists more than one scan shows. If documents you expected are missing, scan a narrower "
                        "sub-page (a single fiscal year or document type) rather than the whole library index."
                    )

                # Keep the original index as the selection key so grouping is
                # purely a display concern and checkbox state stays stable.
                _visible = [(i, r) for i, r in enumerate(_scan_results)
                            if r.get("kind") == "file" or _show_pages]

                _sel_col1, _sel_col2, _sel_col3 = st.columns([1, 1, 2.4])
                with _sel_col1:
                    if st.button("Select all", key=f"ir_scan_all_{_rcode}", use_container_width=True):
                        for _i, _ in _visible:
                            st.session_state[_pick_key(_i)] = True
                        st.rerun()
                with _sel_col2:
                    if st.button("Clear", key=f"ir_scan_none_{_rcode}", use_container_width=True):
                        for _i in range(len(_scan_results)):
                            st.session_state[_pick_key(_i)] = False
                        st.rerun()
                with _sel_col3:
                    if st.button("Discard results", key=f"ir_scan_clear_{_rcode}", use_container_width=True):
                        st.session_state.pop(_scan_key, None)
                        for _i in range(len(_scan_results)):
                            st.session_state.pop(_pick_key(_i), None)
                        st.rerun()

                # Read the checkbox state up front rather than after the list is
                # drawn: the action row is rendered both above and below the
                # results (a long scan is a lot of scrolling to reach a button),
                # and the top copy has to know the selection before the
                # checkboxes for this run exist. Streamlit keeps widget values in
                # session_state across reruns and a checkbox toggle triggers a
                # rerun, so reading them early is exact, not one click stale.
                _picked = [(_i, _r) for _i, _r in _visible if st.session_state.get(_pick_key(_i))]
                _picked_files = [_r for _i, _r in _picked if _r.get("kind") == "file"]
                _zip_state_key = f"ir_scan_zip_{_rcode}"
                # Filled in after both rows exist, so a ZIP requested from either
                # one hands back its "Save" button in both. Deliberately *not*
                # an st.rerun(): reruns trigger Streamlit's widget-state GC, and
                # a run that ends before the result checkboxes are drawn drops
                # every one of them — i.e. clicking Download would silently
                # clear the whole selection.
                _zip_slots, _zip_requested = [], []

                def _render_scan_actions(slot: str) -> bool:
                    """Draw the selection count + the two actions. Returns whether
                    "Add to library" was clicked in this copy of the row. Rendered
                    above *and* below the results — a scan of a big IR library is
                    a long scroll to reach a button at one end."""
                    st.markdown(
                        f'<div style="font-size:0.72rem;color:#9B8B7A;margin:0.5rem 0 0.2rem;">'
                        f'{len(_picked)} selected'
                        + (f' ({len(_picked_files)} downloadable)' if len(_picked_files) != len(_picked) else '')
                        + '</div>',
                        unsafe_allow_html=True
                    )
                    _a_col1, _a_col2 = st.columns([1.2, 2])
                    with _a_col1:
                        _clicked_add = st.button(
                            "➕ Add to library", key=f"ir_scan_add_{slot}_{_rcode}",
                            disabled=not _picked, use_container_width=True)
                    with _a_col2:
                        if st.button(f"⬇ Download {len(_picked_files)} file(s) as ZIP",
                                      key=f"ir_scan_zipbtn_{slot}_{_rcode}",
                                      disabled=not _picked_files, use_container_width=True):
                            _zip_requested.append(slot)
                        _zip_slots.append(st.container())
                    return _clicked_add

                _add_top = _render_scan_actions("top")

                # ── Grouped by document type or by period ───────────────────
                _n_periods = sum(1 for _, _r in _visible if _r.get("period_label"))
                _group_mode = st.radio(
                    "Group by:", ["Period", "Document type"], horizontal=True,
                    key=f"ir_scan_groupby_{_rcode}",
                ) if _n_periods else "Document type"

                _groups = {}
                if _group_mode == "Period":
                    for _i, _r in _visible:
                        _groups.setdefault(_r.get("period_label") or "Unknown period", []).append((_i, _r))
                    _page_order = getattr(_scan_results, "page_order", "")
                    if _page_order:
                        # The page lists its documents in period order, so
                        # follow it. Period arithmetic and page order disagree
                        # on exactly one thing, and the page is right about it:
                        # a plan for a year that has not started yet sorts
                        # above every result by period end, while the company
                        # published it alongside the results it sits next to.
                        def _page_rank(_g):
                            return min(_r.get("page_index", 0) for _, _r in _groups[_g])
                        _group_order = sorted(
                            (g for g in _groups if g != "Unknown period"),
                            key=_page_rank, reverse=(_page_order == "asc"),
                        )
                    else:
                        # No order to follow — a matrix table read in DOM order
                        # walks across periods, not along them — so sort by the
                        # period itself. period_sort is a uniform "YYYY-MM" for
                        # every fiscal period and a full date for the rest, so
                        # the two compare directly; the display labels would
                        # not ("Aug 2025" before "May 2025").
                        def _period_rank(_g):
                            return max((_r.get("period_sort") or "") for _, _r in _groups[_g])
                        _group_order = sorted(
                            (g for g in _groups if g != "Unknown period"),
                            key=_period_rank, reverse=True,
                        )
                    # Anything with no period at all goes last either way.
                    _group_order += ["Unknown period"] if "Unknown period" in _groups else []
                else:
                    for _i, _r in _visible:
                        _groups.setdefault(_r["doc_type"], []).append((_i, _r))
                    # Most useful types first; "Other" last since it's the catch-all.
                    _group_order = sorted(_groups, key=lambda t: (t == "Other", t))

                with st.container(key="research_scan_results"):
                    for _gname in _group_order:
                        _gitems = _groups[_gname]
                        # "Q3 FY2025 · to Dec 2025" — the label is the page's
                        # own numbering, the note is the period it actually
                        # covers, which is the only unambiguous form when
                        # issuers disagree about what FY2025 means.
                        _gnote = next((_r.get("period_note") for _, _r in _gitems
                                       if _r.get("period_note")), "")
                        st.markdown(
                            f'<div class="research-scan-group">{_safe_text(_gname)}'
                            + (f' <span style="font-weight:400;color:#B0A798;'
                               f'text-transform:none;letter-spacing:0;">· {_safe_text(_gnote)}'
                               f'</span>' if _gnote else '')
                            + f' <span style="font-weight:400;color:#B0A798;">'
                              f'({len(_gitems)})</span></div>',
                            unsafe_allow_html=True
                        )
                        for _i, _r in _gitems:
                            # One flex row (see the research_scan_item_ CSS) so the
                            # open chip sits at the end of the label instead of
                            # dropping onto a line of its own on a narrow screen.
                            with st.container(key=f"research_scan_item_{_i}"):
                                # The period, when detected, is already baked into
                                # _r["title"] itself (see ir_scanner.py) so it reads
                                # as part of the document's name rather than a
                                # separate line the user has to cross-reference —
                                # only add the doc type here when grouping by period
                                # (grouping by type already puts that in the header).
                                _meta_bits = [_r["doc_type"]] if _group_mode == "Period" else []
                                _meta_bits.append((_r.get("ext") or "").upper() or "web page")
                                st.checkbox(f'{_r["title"]}  ·  {" · ".join(_meta_bits)}', key=_pick_key(_i))
                                st.markdown(
                                    f'<a href="{_safe_url(_r["url"])}" target="_blank" '
                                    f'class="research-link">open ↗</a>',
                                    unsafe_allow_html=True
                                )

                _add_bottom = _render_scan_actions("bottom")

                if _zip_requested:
                    _batch = _picked_files[:_IR_ZIP_MAX_FILES]
                    try:
                        with st.spinner(f"Downloading {len(_batch)} file(s)…"):
                            _zip_bytes, _zip_ok, _zip_failures = build_zip(_batch)
                        st.session_state[_zip_state_key] = {
                            "data": _zip_bytes, "ok": _zip_ok, "failures": _zip_failures,
                            "skipped": len(_picked_files) - len(_batch), "error": "",
                        }
                    except Exception as _zip_e:
                        st.session_state[_zip_state_key] = {
                            "data": b"", "ok": 0, "failures": [], "skipped": 0,
                            "error": f"Couldn't build the ZIP: {_zip_e}",
                        }

                _zip_state = st.session_state.get(_zip_state_key)
                if _zip_state and _zip_state["ok"]:
                    for _slot_i, _slot in enumerate(_zip_slots):
                        with _slot:
                            st.download_button(
                                f"💾 Save ZIP ({_zip_state['ok']} file(s))",
                                data=_zip_state["data"],
                                file_name=f"{_rcode}_ir_documents.zip", mime="application/zip",
                                key=f"ir_scan_zipsave_{_slot_i}_{_rcode}", use_container_width=True,
                            )

                # Reported once, under the lower action row, rather than in both.
                if _zip_state:
                    if _zip_state.get("error"):
                        st.error(_zip_state["error"])
                    if _zip_state["skipped"]:
                        st.info(f"Capped at {_IR_ZIP_MAX_FILES} files per ZIP — "
                                f"{_zip_state['skipped']} not included. Download the rest in a second batch.")
                    if _zip_state["failures"]:
                        st.warning(
                            "Couldn't download: "
                            + "; ".join(f"{_t} ({_e})" for _t, _e in _zip_state["failures"][:5])
                            + ("…" if len(_zip_state["failures"]) > 5 else "")
                        )

                if _add_top or _add_bottom:
                    _added, _persisted_all = 0, True
                    for _i, _sr in _picked:
                        _link_entry = {
                            "title":        _sr["title"],
                            "url":          _sr["url"],
                            "doc_type":     _sr["doc_type"],
                            "date":         _sr.get("date") or "",
                            "period_label": _sr.get("period_label") or "",
                            "added_at":     now_local().isoformat(),
                        }
                        _links_map.setdefault(_rcode, []).append(_link_entry)
                        _ok, _msg = save_link(_ec_repo, _gh_token, _rcode, _link_entry)
                        _persisted_all = _persisted_all and _ok
                        _added += 1
                        st.session_state.pop(_pick_key(_i), None)
                    if _added:
                        st.session_state.pop(_scan_key, None)
                        st.session_state.pop(_zip_state_key, None)
                        st.session_state.research_flash = (
                            ("success", f"Added {_added} link(s).") if _persisted_all
                            else ("warning", f"Added {_added} link(s) for this session, but at least one wasn't saved permanently (no/invalid GITHUB_TOKEN).")
                        )
                    else:
                        st.session_state.research_flash = ("warning", "No items were checked — nothing added.")
                    st.rerun()

            # ── A document the scan can't reach ───────────────────────────
            # Folded inside the IR section rather than beside it: it is the
            # same job — get a document into the library — done by hand when
            # the page can't be read. Bookmarking the IR page is no longer
            # part of this form; that is the button at the top of the section.
            st.markdown("<hr class='rule-minor'>",
                        unsafe_allow_html=True)
            if _toggle_section("➕  Add a document by hand", "research_addlink_open"):
                st.markdown(
                    '<div style="font-size:0.72rem;color:#9B8B7A;margin-bottom:0.4rem;">'
                    'For what the scan can&rsquo;t reach: a JS-rendered IR site returns nothing '
                    'to it, and a deck or transcript you were sent directly never appears on the '
                    'library page at all.</div>',
                    unsafe_allow_html=True
                )
                with st.form(key=f"research_add_form_{_rcode}", clear_on_submit=True):
                    _af1, _af2 = st.columns([2, 1])
                    with _af1:
                        _new_title = st.text_input(
                            "Title", placeholder="e.g. Q1 FY2027 results presentation")
                    with _af2:
                        # "IR Page" is no longer the default: that case has its
                        # own one-click button above, and everything reaching
                        # this form is a document.
                        _new_type = st.selectbox("Type", options=RESEARCH_DOC_TYPES,
                                                  index=RESEARCH_DOC_TYPES.index("Presentation"))
                    _af3, _af4 = st.columns([3, 1])
                    with _af3:
                        _new_url = st.text_input("URL", placeholder="https://…")
                    with _af4:
                        _new_date = st.text_input("Date (optional)", placeholder="YYYY-MM-DD")
                    _submitted = st.form_submit_button("Add document")
                    if _submitted:
                        if not _new_url.strip().startswith("http"):
                            st.error("Please enter a valid URL starting with http(s)://")
                        else:
                            _link_entry = {
                                "title":   _new_title.strip() or _new_url.strip(),
                                "url":     _new_url.strip(),
                                "doc_type": _new_type,
                                "date":    _new_date.strip(),
                                "added_at": now_local().isoformat(),
                            }
                            _links_map.setdefault(_rcode, []).append(_link_entry)
                            _ok, _msg = save_link(_ec_repo, _gh_token, _rcode, _link_entry)
                            st.session_state.research_flash = (
                                ("success", "Link added and saved.") if _ok
                                else ("warning", f"Link added for this session, but not saved permanently: {_msg}")
                            )
                            st.rerun()

# TAB 4 — SENTIMENT
# ════════════════════════════════════════════════════════════
with tab_sentiment:
    st.markdown('<div class="section-title">🌡️ Sector Sentiment</div>', unsafe_allow_html=True)
    if not st.session_state.sentiment_scores:
        st.markdown('<div class="empty-state">Fetch news to generate sentiment scores.</div>', unsafe_allow_html=True)
    else:
        scores = st.session_state.sentiment_scores
        pos = sum(1 for s in scores.values() if s.get("label") == "Positive")
        neg = sum(1 for s in scores.values() if s.get("label") == "Negative")
        neu = sum(1 for s in scores.values() if s.get("label") == "Neutral")
        st.markdown(
            '<div class="info-box">Today: '
            '<strong style="color:#2E7D32">' + str(pos) + ' positive</strong> · '
            '<strong style="color:#6B6B6B">' + str(neu) + ' neutral</strong> · '
            '<strong style="color:#C62828">' + str(neg) + ' negative</strong>'
            '</div>',
            unsafe_allow_html=True
        )
        rows = ""
        for name, icon in MSCI_SECTORS:
            s = scores.get(name)
            if not s:
                continue
            label = s.get("label","Neutral")
            bc = "badge-pos" if label=="Positive" else ("badge-neg" if label=="Negative" else "badge-neu")
            rows += (
                '<div class="sentiment-row">'
                '<div style="font-weight:600;">' + icon + ' ' + name + '</div>'
                '<div style="font-size:0.7rem;color:#9B8B7A;flex:1;padding:0 0.8rem;">'
                + str(s.get("positive_count",0)) + '↑ · ' + str(s.get("negative_count",0)) + '↓ of ' + str(s.get("total_articles",0)) + '</div>'
                '<span class="sentiment-badge ' + bc + '">' + s.get("icon","") + ' ' + label + '</span>'
                '</div>'
            )
        st.markdown(rows, unsafe_allow_html=True)
        st.markdown('<div class="info-box" style="margin-top:0.8rem">Keyword-based scoring. Use as directional indicator only.</div>', unsafe_allow_html=True)

# ════════════════════════════════════════════════════════════
# TAB 5 — BY SOURCE
# ════════════════════════════════════════════════════════════
with tab_bysource:
    st.markdown('<div class="section-title">📁 Headlines by Source</div>', unsafe_allow_html=True)

    # ── Source picker: group dropdown then source pills ─────────────────────
    group_names = list(SOURCE_GROUPS.keys())
    if st.session_state.source_group not in group_names:
        st.session_state.source_group = group_names[0]

    _grp_col, _load_col = st.columns([3, 1])
    with _grp_col:
        _sel_grp = st.selectbox("Group:", group_names,
                                index=group_names.index(st.session_state.source_group),
                                key="_src_group_sel", label_visibility="collapsed")
    if _sel_grp != st.session_state.source_group:
        st.session_state.source_group = _sel_grp
        st.session_state.source_selected = None

    sources_in_group = SOURCE_GROUPS.get(st.session_state.source_group, [])
    available = [s for s in sources_in_group if s in SOURCE_DIRECTORY]

    if not available:
        st.markdown('<div class="info-box">No sources in this group.</div>', unsafe_allow_html=True)
    else:
        if st.session_state.source_selected not in available:
            st.session_state.source_selected = available[0]

        # Source pills — compact button grid, up to 5 columns
        _ncols = min(len(available), 5)
        _src_cols = st.columns(_ncols)
        for _si, _sn in enumerate(available):
            _is_sel = (_sn == st.session_state.source_selected)
            with _src_cols[_si % _ncols]:
                if st.button(_sn, key=f"src_pill_{_sn}",
                             use_container_width=True,
                             type="primary" if _is_sel else "secondary"):
                    if st.session_state.source_selected != _sn:
                        st.session_state.source_selected = _sn
                        st.rerun()

        selected_source = st.session_state.source_selected
        cached = st.session_state.source_cache.get(selected_source)

        # Load button sits in the column reserved next to the group dropdown
        with _load_col:
            if st.button("🔄 Load", use_container_width=True, key="load_source"):
                with st.spinner(f"Fetching {selected_source}…"):
                    _src_results = fetch_source_headlines(selected_source, days=14)
                    st.session_state.source_cache[selected_source] = _src_results
                st.rerun()

        # Status line
        if cached is not None:
            st.markdown(
                f'<div style="font-size:0.65rem;color:#9B8B7A;margin:0.1rem 0 0.3rem;">'
                f'{len(cached)} headlines · {selected_source}</div>',
                unsafe_allow_html=True)
        else:
            st.markdown(
                f'<div style="font-size:0.65rem;color:#9B8B7A;margin:0.1rem 0 0.3rem;">'
                f'{selected_source} — not yet loaded</div>',
                unsafe_allow_html=True)

        # Display headlines
        articles = st.session_state.source_cache.get(selected_source)

        if articles is None:
            st.markdown(
                '<div class="empty-state">Click <strong>🔄 Load</strong> to fetch from ' + selected_source + '.</div>',
                unsafe_allow_html=True
            )
        elif len(articles) == 0:
            st.markdown(
                '<div class="info-box">No headlines found for ' + selected_source + ' in the last 14 days. '
                'The feed may carry fewer articles than expected.</div>',
                unsafe_allow_html=True
            )
        else:
            from sentiment import flag_high_value_articles
            articles = flag_high_value_articles(articles)

            # Group by date for cleaner layout
            by_date = {}
            undated = []
            for a in articles:
                date = a.get("pub_date", "")
                # Extract just the date portion (before the · time separator)
                date_key = date.split("·")[0].strip() if "·" in date else date
                if date_key:
                    by_date.setdefault(date_key, []).append(a)
                else:
                    undated.append(a)

            def render_source_articles(arts):
                cards = []
                for a in arts:
                    trans     = a.get("translated_title", a.get("title", ""))
                    orig      = a.get("original_title", "")
                    url       = a.get("url", "#")
                    date      = a.get("pub_date", "")
                    hv        = a.get("high_value", False)
                    news_type = a.get("news_type", "macro")
                    hv_tag    = '<span class="high-value-tag">★ Corp Action</span>' if hv else ""
                    nt_badge  = ('<span class="badge-micro">🏢 Co</span>' if news_type == "micro"
                                 else '<span class="badge-macro">🌐 Macro</span>')
                    orig_p    = '<div class="article-title-jp">' + orig + '</div>' if orig and orig != trans else ""
                    time_p    = ""
                    if "·" in date:
                        time_p = '<div class="article-meta">' + date.split("·")[1].strip() + '</div>'
                    cards.append(
                        '<div class="article-card">'
                        '<div class="article-title"><a href="' + _safe_url(url) + '" target="_blank">'
                        + _safe_text(trans) + '</a>' + nt_badge + hv_tag + '</div>'
                        + orig_p + time_p +
                        '</div>'
                    )
                return ''.join(cards)

            # Render grouped by date
            date_header_style = (
                'font-size:0.72rem;font-weight:700;letter-spacing:0.1em;'
                'text-transform:uppercase;color:#8B4513;margin:0.8rem 0 0.1rem 0;'
                'border-bottom:1px solid #D9D3C8;padding-bottom:0.2rem;'
            )
            for date_key in sorted(by_date.keys(), reverse=True):
                safe_date_key = str(date_key) if date_key else "Unknown date"
                st.markdown(
                    '<div style="' + date_header_style + '">' + safe_date_key + '</div>',
                    unsafe_allow_html=True
                )
                st.markdown(render_source_articles(by_date[date_key]), unsafe_allow_html=True)

            if undated:
                undated_style = (
                    'font-size:0.72rem;font-weight:700;letter-spacing:0.1em;'
                    'text-transform:uppercase;color:#8B4513;margin:0.8rem 0 0.1rem 0;'
                )
                st.markdown(
                    '<div style="' + undated_style + '">Date Unknown</div>',
                    unsafe_allow_html=True
                )
                st.markdown(render_source_articles(undated), unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════
# TAB 5 — SOURCES
# ════════════════════════════════════════════════════════════
with tab_sources:
    st.markdown('<div class="section-title">🔗 News Sources</div>', unsafe_allow_html=True)
    st.markdown('<div class="section-subtitle">Tap any source to open its business section</div>', unsafe_allow_html=True)

    # Grouped by name, not by icon: the old test sorted on the emoji each
    # source happened to carry, which filed Nikkei.com, Bloomberg, Kabutan's
    # peers and President Online under "Specialist Trade Papers".
    _SRC_TRADE = {"Nikkei Xtech", "Nikkan Kogyo", "Nikkan Jidosha", "Denki Shimbun",
                  "Dempa Shimbun", "Kagaku Kogyo Nippo", "Japan Marine Daily",
                  "Nikkan Kensetsu", "Nihon Nogyo", "IT Media Business",
                  "Japan Industry News", "Rakumachi"}
    _SRC_ANALYSIS = {"Toyo Keizai", "Diamond Online", "Nikkei Business", "President Online",
                     "JBpress", "Zaikai Online", "FACTA", "TSE Manebu"}
    _src_groups = [
        ("General, Wire &amp; Markets News",
         [s_ for s_ in MEDIA_SOURCES if s_[0] not in _SRC_TRADE | _SRC_ANALYSIS]),
        ("Business Magazines &amp; Analysis",
         [s_ for s_ in MEDIA_SOURCES if s_[0] in _SRC_ANALYSIS]),
        ("Specialist Trade Papers",
         [s_ for s_ in MEDIA_SOURCES if s_[0] in _SRC_TRADE]),
    ]
    for _gi, (_glabel, _gsources) in enumerate(_src_groups):
        st.markdown(
            '<div style="font-size:0.72rem;font-weight:700;letter-spacing:0.1em;text-transform:uppercase;'
            f'color:#8B4513;margin:{"0" if _gi == 0 else "1rem"} 0 0.4rem 0;">{_glabel}</div>',
            unsafe_allow_html=True)
        grid = '<div class="media-grid">'
        for name, url, icon in _gsources:
            grid += ('<a href="' + _safe_url(url) + '" target="_blank" class="media-card">'
                     '<span class="media-icon">' + icon + '</span><span class="media-name">' + name + '</span></a>')
        grid += '</div>'
        st.markdown(grid, unsafe_allow_html=True)

    # ── Official Data Sources ──────────────────────────────
    st.markdown('<div style="font-size:0.72rem;font-weight:700;letter-spacing:0.1em;text-transform:uppercase;color:#8B4513;margin:1rem 0 0.4rem 0;">Official Regulatory & Earnings Data</div>', unsafe_allow_html=True)
    official_links = [
        ("JPX Earnings Calendar", "https://www.jpx.co.jp/listing/event-schedules/financial-announcement/index.html", "📅",
         "Download Excel files of scheduled earnings announcement dates for all TSE-listed companies by fiscal quarter-end month."),
        ("EDINET (FSA Disclosures)", "https://disclosure2.edinet-fsa.go.jp/week0020.aspx", "📋",
         "Japan's official electronic disclosure system. Search annual securities reports, quarterly reports, and large shareholding filings for all listed companies."),
        ("TDnet (TSE Timely Disclosures)", "https://www.release.tdnet.info/inbs/I_main_00.html", "📢",
         "Tokyo Stock Exchange real-time corporate disclosure service. Earnings releases, guidance revisions, M&A announcements, and all material information."),
        ("JPX Listed Company Search", "https://www.jpx.co.jp/english/listing/co-search/index.html", "🔍",
         "Search individual company profiles, segment information, and announcement schedules on the TSE."),
    ]
    for _name, _url, _icon, _desc in official_links:
        st.markdown(
            f'<div style="padding:0.5rem 0;border-bottom:1px solid #EDE8E0;">'
            f'<a href="{_url}" target="_blank" style="font-size:0.88rem;font-weight:700;color:#8B4513;text-decoration:none;">{_icon} {_name} ↗</a>'
            f'<div style="font-size:0.72rem;color:#6B6B6B;margin-top:0.15rem;">{_desc}</div>'
            f'</div>',
            unsafe_allow_html=True,
        )

# ════════════════════════════════════════════════════════════
# TAB — SCREENER (Underperformance vs TOPIX)
# ════════════════════════════════════════════════════════════
with tab_screener:
    st.markdown('<div class="section-title">🔬 Performance Screener</div>', unsafe_allow_html=True)

    # ── Load prices and mktcap (fast — small CSVs on GitHub) ──────────────────
    if not st.session_state.get("screener_prices_map"):
        try:
            _px = load_prices_from_github(_ec_repo, _gh_token)
            if _px:
                st.session_state.screener_prices_map = _px
        except Exception:
            pass

    if not st.session_state.get("mktcap_map") and not st.session_state.get("mktcap_load_attempted"):
        st.session_state.mktcap_load_attempted = True
        try:
            _mc = load_mktcap_from_github(_ec_repo, _gh_token)
            if _mc:
                st.session_state.mktcap_map = _mc
                st.session_state.mktcap_load_attempted = False
        except Exception:
            pass

    # ── Load pre-computed perf CSV (written by weekly cron) ───────────────────
    # Only try once per session; if CSV is empty/missing, fall through to
    # the inline compute button below.
    if not st.session_state.get("screener_perf_map") and not st.session_state.get("screener_load_attempted"):
        st.session_state.screener_load_attempted = True
        try:
            _pm, _tr = load_perf_map_from_github(_ec_repo, _gh_token)
            if _pm:
                st.session_state.screener_perf_map = _pm
                st.session_state.screener_topix_returns = _tr
                st.session_state.screener_load_attempted = False  # allow retry next session
        except Exception as _e:
            print(f"Screener perf load error: {_e}")

    _scr_perf   = st.session_state.get("screener_perf_map", {})
    _scr_mktcap = st.session_state.get("mktcap_map", {})
    _scr_prices = st.session_state.get("screener_prices_map", {})
    _scr_topix  = st.session_state.get("screener_topix_returns", {})

    if not _scr_perf:
        st.markdown(
            '<div class="empty-state">'
            'Performance vs TOPIX data has not been computed yet. '
            'The weekly scheduled job runs every Sunday — or you can compute it now '
            '(downloads ~14 months of price history for all stocks, takes 1–2 min).'
            '</div>',
            unsafe_allow_html=True
        )
        if st.button("⚙️ Compute Performance Data Now", key="scr_compute_btn"):
            _prices_for_compute = _scr_prices or {}
            if not _prices_for_compute:
                st.warning("No current price data available — try refreshing market data first.")
            else:
                with st.spinner(f"Loading archive data for {len(_prices_for_compute)} stocks from GitHub…"):
                    _pm, _tr = compute_perf_map_inline(_prices_for_compute, repo=_ec_repo, token=_gh_token)
                if _pm:
                    st.session_state.screener_perf_map = _pm
                    st.session_state.screener_topix_returns = _tr
                    st.session_state.screener_load_attempted = False
                    st.rerun()
                else:
                    st.error("Computation failed — no archive price data found in the repository.")
    else:
        # ── Build merged stock list ───────────────────────────────────────────
        _scr_stocks = []
        for _code, _perfs in _scr_perf.items():
            _name   = NAMES_LOOKUP.get(_code, "")
            _sector = SECTOR_LOOKUP.get(_code, "")
            # Skip ETFs, indices, and funds: no name AND no sector means
            # the code is not a regular listed company in our universe
            if not _name and not _sector:
                continue
            _scr_stocks.append({
                "code":   _code,
                "name":   _name or f"({_code})",
                "sector": _sector,
                "mktcap": _scr_mktcap.get(_code),
                "price":  _scr_prices.get(_code),
                "vs3m":   _perfs.get("vs3m"),
                "vs6m":   _perfs.get("vs6m"),
                "vs12m":  _perfs.get("vs12m"),
            })

        # ── Controls ─────────────────────────────────────────────────────────
        _sc1, _sc2 = st.columns([3, 3])
        with _sc1:
            _scr_sort = st.selectbox("Sort by", [
                "Worst 3M vs TOPIX", "Worst 6M vs TOPIX", "Worst 12M vs TOPIX",
                "Best 3M vs TOPIX",  "Best 6M vs TOPIX",  "Best 12M vs TOPIX",
                "Largest market cap", "Smallest market cap",
            ], key="scr_sort")
        with _sc2:
            _universe_opts = ["All", "Top 100 by mkt cap", "Top 200 by mkt cap", "Top 500 by mkt cap"]
            _scr_universe = st.selectbox("Universe", _universe_opts, key="scr_universe")

        _sc3, _sc4 = st.columns([2, 2])
        with _sc3:
            _scr_mcap_min = st.number_input("Min mkt cap (¥B)", min_value=0, value=0,
                                            step=50, key="scr_mcap_min")
        with _sc4:
            _all_sectors = sorted({s for s in SECTOR_LOOKUP.values() if isinstance(s, str) and s})
            _scr_sector = st.selectbox("Sector", ["All"] + _all_sectors, key="scr_sector")
        _scr_threshold = 0  # no threshold — colour by sign only

        # ── Apply universe filter ─────────────────────────────────────────────
        _rows = _scr_stocks
        if _scr_universe != "All":
            _top_n = {"Top 100 by mkt cap": 100, "Top 200 by mkt cap": 200,
                      "Top 500 by mkt cap": 500}[_scr_universe]
            _ranked = sorted([(c, v) for c, v in _scr_mktcap.items() if v],
                             key=lambda x: x[1], reverse=True)
            _top_codes = {c for c, _ in _ranked[:_top_n]}
            _rows = [s for s in _rows if s["code"] in _top_codes]

        if _scr_mcap_min > 0:
            _rows = [s for s in _rows if s.get("mktcap") and s["mktcap"] >= _scr_mcap_min]

        if _scr_sector != "All":
            _rows = [s for s in _rows if s.get("sector") == _scr_sector]

        # ── Sort ──────────────────────────────────────────────────────────────
        _SORT_KEYS = {
            "Worst 3M vs TOPIX":  lambda s: s.get("vs3m")   if s.get("vs3m")  is not None else 9999,
            "Worst 6M vs TOPIX":  lambda s: s.get("vs6m")   if s.get("vs6m")  is not None else 9999,
            "Worst 12M vs TOPIX": lambda s: s.get("vs12m")  if s.get("vs12m") is not None else 9999,
            "Best 3M vs TOPIX":   lambda s: -(s.get("vs3m")  or -9999),
            "Best 6M vs TOPIX":   lambda s: -(s.get("vs6m")  or -9999),
            "Best 12M vs TOPIX":  lambda s: -(s.get("vs12m") or -9999),
            "Largest market cap": lambda s: -(s.get("mktcap") or 0),
            "Smallest market cap":lambda s:  (s.get("mktcap") or 999999),
        }
        _rows = sorted(_rows, key=_SORT_KEYS[_scr_sort])

        # ── Summary bar ───────────────────────────────────────────────────────
        def _fmt_tr(v):
            return f"{v:+.1f}%" if v is not None else "N/A"

        _t3  = _scr_topix.get("3M")
        _t6  = _scr_topix.get("6M")
        _t12 = _scr_topix.get("12M")
        # Built outside the f-string: a backslash-escaped quote inside an
        # f-string expression is Python 3.12+ only, and the devcontainer runs 3.11.
        _scr_depth_note = ('  · <em style="color:#9B8B7A;">6M/12M data builds up over time '
                           'as price archives deepen</em>') if _t6 is None else ""
        st.markdown(
            f'<div class="info-box">'
            f'{len(_rows):,} stocks &nbsp;·&nbsp; '
            f'TOPIX: 3M <strong>{_fmt_tr(_t3)}</strong>'
            f'{"  ·  6M <strong>" + _fmt_tr(_t6) + "</strong>" if _t6 is not None else ""}'
            f'{"  ·  12M <strong>" + _fmt_tr(_t12) + "</strong>" if _t12 is not None else ""}'
            f'{_scr_depth_note}'
            f'</div>',
            unsafe_allow_html=True
        )

        # ── Table ─────────────────────────────────────────────────────────────
        def _perf_cell(val):
            if val is None:
                return '<div style="text-align:right;color:#C8B89A;font-size:0.72rem;">—</div>'
            color = "#C62828" if val < 0 else "#2E7D32"
            return (f'<div style="text-align:right;color:{color};font-weight:700;'
                    f'font-size:0.72rem;">{val:+.1f}%</div>')

        _hdr = (
            '<div style="display:grid;grid-template-columns:2.2fr 1.2fr 0.9fr 0.9fr 0.9fr 0.9fr;'
            'gap:0.3rem;padding:0.3rem 0.5rem;background:#1A1A1A;color:#F7F4EF;'
            'font-size:0.60rem;font-weight:700;letter-spacing:0.08em;text-transform:uppercase;'
            'border-radius:3px 3px 0 0;margin-top:0.5rem;">'
            '<div>Company</div>'
            '<div>Sector</div>'
            '<div style="text-align:right;">Mkt Cap</div>'
            '<div style="text-align:right;">3M vs T</div>'
            '<div style="text-align:right;">6M vs T</div>'
            '<div style="text-align:right;">12M vs T</div>'
            '</div>'
        )
        st.markdown(_hdr, unsafe_allow_html=True)

        _rows_html = ""
        for _i, _s in enumerate(_rows):
            _bg = "#FAFAF8" if _i % 2 == 0 else "#F7F4EF"
            _vs = _s.get("vs3m") or _s.get("vs6m") or _s.get("vs12m")
            _border = ("border-left:3px solid #C62828;" if (_vs is not None and _vs < 0)
                       else "border-left:3px solid #2E7D32;" if (_vs is not None and _vs > 0)
                       else "border-left:3px solid transparent;")
            _mc_str = f'¥{_s["mktcap"]:,.0f}B' if _s.get("mktcap") else "—"
            _sector_short = (_s.get("sector") if isinstance(_s.get("sector"), str) else "")[:18]
            _yf_url = f"https://finance.yahoo.com/quote/{_s['code']}.T"
            _rows_html += (
                f'<div style="display:grid;grid-template-columns:2.2fr 1.2fr 0.9fr 0.9fr 0.9fr 0.9fr;'
                f'gap:0.3rem;padding:0.32rem 0.5rem;background:{_bg};{_border}'
                # The page's ambient line-height is set for prose and made each
                # of these one-line rows ~37px tall, so a screen of a screener
                # built for scanning held 25 names. Set to the type, not to the
                # paragraph it is not.
                f'line-height:1.3;'
                f'border-bottom:1px solid #EDE8E0;">'
                f'<div><a href="{_yf_url}" target="_blank" style="font-size:0.78rem;font-weight:600;'
                f'color:#1A1A1A;text-decoration:none;">{_s["name"]}</a>'
                f'&nbsp;<span style="font-size:0.60rem;color:#9B8B7A;">{_s["code"]}</span>'
                f'<a class="research-jump" href="{_research_href(_s["code"])}" '
                f'title="Open {_s["name"]} in the Research tab">🔎</a></div>'
                f'<div style="font-size:0.68rem;color:#6B6B6B;">{_sector_short}</div>'
                f'<div style="text-align:right;font-size:0.72rem;color:#4A4A4A;">{_mc_str}</div>'
                + _perf_cell(_s.get("vs3m"))
                + _perf_cell(_s.get("vs6m"))
                + _perf_cell(_s.get("vs12m"))
                + '</div>'
            )
        st.markdown(_rows_html, unsafe_allow_html=True)
        st.markdown(
            f'<div style="font-size:0.63rem;color:#9B8B7A;margin-top:0.4rem;">'
            f'Showing {len(_rows):,} stocks · red = underperforms · green = outperforms TOPIX · '
            f'Data from daily price archive (same source as Earnings Calendar), adjusted for stock splits</div>',
            unsafe_allow_html=True
        )


# ════════════════════════════════════════════════════════════
# TAB — SIGNAL FEED (Corporate Action Signals)
# ════════════════════════════════════════════════════════════
# ════════════════════════════════════════════════════════════
# TAB — VALUATION SCREEN
# Screens the collected universe on the same multiples the Research tab's
# "Forecasts, consensus & valuation" tiles show (PEG, P/E, net cash, …),
# computed by the same _valuation_inputs() so the two never disagree.
# ════════════════════════════════════════════════════════════
with tab_valscreen:
    st.markdown('<div class="section-title">🧮 Valuation Screen</div>', unsafe_allow_html=True)
    st.markdown(
        '<div style="font-size:0.72rem;color:#9B8B7A;margin-bottom:0.5rem;">'
        'Screens every company that has forecast data on the multiples shown in '
        '<em>Research → Forecasts, consensus &amp; valuation</em>. A filter you leave '
        'blank is not applied; a filter you set drops any company that has no figure '
        'for it. Financials (banks, insurers) have no net debt or EV/EBITDA, so they '
        'drop out of those two filters.</div>',
        unsafe_allow_html=True)

    # The loader and the row builder live at the top of the file
    # (_load_valuation_maps / _valuation_rows_all) because the Watchlist grid
    # uses the same rows for its sector medians.
    _vs_load = _load_valuation_maps
    _vs_build_rows = _valuation_rows_all

    _vs_c1, _vs_c2 = st.columns([1.3, 3])
    with _vs_c1:
        _vs_run = st.button("🔄 Load / refresh data" if st.session_state.get("vs_rows")
                            else "▶ Load data to screen",
                            key="vs_load_btn", use_container_width=True)
    with _vs_c2:
        if st.session_state.get("vs_rows_ts"):
            st.markdown(
                f'<div style="font-size:0.68rem;color:#9B8B7A;padding-top:0.35rem;">'
                f'{len(st.session_state.vs_rows):,} companies with forecast data · built '
                f'{st.session_state.vs_rows_ts:%Y-%m-%d %H:%M}. Prices are the latest daily close; '
                f'consensus is refreshed weekly.</div>', unsafe_allow_html=True)
    if _vs_run:
        try:
            with st.spinner("Loading forecasts, fundamentals and prices…"):
                _vs_load()
                st.session_state.vs_rows = _vs_build_rows()
                st.session_state.vs_rows_ts = now_local()
        except Exception as _vle:
            st.error(f"Couldn't load the screen data: {_vle}")

    _vs_rows = st.session_state.get("vs_rows") or []
    if not _vs_rows:
        st.markdown('<div class="empty-state">Press <strong>Load data to screen</strong> to '
                    'compute the multiples for every company with forecast data '
                    '(takes a few seconds the first time).</div>', unsafe_allow_html=True)
    else:
        _vs_by_code = {r["code"]: r for r in _vs_rows}

        # ── Filters ───────────────────────────────────────────────────────
        st.markdown('<div class="research-scan-group">Size &amp; balance sheet</div>',
                    unsafe_allow_html=True)
        _f1, _f2, _f3 = st.columns(3)
        with _f1:
            _vs_mcap_min = st.number_input("Market cap at least (¥bn)", min_value=0.0, value=None,
                                           step=100.0, placeholder="any", key="vs_mcap_min")
        with _f2:
            _vs_mcap_max = st.number_input("Market cap at most (¥bn)", min_value=0.0, value=None,
                                           step=100.0, placeholder="any", key="vs_mcap_max")
        with _f3:
            _vs_netcash = st.number_input(
                "Net cash at least (% of mkt cap)", value=None, step=5.0, placeholder="any",
                key="vs_netcash",
                help="Net cash = cash − debt, from the latest filed balance sheet, divided by "
                     "market cap. 20 means net cash is at least 20% of the market cap. "
                     "A negative number allows some net debt (−10 = net debt up to 10%).")

        st.markdown('<div class="research-scan-group">Valuation &amp; growth</div>',
                    unsafe_allow_html=True)
        _vs_pe_basis = st.radio(
            "P/E basis", ["Street FY1", "Company guidance FY1", "Street, else company"],
            horizontal=True, key="vs_pe_basis",
            help="Which forecast EPS the P/E is struck on — the street consensus or the "
                 "company's own guidance, for the first year still being forecast. PEG is "
                 "always street P/E (company if no street) ÷ FY1→FY2 EPS growth, as on the "
                 "Research tile.")
        _g1, _g2, _g3, _g4 = st.columns(4)
        with _g1:
            _vs_peg_min = st.number_input("PEG at least", min_value=0.0, value=None, step=0.1,
                                          placeholder="any", key="vs_peg_min")
        with _g2:
            _vs_peg_max = st.number_input("PEG at most", min_value=0.0, value=None, step=0.1,
                                          placeholder="any", key="vs_peg_max",
                                          help="Set to 1 for PEG below one. Companies with "
                                               "falling or no FY2 EPS have no PEG and drop out.")
        with _g3:
            _vs_pe_max = st.number_input("P/E at most", min_value=0.0, value=None, step=1.0,
                                         placeholder="any", key="vs_pe_max")
        with _g4:
            _vs_growth_min = st.number_input("EPS growth at least (%)", value=None, step=5.0,
                                             placeholder="any", key="vs_growth_min")
        _h1, _h2, _h3, _h4 = st.columns(4)
        with _h1:
            _vs_pb_max = st.number_input("P/B at most", min_value=0.0, value=None, step=0.5,
                                         placeholder="any", key="vs_pb_max")
        with _h2:
            _vs_ev_max = st.number_input("EV/EBITDA at most", min_value=0.0, value=None, step=1.0,
                                         placeholder="any", key="vs_ev_max")
        with _h3:
            _vs_yield_min = st.number_input("Div yield at least (%)", min_value=0.0, value=None,
                                            step=0.5, placeholder="any", key="vs_yield_min")

        st.markdown('<div class="research-scan-group">P/E against peers</div>',
                    unsafe_allow_html=True)
        _vs_peer_mode = st.radio(
            "Compare P/E with", ["Off", "Sector median", "A chosen set of peers"],
            horizontal=True, key="vs_peer_mode",
            help="Sector is the broad sector (e.g. Industrials, Technology) — about a dozen "
                 "buckets, so it is coarse. For a like-for-like read, pick the peers yourself.")
        _vs_peers, _vs_prem_max = [], None
        if _vs_peer_mode != "Off":
            _p1, _p2 = st.columns([3, 1.2])
            with _p1:
                if _vs_peer_mode == "A chosen set of peers":
                    _vs_peer_opts = [f'{r["code"]} — {r["name"]}' for r in _vs_rows]
                    _vs_peers = [o.split(" — ", 1)[0] for o in st.multiselect(
                        "Peers", _vs_peer_opts, key="vs_peers",
                        placeholder="Type a name or code…")]
                else:
                    st.markdown(
                        '<div style="font-size:0.68rem;color:#9B8B7A;padding-top:1.6rem;">'
                        'Each company is compared with the median P/E of its own sector, '
                        'across every company in the data (not just those passing the other '
                        'filters).</div>', unsafe_allow_html=True)
            with _p2:
                _vs_prem_max = st.number_input(
                    "Max premium to peers (%)", value=10.0, step=5.0, key="vs_prem_max",
                    help="0 = at or below the peer median (cheaper). 10 = up to 10% above it, "
                         "i.e. in line or cheaper. −20 = at least 20% cheaper.")

        _vs_sectors = sorted({r["sector"] for r in _vs_rows})
        _vs_sector_sel = st.multiselect("Only these sectors", _vs_sectors, key="vs_sectors",
                                        placeholder="All sectors")

        # ── Apply ─────────────────────────────────────────────────────────
        def _pe_of(r):
            if _vs_pe_basis == "Street FY1":
                return r["pe_st"]
            if _vs_pe_basis == "Company guidance FY1":
                return r["pe_co"]
            return r["pe_st"] if r["pe_st"] is not None else r["pe_co"]

        def _median(xs):
            xs = sorted(x for x in xs if x is not None)
            if not xs:
                return None
            n = len(xs)
            return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2

        _sector_med = {}
        if _vs_peer_mode == "Sector median":
            for _s in _vs_sectors:
                _sector_med[_s] = _median(_pe_of(r) for r in _vs_rows if r["sector"] == _s)
        _custom_med = (_median(_pe_of(_vs_by_code[c]) for c in _vs_peers if c in _vs_by_code)
                       if _vs_peer_mode == "A chosen set of peers" else None)
        if _vs_peer_mode == "A chosen set of peers" and _vs_peers and _custom_med is None:
            st.warning("None of the chosen peers has a P/E on this basis, so there is no "
                       "median to compare with.")

        def _min_ok(val, lim):
            return lim is None or (val is not None and val >= lim)

        def _max_ok(val, lim):
            return lim is None or (val is not None and val <= lim)

        _out = []
        for r in _vs_rows:
            _pe = _pe_of(r)
            _pm = (_sector_med.get(r["sector"]) if _vs_peer_mode == "Sector median"
                   else _custom_med if _vs_peer_mode == "A chosen set of peers" else None)
            _vs_prem = (_pe / _pm - 1) if (_pe and _pm) else None
            if not (_min_ok(r["mcap_bn"], _vs_mcap_min) and _max_ok(r["mcap_bn"], _vs_mcap_max)
                    and _min_ok(r["net_cash_pct"], None if _vs_netcash is None else _vs_netcash / 100)
                    and _min_ok(r["peg"], _vs_peg_min) and _max_ok(r["peg"], _vs_peg_max)
                    and _max_ok(_pe, _vs_pe_max)
                    and _min_ok(r["eps_growth"], None if _vs_growth_min is None else _vs_growth_min / 100)
                    and _max_ok(r["pb"], _vs_pb_max) and _max_ok(r["ev_ebitda"], _vs_ev_max)
                    and _min_ok(r["yield"], None if _vs_yield_min is None else _vs_yield_min / 100)):
                continue
            if _vs_sector_sel and r["sector"] not in _vs_sector_sel:
                continue
            if _vs_peer_mode != "Off":
                if _vs_prem_max is None or _vs_prem is None or _vs_prem > _vs_prem_max / 100:
                    continue
            _pct = lambda x: None if x is None else round(x * 100, 1)
            _out.append({
                "Research": f"?research={r['code']}",
                "Code": r["code"], "Company": r["name"], "Sector": r["sector"],
                "Mkt cap ¥bn": r["mcap_bn"],
                "PEG": r["peg"], "P/E": _pe,
                "Peer P/E": _pm, "vs peers %": _pct(_vs_prem),
                "Net cash % mcap": _pct(r["net_cash_pct"]),
                "EPS growth %": _pct(r["eps_growth"]),
                "P/E FY2 st.": r["pe_st2"],
                "P/B": r["pb"], "EV/EBITDA": r["ev_ebitda"],
                "Div yield %": None if r["yield"] is None else round(r["yield"] * 100, 2),
                "Net debt ¥bn": r["net_debt_bn"],
                "FY1": r["fy1"],
            })

        st.markdown(
            f'<div class="info-box"><strong>{len(_out):,}</strong> of {len(_vs_rows):,} '
            f'companies pass'
            + (f' · chosen-peer median P/E <strong>{_custom_med:.1f}×</strong> '
               f'({len(_vs_peers)} peers)' if _custom_med else '')
            + '</div>', unsafe_allow_html=True)

        if _out:
            _df = pd.DataFrame(_out)
            if _vs_peer_mode == "Off":
                _df = _df.drop(columns=["Peer P/E", "vs peers %"])
            _df = _df.sort_values("PEG", na_position="last")
            st.dataframe(
                _df, hide_index=True, use_container_width=True,
                column_config={
                    "Research": st.column_config.LinkColumn(
                        "🔎", display_text="🔎", width="small",
                        help="Open this company in the Research tab"),
                    "Mkt cap ¥bn": st.column_config.NumberColumn(format="%,.0f"),
                    "P/E": st.column_config.NumberColumn(format="%.1f×"),
                    "P/E FY2 st.": st.column_config.NumberColumn(format="%.1f×"),
                    "Peer P/E": st.column_config.NumberColumn(format="%.1f×"),
                    "vs peers %": st.column_config.NumberColumn(format="%+.1f%%"),
                    "PEG": st.column_config.NumberColumn(format="%.2f"),
                    "EPS growth %": st.column_config.NumberColumn(format="%+.1f%%"),
                    "P/B": st.column_config.NumberColumn(format="%.2f×"),
                    "EV/EBITDA": st.column_config.NumberColumn(format="%.1f×"),
                    "Net cash % mcap": st.column_config.NumberColumn(format="%+.1f%%"),
                    "Net debt ¥bn": st.column_config.NumberColumn(format="%,.1f"),
                    "Div yield %": st.column_config.NumberColumn(format="%.2f%%"),
                },
            )
            st.download_button(
                "⬇ Export results as CSV",
                data=_df.drop(columns=["Research"]).to_csv(index=False).encode("utf-8-sig"),
                file_name=f"valuation_screen_{now_local():%Y%m%d}.csv", mime="text/csv",
                key="vs_export")
            st.markdown(
                '<div style="font-size:0.66rem;color:#9B8B7A;margin-top:0.3rem;">'
                'Click a column header to sort. Multiples use the latest daily close; net cash '
                'uses the latest filed balance sheet, so a large buyback or deal since then is '
                'not reflected. A company with a stock split between its filing and today has '
                'its P/E suppressed rather than shown wrong.</div>', unsafe_allow_html=True)

# ════════════════════════════════════════════════════════════
# TAB — GUIDANCE SCREEN
# Companies that habitually beat their own guidance and are ahead of plan
# this year. Worked out by guidance_screen.py in the daily and weekly jobs;
# this tab only reads the result.
# ════════════════════════════════════════════════════════════
def _build_guidance_screen():
    _by_code = lambda rows, col: {r[col]: r for r in rows}
    return {"store": gh_read.raw_json(_ec_repo, GS.PATH, _gh_token),
            "liquidity": _by_code(gh_read.raw_csv(_ec_repo, "data/liquidity.csv", _gh_token), "code"),
            "perf": _by_code(gh_read.raw_csv(_ec_repo, "data/jquants_3m_perf.csv", _gh_token), "Code")}

with tab_guidance:
    st.markdown('<div class="section-title">🎯 Guidance Screen</div>', unsafe_allow_html=True)
    st.markdown(
        '<div style="font-size:0.72rem;color:#9B8B7A;margin-bottom:0.5rem;">'
        'Companies likely to beat their own operating profit guidance. '
        f'<strong>Habit</strong>: last year\'s profit came in more than {GS.HABIT:.0%} above the '
        f'first guidance. <strong>Ahead</strong>: more than {GS.AHEAD * 100:.0f} points further '
        'through this year\'s guidance than through last year\'s result at the same quarter. '
        'Companies that guide no operating profit (most banks and insurers) are left out.</div>',
        unsafe_allow_html=True)
    try:
        _gs = _shared("guidance_screen", lambda: (
            lambda d: d if d["store"].get("rows") else {})(_build_guidance_screen()))
    except Exception as _ge:
        print(f"Guidance screen load error: {_ge}")
        _gs = {}
    if not _gs:
        st.markdown('<div class="empty-state">Nothing to screen yet. The list is built by the '
                    'daily TDnet and weekly consensus GitHub Actions.</div>', unsafe_allow_html=True)
    else:
        _gs_store = _gs["store"]
        _gs_rows = GS.table_rows(
            _gs_store, NAMES_LOOKUP, {r["code"]: _company_sector(r["code"]) for r in _gs_store["rows"]},
            _gs["liquidity"], _gs["perf"], st.session_state.get("tdnet_filings_idx") or {})

        # ── Track record ──────────────────────────────────────────────────
        _gs_q = ["1Q", "2Q", "3Q"]
        _h = ('<table class="tr-table"><tr><th></th>'
              + "".join(f"<th>At {q}: beat by &gt;10%</th><th>Missed</th><th>Companies</th>" for q in _gs_q)
              + "</tr>")
        for _gl, _gc in GS.record_table(_gs_store.get("record")):
            _h += f"<tr><td>{_gl}</td>" + "".join(
                f'<td>{_gc[q]["beat"]:.0%}</td><td>{_gc[q]["missed"]:.0%}</td><td>{_gc[q]["companies"]}</td>'
                if q in _gc else "<td>—</td><td>—</td><td>—</td>" for q in _gs_q) + "</tr>"
        st.markdown(
            f'<div class="research-scan-group">How it did in {_safe_text(_gs_store.get("test_year"))}, '
            'against the guidance standing at each quarter</div>'
            f'<div style="overflow-x:auto;">{_h}</table></div>'
            '<div style="font-size:0.66rem;color:#9B8B7A;margin:0.2rem 0 0.4rem;">'
            'One year only, on companies in today\'s index. It says who beats guidance, not whose '
            'shares rise: in a December 2026 test the companies furthest ahead did not outperform '
            'over the next 4 to 12 weeks, so look for names where the street has not moved.</div>',
            unsafe_allow_html=True)

        # ── Filters ───────────────────────────────────────────────────────
        st.markdown('<div class="research-scan-group">Filters</div>', unsafe_allow_html=True)
        _gs_show = st.radio("Show", ["Both signals", "Both, and beat two years running", "All companies"],
                            horizontal=True, key="gs_show")
        _gf1, _gf2, _gf3 = st.columns(3)
        with _gf1:
            _gs_street = st.number_input(
                "Street EPS above guidance by at most (%)", value=None, step=5.0, placeholder="any",
                key="gs_street", help="A small or negative number means the street has not yet "
                                      "priced in a beat. Companies with no street EPS drop out.")
        with _gf2:
            _gs_mcap = st.number_input("Market cap at least (¥bn)", min_value=0.0, value=None,
                                       step=100.0, placeholder="any", key="gs_mcap")
        with _gf3:
            _gs_exit = st.number_input("Days to exit ¥100m at most", min_value=0.0, value=None,
                                       step=0.5, placeholder="any", key="gs_exit",
                                       help="At 20% of average daily turnover.")
        _gs_secs = st.multiselect("Only these sectors", sorted({r["sector"] for r in _gs_rows}),
                                  key="gs_sectors", placeholder="All sectors")

        _gs_out = [r for r in _gs_rows
                   if (_gs_show == "All companies" or r["both"])
                   and (_gs_show != "Both, and beat two years running"
                        or (r["beat_before"] or 0) > GS.HABIT)
                   and (_gs_street is None or (r["street_gap"] is not None
                                               and r["street_gap"] <= _gs_street / 100))
                   and (_gs_mcap is None or (r["mcap_bn"] or 0) >= _gs_mcap)
                   and (_gs_exit is None or (r["days_to_exit"] is not None
                                             and r["days_to_exit"] <= _gs_exit))
                   and (not _gs_secs or r["sector"] in _gs_secs)]
        _gs_new = sum(1 for r in _gs_out if r["results_since"])
        st.markdown(
            f'<div class="info-box"><strong>{len(_gs_out):,}</strong> of {len(_gs_rows):,} companies pass. '
            f'Figures are from filings to <strong>{_safe_text(_gs_store.get("data_to"))}</strong>'
            + (f'; <strong>{_gs_new:,}</strong> of these have reported since, so check the newer '
               'results before relying on the line' if _gs_new else '') + '.</div>',
            unsafe_allow_html=True)
        if _gs_out:
            _p1 = lambda v: None if v is None else round(v * 100, 1)
            _gdf = pd.DataFrame([{
                "Research": f"?research={r['code']}",
                "Code": r["code"], "Company": r["name"], "Sector": r["sector"],
                "Quarter": f'{r["fy"]} {r["quarter"]}',
                "Ahead pts": _p1(r["gap"]), "Progress %": _p1(r["progress"]),
                "Last year %": _p1(r["last_year"]),
                "Beat last yr %": _p1(r["beat"]), "Beat yr before %": _p1(r["beat_before"]),
                "Street vs guidance %": _p1(r["street_gap"]),
                "Guidance revised %": _p1(r["revised"]),
                "vs TOPIX 3M %": r["vs_topix_3m"],
                "Reported since": r["results_since"] or None,
                "Revised since": r["revision_since"] or None,
                "Mkt cap ¥bn": r["mcap_bn"], "Days to exit ¥100m": r["days_to_exit"],
                "Liquidity": r["tier"],
            } for r in _gs_out]).sort_values("Ahead pts", ascending=False)
            _gs_pc = lambda help=None: st.column_config.NumberColumn(format="%+.1f%%", help=help)
            st.dataframe(
                _gdf, hide_index=True, use_container_width=True,
                column_config={
                    "Research": st.column_config.LinkColumn(
                        "🔎", display_text="🔎", width="small",
                        help="Open this company in the Research tab"),
                    "Ahead pts": st.column_config.NumberColumn(
                        format="%+.1f", help="Progress this year less progress last year, in points"),
                    "Progress %": st.column_config.NumberColumn(
                        format="%.1f%%", help="Operating profit to date as a share of the guidance "
                                              "standing on the day it was reported"),
                    "Last year %": st.column_config.NumberColumn(
                        format="%.1f%%", help="The same quarter's share of last year's result"),
                    "Beat last yr %": _gs_pc("Last year's reported profit against the first guidance on record"),
                    "Beat yr before %": _gs_pc(),
                    "Street vs guidance %": _gs_pc("Street EPS over the company's own for this year. "
                                                   "Blank across a share split."),
                    "Guidance revised %": _gs_pc("How far this year's guidance has already moved"),
                    "vs TOPIX 3M %": _gs_pc(),
                    "Reported since": st.column_config.TextColumn(
                        help="Results filed on TDnet after the quarter shown here"),
                    "Revised since": st.column_config.TextColumn(
                        help="Forecast revision notice on TDnet since then, up or down"),
                    "Mkt cap ¥bn": st.column_config.NumberColumn(format="%,.0f"),
                    "Days to exit ¥100m": st.column_config.NumberColumn(format="%.2f"),
                },
            )
            st.download_button(
                "⬇ Export results as CSV",
                data=_gdf.drop(columns=["Research"]).to_csv(index=False).encode("utf-8-sig"),
                file_name=f"guidance_screen_{now_local():%Y%m%d}.csv", mime="text/csv",
                key="gs_export")

with tab_signals:
    st.markdown('<div class="section-title">🚦 Corporate Action Signal Feed</div>', unsafe_allow_html=True)
    st.markdown(
        '<div class="info-box">AI-classified corporate action signals from the latest news fetch. '
        'Positive signals first. Only articles identified with a specific corporate action '
        'with medium or high confidence are shown. Fetch news first to populate.</div>',
        unsafe_allow_html=True
    )

    # Collect all classified articles
    _all_sig = []
    _seen_sig = set()
    for _sec_arts in st.session_state.get("articles", {}).values():
        for _a in _sec_arts:
            _url = _a.get("url", "")
            if _url and _url not in _seen_sig and _a.get("corp_action", "none") != "none":
                _seen_sig.add(_url)
                _all_sig.append(_a)
    # Also check source_map
    for _src_arts in st.session_state.get("source_map", {}).values():
        for _a in _src_arts:
            _url = _a.get("url", "")
            if _url and _url not in _seen_sig and _a.get("corp_action", "none") != "none":
                _seen_sig.add(_url)
                _all_sig.append(_a)

    if not _all_sig:
        st.markdown(
            '<div class="empty-state">No signals yet — click <strong>🔄 Refresh</strong> to fetch and classify articles.</div>',
            unsafe_allow_html=True
        )
    else:
        # ── Filters ──────────────────────────────────────────────────────────
        _sig_col1, _sig_col2, _sig_col3 = st.columns([2, 2, 2])
        with _sig_col1:
            _dir_filter = st.multiselect(
                "Direction:", ["positive", "negative", "mixed", "neutral"],
                default=["positive", "negative", "mixed"],
                key="sig_dir_filter", label_visibility="collapsed",
                placeholder="Filter by direction..."
            )
        with _sig_col2:
            _action_opts = sorted({
                a.get("corp_action", "none")
                for a in _all_sig
                if a.get("corp_action", "none") != "none"
            })
            _action_labels = {
                k: f"{CORP_ACTION_META.get(k, {}).get('emoji', '')} {CORP_ACTION_META.get(k, {}).get('label', k)}"
                for k in _action_opts
            }
            _act_filter = st.multiselect(
                "Action type:", options=_action_opts,
                format_func=lambda k: _action_labels.get(k, k),
                key="sig_act_filter", label_visibility="collapsed",
                placeholder="Filter by action type..."
            )
        with _sig_col3:
            _conf_filter = st.radio(
                "Confidence:", ["All", "High + Medium", "High only"],
                horizontal=True, key="sig_conf_filter", label_visibility="collapsed"
            )

        # ── Apply filters ─────────────────────────────────────────────────────
        _filtered = _all_sig
        if _dir_filter:
            _filtered = [a for a in _filtered if a.get("action_direction", "neutral") in _dir_filter]
        if _act_filter:
            _filtered = [a for a in _filtered if a.get("corp_action") in _act_filter]
        if _conf_filter == "High + Medium":
            _filtered = [a for a in _filtered if a.get("signal_confidence") in ("high", "medium")]
        elif _conf_filter == "High only":
            _filtered = [a for a in _filtered if a.get("signal_confidence") == "high"]

        # ── Sort: positive first, then mixed, then negative, then neutral;
        #         within each group newest first ────────────────────────────
        _dir_order = {"positive": 0, "mixed": 1, "negative": 2, "neutral": 3}
        _priority_first = sorted(
            [a for a in _filtered if a.get("company_code") or a.get("company_name_clean")],
            key=lambda a: (
                0 if a.get("is_priority_signal") else 1,
                _dir_order.get(a.get("action_direction", "neutral"), 3),
                -(a.get("pub_dt") or datetime.min).timestamp() if a.get("pub_dt") else 0
            )
        )

        # Summary line
        _pos = sum(1 for a in _filtered if a.get("action_direction") == "positive")
        _neg = sum(1 for a in _filtered if a.get("action_direction") == "negative")
        _mix = sum(1 for a in _filtered if a.get("action_direction") == "mixed")
        st.markdown(
            f'<div style="font-size:0.72rem;color:#6B6B6B;margin:0.3rem 0 0.6rem;">'
            f'<strong>{len(_filtered)}</strong> signals · '
            f'<span style="color:#2E7D32;font-weight:700;">{_pos} positive</span> · '
            f'<span style="color:#C62828;font-weight:700;">{_neg} negative</span> · '
            f'<span style="color:#E65100;font-weight:700;">{_mix} mixed</span>'
            f'</div>',
            unsafe_allow_html=True
        )

        if not _priority_first:
            st.markdown(
                '<div class="info-box">No signals match the current filters.</div>',
                unsafe_allow_html=True
            )
        else:
            def _signal_card(a):
                action   = a.get("corp_action", "none")
                meta     = CORP_ACTION_META.get(action, CORP_ACTION_META["none"])
                dirn     = a.get("action_direction", "neutral")
                conf     = a.get("signal_confidence", "low")
                title    = a.get("translated_title") or a.get("title") or a.get("original_title", "")
                url      = a.get("url", "#")
                source   = a.get("source", "")
                pub      = a.get("pub_date", "")
                co_code  = a.get("company_code", "")
                co_name  = a.get("company_name_clean", "")
                is_prio  = a.get("is_priority_signal", False)
                is_jp    = a.get("language", "en") == "ja"
                orig     = a.get("original_title", "")

                # Direction class for border
                dir_class = {"positive": "pos", "negative": "neg", "mixed": "mix"}.get(dirn, "")
                # Signal badge class
                sig_class = f"signal-{dirn}" if dirn in ("positive","negative","mixed","neutral") else "signal-neutral"

                prio_badge = '<span class="signal-priority">★ Priority</span>' if is_prio else ""
                action_badge = (
                    f'<span class="{sig_class}">'
                    f'{meta.get("emoji","")} {meta.get("label","")}'
                    f'</span>'
                ) if meta.get("label") else ""
                if co_code and len(co_code) == 4 and co_code.isalnum():
                    co_badge = (
                        f'<a class="signal-company" href="{_research_href(co_code)}" '
                        f'title="Open in the Research tab">{co_code} {_safe_text(co_name)} 🔎</a>'
                    )
                else:
                    co_badge = (
                        f'<span class="signal-company">{co_code} {_safe_text(co_name)}</span>'
                    ) if co_code or co_name else ""
                conf_dot = {"high": "🟢", "medium": "🟡", "low": "🔴"}.get(conf, "")
                orig_part = (
                    f'<div style="font-size:0.68rem;color:#9B8B7A;margin-top:0.1rem;">{orig}</div>'
                ) if is_jp and orig and orig != title else ""

                return (
                    f'<div class="signal-card {dir_class}">'
                    f'<div style="margin-bottom:0.18rem;">'
                    f'{prio_badge}{action_badge}{co_badge}'
                    f'<span style="font-size:0.6rem;color:#9B8B7A;">{conf_dot} {conf} confidence</span>'
                    f'</div>'
                    f'<div style="font-size:0.87rem;font-weight:600;line-height:1.35;">'
                    f'<a href="{url}" target="_blank" style="color:#1A1A1A;text-decoration:none;">{title}</a>'
                    f'</div>'
                    f'{orig_part}'
                    f'<div style="font-size:0.63rem;color:#9B8B7A;margin-top:0.18rem;">'
                    f'{source}{(" · " + pub) if pub else ""}'
                    f'</div>'
                    f'</div>'
                )

            html_out = "".join(_signal_card(a) for a in _priority_first)
            st.markdown(html_out, unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════
# ════════════════════════════════════════════════════════════
# TAB — EARNINGS CALENDAR (JPX Excel + J-Quants)
# ════════════════════════════════════════════════════════════
with tab_earnings:
    st.markdown('<div class="section-title">📅 Earnings Calendar — TSE Listed Companies</div>', unsafe_allow_html=True)

    # ── How this works info box ──────────────────────────────────────────────
    st.markdown(
        '<div style="font-size:0.65rem;color:#9B8B7A;margin-bottom:0.5rem;">'
        'Auto-updated every Tuesday from the '
        '<a href="https://www.jpx.co.jp/listing/event-schedules/financial-announcement/index.html" '
        'target="_blank" style="color:#8B4513;">JPX Financial Announcement page ↗</a>.'
        '</div>',
        unsafe_allow_html=True
    )

    # ── Auto-load all cron-generated data once per session ─────────────────
    # All three datasets load silently from GitHub CSVs at session start.
    # No button press needed. Data is a few days old at most (cron cadence).

    # 1. Market cap — read MarketCapB directly from jquants_prices_latest.csv
    if not st.session_state.get("mktcap_map") and not st.session_state.get("mktcap_load_attempted"):
        st.session_state.mktcap_load_attempted = True
        try:
            _mc_map = load_mktcap_from_github(_ec_repo, _gh_token)
            if _mc_map:
                st.session_state.mktcap_map = _mc_map
                st.session_state.mktcap_loaded_ts = now_local()
                st.session_state.mktcap_load_attempted = False
                print(f"Mktcap loaded: {len(_mc_map)} companies")
        except Exception as _mce:
            print(f"Mktcap load error: {_mce}")

        # 2. 3M vs TOPIX performance (weekly cron)
    if not st.session_state.get("perf_3m_map"):
        try:
            _p3m_map = load_3m_perf_from_github(_ec_repo, _gh_token)
            if _p3m_map:
                st.session_state.perf_3m_map = _p3m_map
                st.session_state.perf_3m_loaded_ts = now_local()
        except Exception:
            pass

    # 3. Earnings calendar (weekly cron auto-downloads from JPX)
    if not st.session_state.get("earnings_auto_loaded") and not st.session_state.earnings_cal:
        try:
            _auto_cal = load_earnings_cal_from_github(_ec_repo, _gh_token)
            if _auto_cal:
                st.session_state.earnings_cal = _auto_cal
                st.session_state.earnings_last_fetch = now_local()
        except Exception:
            pass
        st.session_state.earnings_auto_loaded = True


    # Row 1: time period + load button
    _ec_r1a, _ec_r1b = st.columns([4, 1])
    with _ec_r1a:
        ec_bucket = st.radio(
            "Show:", ["Next 2 Days", "This Week", "Next Week", "Next 14 Days", "Next 30 Days", "All"],
            horizontal=True, key="ec_bucket", label_visibility="collapsed",
        )
    with _ec_r1b:
        st.markdown("<div style='padding-top:0.1rem'>", unsafe_allow_html=True)
        ec_fetch = st.button("📥 Load Earnings", use_container_width=True, key="btn_ec_fetch")
        st.markdown("</div>", unsafe_allow_html=True)

    # Row 2: search + compact filters (all with visible labels so they align)
    _ec_r2a, _ec_r2b, _ec_r2c, _ec_r2d = st.columns([3, 1.2, 1.2, 1.6])
    with _ec_r2a:
        ec_search = st.text_input(
            "Search:", placeholder="Company name or TSE code…",
            key="ec_search", label_visibility="visible",
        )
    with _ec_r2b:
        ec_mcap_min = st.number_input("Min ¥B", min_value=0, value=0,
                                      step=50, key="ec_mcap_min", label_visibility="visible")
    with _ec_r2c:
        ec_mcap_max = st.number_input("Max ¥B", min_value=0, value=0,
                                      step=500, key="ec_mcap_max", label_visibility="visible")
    with _ec_r2d:
        ec_sort = st.selectbox("Sort", ["Date", "Mkt Cap ↓", "Mkt Cap ↑", "3M vs TOPIX ↓", "3M vs TOPIX ↑"],
                              key="ec_sort", label_visibility="visible")

    if ec_fetch:
        with st.spinner("Updating earnings calendar from GitHub…"):
            import requests as _ecr
            _ec_headers = {"Accept": "application/vnd.github.v3+json"}
            if _gh_token:
                _ec_headers["Authorization"] = f"token {_gh_token}"
            _api_url = f"https://api.github.com/repos/{_ec_repo}/contents/data/jpx_earnings"
            try:
                _dir_resp = _ecr.get(_api_url, headers=_ec_headers, timeout=10)
                if _dir_resp.status_code != 200:
                    st.error(f"GitHub error {_dir_resp.status_code} — check repo settings.")
                else:
                    _xlsx_files = [f for f in _dir_resp.json()
                                   if isinstance(f, dict) and f.get("name","").lower().endswith(".xlsx")]
                    if not _xlsx_files:
                        st.warning("No .xlsx files found in data/jpx_earnings/ — upload JPX Excel files first.")
                    else:
                        _all_entries = []
                        for _xf in _xlsx_files:
                            try:
                                _dl = _ecr.get(_xf["download_url"], headers=_ec_headers, timeout=30)
                                if _dl.status_code == 200:
                                    import importlib, jquants as _jq_mod
                                    importlib.reload(_jq_mod)
                                    _all_entries.extend(
                                        _jq_mod.parse_jpx_earnings_excel(_dl.content, source_label=_xf["name"])
                                    )
                            except Exception as _xe:
                                st.error(f"Error loading {_xf['name']}: {_xe}")
                        if _all_entries:
                            # Deduplicate by (code, announcement_date, period_type) — multiple Excel files can overlap
                            _seen = set()
                            _unique = []
                            for _e in _all_entries:
                                _k = (_e.get("code"), _e.get("announcement_date"), _e.get("period_type"))
                                if _k not in _seen:
                                    _seen.add(_k)
                                    _unique.append(_e)
                            _all_entries = _unique
                            _all_entries.sort(key=lambda x: x.get("announcement_date") or "9999")
                            st.session_state.earnings_cal = _all_entries
                            st.session_state.earnings_last_fetch = now_local()
                        else:
                            st.warning("Files found but no entries parsed — check Streamlit logs.")
            except Exception as _ece:
                st.error(f"Connection error: {_ece}")

        st.session_state.earnings_perf = {}  # reset market data cache on reload

    cal_all  = st.session_state.earnings_cal
    perf_map = st.session_state.earnings_perf
    wl       = load_watchlist()

    if not cal_all:
        st.markdown("""
<div class="info-box" style="border-left:4px solid #8B4513;">
<strong>No earnings data loaded yet.</strong><br><br>
<strong>Step 1:</strong> Download Excel files from <a href="https://www.jpx.co.jp/listing/event-schedules/financial-announcement/index.html" target="_blank">JPX Earnings Schedule ↗</a><br>
<strong>Step 2:</strong> Create folder <code>data/jpx_earnings/</code> in your GitHub repo and upload the files<br>
<strong>Step 3:</strong> Click <strong>🔄 Load from GitHub</strong> above
</div>""", unsafe_allow_html=True)
    else:
        # ── Stats bar ─────────────────────────────────────────────────────
        _tomorrow_count = 0  # J-Quants live API removed (subscription required)

        _mkt_ts = st.session_state.get("earnings_mkt_ts")
        _mktcap_ts = st.session_state.get("mktcap_loaded_ts")
        _p3m_ts = st.session_state.get("perf_3m_loaded_ts")
        _ts_parts = []
        if st.session_state.earnings_last_fetch:
            _ts_parts.append(f"Calendar: {format_local_dt(st.session_state.earnings_last_fetch)}")
        if _mktcap_ts:
            _mktcap_count = len(st.session_state.get("mktcap_map", {}))
            _ts_parts.append(f"Mkt cap: {_mktcap_count:,} cos · {format_local_dt(_mktcap_ts)}")
        if _p3m_ts:
            _p3m_count = len(st.session_state.get("perf_3m_map", {}))
            _ts_parts.append(f"3M perf: {_p3m_count:,} cos · {format_local_dt(_p3m_ts)}")
        elif _mkt_ts:
            _ts_parts.append(f"3M perf (partial): {format_local_dt(_mkt_ts)}")
        if _tomorrow_count:
            _ts_parts.append(f"{_tomorrow_count} filing tomorrow")
        st.markdown(
            f'<div style="font-size:0.65rem;color:#9B8B7A;margin-bottom:0.3rem;">'
            + " &nbsp;·&nbsp; ".join(f"<span>{p}</span>" for p in _ts_parts)
            + '</div>',
            unsafe_allow_html=True,
        )

        # ── Legend ────────────────────────────────────────────────────────
        st.markdown(
            '<div style="font-size:0.65rem;color:#6B6B6B;margin-bottom:0.5rem;">'
            '3M vs TOPIX: '
            '<span style="background:#C8E6C9;color:#1B5E20;padding:0.1rem 0.4rem;border-radius:2px;font-weight:700;font-size:0.62rem;">🟢 &gt;+15%</span> '
            '<span style="background:#DCEDC8;color:#2E7D32;padding:0.1rem 0.4rem;border-radius:2px;font-weight:700;font-size:0.62rem;">🟩 +5–15%</span> '
            '<span style="background:#FFF9C4;color:#6B4C00;padding:0.1rem 0.4rem;border-radius:2px;font-weight:700;font-size:0.62rem;">🟨 ±5%</span> '
            '<span style="background:#FFE0B2;color:#E65100;padding:0.1rem 0.4rem;border-radius:2px;font-weight:700;font-size:0.62rem;">🟧 -5–15%</span> '
            '<span style="background:#FFCDD2;color:#B71C1C;padding:0.1rem 0.4rem;border-radius:2px;font-weight:700;font-size:0.62rem;">🔴 &lt;-15%</span>'
            ' &nbsp;·&nbsp; <span style="color:#F9A825;font-weight:700;">★ on your watchlist</span>'
            '</div>',
            unsafe_allow_html=True,
        )

        # ── Apply filters ─────────────────────────────────────────────────
        # Bucket filter
        if ec_bucket == "Next 2 Days":
            cal_filtered = filter_upcoming(cal_all, 2)
        elif ec_bucket == "Next 14 Days":
            cal_filtered = filter_upcoming(cal_all, 14)
        elif ec_bucket == "Next 30 Days":
            cal_filtered = filter_upcoming(cal_all, 30)
        elif ec_bucket == "All":
            cal_filtered = cal_all
        else:  # This Week, Next Week
            if ec_bucket == "This Week":
                _this_week_labels = {"Today", "Tomorrow", "This Week"}
                cal_filtered = [
                    e for e in cal_all
                    if label_date_bucket(e.get("announcement_date", "")) in _this_week_labels
                ]
            else:  # Next Week
                cal_filtered = [
                    e for e in cal_all
                    if label_date_bucket(e.get("announcement_date", "")) == "Next Week"
                ]

        # Search filter
        _search = ec_search.strip().lower()
        if _search:
            cal_filtered = [
                e for e in cal_filtered
                if _search in (e.get("name") or "").lower()
                or _search in (e.get("code") or "")
            ]


        # Market cap filter (only applied when data is loaded)
        _ec_mcap_min = st.session_state.get("ec_mcap_min", 0) or 0
        _ec_mcap_max = st.session_state.get("ec_mcap_max", 0) or 0
        
        if (_ec_mcap_min > 0 or _ec_mcap_max > 0):
            def _mcap_val(e):
                _code = e.get("code", "")
                _mkt_data = st.session_state.earnings_perf.get(_code, {})
                _price = _mkt_data.get("price", 0) if isinstance(_mkt_data, dict) else 0
                _calc = calculate_mkt_cap(_code, _price)
                if _calc: 
                    return _calc
                return st.session_state.get("mktcap_map", {}).get(_code) or 0

            if _ec_mcap_min > 0:
                cal_filtered = [e for e in cal_filtered
                                if (_mcap_val(e) or 0) >= _ec_mcap_min]
            if _ec_mcap_max > 0:
                cal_filtered = [e for e in cal_filtered
                                if 0 < (_mcap_val(e) or 0) <= _ec_mcap_max]

        _perf_3m_map_ec = st.session_state.get("perf_3m_map", {})
        # Watchlist lookup
        # The stored codes. Deriving them from names went through the 30
        # hardcoded KNOWN_COMPANIES aliases, so any other watched company was
        # never starred here.
        _wl_codes = set(load_watchlist_codes())

        if not cal_filtered:
            st.markdown('<div class="info-box">No companies match the current filter.</div>', unsafe_allow_html=True)
        else:
            # Summary
            _wl_hits = sum(1 for e in cal_filtered if e.get("code") in _wl_codes)
            _mkt_col1, _mkt_col2 = st.columns([5, 2])
            with _mkt_col1:
                st.markdown(
                    f'<div style="font-size:0.72rem;color:#6B6B6B;margin-bottom:0.3rem;">'
                    f'<strong>{len(cal_filtered):,}</strong> companies · '
                    f'<span style="color:#F9A825;font-weight:700;">★ {_wl_hits} on your watchlist</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )
            with _mkt_col2:
                _load_mkt = st.button("📊 Load Mkt Cap & Perf", key="btn_ec_mkt",
                                      use_container_width=True,
                                      help="Fetches market cap and 3M vs TOPIX for the companies currently visible")
            if _load_mkt:
                _vis_codes = list({e.get("code","") for e in cal_filtered if e.get("code")})
                _MKT_FETCH_CAP = 800
                if len(_vis_codes) > _MKT_FETCH_CAP:
                    st.warning(
                        f"{len(_vis_codes):,} companies match — that's too many to fetch at once. "
                        f"Narrow the filter (date range or market cap) to {_MKT_FETCH_CAP:,} or fewer companies, then try again."
                    )
                elif _vis_codes:
                    with st.spinner(f"Fetching market data for {len(_vis_codes)} companies… (~{max(30, len(_vis_codes)//2)}s)"):
                        _new_perf = fetch_market_data_batch(_vis_codes)
                        # Merge into existing cache
                        for _mc, _mv in _new_perf.items():
                            st.session_state.earnings_perf[_mc] = _mv
                    st.session_state.earnings_mkt_ts = now_local()
                    st.rerun()

            # Group by announcement date
            from collections import defaultdict as _dd
            _by_date = _dd(list)
            _no_date = []
            for e in cal_filtered:
                d = e.get("announcement_date", "")
                if d:
                    _by_date[d].append(e)
                else:
                    _no_date.append(e)

            _sorted_dates = sorted(_by_date.keys())

            # ── Render date groups ─────────────────────────────────────────
            for _date_key in _sorted_dates:
                _entries = _by_date[_date_key]
                _bucket  = label_date_bucket(_date_key)

                try:
                    from datetime import datetime as _dtp
                    _date_display = _dtp.strptime(_date_key, "%Y-%m-%d").strftime("%A, %d %B %Y")
                except Exception:
                    _date_display = _date_key

                _bucket_badge = {
                    "Today":    '<span style="background:#1B5E20;color:white;font-size:0.58rem;font-weight:700;padding:0.1rem 0.3rem;border-radius:2px;margin-left:0.4rem;">TODAY</span>',
                    "Tomorrow": '<span style="background:#E65100;color:white;font-size:0.58rem;font-weight:700;padding:0.1rem 0.3rem;border-radius:2px;margin-left:0.4rem;">TOMORROW</span>',
                    "This Week":'<span style="background:#1565C0;color:white;font-size:0.58rem;font-weight:700;padding:0.1rem 0.3rem;border-radius:2px;margin-left:0.4rem;">THIS WEEK</span>',
                }.get(_bucket, "")

                st.markdown(
                    f'<div style="font-size:1.0rem;font-weight:700;color:#1A1A1A;'
                    f'border-bottom:2px solid #1A1A1A;padding-bottom:0.2rem;margin:1rem 0 0.3rem;">'
                    f'{_date_display}{_bucket_badge}'
                    f' <span style="font-size:0.68rem;font-weight:400;color:#9B8B7A;">'
                    f'— {len(_entries)} companies</span></div>',
                    unsafe_allow_html=True,
                )


                # Table header
                st.markdown(
                    '<div class="ec-grid" style="display:grid;grid-template-columns:1.5rem 0.9fr 0.5fr 0.65fr 0.9fr 0.8fr 0.9fr;'
                    'gap:0.25rem;padding:0.2rem 0.35rem;background:#1A1A1A;color:#F7F4EF;'
                    'font-size:0.50rem;font-weight:700;letter-spacing:0.08em;text-transform:uppercase;'
                    'border-radius:3px 3px 0 0;">'
                    '<div></div>'
                    '<div style="text-align:left;">Company</div>'
                    '<div style="text-align:left;">Code</div>'
                    '<div style="text-align:left;">Period</div>'
                    '<div style="text-align:left;">Sector</div>'
                    '<div style="text-align:right;">Mkt Cap ¥B</div>'
                    '<div style="text-align:right;">3M vs TOPIX</div>'
                    '</div>',
                    unsafe_allow_html=True,
                )


                # Sort: watchlist first, then by selected sort key
                _ec_sort_key = st.session_state.get("ec_sort", "Date")
                def _sort_key_fn(e):
                    # _wl_codes, not wl: wl holds company *names*, so comparing a
                    # 4-digit code against it never matched and the watchlist-first
                    # sort silently did nothing.
                    _wl_flag = 0 if e.get("code", "") in _wl_codes else 1
                    _code = e.get("code", "")
                    
                    # Try calculated first
                    _mkt_data = perf_map.get(_code, {})
                    _price = _mkt_data.get("price", 0) if isinstance(_mkt_data, dict) else 0
                    _mc = calculate_mkt_cap(_code, _price)
                    if not _mc:
                        _mc = st.session_state.get("mktcap_map", {}).get(_code) or 0

                    _d = perf_map.get(_code, {})
                    # Use cron CSV perf as default, button-loaded as override
                    _pf = st.session_state.get("perf_3m_map", {}).get(e.get("code",""))
                    if isinstance(_d, dict) and _d.get("vs_topix_3m") is not None:
                        _pf = _d["vs_topix_3m"]
                    elif isinstance(_d, (int, float)):
                        _pf = _d
                    _pf_sort = _pf if _pf is not None else -9999
                    
                    if _ec_sort_key == "Mkt Cap ↓":
                        return (_wl_flag, -_mc)
                    elif _ec_sort_key == "Mkt Cap ↑":
                        return (_wl_flag, _mc if _mc > 0 else 999999)
                    elif _ec_sort_key == "3M vs TOPIX ↓":
                        return (_wl_flag, _pf_sort)
                    elif _ec_sort_key == "3M vs TOPIX ↑":
                        return (_wl_flag, -(_pf_sort if _pf_sort != -9999 else 9999))
                    else:  # Date (default)
                        return (_wl_flag, e.get("announcement_date",""), e.get("name",""))
                _sorted_entries = sorted(_entries, key=_sort_key_fn)

                rows_html = ""
                for _idx, _e in enumerate(_sorted_entries):
                    _code   = _e.get("code", "")
                    _name_raw = _e.get("name", "")
                    # NAMES_LOOKUP is keyed by the 4-digit code as a *string*
                    # (load_metadata_brain reads with dtype={"Code": str}), so the
                    # old int(_code) lookup missed every time and every row quietly
                    # fell back to the raw JPX name.
                    _name = NAMES_LOOKUP.get(_code) or _name_raw
                        
                    _period = _e.get("period_type", "")
                    _sector = (_e.get("sector") if isinstance(_e.get("sector"), str) else "")[:22]
                    _is_wl  = _code in _wl_codes
                    _bg     = "#FFFDE7" if _is_wl else ("#FAFAF8" if _idx % 2 == 0 else "#F7F4EF")
                    _border = "border-left:3px solid #F9A825;" if _is_wl else "border-left:3px solid transparent;"
                    _star   = "★ " if _is_wl else ""
                    _weight = "700" if _is_wl else "500"

                    # Get Price from perf_map if available
                    _mkt_data = perf_map.get(_code, {})
                    _price = _mkt_data.get("price", 0) if isinstance(_mkt_data, dict) else 0

                    _mcap_calculated = calculate_mkt_cap(_code, _price)

                    # Market cap from J-Quants cron CSVs (fast, no API call)
                    _mcap_static = st.session_state.get("mktcap_map", {}).get(_code)

                    if _mcap_calculated:
                        _mcap_str = f"¥{_mcap_calculated:,.1f}B"
                    elif _mcap_static:
                        _mcap_str = f"¥{_mcap_static:,.0f}B"
                    else:
                        _mcap_str = "—"

                    # 3M vs TOPIX: cron CSV first, button-loaded perf_map as override
                    _perf = st.session_state.get("perf_3m_map", {}).get(_code)
                    if isinstance(_mkt_data, dict) and _mkt_data.get("vs_topix_3m") is not None:
                        _perf = _mkt_data["vs_topix_3m"]  # button-loaded takes priority
                    elif isinstance(_mkt_data, (int, float)):
                        _perf = _mkt_data
                    _band = get_performance_band(_perf)

                    _perf_cell = (
                        f'<div style="text-align:right;">'
                        f'<span style="background:{_band["bg"]};color:{_band["color"]};'
                        f'font-size:0.68rem;font-weight:700;padding:0.08rem 0.35rem;border-radius:3px;">'
                        f'{_band["emoji"]} {_band["label"]}</span></div>'
                    )

                    _mcap_cell = (
                        f'<div style="text-align:right;font-size:0.68rem;color:#1A1A1A;font-family:monospace;">{_mcap_str}</div>'
                    )
                    rows_html += (
                        f'<div class="ec-grid" style="display:grid;grid-template-columns:1.5rem 0.9fr 0.5fr 0.65fr 0.9fr 0.8fr 0.9fr;'
                        f'gap:0.25rem;padding:0.28rem 0.35rem;background:{_bg};{_border}'
                        f'border-bottom:1px solid #EDE8E0;align-items:center;">'
                        f'<div style="color:#F9A825;font-size:0.72rem;">{_star}</div>'
                        # Two destinations off one cell: the name still goes to
                        # Yahoo, and the magnifier opens the same company in the
                        # Research tab. A link rather than a button because these
                        # rows are one HTML block -- and because Streamlit renders
                        # Research *before* Earnings, so a button would land a
                        # frame late while a query param survives the reload.
                        f'<div style="font-size:0.78rem;font-weight:{_weight};text-align:left;">'
                        f'<a href="https://finance.yahoo.com/quote/{_code}.T/" target="_blank" style="color:inherit;text-decoration:none;border-bottom:1px dotted #9B8B7A;">{_name}</a>'
                        f'<a class="research-jump" href="{_research_href(_code)}" '
                        f'title="Open {_name} in the Research tab">🔎</a>'
                        f'</div>'
                        f'<div style="font-size:0.68rem;color:#6B6B6B;font-family:monospace;text-align:left;">{_code}</div>'
                        f'<div style="font-size:0.68rem;text-align:left;">{_period}</div>'
                        f'<div style="font-size:0.62rem;color:#6B6B6B;text-align:left;">{_sector}</div>'
                        f'{_mcap_cell}'
                        f'{_perf_cell}'
                        f'</div>'
                    )

                st.markdown(rows_html, unsafe_allow_html=True)

                # Watchlist financial snapshots
                _wl_here = [e for e in _sorted_entries if e.get("code") in _wl_codes]
                if _wl_here and get_jquants_secret():
                    _jq_key2 = get_jquants_secret()
                    with st.expander(f"📊 Financial snapshots for {len(_wl_here)} watchlist company/ies on {_date_display}", expanded=False):
                        for _we in _wl_here:
                            _wcode = _we.get("code", "")
                            _wname = _we.get("name", "")
                            st.markdown(f'<div style="font-size:0.82rem;font-weight:700;color:#8B4513;margin:0.4rem 0 0.2rem;">📋 {_wname} ({_wcode})</div>', unsafe_allow_html=True)
                            _fs_key = f"fs_{_wcode}"
                            if _fs_key not in st.session_state.fin_summary_cache:
                                with st.spinner(f"Fetching financials for {_wname}…"):
                                    _fs_raw  = fetch_financial_summary(_jq_key2, code=_wcode)
                                    _fs_data = format_summary_for_display(_fs_raw)
                                    st.session_state.fin_summary_cache[_fs_key] = _fs_data
                            _fs = st.session_state.fin_summary_cache.get(_fs_key, [])
                            if not _fs:
                                st.markdown('<div style="color:#9B8B7A;font-size:0.75rem;">No financial data (12-week delay on J-Quants free plan — data only for past quarters).</div>', unsafe_allow_html=True)
                            else:
                                _mini = (
                                    '<div style="display:grid;grid-template-columns:0.8fr 1fr 1fr 1fr 1fr 1fr;'
                                    'gap:0.15rem;padding:0.2rem 0.3rem;background:#F0EDE8;'
                                    'font-size:0.57rem;font-weight:700;letter-spacing:0.06em;text-transform:uppercase;">'
                                    '<div>Period</div><div>Revenue</div><div>Op Profit</div>'
                                    '<div>Net Profit</div><div>EPS</div><div>FY Guidance OP</div></div>'
                                )
                                st.markdown(_mini, unsafe_allow_html=True)
                                for _qi, _q in enumerate(_fs[:4]):
                                    _qbg  = "#FAFAF8" if _qi % 2 == 0 else "#F7F4EF"
                                    _per  = f"{_q.get('CurPerType','')} {_q.get('CurFYEn','')[:4]}"
                                    _eps  = f"¥{float(_q['EPS']):.1f}" if _q.get("EPS") and _q["EPS"] != "" else "—"
                                    st.markdown(
                                        f'<div style="display:grid;grid-template-columns:0.8fr 1fr 1fr 1fr 1fr 1fr;'
                                        f'gap:0.15rem;padding:0.2rem 0.3rem;background:{_qbg};'
                                        f'font-size:0.67rem;border-bottom:1px solid #EDE8E0;">'
                                        f'<div style="font-weight:600;">{_per}</div>'
                                        f'<div>{safe_num(_q.get("Sales"))}</div>'
                                        f'<div>{safe_num(_q.get("OP"))}</div>'
                                        f'<div>{safe_num(_q.get("NP"))}</div>'
                                        f'<div style="font-family:monospace;">{_eps}</div>'
                                        f'<div>{safe_num(_q.get("FOP"))}</div>'
                                        f'</div>',
                                        unsafe_allow_html=True,
                                    )
                                if len(_fs) >= 2:
                                    _gdir = guidance_direction(_fs[0].get("FOP",""), _fs[1].get("FOP",""))
                                    if _gdir:
                                        _gc = "#2E7D32" if "raised" in _gdir else ("#C62828" if "cut" in _gdir else "#6B6B6B")
                                        st.markdown(f'<div style="font-size:0.7rem;color:{_gc};font-weight:700;margin-top:0.2rem;">FY Operating Profit guidance: {_gdir} vs prior quarter</div>', unsafe_allow_html=True)

            # TBD entries
            if _no_date:
                st.markdown(
                    f'<div style="margin-top:1rem;font-size:0.78rem;color:#9B8B7A;">'
                    f'{len(_no_date)} companies have not yet confirmed their announcement date.</div>',
                    unsafe_allow_html=True,
                )

with tab_subscribe:
    st.markdown('<div class="section-title">📬 Email Digest</div>', unsafe_allow_html=True)

    # ── Secret status banner ───────────────────────────────────────────────────
    _sg_key    = get_secret("SENDGRID_API_KEY")
    _from_addr = get_secret("DIGEST_FROM_EMAIL")
    _sub_seed  = get_secret("SUBSCRIBER_EMAILS")
    _subs_now  = load_subscribers()

    _ok   = "✅"
    _miss = "❌"
    st.markdown(
        f'<div style="background:#F5F0EA;border:1px solid #D9D3C8;border-radius:4px;'
        f'padding:0.55rem 0.8rem;font-size:0.68rem;line-height:1.9;margin-bottom:0.6rem;">'
        f'<strong>Setup status</strong><br>'
        f'{_ok if _sg_key else _miss} <code>SENDGRID_API_KEY</code> — '
        f'{"set" if _sg_key else "missing · add to Streamlit Secrets to enable sending"}<br>'
        f'{_ok if _from_addr else _miss} <code>DIGEST_FROM_EMAIL</code> — '
        f'{"set (" + _from_addr + ")" if _from_addr else "missing · sender address for outgoing emails"}<br>'
        f'{_ok if _sub_seed else _miss} <code>SUBSCRIBER_EMAILS</code> — '
        f'{"set · " + str(len(_subs_now)) + " subscriber(s) total" if _sub_seed else "missing · persistent subscriber list (survives restarts)"}'
        f'</div>',
        unsafe_allow_html=True
    )

    st.markdown("""
    <div class="info-box">
    <strong>🌅 Pre-market</strong> 07:00 JST (06:00 MYT) — market recap, overnight news<br>
    <strong>🌆 Close-of-day</strong> 19:00 JST (18:00 MYT) — full summary, filings, sector moves
    </div>
    """, unsafe_allow_html=True)

    st.markdown("<div style='height:0.6rem'></div>", unsafe_allow_html=True)

    # ── Scheduler setup instructions ──────────────────────────────────────────
    with st.expander("Set up automatic digest delivery", expanded=False):
        app_url = st.text_input(
            "Your Streamlit app URL:",
            placeholder="https://your-app.streamlit.app",
            key="app_url_input",
        )
        token = get_secret("DIGEST_WEBHOOK_TOKEN") or "(not set)"
        tok_display = token if token == "(not set)" else token[:6] + "…"
        st.markdown(f"""
**How it works:** The app has a built-in webhook that sends the digest when pinged with a URL parameter.
Add `DIGEST_WEBHOOK_TOKEN = "your-secret"` to Streamlit Secrets to protect it.

**Step 1 — Add to Streamlit Secrets:**
DIGEST_WEBHOOK_TOKEN = "choose-a-secret-token" 
SENDGRID_API_KEY = "your-sendgrid-key" 
DIGEST_FROM_EMAIL = "digest@yourdomain.com"
**Step 2 — Set up cron-job.org (free):**

Go to [cron-job.org](https://cron-job.org) → New cronjob:

| Edition | URL | Schedule |
|---|---|---|
| Pre-market (07:00 JST) | `{app_url or 'https://your-app.streamlit.app'}/?digest=premarket&token=your-secret` | `0 22 * * 0-4` (UTC Sun–Thu) |
| Close-of-day (19:00 JST) | `{app_url or 'https://your-app.streamlit.app'}/?digest=close&token=your-secret` | `0 10 * * 1-5` (UTC Mon–Fri) |

Current webhook token: `{tok_display}`
""", unsafe_allow_html=False)

    st.markdown("<div style='height:0.4rem'></div>", unsafe_allow_html=True)
    col_tab1, col_tab2 = st.columns(2)
    with col_tab1:
        st.markdown('<div class="section-subtitle">Subscribe</div>', unsafe_allow_html=True)
        with st.form("subscribe_form"):
            email_input = st.text_input("Email address:", placeholder="your@email.com", key="sub_email")
            col_sub1, col_sub2 = st.columns(2)
            with col_sub1:
                want_premarket = st.checkbox("Pre-market (07:00 JST)", value=True)
            with col_sub2:
                want_close     = st.checkbox("Close-of-day (19:00 JST)", value=True)
            submitted = st.form_submit_button("Subscribe", use_container_width=True)
            if submitted:
                if email_input and "@" in email_input:
                    if subscribe_email(email_input):
                        editions = []
                        if want_premarket: editions.append("pre-market")
                        if want_close:     editions.append("close-of-day")
                        edition_str = " & ".join(editions) if editions else "selected"
                        st.success(f"Subscribed to {edition_str} digest.")
                    else:
                        st.error("Subscription failed.")
                else:
                    st.error("Enter a valid email address.")

    with col_tab2:
        st.markdown('<div class="section-subtitle">Unsubscribe</div>', unsafe_allow_html=True)
        with st.form("unsubscribe_form"):
            unsub_email = st.text_input("Email address:", placeholder="your@email.com", key="unsub_email")
            unsub_submitted = st.form_submit_button("Unsubscribe", use_container_width=True)
            if unsub_submitted:
                if unsub_email and "@" in unsub_email:
                    from emailer import unsubscribe_email
                    if unsubscribe_email(unsub_email):
                        st.success(f"Removed from all digest lists.")
                    else:
                        st.error("Could not unsubscribe.")
                else:
                    st.error("Enter a valid email address.")

    st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)

    st.markdown("""
    <div style="font-size:0.72rem;color:#9B8B7A;line-height:1.7;">
    <strong>What's in each edition:</strong><br>
    📊 Nikkei 225, TOPIX, FX rates with daily change<br>
    📰 AI-generated news briefing with article links<br>
    📋 Corporate filings summary (TDnet) with PDF links<br>
    ⭐ Watchlist alerts — mentions of companies you track<br>
    🏭 Sector-by-sector headlines across MSCI sectors
    </div>
    """, unsafe_allow_html=True)

    st.markdown("""
    <div style="font-size:0.72rem;background:#FFF8F0;border:1px solid #F0C080;border-radius:3px;padding:0.6rem 0.8rem;margin-top:0.6rem;line-height:1.7;">
    <strong>⚠️ Important — to receive emails you need to:</strong><br>
    1. Add <code>SENDGRID_API_KEY</code> and <code>DIGEST_FROM_EMAIL</code> to Streamlit Secrets (for sending)<br>
    2. Add <code>SUBSCRIBER_EMAILS = "your@email.com"</code> to Streamlit Secrets — this is the <strong>persistent</strong> subscriber list.<br>
    &nbsp;&nbsp;&nbsp;The Subscribe form above saves to a temporary file that is <strong>erased on every app restart</strong> (Streamlit Cloud limitation).<br>
    &nbsp;&nbsp;&nbsp;Emails in <code>SUBSCRIBER_EMAILS</code> are always loaded regardless of restarts.<br>
    3. A scheduled trigger (e.g. GitHub Actions cron job) is needed to call the send function at 07:00 and 19:00 JST.
    </div>
    """, unsafe_allow_html=True)

    # ── Manual send (for admin use) ──
    if get_secret("SENDGRID_API_KEY"):
        st.markdown("<hr class='rule-major'>", unsafe_allow_html=True)
        st.markdown('<div style="font-size:0.72rem;font-weight:700;color:#8B4513;margin-bottom:0.4rem;">Send Digest Now</div>', unsafe_allow_html=True)
        _adm_col1, _adm_col2, _adm_col3 = st.columns([3, 1, 1])
        with _adm_col1:
            manual_email = st.text_input("To:", placeholder="your@email.com", key="manual_email",
                                         label_visibility="collapsed")
        with _adm_col2:
            _adm_edition = st.selectbox("Edition:", ["close", "premarket"], key="manual_edition",
                                        label_visibility="collapsed")
        with _adm_col3:
            st.markdown("<div style='margin-top:0.35rem'>", unsafe_allow_html=True)
            if st.button("✉️ Send", use_container_width=True, key="btn_send_digest"):
                if manual_email and "@" in manual_email:
                    with st.spinner("Sending…"):
                        _ok_send = send_digest(
                            st.session_state.articles,
                            recipients=[manual_email],
                            edition=_adm_edition,
                            market_data=st.session_state.market_data,
                            filings=st.session_state.get("filings", []),
                        )
                    if _ok_send:
                        st.success(f"✓ Sent to {manual_email}")
                    else:
                        st.error("Send failed — check SENDGRID_API_KEY and DIGEST_FROM_EMAIL in Secrets.")
                else:
                    st.error("Enter a valid email address.")
            st.markdown("</div>", unsafe_allow_html=True)

# ── Footer ────────────────────────────────────────────────────────────────────
st.markdown("""
<div style="text-align:center;margin-top:2rem;padding-top:0.7rem;
            border-top:1px solid #D9D3C8;font-size:0.66rem;color:#9B8B7A;letter-spacing:0.07em;">
    JAPAN INVESTMENT DIGEST<br>
    Market data via Yahoo Finance · Fundamentals via J-Quants · News via RSS · Filings via TDnet (Yanoshin) &amp; EDINET · For informational purposes only · Not financial advice.
</div>
""", unsafe_allow_html=True)
