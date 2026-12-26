"""
collect_edinet.py — builds/updates the EDINET filing index (one file per year
in data/edinet_filings/, see filing_store.py) used by the Research tab.

Run modes (both used by .github/workflows/*_edinet.yml):
  python collect_edinet.py --days 3     # daily incremental (trailing window, self-healing)
  python collect_edinet.py --days 900   # one-time backfill; nothing collected is dropped later

Requires EDINET_API_KEY in the environment (free registration at
https://disclosure2.edinet-fsa.go.jp/ — see edinet.py's module docstring).
"""

import argparse
import os
import sys
import time
from datetime import date, timedelta

from edinet import (fetch_edinet_day, dedupe, read_filings_csv, resolve_subjects,
                    write_filings_csv)
from translate import fill_translations

DEFAULT_OUT = os.path.join("data", "edinet_filings.csv")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=3,
                         help="How many days back (from today) to (re)fetch.")
    parser.add_argument("--out", default=DEFAULT_OUT)
    parser.add_argument("--sleep", type=float, default=0.4,
                         help="Delay between per-day requests (be polite to EDINET's API).")
    args = parser.parse_args()

    api_key = os.environ.get("EDINET_API_KEY", "")
    if not api_key:
        print("ERROR: EDINET_API_KEY not set in environment.", file=sys.stderr)
        sys.exit(1)

    existing = read_filings_csv(args.out)
    by_doc_id = {row["DocID"]: row for row in existing if row.get("DocID")}
    print(f"Existing index: {len(by_doc_id)} filings")

    today = date.today()
    dates = [today - timedelta(days=i) for i in range(args.days)]
    fetched_days, failed_days, new_rows = 0, 0, 0

    for i, d in enumerate(dates):
        try:
            day_rows = fetch_edinet_day(d, api_key)
            fetched_days += 1
            for row in day_rows:
                old = by_doc_id.get(row["DocID"])
                if old is None:
                    new_rows += 1
                elif old.get("DocDescription") == row["DocDescription"]:
                    # Keep the English already paid for: a two-year backfill
                    # would otherwise send every description to be translated
                    # again.
                    row["DocDescriptionEN"] = old.get("DocDescriptionEN", "")
                by_doc_id[row["DocID"]] = row
            print(f"  {d}: {len(day_rows)} relevant filings")
        except Exception as exc:
            failed_days += 1
            print(f"  {d}: FAILED ({exc}) — skipping, will retry on next scheduled run")
        if i < len(dates) - 1:
            time.sleep(args.sleep)

    merged = dedupe(list(by_doc_id.values()))
    about, resolved = resolve_subjects(merged)
    print(f"5%-rule filings: {resolved} of {about} matched to the listed company they are about")

    # Translate rows with no English description — and rows whose "English" is
    # just the Japanese again, which the old Google-only helper stored whenever
    # Google refused. Newest first; anything left untranslated stays blank and
    # is retried on the next run.
    asked, translated = fill_translations(
        merged, "DocDescription", "DocDescriptionEN",
        newest_first=lambda r: r.get("SubmitDateTime") or r.get("submitDateTime") or "")
    if asked:
        print(f"Translated {translated} of {asked} filing description(s)")

    write_filings_csv(args.out, merged)
    print(f"Done: {fetched_days} days fetched, {failed_days} failed, "
          f"{new_rows} new filings, {translated} translated, "
          f"{len(merged)} total in index -> {args.out}")


if __name__ == "__main__":
    main()
