#!/usr/bin/env python3
"""Download NSE daily all-index archive CSVs into ./daily_files.

NSE publishes one CSV per trading date. Weekends/holidays normally return 404;
those dates are skipped. Existing non-empty files are not downloaded again.
"""
import argparse
import csv
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

BASE_DIR = Path(__file__).resolve().parent
DAILY_DIR = BASE_DIR / "daily_files"
URL = "https://archives.nseindia.com/content/indices/ind_close_all_{date}.csv"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/csv,*/*",
    "Referer": "https://www.nseindia.com/",
}

def valid_csv(content):
    try:
        text = content.decode("utf-8-sig")
        reader = csv.DictReader(text.splitlines())
        required = {"Index Name", "Index Date", "Points Change", "Change(%)",
                    "Turnover (Rs. Cr.)", "P/E", "P/B", "Div Yield"}
        headers = {str(x).strip() for x in (reader.fieldnames or [])}
        return required.issubset(headers) and next(reader, None) is not None
    except (UnicodeDecodeError, csv.Error):
        return False

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", help="Start date YYYY-MM-DD (inclusive)")
    parser.add_argument("--end", help="End date YYYY-MM-DD (inclusive)")
    parser.add_argument("--overwrite", action="store_true",
                        help="Download again even if a non-empty CSV exists")
    parser.add_argument("--delay", type=float, default=0.25,
                        help="Seconds between requests (default: 0.25)")
    args = parser.parse_args()
    try:
        start = datetime.strptime(args.start, "%Y-%m-%d").date() if args.start else date.today()
        end = datetime.strptime(args.end, "%Y-%m-%d").date() if args.end else start
    except ValueError:
        parser.error("Dates must use YYYY-MM-DD.")
    if end < start:
        parser.error("--end must be on or after --start")

    DAILY_DIR.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update(HEADERS)
    ok = skipped = failed = 0
    day = start
    total = (end - start).days + 1
    n = 0
    while day <= end:
        n += 1
        filename = f"ind_close_all_{day:%d%m%Y}.csv"
        path = DAILY_DIR / filename
        if path.exists() and path.stat().st_size and not args.overwrite:
            print(f"[{n}/{total}] EXISTS  {filename}")
            skipped += 1
            day += timedelta(days=1)
            continue
        url = URL.format(date=day.strftime("%d%m%Y"))
        try:
            response = session.get(url, timeout=30)
            if response.status_code == 404:
                print(f"[{n}/{total}] NO DATA  {day} (weekend/holiday or unavailable)")
                skipped += 1
            else:
                response.raise_for_status()
                if not valid_csv(response.content):
                    raise ValueError("Response is not a valid NSE index CSV")
                temp = path.with_suffix(".csv.part")
                temp.write_bytes(response.content)
                temp.replace(path)
                print(f"[{n}/{total}] DOWNLOADED {filename} ({len(response.content):,} bytes)")
                ok += 1
        except Exception as exc:
            print(f"[{n}/{total}] FAILED  {day}: {exc}")
            failed += 1
        day += timedelta(days=1)
        if args.delay:
            time.sleep(max(0, args.delay))
    print(f"\\nFinished: downloaded={ok}, skipped={skipped}, failed={failed}")
    print(f"CSV folder: {DAILY_DIR}")

if __name__ == "__main__":
    main()
