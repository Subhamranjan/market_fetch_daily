#!/usr/bin/env python3
"""
Download NSE daily index archive CSV files and cache them locally.

URL pattern:
https://archives.nseindia.com/content/indices/ind_close_all_DDMMYYYY.csv

Usage:
    python3 nse_daily_archive_download.py

    # Or provide dates directly:
    python3 nse_daily_archive_download.py --start 2013-07-01 --end 2026-12-21

Install dependency:
    python3 -m pip install requests
"""

from __future__ import annotations

import argparse
import csv
import random
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import requests


BASE_URL = (
    "https://archives.nseindia.com/content/indices/"
    "ind_close_all_{date}.csv"
)
DEFAULT_CACHE_DIR = Path(__file__).resolve().parent / "data" / "nse_daily_cache"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64; rv:120.0) "
        "Gecko/20100101 Firefox/120.0"
    ),
    "Accept": "text/csv,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
    "Connection": "keep-alive",
}

# NSE equity-market holidays: 2010–2025
# Format: DD/MM/YYYY
NSE_HOLIDAYS = {
    "01/01/2010", "26/01/2010", "12/02/2010", "01/03/2010",
    "24/03/2010", "02/04/2010", "14/04/2010", "10/09/2010",
    "05/11/2010", "17/11/2010", "17/12/2010",

    "26/01/2011", "02/03/2011", "12/04/2011", "14/04/2011",
    "22/04/2011", "15/08/2011", "31/08/2011", "01/09/2011",
    "06/10/2011", "26/10/2011", "27/10/2011", "07/11/2011",
    "10/11/2011", "06/12/2011",

    "26/01/2012", "20/02/2012", "08/03/2012", "05/04/2012",
    "06/04/2012", "01/05/2012", "15/08/2012", "20/08/2012",
    "19/09/2012", "02/10/2012", "24/10/2012", "13/11/2012",
    "14/11/2012", "28/11/2012", "25/12/2012",

    "27/03/2013", "29/03/2013", "19/04/2013", "24/04/2013",
    "01/05/2013", "09/08/2013", "15/08/2013", "09/09/2013",
    "02/10/2013", "16/10/2013", "04/11/2013", "14/11/2013",
    "25/12/2013",

    "27/02/2014", "17/03/2014", "08/04/2014", "14/04/2014",
    "18/04/2014", "01/05/2014", "29/07/2014", "15/08/2014",
    "29/08/2014", "02/10/2014", "03/10/2014", "06/10/2014",
    "23/10/2014", "24/10/2014", "04/11/2014", "06/11/2014",
    "25/12/2014",

    "26/01/2015", "17/02/2015", "06/03/2015", "02/04/2015",
    "03/04/2015", "14/04/2015", "01/05/2015", "17/09/2015",
    "25/09/2015", "02/10/2015", "22/10/2015", "11/11/2015",
    "12/11/2015", "25/11/2015", "25/12/2015",

    "26/01/2016", "07/03/2016", "24/03/2016", "25/03/2016",
    "14/04/2016", "15/04/2016", "19/04/2016", "06/07/2016",
    "15/08/2016", "05/09/2016", "13/09/2016", "11/10/2016",
    "12/10/2016", "31/10/2016", "14/11/2016",

    "26/01/2017", "24/02/2017", "13/03/2017", "04/04/2017",
    "14/04/2017", "01/05/2017", "26/06/2017", "15/08/2017",
    "25/08/2017", "02/10/2017", "19/10/2017", "20/10/2017",
    "25/12/2017",

    "26/01/2018", "13/02/2018", "02/03/2018", "29/03/2018",
    "30/03/2018", "01/05/2018", "15/08/2018", "22/08/2018",
    "13/09/2018", "20/09/2018", "02/10/2018", "18/10/2018",
    "07/11/2018", "08/11/2018", "23/11/2018", "25/12/2018",

    "04/03/2019", "21/03/2019", "17/04/2019", "19/04/2019",
    "01/05/2019", "05/06/2019", "12/08/2019", "15/08/2019",
    "02/09/2019", "10/09/2019", "02/10/2019", "08/10/2019",
    "28/10/2019", "12/11/2019", "25/12/2019",

    "21/02/2020", "10/03/2020", "02/04/2020", "06/04/2020",
    "10/04/2020", "14/04/2020", "01/05/2020", "25/05/2020",
    "02/10/2020", "16/11/2020", "30/11/2020", "25/12/2020",

    "26/01/2021", "11/03/2021", "29/03/2021", "02/04/2021",
    "14/04/2021", "21/04/2021", "13/05/2021", "21/07/2021",
    "19/08/2021", "10/09/2021", "15/10/2021", "04/11/2021",
    "05/11/2021", "19/11/2021",

    "26/01/2022", "01/03/2022", "18/03/2022", "14/04/2022",
    "15/04/2022", "03/05/2022", "09/08/2022", "15/08/2022",
    "31/08/2022", "05/10/2022", "24/10/2022", "26/10/2022",
    "08/11/2022",

    "26/01/2023", "07/03/2023", "30/03/2023", "04/04/2023",
    "07/04/2023", "14/04/2023", "01/05/2023", "28/06/2023",
    "15/08/2023", "19/09/2023", "02/10/2023", "24/10/2023",
    "14/11/2023", "27/11/2023", "25/12/2023",

    "26/01/2024", "08/03/2024", "25/03/2024", "29/03/2024",
    "11/04/2024", "17/04/2024", "01/05/2024", "17/06/2024",
    "17/07/2024", "15/08/2024", "02/10/2024", "01/11/2024",
    "15/11/2024", "25/12/2024",

    "26/02/2025", "14/03/2025", "31/03/2025", "10/04/2025",
    "14/04/2025", "18/04/2025", "01/05/2025", "15/08/2025",
    "27/08/2025", "02/10/2025", "21/10/2025", "22/10/2025",
    "05/11/2025", "25/12/2025",

    "15/01/2026", "26/01/2026", "19/02/2026", "03/03/2026",
    "19/03/2026", "26/03/2026", "31/03/2026", "01/04/2026",
    "03/04/2026", "14/04/2026", "01/05/2026", "28/05/2026",
    "26/06/2026", "26/08/2026", "14/09/2026", "02/10/2026",
    "20/10/2026", "10/11/2026", "24/11/2026", "25/12/2026",
}

def parse_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date '{value}'. Use YYYY-MM-DD."
        ) from exc


def is_valid_nse_csv(content: bytes) -> bool:
    """Reject HTML/error pages and files that do not look like NSE index CSVs."""
    if not content or len(content) < 50:
        return False

    sample = content[:4096].decode("utf-8-sig", errors="replace")
    if "<html" in sample.lower() or "<!doctype" in sample.lower():
        return False

    try:
        rows = csv.reader(sample.splitlines())
        header = next(rows, [])
    except Exception:
        return False

    normalized = {
        cell.strip().lower().replace(" ", "").replace("_", "")
        for cell in header
    }
    return (
        any("indexname" in cell for cell in normalized)
        and any("indexdate" in cell for cell in normalized)
    )


def date_range(start: date, end: date):
    current = start

    while current <= end:
        holiday = current.strftime("%d/%m/%Y")

        # Skip weekends and NSE holidays
        if current.weekday() < 5 and holiday not in NSE_HOLIDAYS:
            yield current

        current += timedelta(days=1)


def download_one(
    session: requests.Session,
    trading_date: date,
    cache_dir: Path,
    retries: int,
    timeout: int,
) -> tuple[str, str]:
    filename_date = trading_date.strftime("%d%m%Y")
    filename = f"ind_close_all_{filename_date}.csv"
    target_dir = cache_dir / str(trading_date.year)
    target_path = target_dir / filename

    if target_path.exists() and target_path.stat().st_size > 0:
        try:
            if is_valid_nse_csv(target_path.read_bytes()):
                return "SKIPPED", filename
        except OSError:
            pass

    url = BASE_URL.format(date=filename_date)
    target_dir.mkdir(parents=True, exist_ok=True)

    for attempt in range(1, retries + 1):
        try:
            response = session.get(url, headers=HEADERS, timeout=timeout)
            if response.status_code == 404:
                return "NOT_AVAILABLE", filename
            response.raise_for_status()

            content = response.content
            if not is_valid_nse_csv(content):
                # A non-CSV response may be an NSE block page or an unavailable date.
                if attempt == retries:
                    return "INVALID_RESPONSE", filename
                time.sleep(1.5 * attempt)
                continue

            # Write atomically so an interrupted download never leaves a partial cache file.
            temp_path = target_path.with_suffix(".csv.part")
            temp_path.write_bytes(content)
            temp_path.replace(target_path)
            return "DOWNLOADED", filename

        except requests.RequestException as exc:
            if attempt == retries:
                return "FAILED", f"{filename} ({exc})"
            time.sleep(min(2 ** attempt, 15) + random.random())

    return "FAILED", filename


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Download and locally cache NSE daily index archive CSVs."
    )
    parser.add_argument("--start", type=parse_date, help="Start date YYYY-MM-DD")
    parser.add_argument("--end", type=parse_date, help="End date YYYY-MM-DD")
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=DEFAULT_CACHE_DIR,
        help=f"Cache directory (default: {DEFAULT_CACHE_DIR})",
    )
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=30)
    parser.add_argument(
        "--delay",
        type=float,
        default=0.5,
        help="Seconds to wait between dates (default: 0.5)",
    )
    args = parser.parse_args()

    if args.start is None:
        args.start = parse_date(input("Start date (YYYY-MM-DD): ").strip())
    if args.end is None:
        args.end = parse_date(input("End date   (YYYY-MM-DD): ").strip())

    if args.end < args.start:
        parser.error("End date must be on or after start date.")
    if args.retries < 1:
        parser.error("--retries must be at least 1.")
    if args.delay < 0:
        parser.error("--delay cannot be negative.")

    cache_dir = args.cache_dir.expanduser().resolve()
    dates = list(date_range(args.start, args.end))

    print("=" * 68)
    print("              NSE DAILY INDEX ARCHIVE DOWNLOADER")
    print("=" * 68)
    print(f"Date range : {args.start} to {args.end}")
    print(f"Weekdays   : {len(dates)}")
    print(f"Cache      : {cache_dir}")
    print("=" * 68)

    counts = {
        "DOWNLOADED": 0,
        "SKIPPED": 0,
        "NOT_AVAILABLE": 0,
        "INVALID_RESPONSE": 0,
        "FAILED": 0,
    }
    log_path = cache_dir / "download_log.csv"
    cache_dir.mkdir(parents=True, exist_ok=True)

    with requests.Session() as session, log_path.open(
        "a", newline="", encoding="utf-8"
    ) as log_file:
        writer = csv.writer(log_file)
        if log_file.tell() == 0:
            writer.writerow(["checked_at", "date", "status", "details"])

        for number, trading_date in enumerate(dates, start=1):
            status, details = download_one(
                session,
                trading_date,
                cache_dir,
                args.retries,
                args.timeout,
            )
            counts[status] += 1
            print(
                f"[{number:>5}/{len(dates)}] "
                f"{trading_date}  {status:<15} {details}",
                flush=True,
            )
            writer.writerow([
                datetime.now().isoformat(timespec="seconds"),
                trading_date.isoformat(),
                status,
                details,
            ])
            log_file.flush()

            if args.delay:
                time.sleep(args.delay)

    print("\n" + "=" * 68)
    print("DOWNLOAD SUMMARY")
    print("=" * 68)
    for status, count in counts.items():
        print(f"{status:<18}: {count}")
    print(f"\nCSV cache : {cache_dir}")
    print(f"Log file  : {log_path}")
    print(f"Trading dates : {len(dates)}")
    print(f"NSE holidays  : {sum(
       1 for d in (args.start + timedelta(days=i)
       for i in range((args.end - args.start).days + 1))
       if d.weekday() < 5 and d.strftime('%d/%m/%Y') in NSE_HOLIDAYS
    )}")
    print("\nNote: NOT_AVAILABLE dates may be NSE holidays or dates without an archive file.")
    print("The script skips weekends; it does not assume every weekday was a trading day.")
    return 1 if counts["FAILED"] or counts["INVALID_RESPONSE"] else 0


if __name__ == "__main__":
    sys.exit(main())

