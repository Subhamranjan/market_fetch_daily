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
        # NSE cash-market archive is not expected to have weekend sessions.
        if current.weekday() < 5:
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
    print("\nNote: NOT_AVAILABLE dates may be NSE holidays or dates without an archive file.")
    print("The script skips weekends; it does not assume every weekday was a trading day.")
    return 1 if counts["FAILED"] or counts["INVALID_RESPONSE"] else 0


if __name__ == "__main__":
    sys.exit(main())

