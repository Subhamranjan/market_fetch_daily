#!/usr/bin/env python3
"""Upload original NSE ind_close_all_DDMMYYYY.csv files into indices_daily.

Dhan remains the source for OHLCV. This uploader reads the original NSE archive
CSV files from ./daily_files and enriches matching daily index rows with
turnover, P/E, P/B, dividend yield, points change and percentage change.

Run:
    python3 terminal-upload-nse-daily.py
"""

import csv
import re
import sys
from datetime import datetime
from pathlib import Path

import server as db_server

BASE_DIR = Path(__file__).resolve().parent
DAILY_DIR = BASE_DIR / "daily_files"
FILE_RE = re.compile(r"^ind_close_all_(\d{8})\.csv$", re.IGNORECASE)
REQUIRED_HEADERS = {
    "index name", "index date", "open index value", "high index value",
    "low index value", "closing index value", "points change", "change(%)",
    "volume", "turnover (rs. cr.)", "p/e", "p/b", "div yield",
}


def parse_file(path: Path):
    """Read and validate one original NSE archive file without dropping columns."""
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError("CSV header is missing")
        headers = [h.strip() for h in reader.fieldnames]
        normalized = {re.sub(r"\s+", " ", h.lower()).strip() for h in headers}
        missing = REQUIRED_HEADERS - normalized
        if missing:
            raise ValueError("Missing expected NSE columns: " + ", ".join(sorted(missing)))

        rows = []
        for row in reader:
            # Preserve every original NSE field and header. Trim whitespace only.
            rows.append({(k.strip() if k else k): (v.strip() if isinstance(v, str) else v)
                         for k, v in row.items()})

    if not rows:
        raise ValueError("CSV contains no data rows")
    return headers, rows


def file_date(path: Path):
    match = FILE_RE.fullmatch(path.name)
    if not match:
        return None
    return datetime.strptime(match.group(1), "%d%m%Y").date()


def main():
    if not DAILY_DIR.is_dir():
        raise SystemExit(f"NSE archive folder not found: {DAILY_DIR}")

    files = sorted((p for p in DAILY_DIR.glob("ind_close_all_*.csv") if file_date(p)),
                   key=file_date)
    if not files:
        raise SystemExit(f"No ind_close_all_DDMMYYYY.csv files found in {DAILY_DIR}")

    print("=" * 72)
    print("          NSE DAILY INDEX ARCHIVE -> POSTGRESQL ENRICHMENT")
    print("=" * 72)
    print(f"Folder: {DAILY_DIR}")
    print(f"Files : {len(files):,}")
    print("This uploads NSE statistics only into matching daily index rows.")
    print("Existing Dhan OHLC prices are not overwritten.")

    start_text = input("Start date YYYY-MM-DD (Enter = all files, q = quit): ").strip()
    if start_text.lower() in {"q", "quit"}:
        return
    end_text = input("End date YYYY-MM-DD (Enter = all files, q = quit): ").strip()
    if end_text.lower() in {"q", "quit"}:
        return

    start = datetime.strptime(start_text, "%Y-%m-%d").date() if start_text else None
    end = datetime.strptime(end_text, "%Y-%m-%d").date() if end_text else None
    if start and end and end < start:
        raise SystemExit("End date must be on or after start date.")

    selected = [p for p in files if (start is None or file_date(p) >= start)
                and (end is None or file_date(p) <= end)]
    if not selected:
        raise SystemExit("No cached NSE files match that date range.")

    print(f"Selected files: {len(selected):,}")
    print(f"Date range   : {file_date(selected[0])} to {file_date(selected[-1])}")
    confirm = input("Upload these NSE archive files to PostgreSQL? [y/N]: ").strip().lower()
    if confirm not in {"y", "yes"}:
        print("Cancelled.")
        return

    succeeded = 0
    failed = 0
    total_rows = 0
    for number, path in enumerate(selected, 1):
        try:
            columns, rows = parse_file(path)
            result = db_server.upload_jobs([{
                "kind": "daily_indices",
                "exchange": "NSE",
                "timeframe": "1d",
                "columns": columns,
                "rows": rows,
            }])
            total_rows += len(rows)
            succeeded += 1
            print(f"[{number}/{len(selected)}] OK   {path.name}: {len(rows):,} rows")
            print("    " + result)
        except Exception as exc:
            failed += 1
            print(f"[{number}/{len(selected)}] FAIL {path.name}: {exc}", file=sys.stderr)

    print("-" * 72)
    print(f"Files successful : {succeeded:,}")
    print(f"Files failed     : {failed:,}")
    print(f"Archive rows read: {total_rows:,}")
    print("Note: existing-row updates are enrichment, not new inserts.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nCancelled by user.")
        sys.exit(130)
