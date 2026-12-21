#!/usr/bin/env python3
"""
Update existing indices_daily rows using locally cached NSE archive CSV files.

CSV directory:
    /home/thzsrx/market_fetch_daily/daily_files

The CSV is the source for:
    point_change, change, turnover_rs_cr, p_e, p_b, div_yield

IMPORTANT:
- This script updates existing database rows only.
- It does NOT insert missing daily candles.
- It does NOT change open, high, low, close, or shares_traded.
- It does NOT call Dhan or NSE APIs.

Dependencies:
    pip install psycopg2-binary python-dotenv

Required:
    server.py and .env in the same directory.

Run:
    python3 terminal-upload-nse-index-stats.py
"""

import csv
import re
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

import psycopg2
import server as db_server


BASE_DIR = Path(__file__).resolve().parent
DAILY_DIR = BASE_DIR / "daily_files"
FILE_RE = re.compile(r"^ind_close_all_(\d{8})\.csv$", re.IGNORECASE)

REQUIRED_HEADERS = {
    "index name", "index date", "points change", "change(%)",
    "turnover (rs. cr.)", "p/e", "p/b", "div yield",
}

# Historical NSE archive names -> current database instrument names.
MANUAL_ALIASES = {
    "CNX Auto": "Nifty Auto",
    "CNX Bank": "Nifty Bank",
    "CNX IT": "Nifty IT",
    "CNX FMCG": "Nifty FMCG",
    "CNX Pharma": "Nifty Pharma",
    "CNX Metal": "Nifty Metal",
    "CNX Realty": "Nifty Realty",
    "CNX Energy": "Nifty Energy",
    "CNX Infrastructure": "Nifty Infrastructure",
    "CNX Finance": "Nifty Financial Services",
    "CNX Midcap": "Nifty Midcap 100",
    "CNX 100": "Nifty 100",
    "CNX 200": "Nifty 200",
    "CNX Smallcap": "Nifty Smallcap 100",
    "CNX PSU Bank": "Nifty PSU Bank",
    "CNX PSE": "Nifty PSE",
    "CNX MNC": "Nifty MNC",
    "CNX Commodities": "Nifty Commodities",
    "CNX Consumption": "Nifty India Consumption",
    "CNX Dividend Opportunities": "Nifty Dividend Opportunities 50",
    "CNX High Beta": "Nifty High Beta 50",
    "CNX Low Volatility": "Nifty Low Volatility 50",
    "CNX Service Sector": "Nifty Services Sector",
    "S&P CNX Nifty": "Nifty 50",
}


def norm(value):
    return re.sub(r"[^a-z0-9]", "", str(value or "").lower())


def archive_file_date(path):
    match = FILE_RE.fullmatch(path.name)
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%d%m%Y").date()
    except ValueError:
        return None


def number(value):
    if value is None:
        return None
    value = str(value).strip().replace(",", "")
    if value in {"", "-", "—", "NA", "N/A"}:
        return None
    return float(value)


def parse_archive(path):
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError("CSV header is missing")

        headers = [str(h).strip() for h in reader.fieldnames]
        normalized = {
            re.sub(r"\s+", " ", h.lower()).strip() for h in headers
        }
        missing = REQUIRED_HEADERS - normalized
        if missing:
            raise ValueError(
                "Missing CSV columns: " + ", ".join(sorted(missing))
            )

        rows = []
        for source in reader:
            row = {
                (key.strip() if key else key):
                (value.strip() if isinstance(value, str) else value)
                for key, value in source.items()
            }
            if row.get("Index Name") and row.get("Index Date"):
                rows.append(row)

    return rows


def load_instrument_lookup(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT i.id, i.ticker, i.instrument_name, i.provider_symbol
            FROM instruments i
            JOIN exchanges e ON e.id = i.exchange_id
            WHERE e.exchange_code = 'NSE'
              AND i.instrument_type = 'INDEX'
              AND i.is_active = TRUE
            ORDER BY i.id
        """)
        records = cur.fetchall()

    lookup = {}
    for record in records:
        iid, ticker, name, provider_symbol = record
        for value in (ticker, name, provider_symbol):
            key = norm(value)
            if key:
                lookup.setdefault(key, {})[iid] = record

    if not records:
        raise RuntimeError("No active NSE INDEX instruments found in PostgreSQL.")

    return records, lookup


def resolve_instrument(archive_name, lookup):
    raw = str(archive_name or "").strip()
    candidates = [raw]

    alias = MANUAL_ALIASES.get(raw)
    if alias:
        candidates.append(alias)

    if raw.upper().startswith("CNX "):
        candidates.append("Nifty " + raw[4:].strip())

    if raw.upper().startswith("S&P CNX "):
        tail = raw[8:].strip()
        candidates.extend((tail, "Nifty " + tail))

    matches = {}
    for candidate in candidates:
        for iid, record in lookup.get(norm(candidate), {}).items():
            matches[iid] = record

    if len(matches) == 1:
        return next(iter(matches.values()))

    if len(matches) > 1:
        raise ValueError("ambiguous instrument match")

    return None


def ensure_columns(conn):
    with conn:
        with conn.cursor() as cur:
            cur.execute("""
                ALTER TABLE indices_daily
                    ADD COLUMN IF NOT EXISTS point_change NUMERIC,
                    ADD COLUMN IF NOT EXISTS change NUMERIC,
                    ADD COLUMN IF NOT EXISTS turnover_rs_cr NUMERIC,
                    ADD COLUMN IF NOT EXISTS p_e NUMERIC,
                    ADD COLUMN IF NOT EXISTS p_b NUMERIC,
                    ADD COLUMN IF NOT EXISTS div_yield NUMERIC
            """)


UPDATE_SQL = """
UPDATE indices_daily
SET
    point_change   = COALESCE(%s, point_change),
    change         = COALESCE(%s, change),
    turnover_rs_cr = COALESCE(%s, turnover_rs_cr),
    p_e            = COALESCE(%s, p_e),
    p_b            = COALESCE(%s, p_b),
    div_yield      = COALESCE(%s, div_yield)
WHERE instrument_id = %s
  AND candle_time = (
      (%s::date + TIME '09:15:00') AT TIME ZONE 'Asia/Kolkata'
  )
  AND (
      point_change   IS DISTINCT FROM COALESCE(%s, point_change)
      OR change         IS DISTINCT FROM COALESCE(%s, change)
      OR turnover_rs_cr IS DISTINCT FROM COALESCE(%s, turnover_rs_cr)
      OR p_e            IS DISTINCT FROM COALESCE(%s, p_e)
      OR p_b            IS DISTINCT FROM COALESCE(%s, p_b)
      OR div_yield      IS DISTINCT FROM COALESCE(%s, div_yield)
  )
"""


def update_one_row(cur, instrument_id, row):
    try:
        day = datetime.strptime(
            str(row["Index Date"]).strip(), "%d-%m-%Y"
        ).date()
    except ValueError:
        return "bad_date"

    values = (
        number(row.get("Points Change")),
        number(row.get("Change(%)")),
        number(row.get("Turnover (Rs. Cr.)")),
        number(row.get("P/E")),
        number(row.get("P/B")),
        number(row.get("Div Yield")),
    )

    if all(value is None for value in values):
        return "empty_stats"

    p_change, change_pct, turnover, pe, pb, div_yield = values

    params = (
        p_change, change_pct, turnover, pe, pb, div_yield,
        instrument_id, day,
        p_change, change_pct, turnover, pe, pb, div_yield,
    )
    cur.execute(UPDATE_SQL, params)

    if cur.rowcount:
        return "updated"
    return "no_existing_row_or_unchanged"


def main():
    if not DAILY_DIR.is_dir():
        raise SystemExit(f"CSV folder not found: {DAILY_DIR}")

    files = sorted(
        (p for p in DAILY_DIR.glob("ind_close_all_*.csv")
         if archive_file_date(p)),
        key=archive_file_date,
    )
    if not files:
        raise SystemExit(f"No ind_close_all_DDMMYYYY.csv files found in {DAILY_DIR}")

    print("=" * 76)
    print("          NSE DAILY INDEX STATISTICS -> POSTGRESQL")
    print("=" * 76)
    print(f"CSV folder : {DAILY_DIR}")
    print(f"CSV files  : {len(files):,}")
    print("Only six NSE statistics will be updated.")
    print("OHLCV will not be modified; missing daily rows will not be inserted.")
    print("No API requests will be made.")

    while True:
        start_text = input(
            "\nStart date YYYY-MM-DD (Enter = all, q = quit): "
        ).strip()
        if start_text.lower() in {"q", "quit"}:
            return
        try:
            start = (
                datetime.strptime(start_text, "%Y-%m-%d").date()
                if start_text else None
            )
            break
        except ValueError:
            print("Invalid date format.")

    while True:
        end_text = input(
            "End date YYYY-MM-DD (Enter = all, q = quit): "
        ).strip()
        if end_text.lower() in {"q", "quit"}:
            return
        try:
            end = (
                datetime.strptime(end_text, "%Y-%m-%d").date()
                if end_text else None
            )
            break
        except ValueError:
            print("Invalid date format.")

    if start and end and end < start:
        raise SystemExit("End date must be on or after start date.")

    selected = [
        path for path in files
        if (start is None or archive_file_date(path) >= start)
        and (end is None or archive_file_date(path) <= end)
    ]
    if not selected:
        raise SystemExit("No archive files match the selected date range.")

    print(f"\nSelected: {len(selected):,} files")
    print(f"Range   : {archive_file_date(selected[0])} to "
          f"{archive_file_date(selected[-1])}")

    confirm = input(
        "\nUpdate existing PostgreSQL rows from these CSV files? [y/N]: "
    ).strip().lower()
    if confirm not in {"y", "yes"}:
        print("Cancelled.")
        return

    conn = psycopg2.connect(**db_server.DB)
    totals = Counter()
    unmatched_names = Counter()
    try:
        ensure_columns(conn)
        records, lookup = load_instrument_lookup(conn)
        print(f"\nActive NSE index instruments in DB: {len(records):,}")

        with conn.cursor() as cur:
            for file_number, path in enumerate(selected, 1):
                try:
                    rows = parse_archive(path)
                    file_counts = Counter()

                    for row in rows:
                        name = row["Index Name"].strip()
                        try:
                            instrument = resolve_instrument(name, lookup)
                        except ValueError:
                            file_counts["ambiguous"] += 1
                            unmatched_names[name] += 1
                            continue

                        if instrument is None:
                            file_counts["unmatched_instrument"] += 1
                            unmatched_names[name] += 1
                            continue

                        result = update_one_row(cur, instrument[0], row)
                        file_counts[result] += 1

                    # Commit one file at a time. A failed file does not roll back
                    # previously completed archive dates.
                    conn.commit()
                    totals.update(file_counts)

                    print(
                        f"[{file_number:>4}/{len(selected)}] {path.name}: "
                        f"updated={file_counts['updated']}, "
                        f"no-match/unchanged={file_counts['no_existing_row_or_unchanged']}, "
                        f"unmatched-index={file_counts['unmatched_instrument']}, "
                        f"bad-date={file_counts['bad_date']}"
                    )

                except Exception as exc:
                    conn.rollback()
                    totals["failed_files"] += 1
                    print(
                        f"[{file_number:>4}/{len(selected)}] FAILED "
                        f"{path.name}: {exc}",
                        file=sys.stderr,
                    )

    finally:
        conn.close()

    print("\n" + "=" * 76)
    print("UPLOAD SUMMARY")
    print("=" * 76)
    print(f"Files selected                 : {len(selected):,}")
    print(f"Files failed                   : {totals['failed_files']:,}")
    print(f"Rows updated                   : {totals['updated']:,}")
    print(f"No existing row / unchanged    : {totals['no_existing_row_or_unchanged']:,}")
    print(f"Unmatched database instrument  : {totals['unmatched_instrument']:,}")
    print(f"Ambiguous instrument           : {totals['ambiguous']:,}")
    print(f"Invalid date                   : {totals['bad_date']:,}")
    print(f"Rows with no statistics        : {totals['empty_stats']:,}")

    if unmatched_names:
        print("\nUnmatched archive index names:")
        for name, count in unmatched_names.most_common():
            print(f"  {name}: {count:,}")

    print("\nCompleted. Existing OHLCV and shares_traded were not changed.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nCancelled.")
        sys.exit(130)
    except Exception as exc:
        print(f"\nERROR: {exc}", file=sys.stderr)
        sys.exit(1)
