#!/usr/bin/env python3
"""
Interactive Dhan candle downloader + PostgreSQL uploader (multi-download session).

Place this file in the same directory as:
    dhan_loader.py
    server.py
    .env

.env must contain:
    DHAN_CLIENT_ID=...
    DHAN_ACCESS_TOKEN=...
    PGHOST=...
    PGPORT=5432
    PGDATABASE=quant_trading
    PGUSER=...
    PGPASSWORD=...

Run:
    python3 terminal-download.py
"""

import csv
import io
import re
import sys
import time
import urllib.error
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

import dhan_loader as dhan
import server as db_server


BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / "downloads"
DAILY_FILES_DIR = BASE_DIR / "daily_files"

TIMEFRAMES = {
    "1": ("1m", "1"),
    "2": ("5m", "5"),
    "3": ("15m", "15"),
    "4": ("25m", "25"),
    "5": ("60m", "60"),
    "6": ("Daily", "1d"),
}


class QuitSession(Exception):
    """Raised when the user chooses to quit."""


def ask(prompt, default=None):
    suffix = f" [{default}]" if default is not None else ""
    value = input(f"{prompt}{suffix}: ").strip()
    return value if value else (str(default) if default is not None else "")


def ask_date(label):
    while True:
        value = ask(label + " (q to quit)")
        if value.lower() in ("q", "quit"):
            raise QuitSession
        try:
            datetime.strptime(value, "%Y-%m-%d")
            return value
        except ValueError:
            print("Enter date in YYYY-MM-DD format (or q to quit).")


def safe_filename(value):
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(value)).strip("_")


def choose_timeframe(allow_daily=True):
    print("\nSelect timeframe:")
    display_labels = {
        "1": "1 Minute",
        "2": "5 Minutes",
        "3": "15 Minutes",
        "4": "25 Minutes",
        "5": "60 Minutes",
        "6": "Daily",
    }
    for key in TIMEFRAMES:
        if allow_daily or key != "6":
            print(f"{key}. {display_labels[key]}")
    print("7. ALL AVAILABLE TIMEFRAMES (1-6)" if allow_daily
          else "7. ALL AVAILABLE TIMEFRAMES (1-5)")

    allowed = set(TIMEFRAMES) if allow_daily else set(TIMEFRAMES) - {"6"}
    while True:
        choice = input("Enter choice (q to quit): ").strip().lower()
        if choice in ("q", "quit"):
            raise QuitSession
        if choice == "7":
            keys = list(TIMEFRAMES) if allow_daily else [
                key for key in TIMEFRAMES if key != "6"
            ]
            return [TIMEFRAMES[key] for key in keys]
        if choice in allowed:
            return [TIMEFRAMES[choice]]
        print("Invalid timeframe choice.")


def get_master_frame(exchange=None):
    """Load the same Dhan instrument-master CSV used by dhan_loader."""
    if exchange in ("NSE", "BSE"):
        dhan.load_master(exchange)
    else:
        dhan.load_master("NSE")
    path = Path(dhan.MASTER_CACHE)
    if not path.exists():
        raise RuntimeError(f"Dhan instrument master not found: {path}")
    return pd.read_csv(path, low_memory=False)


def stock_options(exchange):
    df = get_master_frame(exchange)
    required = {"SEM_EXM_EXCH_ID", "SEM_INSTRUMENT_NAME",
                "SEM_TRADING_SYMBOL", "SEM_SMST_SECURITY_ID"}
    missing = required - set(df.columns)
    if missing:
        raise RuntimeError("Dhan master missing columns: " + ", ".join(sorted(missing)))

    rows = df[
        (df["SEM_EXM_EXCH_ID"].astype(str).str.upper() == exchange)
        & (df["SEM_INSTRUMENT_NAME"].astype(str).str.upper() == "EQUITY")
    ].copy()

    if exchange == "NSE" and "SEM_SERIES" in rows.columns:
        rows = rows[rows["SEM_SERIES"].astype(str).str.upper() == "EQ"]

    rows["symbol"] = rows["SEM_TRADING_SYMBOL"].astype(str).str.strip().str.upper()
    name_col = "SEM_CUSTOM_SYMBOL" if "SEM_CUSTOM_SYMBOL" in rows.columns else None
    if name_col:
        rows["name"] = rows[name_col].fillna("").astype(str).str.strip()
    else:
        rows["name"] = ""
    rows.loc[rows["name"].eq("") | rows["name"].str.lower().eq("nan"), "name"] = rows["symbol"]
    rows = rows[rows["symbol"].ne("") & ~rows["symbol"].str.lower().eq("nan")]
    return rows.drop_duplicates("symbol").sort_values(["name", "symbol"])


def choose_stock(exchange):
    print(f"\nLoading {exchange} stock names from Dhan instrument master...")
    rows = stock_options(exchange)
    if rows.empty:
        raise RuntimeError(f"No equity instruments found for {exchange}.")

    while True:
        query = input(
            "\nSearch by stock name or ticker (e.g. Reliance, TCS, HDFC) [q to quit]: "
        ).strip()
        if query.lower() in ("q", "quit"):
            raise QuitSession
        if not query:
            print("Enter a search term.")
            continue

        matches = rows[
            rows["name"].str.contains(query, case=False, na=False, regex=False)
            | rows["symbol"].str.contains(query, case=False, na=False, regex=False)
        ].head(30)

        if matches.empty:
            print("No matching stock. Try another name or ticker.")
            continue

        print("\nMatching stocks:")
        for i, row in enumerate(matches.itertuples(), 1):
            print(f"  {i:2}. {row.name} ({row.symbol})")

        selected = ask("Select number, or press Enter to search again")
        if not selected:
            continue
        if selected.isdigit() and 1 <= int(selected) <= len(matches):
            row = matches.iloc[int(selected) - 1]
            return {
                "ticker": row["symbol"],
                "name": row["name"],
                "provider_symbol": str(row["SEM_SMST_SECURITY_ID"]).split(".")[0],
            }
        print("Invalid selection.")


def find_on_other_exchange(instrument, new_exchange):
    """Find the same stock on another exchange: ticker first, then name,
    then fall back to a manual search."""
    rows = stock_options(new_exchange)
    m = rows[rows["symbol"] == instrument["ticker"].upper()]
    if m.empty:
        m = rows[rows["name"].str.lower() == instrument["name"].lower()]
    if m.empty:
        print(f"\nNo automatic match on {new_exchange}. Search manually:")
        return choose_stock(new_exchange)
    row = m.iloc[0]
    return {
        "ticker": row["symbol"],
        "name": row["name"],
        "provider_symbol": str(row["SEM_SMST_SECURITY_ID"]).split(".")[0],
    }


def index_options():
    df = get_master_frame("NSE")

    required = [
        "SEM_EXM_EXCH_ID",
        "SEM_SEGMENT",
        "SEM_SMST_SECURITY_ID",
        "SEM_TRADING_SYMBOL",
    ]

    missing = [col for col in required if col not in df.columns]
    if missing:
        raise RuntimeError(f"Missing Dhan master columns: {missing}")

    # Only NSE indices
    df = df[
        (df["SEM_EXM_EXCH_ID"].astype(str).str.upper() == "NSE")
        & (df["SEM_SEGMENT"].astype(str).str.upper() == "I")
    ].copy()

    def get_text(row, column):
        if column not in row.index:
            return ""

        value = str(row[column]).strip()

        if value.lower() in ("", "nan", "none"):
            return ""

        return value

    options = []

    for _, row in df.iterrows():
        provider_symbol = get_text(row, "SEM_TRADING_SYMBOL")
        custom_symbol = get_text(row, "SEM_CUSTOM_SYMBOL")
        instrument_name = get_text(row, "SM_SYMBOL_NAME")

        display_name = (
            instrument_name
            or custom_symbol
            or provider_symbol
        )

        security_id = get_text(row, "SEM_SMST_SECURITY_ID")

        if not provider_symbol or not security_id:
            continue

        options.append({
            "ticker": provider_symbol,
            "name": display_name,
            "provider_symbol": provider_symbol,
            "security_id": security_id,
        })

    # Remove duplicate instruments
    unique = {}
    for item in options:
        unique[item["security_id"]] = item

    return pd.DataFrame(
      sorted(unique.values(), key=lambda x: x["name"].upper())
    ).rename(columns={"name": "index_name", "provider_symbol": "trading_symbol", })


def choose_index():
    print("\nLoading available index names from Dhan instrument master...")

    rows = index_options()

    if rows.empty:
        raise RuntimeError("No index instruments found in Dhan's instrument master.")

    while True:
        query = input(
            "\nSearch index name (e.g. Nifty, Bank Nifty, Sensex) [q to quit]: "
        ).strip()

        if query.lower() in ("q", "quit"):
            raise QuitSession

        if not query:
            print("Enter an index name.")
            continue

        # Search by display name or Dhan trading symbol
        matches = rows[
            rows["index_name"].str.contains(
                query, case=False, na=False, regex=False
            )
            |
            rows["trading_symbol"].str.contains(
                query, case=False, na=False, regex=False
            )
        ].head(30)

        if matches.empty:
            print("No matching index. Try another search.")
            continue

        print("\nMatching indices:")

        for i, row in enumerate(matches.itertuples(), 1):
            print(
                f"  {i:2}. {row.index_name} "
                f"[{row.trading_symbol}] "
                f"(ID: {row.security_id})"
            )

        selected = ask("Select number, or press Enter to search again")

        if not selected:
            continue

        if selected.isdigit() and 1 <= int(selected) <= len(matches):
            row = matches.iloc[int(selected) - 1]

            return {
                "ticker": row["trading_symbol"],
                "name": row["index_name"],
                "provider_symbol": row["trading_symbol"],
                "security_id": row["security_id"],
            }

        print("Invalid selection.")


def choose_commodity():
    print("\nLoading active MCX futures contracts from Dhan...")
    contracts = dhan.load_commodity_contracts()
    if not contracts:
        raise RuntimeError("No active MCX FUTCOM contracts found.")

    while True:
        query = input("Search commodity/contract (e.g. GOLD, SILVER, CRUDEOIL) [q to quit]: ").strip()
        if query.lower() in ("q", "quit"):
            raise QuitSession
        if not query:
            print("Enter a search term.")
            continue
        matches = [
            c for c in contracts
            if query.upper() in c["symbol"].upper()
            or query.upper() in c["name"].upper()
        ][:30]

        if not matches:
            print("No matching contract. Try another search.")
            continue

        print("\nMatching active contracts:")
        for i, c in enumerate(matches, 1):
            print(f"  {i:2}. {c['name']} | {c['symbol']} | expiry {c['expiry']}")

        selected = ask("Select number, or press Enter to search again")
        if not selected:
            continue
        if selected.isdigit() and 1 <= int(selected) <= len(matches):
            c = matches[int(selected) - 1]
            return {
                "ticker": c["symbol"],
                "name": c["name"],
                "provider_symbol": c["security_id"],
                "expiry": c["expiry"],
            }
        print("Invalid selection.")


def make_candle_frame(df, interval, include_oi=False):
    if df is None or df.empty:
        raise RuntimeError(
            "Dhan returned no candles for the selected instrument/date range."
        )

    df = df.copy()
    df.columns = [str(col).strip().lower() for col in df.columns]

    # Dhan loader uses 'datetime', not 'ts'.
    timestamp_col = next(
        (
            col for col in ("datetime", "ts", "timestamp", "date")
            if col in df.columns
        ),
        None
    )

    if timestamp_col is None:
        raise RuntimeError(
            f"Timestamp column missing. Available columns: {list(df.columns)}"
        )

    timestamps = pd.to_datetime(
        df[timestamp_col],
        errors="coerce"
    )

    if interval == "1d":
        dates = timestamps.dt.strftime("%Y-%m-%d")
    else:
        dates = timestamps.dt.strftime("%Y-%m-%d %H:%M:%S")

    required = ["open", "high", "low", "close"]
    missing = [col for col in required if col not in df.columns]

    if missing:
        raise RuntimeError(
            f"Missing OHLC columns: {missing}"
        )

    volume = (
        pd.to_numeric(df["volume"], errors="coerce").fillna(0)
        if "volume" in df.columns
        else pd.Series(0, index=df.index)
    )

    output = pd.DataFrame({
        "Date": dates,
        "Open": pd.to_numeric(df["open"], errors="coerce"),
        "High": pd.to_numeric(df["high"], errors="coerce"),
        "Low": pd.to_numeric(df["low"], errors="coerce"),
        "Close": pd.to_numeric(df["close"], errors="coerce"),
        "Volume": volume.astype("int64"),
    })

    if include_oi and "open_interest" in df.columns:
        output["Open Interest"] = (
            pd.to_numeric(df["open_interest"], errors="coerce")
            .fillna(0).astype("int64")
        )

    output = output.dropna(
        subset=["Date", "Open", "High", "Low", "Close"]
    )

    return output.reset_index(drop=True)



def _normalize_nse_column(value):
    return re.sub(r"[^a-z0-9]", "", str(value).lower())


def download_nse_index_daily(instrument, start, end):
    """
    Read daily NSE index candles from local daily_files.

    Expected filename:
        ind_close_all_DDMMYYYY.csv

    Missing files and missing index records are skipped.
    No API request is made.
    """
    columns = ["Date", "Open", "High", "Low", "Close", "Volume"]

    current = datetime.strptime(start, "%Y-%m-%d").date()
    end_date = datetime.strptime(end, "%Y-%m-%d").date()

    if not DAILY_FILES_DIR.exists():
        raise RuntimeError(
            f"Daily files directory does not exist: {DAILY_FILES_DIR}"
        )

    # Match using both the Dhan ticker and display name.
    ticker = _normalize_nse_column(instrument.get("ticker", ""))
    name = _normalize_nse_column(instrument.get("name", ""))

    # Common Dhan ticker aliases for NSE archive index names.
    aliases = {
        "nifty": ["nifty50", "spcnxnifty"],
        "nifty50": ["nifty50", "spcnxnifty"],
        "banknifty": ["niftybank", "cnxniftybank"],
        "niftybank": ["niftybank", "cnxniftybank"],
        "finnifty": ["niftyfinancialservices"],
        "niftyfinancialservices": ["niftyfinancialservices"],
        "niftyit": ["niftyit", "cnxniftyit"],
        "niftynext50": ["niftynext50", "cnxniftyjunior"],
    }

    wanted_names = {ticker, name}
    wanted_names.discard("")

    for value in list(wanted_names):
        wanted_names.update(aliases.get(value, []))

    records = []
    missing_files = []
    missing_index_dates = []

    while current <= end_date:

        # NSE archive has no regular Saturday/Sunday trading files.
        if current.weekday() < 5:

            filename = (
                f"ind_close_all_{current.strftime('%d%m%Y')}.csv"
            )
            csv_path = DAILY_FILES_DIR / filename

            if not csv_path.exists():
                missing_files.append(current.strftime("%Y-%m-%d"))
                current += timedelta(days=1)
                continue

            try:
                daily = pd.read_csv(
                    csv_path,
                    encoding="utf-8-sig",
                    low_memory=False
                )

                columns_map = {
                    _normalize_nse_column(col): col
                    for col in daily.columns
                }

                required = [
                    "indexname",
                    "indexdate",
                    "openindexvalue",
                    "highindexvalue",
                    "lowindexvalue",
                    "closingindexvalue",
                ]

                absent = [
                    col for col in required
                    if col not in columns_map
                ]

                if absent:
                    raise RuntimeError(
                        f"Invalid CSV format: {csv_path}"
                    )

                name_col = columns_map["indexname"]

                matches = daily[
                    daily[name_col]
                    .astype(str)
                    .map(_normalize_nse_column)
                    .isin(wanted_names)
                ]

                if matches.empty:
                    missing_index_dates.append(
                        current.strftime("%Y-%m-%d")
                    )
                    current += timedelta(days=1)
                    continue

                row = matches.iloc[0]

                date_value = pd.to_datetime(
                    row[columns_map["indexdate"]],
                    errors="coerce",
                    dayfirst=True
                )

                if pd.isna(date_value):
                    current += timedelta(days=1)
                    continue

                def number(column):
                    return pd.to_numeric(
                        row[columns_map[column]],
                        errors="coerce"
                    )

                volume_col = columns_map.get("volume")
                volume = (
                    pd.to_numeric(row[volume_col], errors="coerce")
                    if volume_col
                    else 0
                )

                values = {
                    "Date": date_value.strftime("%Y-%m-%d"),
                    "Open": number("openindexvalue"),
                    "High": number("highindexvalue"),
                    "Low": number("lowindexvalue"),
                    "Close": number("closingindexvalue"),
                    "Volume": int(volume) if pd.notna(volume) else 0,
                }

                if all(
                    pd.notna(values[key])
                    for key in ("Open", "High", "Low", "Close")
                ):
                    records.append(values)

            except Exception as exc:
                raise RuntimeError(
                    f"Error reading {csv_path}: {exc}"
                ) from exc

        current += timedelta(days=1)

    frame = pd.DataFrame(records, columns=columns)

    if not frame.empty:
        frame = (
            frame.drop_duplicates(subset=["Date"])
            .sort_values("Date")
            .reset_index(drop=True)
        )

    print("\nLOCAL NSE DAILY FILE SUMMARY")
    print("-" * 50)
    print(f"Instrument          : {instrument['ticker']}")
    print(f"Date range          : {start} to {end}")
    print(f"Daily files folder  : {DAILY_FILES_DIR}")
    print(f"Candles found       : {len(frame):,}")
    print(f"Missing CSV files   : {len(missing_files)}")
    print(f"Missing index rows  : {len(missing_index_dates)}")

    if missing_files:
        print("\nFirst missing files:")
        for day in missing_files[:10]:
            print(f"  {day}")

    if missing_index_dates:
        print("\nFirst missing index records:")
        for day in missing_index_dates[:10]:
            print(f"  {day}")

    return frame

def download_frame(kind, instrument, exchange, interval, start, end):
    if kind == "stock":
        if interval == "1d":
            df = dhan.fetch_daily(instrument["ticker"], start, end, exchange)
        else:
            df = dhan.fetch_intraday(
                instrument["ticker"], interval, start, end, exchange
            )
        return make_candle_frame(df, interval), {
            "kind": "stock",
            "ticker": instrument["ticker"],
            "exchange": exchange,
            "timeframe": "1d" if interval == "1d" else f"{interval}m",
            "provider_symbol": instrument["provider_symbol"],
            "instrument_name": instrument["name"],
        }

    if kind == "index":
        if interval == "1d":
            frame = download_nse_index_daily(instrument, start, end)
            return frame, {
                "kind": "index",
                "ticker": instrument["ticker"],
                "exchange": "NSE",
                "timeframe": "1d",
                "provider_symbol": instrument["provider_symbol"],
                "instrument_name": instrument["name"],
            }
        df = dhan.fetch_index_intraday(
            instrument["ticker"], interval, start, end
        )
        return make_candle_frame(df, interval), {
            "kind": "index",
            "ticker": instrument["ticker"],
            "exchange": "NSE",
            "timeframe": f"{interval}m",
            "provider_symbol": instrument["provider_symbol"],
            "instrument_name": instrument["name"],
        }

    if kind == "commodity":
        df = dhan.fetch_commodity(
            instrument["ticker"],
            instrument["provider_symbol"],
            start,
            end,
            interval,
        )
        return make_candle_frame(df, interval, include_oi=True), {
            "kind": "commodity",
            "ticker": instrument["ticker"],
            "exchange": "MCX",
            "timeframe": "1d" if interval == "1d" else f"{interval}m",
            "provider_symbol": instrument["provider_symbol"],
            "instrument_name": instrument["name"],
        }

    raise ValueError("Unknown instrument type.")


def save_csv(frame, exchange, ticker, timeframe, start, end):
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    filename = "_".join(map(safe_filename, [
        exchange, ticker, timeframe, start, end
    ])) + ".csv"
    path = DOWNLOAD_DIR / filename
    frame.to_csv(path, index=False, quoting=csv.QUOTE_MINIMAL)
    return path


def frame_to_upload_job(frame, job_info):
    columns = list(frame.columns)
    rows = frame.where(pd.notna(frame), None).values.tolist()
    job = dict(job_info)
    job["columns"] = columns
    job["rows"] = rows
    return job


def pick_instrument():
    print("=" * 64)
    print("              DHAN CANDLE DOWNLOADER + POSTGRESQL")
    print("=" * 64)
    print("Select instrument:")
    print("  1. NSE Stock")
    print("  2. BSE Stock")
    print("  3. NSE Index")
    print("  4. MCX Commodity Futures")
    print("  5. NSE Daily Index CSV (shared cache)")
    print("  q. Quit")

    choice = input("\nEnter choice: ").strip().lower()
    if choice in ("1", "2"):
        exchange = "NSE" if choice == "1" else "BSE"
        return "stock", exchange, choose_stock(exchange)
    if choice == "3":
        return "index", "NSE", choose_index()
    if choice == "4":
        return "commodity", "MCX", choose_commodity()
    if choice == "5":
        return "nse_daily_csv", "NSE", None
    if choice in ("q", "quit"):
        raise QuitSession
    print("Invalid choice.")
    return None



def download_nse_daily_cache():
    """Read a cached NSE daily CSV, downloading from NSE only if it is missing."""
    day = ask_date("Enter NSE daily CSV date (YYYY-MM-DD)")
    print("\nChecking shared NSE daily CSV cache...")
    content, path, was_cached = db_server.get_nse_daily_csv(day)
    state = "CACHE HIT" if was_cached else "DOWNLOADED FROM NSE AND CACHED"
    print(f"{state}: {path}")
    print(f"File size: {len(content):,} bytes")
    print("The browser will now use this same cached file.")


def download_once(kind, exchange, instruments):
    """Download every selected instrument using the same date/timeframe selection."""
    # Daily is supported for indices through NSE's shared daily CSV cache.
    selected_timeframes = choose_timeframe(allow_daily=True)
    start = ask_date("Enter start date (YYYY-MM-DD)")
    end = ask_date("Enter end date (YYYY-MM-DD)")
    if end < start:
        print("End date must be on or after start date.")
        return

    print(f"\nInstruments selected: {len(instruments)}")
    for i, instrument in enumerate(instruments, 1):
        print(f"  {i}. {instrument['name']} ({instrument['ticker']})")
    print(f"Exchange   : {exchange}")
    print(f"Date range : {start} to {end}")
    print(f"Timeframes : {len(selected_timeframes)} per instrument")

    total_jobs = len(instruments) * len(selected_timeframes)
    confirm = input(
        f"\nDownload and upload {total_jobs} instrument/timeframe job(s) to PostgreSQL? [y/N]: "
    ).strip().lower()
    if confirm not in ("y", "yes"):
        print("Operation cancelled.")
        return

    successful = []
    failed = []
    total_candles = 0
    job_number = 0

    for instrument_number, instrument in enumerate(instruments, 1):
        print("\n" + "#" * 64)
        print(f"INSTRUMENT [{instrument_number}/{len(instruments)}]: "
              f"{instrument['name']} ({instrument['ticker']})")
        print("#" * 64)

        for label, interval in selected_timeframes:
            job_number += 1
            print("\n" + "=" * 64)
            print(f"[{job_number}/{total_jobs}] {instrument['ticker']} - {label}")
            print("=" * 64)
            try:
                frame, job_info = download_frame(
                    kind, instrument, exchange, interval, start, end
                )
                csv_path = save_csv(
                    frame, exchange, instrument["ticker"],
                    job_info["timeframe"], start, end,
                )
                print(f"Downloaded : {len(frame):,} candles")
                print(f"CSV saved  : {csv_path}")
                print("\nFirst 3 candles:")
                print(frame.head(3).to_string(index=False))
                print("\nLast 3 candles:")
                print(frame.tail(3).to_string(index=False))
                print("\nUploading this instrument/timeframe to PostgreSQL...")
                result = db_server.upload_jobs([frame_to_upload_job(frame, job_info)])
                print(result)
                successful.append((instrument["ticker"], label, len(frame), str(csv_path)))
                total_candles += len(frame)
            except Exception as exc:
                failed.append((instrument["ticker"], label, str(exc)))
                print(f"ERROR for {instrument['ticker']} / {label}: {exc}", file=sys.stderr)
                print("Continuing with the next instrument/timeframe...")

    print("\n" + "=" * 64)
    print("MULTI-INSTRUMENT DOWNLOAD + UPLOAD SUMMARY")
    print("=" * 64)
    for ticker, label, count, csv_path in successful:
        print(f"SUCCESS  {ticker:18} {label:8} {count:>12,} candles | {csv_path}")
    for ticker, label, error in failed:
        print(f"FAILED   {ticker:18} {label:8} {error}")
    print("-" * 64)
    print(f"Instruments selected   : {len(instruments)}")
    print(f"Successful jobs        : {len(successful)}")
    print(f"Failed jobs            : {len(failed)}")
    print(f"Total candles handled  : {total_candles:,}")
    print("CSV files are retained in the downloads/ directory.")


def add_instruments(kind, exchange, first_instrument):
    """Collect multiple instruments from one instrument category/exchange."""
    instruments = [first_instrument]
    while True:
        answer = input("\nAdd another instrument from the same category/exchange? [y/N]: ").strip().lower()
        if answer not in ("y", "yes"):
            return instruments
        if kind == "stock":
            instrument = choose_stock(exchange)
        elif kind == "index":
            instrument = choose_index()
        else:
            instrument = choose_commodity()

        key = (instrument["ticker"].upper(), instrument["provider_symbol"])
        existing = {
            (item["ticker"].upper(), item["provider_symbol"]) for item in instruments
        }
        if key in existing:
            print("That instrument is already selected; choose another one.")
            continue
        instruments.append(instrument)
        print(f"Added {instrument['name']} ({instrument['ticker']}). "
              f"Total selected: {len(instruments)}")

def main():
    while True:
        picked = pick_instrument()
        if picked is None:
            continue
        kind, exchange, first_instrument = picked
        if kind == "nse_daily_csv":
            try:
                download_nse_daily_cache()
            except QuitSession:
                raise
            except Exception as exc:
                print(f"\nNSE DAILY CSV ERROR: {exc}", file=sys.stderr)
            print("\nWhat next?")
            print("  1. Continue")
            print("  0. Exit")
            nxt = input("Enter choice: ").strip().lower()
            if nxt != "1":
                raise QuitSession
            continue

        instruments = add_instruments(kind, exchange, first_instrument)

        print("\nSelected instruments:")
        for instrument in instruments:
            print(f"  - {instrument['name']} ({instrument['ticker']}) [{exchange}]")

        try:
            download_once(kind, exchange, instruments)
        except QuitSession:
            raise
        except Exception as exc:
            print(f"\nERROR: {exc}", file=sys.stderr)

        print("\nWhat next?")
        print("  1. Download another batch")
        print("  0. Exit")
        nxt = input("Enter choice: ").strip().lower()
        if nxt != "1":
            raise QuitSession


if __name__ == "__main__":
    try:
        main()
    except QuitSession:
        print("\nBye.")
    except KeyboardInterrupt:
        print("\nCancelled by user.")
        sys.exit(130)
    except Exception as exc:
        print(f"\nERROR: {exc}", file=sys.stderr)
        sys.exit(1)
