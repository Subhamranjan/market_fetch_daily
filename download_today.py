#!/usr/bin/env python3
"""
Download TODAY'S Dhan candles for multiple NSE equity instruments
and upload them to PostgreSQL.

Required in the same directory:
    dhan_loader.py
    server.py
    .env  (loaded by your existing server.py / dhan_loader.py setup)

Run:
    python3 download_today.py

Example instrument input:
    RELIANCE, TCS, INFY

The script uses the current date in Asia/Kolkata. It does not request
historical dates.
"""

import csv
import re
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

import dhan_loader as dhan
import server as db_server


BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / "downloads"
INDIA_TZ = ZoneInfo("Asia/Kolkata")

TIMEFRAMES = {
    "1": ("1 Minute", "1"),
    "2": ("5 Minutes", "5"),
    "3": ("15 Minutes", "15"),
    "4": ("25 Minutes", "25"),
    "5": ("60 Minutes", "60"),
    "6": ("Daily", "1d"),
}


def today_string():
    return datetime.now(INDIA_TZ).date().isoformat()


def safe_filename(value):
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(value)).strip("_")


def load_stock_master():
    master = dhan.load_master()
    if master is None or master.empty:
        raise RuntimeError("Dhan instrument master is empty.")

    required = {
        "SEM_EXM_EXCH_ID",
        "SEM_INSTRUMENT_NAME",
        "SEM_TRADING_SYMBOL",
        "SEM_SMST_SECURITY_ID",
    }
    missing = required - set(master.columns)
    if missing:
        raise RuntimeError(
            "Dhan master is missing columns: " + ", ".join(sorted(missing))
        )

    rows = master[
        (master["SEM_EXM_EXCH_ID"].astype(str).str.upper() == "NSE")
        & (master["SEM_INSTRUMENT_NAME"].astype(str).str.upper() == "EQUITY")
    ].copy()

    if "SEM_SERIES" in rows.columns:
        rows = rows[rows["SEM_SERIES"].astype(str).str.upper() == "EQ"]

    rows["ticker"] = rows["SEM_TRADING_SYMBOL"].fillna("").astype(str).str.strip().str.upper()

    if "SEM_CUSTOM_SYMBOL" in rows.columns:
        rows["name"] = rows["SEM_CUSTOM_SYMBOL"].fillna("").astype(str).str.strip()
    else:
        rows["name"] = rows["ticker"]

    rows.loc[rows["name"].isin(["", "nan", "None"]), "name"] = rows["ticker"]
    rows["security_id"] = (
        rows["SEM_SMST_SECURITY_ID"].astype(str).str.replace(r"\.0$", "", regex=True)
    )

    rows = rows[
        rows["ticker"].ne("")
        & rows["security_id"].ne("")
        & ~rows["security_id"].str.lower().eq("nan")
    ]
    return rows.drop_duplicates("ticker").reset_index(drop=True)


def resolve_instruments(user_names, master):
    selected = []
    seen = set()

    for raw_name in user_names:
        query = raw_name.strip()
        if not query:
            continue

        # Prefer exact ticker or exact display-name matches.
        exact = master[
            master["ticker"].str.casefold().eq(query.casefold())
            | master["name"].str.casefold().eq(query.casefold())
        ]

        if len(exact) == 1:
            match = exact.iloc[0]
        else:
            matches = master[
                master["ticker"].str.contains(query, case=False, na=False, regex=False)
                | master["name"].str.contains(query, case=False, na=False, regex=False)
            ]

            if matches.empty:
                print(f"NOT FOUND: {query}")
                continue

            if len(matches) > 1:
                print(f"\n'{query}' matches multiple instruments:")
                for row in matches.head(20).itertuples():
                    print(f"  {row.ticker:18} {row.name}")
                print(f"Please enter a more exact ticker/name for '{query}'.")
                continue

            match = matches.iloc[0]

        ticker = match["ticker"]
        if ticker in seen:
            print(f"SKIPPED duplicate: {ticker}")
            continue

        seen.add(ticker)
        selected.append({
            "ticker": ticker,
            "name": match["name"],
            "provider_symbol": match["security_id"],
        })

    return selected


def choose_timeframes():
    print("\nSelect timeframe(s):")
    for key, (label, _) in TIMEFRAMES.items():
        print(f"  {key}. {label}")
    print("  7. All timeframes")

    while True:
        choice = input("Enter choice (e.g. 1,3,5 or 7): ").strip()
        if choice == "7":
            return list(TIMEFRAMES.values())

        keys = [part.strip() for part in choice.split(",") if part.strip()]
        if keys and all(key in TIMEFRAMES for key in keys):
            # Preserve the user's order and remove repeated choices.
            return [TIMEFRAMES[key] for key in dict.fromkeys(keys)]

        print("Invalid choice. Use 1-6, or 7 for all timeframes.")


def make_candle_frame(df, interval):
    if df is None or df.empty:
        raise RuntimeError("Dhan returned no candles for today.")

    if "datetime" in df.columns:
        parsed = pd.to_datetime(df["datetime"])
    elif "date" in df.columns:
        parsed = pd.to_datetime(df["date"])
    elif "ts" in df.columns:
        parsed = pd.to_datetime(df["ts"])
    else:
        raise RuntimeError(
            "No datetime/date/ts column in Dhan response. "
            f"Received columns: {list(df.columns)}"
        )

    date_format = "%Y-%m-%d" if interval == "1d" else "%Y-%m-%d %H:%M:%S"
    dates = parsed.dt.strftime(date_format)

    output = pd.DataFrame({
        "Date": dates,
        "Open": pd.to_numeric(df["open"], errors="coerce"),
        "High": pd.to_numeric(df["high"], errors="coerce"),
        "Low": pd.to_numeric(df["low"], errors="coerce"),
        "Close": pd.to_numeric(df["close"], errors="coerce"),
        "Volume": pd.to_numeric(
            df["volume"] if "volume" in df.columns else 0,
            errors="coerce",
        ).fillna(0).astype("int64"),
    })

    output = output.dropna(subset=["Open", "High", "Low", "Close"])

    # Keep only today's rows, using the India calendar date.
    today = today_string()
    output = output[output["Date"].str[:10] == today]

    # Filter invalid intraday midnight bars and non-minute-aligned timestamps.
    if interval != "1d":
        ts = pd.to_datetime(output["Date"])
        valid = (ts.dt.second == 0) & ~(
            (ts.dt.hour == 0) & (ts.dt.minute == 0)
        )
        output = output[valid]

    return output.drop_duplicates(subset=["Date"]).sort_values("Date").reset_index(drop=True)


def download_today(instrument, interval, today):
    ticker = instrument["ticker"]

    if interval == "1d":
        raw = dhan.fetch_daily(ticker, today, today, "NSE")
    else:
        raw = dhan.fetch_intraday(ticker, interval, today, today, "NSE")

    frame = make_candle_frame(raw, interval)

    job = {
        "kind": "stock",
        "ticker": ticker,
        "exchange": "NSE",
        "timeframe": interval,
        "provider_symbol": instrument["provider_symbol"],
        "instrument_name": instrument["name"],
        "columns": list(frame.columns),
        "rows": frame.astype(object).where(pd.notna(frame), None).values.tolist(),
    }
    return frame, job


def save_csv(frame, ticker, interval, today):
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    filename = f"NSE_{safe_filename(ticker)}_{interval}_{today}.csv"
    path = DOWNLOAD_DIR / filename
    frame.to_csv(path, index=False, quoting=csv.QUOTE_MINIMAL)
    return path


def main():
    today = today_string()

    print("=" * 68)
    print("             DHAN TODAY-ONLY NSE STOCK DOWNLOADER")
    print("=" * 68)
    print(f"India date: {today}")
    print("Enter instrument names/tickers separated by commas.")
    print("Example: RELIANCE, TCS, INFY")

    raw_input = input("\nInstruments: ").strip()
    if not raw_input:
        print("No instruments entered. Exiting.")
        return

    master = load_stock_master()
    instruments = resolve_instruments(raw_input.split(","), master)

    if not instruments:
        print("No valid instruments resolved. Nothing to download.")
        return

    print("\nResolved instruments:")
    for number, item in enumerate(instruments, 1):
        print(f"  Instrument {number}: {item['name']} ({item['ticker']})")

    timeframes = choose_timeframes()
    total_jobs = len(instruments) * len(timeframes)

    print("\nDownload plan")
    print(f"Date       : {today} (today only)")
    print(f"Exchange   : NSE")
    print(f"Instruments: {len(instruments)}")
    print(f"Timeframes : {', '.join(label for label, _ in timeframes)}")
    print(f"Total jobs : {total_jobs}")

    confirm = input("\nDownload and upload today's data? [y/N]: ").strip().lower()
    if confirm not in {"y", "yes"}:
        print("Cancelled.")
        return

    succeeded = []
    failed = []
    total_rows = 0
    job_number = 0

    for instrument_number, instrument in enumerate(instruments, 1):
        print("\n" + "#" * 68)
        print(
            f"INSTRUMENT {instrument_number}/{len(instruments)}: "
            f"{instrument['name']} ({instrument['ticker']})"
        )
        print("#" * 68)

        for label, interval in timeframes:
            job_number += 1
            print(f"\n[{job_number}/{total_jobs}] {instrument['ticker']} - {label}")

            try:
                frame, upload_job = download_today(instrument, interval, today)

                if frame.empty:
                    raise RuntimeError("No valid candles available for today.")

                csv_path = save_csv(frame, instrument["ticker"], interval, today)
                print(f"Downloaded rows: {len(frame):,}")
                print(f"CSV saved      : {csv_path}")

                result = db_server.upload_jobs([upload_job])
                print(f"PostgreSQL     : {result}")

                succeeded.append((instrument["ticker"], label, len(frame), str(csv_path)))
                total_rows += len(frame)

            except Exception as exc:
                failed.append((instrument["ticker"], label, str(exc)))
                print(
                    f"FAILED {instrument['ticker']} / {label}: {exc}",
                    file=sys.stderr,
                )
                print("Continuing with the next timeframe/instrument.")

    print("\n" + "=" * 68)
    print("TODAY DOWNLOAD SUMMARY")
    print("=" * 68)

    for ticker, label, count, path in succeeded:
        print(f"SUCCESS {ticker:18} {label:12} {count:>8,} rows | {path}")

    for ticker, label, error in failed:
        print(f"FAILED  {ticker:18} {label:12} {error}")

    print("-" * 68)
    print(f"Date             : {today}")
    print(f"Jobs attempted   : {total_jobs}")
    print(f"Successful jobs  : {len(succeeded)}")
    print(f"Failed jobs      : {len(failed)}")
    print(f"Total candles    : {total_rows:,}")
    print(f"CSV directory    : {DOWNLOAD_DIR}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nCancelled by user.")
        sys.exit(130)
    except Exception as exc:
        print(f"\nERROR: {exc}", file=sys.stderr)
        sys.exit(1)
