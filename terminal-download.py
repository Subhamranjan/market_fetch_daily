#!/usr/bin/env python3
"""
Interactive Dhan candle downloader + PostgreSQL uploader.

Required files in the same directory:
    dhan_loader.py
    server.py
    .env

Optional:
    daily_files/ind_close_all_DDMMYYYY.csv

.env:
    DHAN_CLIENT_ID=...
    DHAN_ACCESS_TOKEN=...
    PGHOST=...
    PGPORT=5432
    PGDATABASE=quant_trading
    PGUSER=...
    PGPASSWORD=...

Run:
    python3 terminal-download.py

Features:
- Multiple stocks, indices, or MCX futures in one batch.
- Dhan intraday and daily candle downloads.
- CSV backup before PostgreSQL upload.
- Enrich index daily candles from NSE archive CSVs stored in daily_files/.
- Uses the current dhan_loader.py interfaces.
"""

import csv
import re
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg2

import dhan_loader as dhan
import server as db_server


BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / "downloads"
DAILY_DIR = BASE_DIR / "daily_files"

TIMEFRAMES = {
    "1": ("1 Minute", "1"),
    "2": ("5 Minutes", "5"),
    "3": ("15 Minutes", "15"),
    "4": ("25 Minutes", "25"),
    "5": ("60 Minutes", "60"),
    "6": ("Daily", "1d"),
}

NSE_ARCHIVE_RE = re.compile(
    r"^ind_close_all_(\d{8})\.csv$", re.IGNORECASE
)
NSE_REQUIRED_HEADERS = {
    "index name", "index date", "open index value",
    "high index value", "low index value", "closing index value",
    "points change", "change(%)", "volume", "turnover (rs. cr.)",
    "p/e", "p/b", "div yield",
}


class QuitSession(Exception):
    pass


def ask(prompt, default=None):
    suffix = f" [{default}]" if default is not None else ""
    value = input(f"{prompt}{suffix}: ").strip()
    return value if value else (str(default) if default is not None else "")


def ask_date(label):
    while True:
        value = ask(label + " (YYYY-MM-DD, q to quit)")
        if value.lower() in {"q", "quit"}:
            raise QuitSession
        try:
            return datetime.strptime(value, "%Y-%m-%d").date().isoformat()
        except ValueError:
            print("Enter a valid date in YYYY-MM-DD format.")


def safe_filename(value):
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(value)).strip("_")


def get_master_frame():
    # load_master's first argument is retained for compatibility; the loader
    # returns the complete cached master regardless of exchange.
    master = dhan.load_master()
    if master is None or master.empty:
        raise RuntimeError("Dhan instrument master is empty.")
    return master


def stock_options(exchange):
    df = get_master_frame()
    required = {
        "SEM_EXM_EXCH_ID", "SEM_INSTRUMENT_NAME",
        "SEM_TRADING_SYMBOL", "SEM_SMST_SECURITY_ID",
    }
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
    rows["security_id"] = (
        rows["SEM_SMST_SECURITY_ID"].astype(str).str.replace(r"\.0$", "", regex=True)
    )
    if "SEM_CUSTOM_SYMBOL" in rows.columns:
        rows["name"] = rows["SEM_CUSTOM_SYMBOL"].fillna("").astype(str).str.strip()
    else:
        rows["name"] = ""
    rows.loc[rows["name"].isin(["", "nan", "None"]), "name"] = rows["symbol"]
    rows = rows[rows["symbol"].ne("") & ~rows["symbol"].str.lower().eq("nan")]
    rows = rows[rows["security_id"].ne("") & ~rows["security_id"].str.lower().eq("nan")]
    return rows.drop_duplicates("security_id").sort_values(["name", "symbol"])


def choose_stock(exchange):
    print(f"\nLoading {exchange} stocks from Dhan instrument master...")
    rows = stock_options(exchange)
    if rows.empty:
        raise RuntimeError(f"No equity instruments found for {exchange}.")

    while True:
        query = input(
            "\nSearch stock name/ticker (e.g. Reliance, TCS, HDFC) [q to quit]: "
        ).strip()
        if query.lower() in {"q", "quit"}:
            raise QuitSession
        if not query:
            continue

        matches = rows[
            rows["name"].str.contains(query, case=False, na=False, regex=False)
            | rows["symbol"].str.contains(query, case=False, na=False, regex=False)
        ].head(30)

        if matches.empty:
            print("No matching stock. Try another search.")
            continue

        print("\nMatching stocks:")
        for i, row in enumerate(matches.itertuples(), 1):
            print(f"  {i:2}. {row.name} ({row.symbol})")

        selected = ask("Select number, or Enter to search again")
        if not selected:
            continue
        if selected.isdigit() and 1 <= int(selected) <= len(matches):
            row = matches.iloc[int(selected) - 1]
            return {
                "ticker": row["symbol"],
                "name": row["name"],
                "provider_symbol": None,
                "dhan_security_id": str(row["security_id"]),
            }
        print("Invalid selection.")


def index_options():
    df = get_master_frame()

    required = {
        "SEM_SEGMENT",
        "SEM_SMST_SECURITY_ID",
        "SEM_CUSTOM_SYMBOL",
        "SEM_TRADING_SYMBOL",
        "SM_SYMBOL_NAME",
    }
    missing = required - set(df.columns)
    if missing:
        raise RuntimeError(
            "Dhan master missing columns: " + ", ".join(sorted(missing))
        )

    # Only actual index instruments. Excludes ETFs and other securities.
    rows = df[
        df["SEM_SEGMENT"].astype(str).str.strip().str.upper() == "I"
    ].copy()

    # Keep all three names separately.
    for col in (
        "SEM_CUSTOM_SYMBOL",
        "SEM_TRADING_SYMBOL",
        "SM_SYMBOL_NAME",
    ):
        rows[col] = rows[col].fillna("").astype(str).str.strip()

    rows["security_id"] = (
        rows["SEM_SMST_SECURITY_ID"]
        .astype(str)
        .str.replace(r"\.0$", "", regex=True)
        .str.strip()
    )

    # Human-readable name.
    rows["index_name"] = rows["SEM_CUSTOM_SYMBOL"]

    rows.loc[
        rows["index_name"].eq(""),
        "index_name"
    ] = rows["SEM_TRADING_SYMBOL"]

    rows.loc[
        rows["index_name"].eq(""),
        "index_name"
    ] = rows["SM_SYMBOL_NAME"]

    # Trading symbol used as the download ticker.
    rows["symbol"] = rows["SEM_TRADING_SYMBOL"]

    rows.loc[
        rows["symbol"].eq(""),
        "symbol"
    ] = rows["SM_SYMBOL_NAME"]

    # Combined aliases for searching.
    rows["search_names"] = (
        rows["SEM_CUSTOM_SYMBOL"] + " "
        + rows["SEM_TRADING_SYMBOL"] + " "
        + rows["SM_SYMBOL_NAME"]
    )

    rows = rows[
        rows["security_id"].ne("")
        & ~rows["security_id"].str.lower().isin(["nan", "none"])
        & rows["index_name"].ne("")
        & rows["symbol"].ne("")
    ]

    # One record per Dhan security ID.
    rows = rows.drop_duplicates("security_id")

    return rows.sort_values("index_name").reset_index(drop=True)


def choose_index():
    print("\nLoading index names from Dhan instrument master...")
    rows = index_options()
    if rows.empty:
        raise RuntimeError("No index instruments found in Dhan's instrument master.")

    while True:
        query = input("\nSearch index name (e.g. Nifty, Bank Nifty, Sensex) [q to quit]: ").strip()
        if query.lower() in {"q", "quit"}:
            raise QuitSession
        if not query:
            continue
        matches = rows[
            rows["index_name"].str.contains(query, case=False, na=False, regex=False)
        ].head(30)
        if matches.empty:
            print("No matching index.")
            continue

        print("\nMatching indices:")
        for i, row in enumerate(matches.itertuples(), 1):
            print(f"  {i:2}. {row.index_name}")

        selected = ask("Select number, or Enter to search again")
        if not selected:
            continue
        if selected.isdigit() and 1 <= int(selected) <= len(matches):
            row = matches.iloc[int(selected) - 1]
            return {
                "ticker": row["index_name"],
                "name": row["index_name"],
                "provider_symbol": None,
                "dhan_security_id": str(row["security_id"]),
            }
        print("Invalid selection.")


def commodity_options():
    df = get_master_frame()
    required = {
        "SEM_EXM_EXCH_ID", "SEM_SEGMENT", "SEM_SMST_SECURITY_ID",
        "SEM_TRADING_SYMBOL",
    }
    missing = required - set(df.columns)
    if missing:
        raise RuntimeError("Dhan master missing columns: " + ", ".join(sorted(missing)))

    rows = df[
        (df["SEM_EXM_EXCH_ID"].astype(str).str.upper() == "MCX")
        & (df["SEM_SEGMENT"].astype(str).str.upper() == "M")
    ].copy()

    # Dhan's master commonly identifies commodity futures as FUTCOM.
    if "SEM_INSTRUMENT_NAME" in rows.columns:
        fut = rows[
            rows["SEM_INSTRUMENT_NAME"].astype(str).str.upper().str.contains("FUTCOM", na=False)
        ]
        if not fut.empty:
            rows = fut

    rows["symbol"] = rows["SEM_TRADING_SYMBOL"].fillna("").astype(str).str.strip()
    name_col = "SEM_CUSTOM_SYMBOL" if "SEM_CUSTOM_SYMBOL" in rows.columns else "SEM_TRADING_SYMBOL"
    rows["name"] = rows[name_col].fillna("").astype(str).str.strip()
    rows["security_id"] = rows["SEM_SMST_SECURITY_ID"].astype(str).str.replace(r"\.0$", "", regex=True)

    expiry_col = next(
        (c for c in ("SEM_EXPIRY_DATE", "SEM_EXPIRY_DATE_STR", "SEM_EXPIRY") if c in rows.columns),
        None,
    )
    rows["expiry"] = rows[expiry_col].astype(str) if expiry_col else "Not provided"
    rows = rows[
        rows["symbol"].ne("")
        & rows["security_id"].ne("")
        & ~rows["security_id"].str.lower().eq("nan")
    ]
    return rows.drop_duplicates("security_id").sort_values(["name", "symbol"])


def choose_commodity():
    print("\nLoading MCX futures contracts from Dhan instrument master...")
    rows = commodity_options()
    if rows.empty:
        raise RuntimeError("No MCX commodity futures found in Dhan instrument master.")

    while True:
        query = input(
            "Search commodity/contract (e.g. GOLD, SILVER, CRUDEOIL) [q to quit]: "
        ).strip()
        if query.lower() in {"q", "quit"}:
            raise QuitSession
        if not query:
            continue

        matches = rows[
            rows["symbol"].str.contains(query, case=False, na=False, regex=False)
            | rows["name"].str.contains(query, case=False, na=False, regex=False)
        ].head(30)
        if matches.empty:
            print("No matching contract.")
            continue

        print("\nMatching MCX contracts:")
        for i, row in enumerate(matches.itertuples(), 1):
            print(f"  {i:2}. {row.name} | {row.symbol} | expiry {row.expiry}")

        selected = ask("Select number, or Enter to search again")
        if not selected:
            continue
        if selected.isdigit() and 1 <= int(selected) <= len(matches):
            row = matches.iloc[int(selected) - 1]
            return {
                "ticker": row["symbol"],
                "name": row["name"] or row["symbol"],
                "provider_symbol": row["security_id"],
                "dhan_security_id": str(row["security_id"]),
                "expiry": row["expiry"],
            }
        print("Invalid selection.")


def choose_timeframes(allow_daily=True):
    print("\nSelect timeframe:")
    for key, (label, _) in TIMEFRAMES.items():
        if allow_daily or key != "6":
            print(f"  {key}. {label}")
    print("  7. ALL AVAILABLE TIMEFRAMES" + (" (1-6)" if allow_daily else " (1-5)"))

    allowed = set(TIMEFRAMES) if allow_daily else set(TIMEFRAMES) - {"6"}
    while True:
        choice = input("Enter choice (q to quit): ").strip().lower()
        if choice in {"q", "quit"}:
            raise QuitSession
        if choice == "7":
            keys = list(TIMEFRAMES) if allow_daily else [k for k in TIMEFRAMES if k != "6"]
            return [TIMEFRAMES[k] for k in keys]
        if choice in allowed:
            return [TIMEFRAMES[choice]]
        print("Invalid timeframe choice.")


def make_candle_frame(df, interval, include_oi=False):
    if df is None or df.empty:
        raise RuntimeError("Dhan returned no candles for the selected date range.")

    # dhan_loader._frame() returns a naive Asia/Kolkata datetime column.
    if "datetime" in df.columns:
        dates = pd.to_datetime(df["datetime"])
        if interval == "1d":
            dates = dates.dt.strftime("%Y-%m-%d")
        else:
            dates = dates.dt.strftime("%Y-%m-%d %H:%M:%S")
    elif "date" in df.columns and interval == "1d":
        dates = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    elif "ts" in df.columns:
        parsed = pd.to_datetime(df["ts"])
        dates = parsed.dt.strftime(
            "%Y-%m-%d" if interval == "1d" else "%Y-%m-%d %H:%M:%S"
        )
    else:
        raise RuntimeError(
            "Dhan candle response has no datetime/date/ts column. "
            f"Columns received: {list(df.columns)}"
        )

    output = pd.DataFrame({
        "Date": dates,
        "Open": pd.to_numeric(df["open"], errors="coerce"),
        "High": pd.to_numeric(df["high"], errors="coerce"),
        "Low": pd.to_numeric(df["low"], errors="coerce"),
        "Close": pd.to_numeric(df["close"], errors="coerce"),
        "Volume": pd.to_numeric(
            df["volume"] if "volume" in df.columns else 0, errors="coerce"
        ).fillna(0).astype("int64"),
    })

    if include_oi and "open_interest" in df.columns:
        output["Open Interest"] = (
            pd.to_numeric(df["open_interest"], errors="coerce")
            .fillna(0).astype("int64")
        )

    output = output.dropna(subset=["Open", "High", "Low", "Close"])

    # Intraday only: drop midnight (daily-bar) rows and rows with stray seconds
    if interval != "1d":
        ts = pd.to_datetime(output["Date"])
        keep = (ts.dt.second == 0) & ~((ts.dt.hour == 0) & (ts.dt.minute == 0))
        dropped = int((~keep).sum())
        if dropped:
            print(f"Filtered out {dropped} invalid intraday rows (00:00 or non-zero seconds).")
        output = output[keep]

    return output.reset_index(drop=True)


def download_frame(kind, instrument, exchange, interval, start, end):
    dhan_id = instrument.get("dhan_security_id")

    if kind == "stock":
        if interval == "1d":
            df = dhan.fetch_daily(
                instrument["ticker"], start, end, exchange,
                security_id_value=dhan_id,
            )
        else:
            df = dhan.fetch_intraday(
                instrument["ticker"], interval, start, end, exchange,
                security_id_value=dhan_id,
            )
        job = {
            "kind": "stock", "ticker": instrument["ticker"], "exchange": exchange,
            "timeframe": interval, "provider_symbol": instrument.get("provider_symbol"),
            "instrument_name": instrument["name"],
            "dhan_security_id": dhan_id,
        }
        return make_candle_frame(df, interval), job

    if kind == "index":
        if dhan_id is None:
            raise ValueError(f"Missing Dhan security ID for index {instrument['ticker']}")
        if interval == "1d":
            df = dhan.fetch_index_daily(
                instrument["ticker"], start, end, security_id_value=dhan_id
            )
        else:
            df = dhan.fetch_index_intraday(
                instrument["ticker"], interval, start, end,
                security_id_value=dhan_id,
            )
        job = {
            "kind": "index", "ticker": instrument["ticker"], "exchange": "NSE",
            "timeframe": interval, "provider_symbol": instrument.get("provider_symbol"),
            "instrument_name": instrument["name"],
            "dhan_security_id": dhan_id,
        }
        return make_candle_frame(df, interval), job

    if kind == "commodity":
        # Commodity API still accepts the explicit Dhan ID as security_id_value.
        df = dhan.fetch_commodity(
            instrument["ticker"], dhan_id or instrument["provider_symbol"],
            interval, start, end,
        )
        job = {
            "kind": "commodity", "ticker": instrument["ticker"], "exchange": "MCX",
            "timeframe": interval, "provider_symbol": instrument.get("provider_symbol"),
            "instrument_name": instrument["name"],
            "dhan_security_id": dhan_id or instrument.get("provider_symbol"),
        }
        return make_candle_frame(df, interval, include_oi=True), job

    raise ValueError(f"Unknown instrument type: {kind}")


def save_csv(frame, exchange, ticker, timeframe, start, end):
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    filename = "_".join(
        safe_filename(x) for x in (exchange, ticker, timeframe, start, end)
    ) + ".csv"
    path = DOWNLOAD_DIR / filename
    frame.to_csv(path, index=False, quoting=csv.QUOTE_MINIMAL)
    return path


def frame_to_upload_job(frame, job_info):
    job = dict(job_info)
    job["columns"] = list(frame.columns)
    job["rows"] = frame.astype(object).where(pd.notna(frame), None).values.tolist()
    return job

def resolve_instrument_names(kind, exchange, raw_names):
    """Resolve comma-separated names/tickers against the Dhan master."""

    if kind == "stock":
        rows = stock_options(exchange)
        symbol_col, name_col = "symbol", "name"

    elif kind == "index":
        rows = index_options()
        symbol_col, name_col = "symbol", "index_name"

    elif kind == "commodity":
        rows = commodity_options()
        symbol_col, name_col = "symbol", "name"

    else:
        raise ValueError(f"Unknown instrument type: {kind}")

    def normalize(value):
        return re.sub(r"[^a-z0-9]", "", str(value).lower())

    instruments = []
    seen = set()

    for raw in raw_names:
        query = raw.strip()

        if not query:
            continue

        if kind == "index":
            # Search all three Dhan index identifiers.
            alias_columns = [
                "SEM_CUSTOM_SYMBOL",
                "SEM_TRADING_SYMBOL",
                "SM_SYMBOL_NAME",
            ]

            normalized_query = normalize(query)

            exact_mask = pd.Series(False, index=rows.index)

            for col in alias_columns:
                exact_mask |= rows[col].map(normalize).eq(normalized_query)

            exact = rows[exact_mask]

            if len(exact) == 1:
                match = exact.iloc[0]

            elif len(exact) > 1:
                unique = exact.drop_duplicates("security_id")

                if len(unique) == 1:
                    match = unique.iloc[0]
                else:
                    print(f"AMBIGUOUS: {query}")
                    for _, row in unique.iterrows():
                        print(
                            f"  {row['index_name']} | "
                            f"{row['symbol']} | "
                            f"Dhan ID: {row['security_id']}"
                        )
                    continue

            else:
                # Try partial matching against all three identifiers.
                partial_mask = pd.Series(False, index=rows.index)

                for col in alias_columns:
                    partial_mask |= rows[col].str.contains(
                        query,
                        case=False,
                        na=False,
                        regex=False,
                    )

                matches = rows[partial_mask].drop_duplicates("security_id")

                if matches.empty:
                    print(f"NOT FOUND: {query}")
                    continue

                if len(matches) > 1:
                    print(f"\nAMBIGUOUS: '{query}' matches multiple indices:")

                    for _, row in matches.head(20).iterrows():
                        print(
                            f"  {row['index_name']} | "
                            f"{row['symbol']} | "
                            f"Dhan ID: {row['security_id']}"
                        )

                    print("Enter an exact index name or ticker.")
                    continue

                match = matches.iloc[0]

            ticker = str(match["symbol"]).strip()
            name = str(match["index_name"]).strip()
            dhan_security_id = str(match["security_id"]).strip()
            provider_symbol = None

        else:
            exact = rows[
                rows[symbol_col].astype(str).str.casefold().eq(query.casefold())
                | rows[name_col].astype(str).str.casefold().eq(query.casefold())
            ]

            if len(exact) == 1:
                match = exact.iloc[0]

            else:
                matches = rows[
                    rows[symbol_col].astype(str).str.contains(
                        query, case=False, na=False, regex=False
                    )
                    | rows[name_col].astype(str).str.contains(
                        query, case=False, na=False, regex=False
                    )
                ]

                if matches.empty:
                    print(f"NOT FOUND: {query}")
                    continue

                if len(matches) > 1:
                    print(f"\nAMBIGUOUS: '{query}' matches multiple instruments:")

                    for _, row in matches.head(20).iterrows():
                        print(f"  {row[name_col]} ({row[symbol_col]})")

                    print("Enter the exact ticker/name instead.")
                    continue

                match = matches.iloc[0]

            ticker = str(match[symbol_col]).strip()
            dhan_security_id = str(match["security_id"]).split(".")[0]

            if kind == "stock":
                name = str(match[name_col]).strip() or ticker
                provider_symbol = None
            else:
                name = str(match[name_col]).strip() or ticker
                provider_symbol = dhan_security_id

        key = (ticker.casefold(), dhan_security_id)

        if key in seen:
            print(f"SKIPPED duplicate: {ticker}")
            continue

        item = {
            "ticker": ticker,
            "name": name,
            "provider_symbol": provider_symbol,
            "dhan_security_id": dhan_security_id,
        }

        if kind == "commodity" and "expiry" in match.index:
            item["expiry"] = str(match["expiry"])

        instruments.append(item)
        seen.add(key)

        print(
            f"Resolved: {name} ({ticker}) "
            f"[Dhan ID: {dhan_security_id}]"
        )

    return instruments


def choose_instrument_batch():
    print("=" * 68)
    print("             DHAN CANDLE DOWNLOADER + POSTGRESQL")
    print("=" * 68)
    print("Select instrument category:")
    print("  1. NSE Stocks")
    print("  2. BSE Stocks")
    print("  3. NSE Indices")
    print("  4. MCX Commodity Futures")
    print("  5. Update index statistics from daily_files CSVs")
    print("  q. Quit")

    choice = input("\nEnter choice: ").strip().lower()
    if choice in {"q", "quit"}:
        raise QuitSession
    if choice == "5":
        upload_nse_archives()
        return None
    if choice in {"1", "2"}:
        exchange = "NSE" if choice == "1" else "BSE"
        kind = "stock"
    elif choice == "3":
        exchange, kind = "NSE", "index"
    elif choice == "4":
        exchange, kind = "MCX", "commodity"
    else:
        print("Invalid choice.")
        return None

    print("\nEnter multiple instruments separated by commas.")
    if kind == "stock":
        print("Examples: RELIANCE, TCS, INFY")
    elif kind == "index":
        print("Examples: Nifty 50, Nifty Bank, Nifty IT")
    else:
        print("Examples: CRUDEOILM-19Jan2027-FUT, GOLD, SILVER")

    raw = input("Instruments (comma-separated, q to quit): ").strip()
    if raw.lower() in {"q", "quit"}:
        raise QuitSession
    if not raw:
        print("No instruments entered.")
        return None

    instruments = resolve_instrument_names(kind, exchange, raw.split(","))
    if not instruments:
        print("No valid instruments were resolved.")
        return None

    print(f"\nSelected {len(instruments)} instrument(s):")
    for number, item in enumerate(instruments, 1):
        print(f"  Instrument {number}: {item['name']} ({item['ticker']})")

    return kind, exchange, instruments


def add_instruments(kind, exchange, first):
    instruments = [first]
    while True:
        answer = input(
            "\nAdd another instrument from this category/exchange? [y/N]: "
        ).strip().lower()
        if answer not in {"y", "yes"}:
            return instruments

        if kind == "stock":
            item = choose_stock(exchange)
        elif kind == "index":
            item = choose_index()
        else:
            item = choose_commodity()

        key = (item["ticker"].upper(), item.get("dhan_security_id"))
        if any((x["ticker"].upper(), x.get("dhan_security_id")) == key for x in instruments):
            print("Instrument already selected.")
            continue
        instruments.append(item)
        print(f"Added {item['name']} ({item['ticker']}); total: {len(instruments)}")


def download_batch(kind, exchange, instruments):
    selected_timeframes = choose_timeframes(allow_daily=True)
    start, end = ask_date("Start date"), ask_date("End date")
    if end < start:
        print("End date must be on or after start date.")
        return

    jobs_total = len(instruments) * len(selected_timeframes)
    print("\nBatch details")
    print(f"Category   : {kind}")
    print(f"Exchange   : {exchange}")
    print(f"Instruments: {len(instruments)}")
    print(f"Timeframes : {len(selected_timeframes)}")
    print(f"Date range : {start} to {end}")
    for item in instruments:
        print(f"  - {item['name']} ({item['ticker']})")

    confirm = input(
        f"\nDownload and upload {jobs_total} job(s)? [y/N]: "
    ).strip().lower()
    if confirm not in {"y", "yes"}:
        print("Cancelled.")
        return

    succeeded, failed = [], []
    preview_frames = []
    total_candles = 0
    job_no = 0

    for item in instruments:
        print("\n" + "#" * 68)
        print(f"INSTRUMENT: {item['name']} ({item['ticker']})")
        print("#" * 68)

        for label, interval in selected_timeframes:
            job_no += 1
            print(f"\n[{job_no}/{jobs_total}] {item['ticker']} - {label}")
            try:
                frame, job_info = download_frame(
                    kind, item, exchange, interval, start, end
                )
                if frame.empty:
                    raise RuntimeError("No valid candles returned.")

                path = save_csv(
                    frame, exchange, item["ticker"], interval, start, end
                )
                print(f"Downloaded: {len(frame):,} candles")
                print(f"CSV: {path}")
                # Upload automatically; no per-timeframe confirmation/menu.
                result = db_server.upload_jobs([
                    frame_to_upload_job(frame, job_info)
                ])
                print(f"PostgreSQL: {result}")

                # Keep a frame copy for one optional preview after the whole batch.
                preview_frames.append((item["ticker"], label, frame.copy()))
                succeeded.append((item["ticker"], label, len(frame), str(path)))
                total_candles += len(frame)
            except Exception as exc:
                failed.append((item["ticker"], label, str(exc)))
                print(
                    f"ERROR {item['ticker']} / {label}: {exc}",
                    file=sys.stderr,
                )
                print("Continuing with the next timeframe/instrument.")

    # Ask once, only after all selected timeframes/instruments are complete.
    if preview_frames:
        print("\nAll selected timeframes have finished downloading and uploading.")
        show_preview = input(
            "Show top 5 and bottom 5 rows for each successful timeframe? [y/N]: "
        ).strip().lower()
        if show_preview in {"y", "yes"}:
            for ticker, label, preview_frame in preview_frames:
                print("\\n" + "=" * 68)
                print(f"PREVIEW: {ticker} - {label} ({len(preview_frame):,} candles)")
                print("=" * 68)
                print("\\nTop 5 rows:")
                print(preview_frame.head(5).to_string(index=False))
                print("\\nBottom 5 rows:")
                print(preview_frame.tail(5).to_string(index=False))

    print("\n" + "=" * 68)
    print("DOWNLOAD + UPLOAD SUMMARY")
    print("=" * 68)
    for ticker, label, count, path in succeeded:
        print(f"SUCCESS {ticker:18} {label:10} {count:>12,} rows | {path}")
    for ticker, label, error in failed:
        print(f"FAILED  {ticker:18} {label:10} {error}")
    print("-" * 68)
    print(f"Jobs attempted : {jobs_total:,}")
    print(f"Successful     : {len(succeeded):,}")
    print(f"Failed         : {len(failed):,}")
    print(f"Candles handled: {total_candles:,}")
    print(f"CSV directory  : {DOWNLOAD_DIR}")


def nse_archive_file_date(path):
    match = NSE_ARCHIVE_RE.fullmatch(path.name)
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%d%m%Y").date()
    except ValueError:
        return None


def parse_nse_archive(path):
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError("CSV header is missing.")
        headers = [h.strip() for h in reader.fieldnames]
        normalized = {re.sub(r"\s+", " ", h.lower()).strip() for h in headers}
        missing = NSE_REQUIRED_HEADERS - normalized
        if missing:
            raise ValueError("Missing NSE headers: " + ", ".join(sorted(missing)))
        rows = [
            {
                (key.strip() if key else key):
                (value.strip() if isinstance(value, str) else value)
                for key, value in row.items()
            }
            for row in reader
        ]
    if not rows:
        raise ValueError("CSV contains no data rows.")
    return headers, rows



# Historical NSE archive names -> current DB instrument names.
NSE_INDEX_ALIASES = {
    "CNX Auto": "Nifty Auto", "CNX Bank": "Nifty Bank",
    "CNX IT": "Nifty IT", "CNX FMCG": "Nifty FMCG",
    "CNX Pharma": "Nifty Pharma", "CNX Metal": "Nifty Metal",
    "CNX Realty": "Nifty Realty", "CNX Energy": "Nifty Energy",
    "CNX Infrastructure": "Nifty Infrastructure",
    "CNX Finance": "Nifty Financial Services",
    "CNX Midcap": "Nifty Midcap 100", "CNX 100": "Nifty 100",
    "CNX 200": "Nifty 200", "CNX Smallcap": "Nifty Smallcap 100",
    "CNX PSU Bank": "Nifty PSU Bank", "CNX PSE": "Nifty PSE",
    "CNX MNC": "Nifty MNC", "CNX Commodities": "Nifty Commodities",
    "CNX Consumption": "Nifty India Consumption",
    "CNX Dividend Opportunities": "Nifty Dividend Opportunities 50",
    "CNX High Beta": "Nifty High Beta 50",
    "CNX Low Volatility": "Nifty Low Volatility 50",
    "CNX Service Sector": "Nifty Services Sector",
    "S&P CNX Nifty": "Nifty 50",
}

def _norm_index_name(value):
    return re.sub(r"[^a-z0-9]", "", str(value or "").lower())

def _resolve_index_id(name, lookup):
    candidates = [name]
    if name in NSE_INDEX_ALIASES:
        candidates.append(NSE_INDEX_ALIASES[name])
    if name.upper().startswith("CNX "):
        candidates.append("Nifty " + name[4:].strip())
    if name.upper().startswith("S&P CNX "):
        tail = name[8:].strip()
        candidates.extend((tail, "Nifty " + tail))
    matches = set()
    for candidate in candidates:
        matches.update(lookup.get(_norm_index_name(candidate), set()))
    if len(matches) > 1:
        raise ValueError(f"Ambiguous instrument mapping for {name!r}: {sorted(matches)}")
    return next(iter(matches)) if matches else None

def upload_nse_archives():
    """Enrich existing indices_daily rows from local NSE archive CSVs.

    Only point_change/change/turnover_rs_cr/p_e/p_b/div_yield are updated.
    No candles are inserted and OHLCV/shares_traded are never modified.
    """
    if not DAILY_DIR.is_dir():
        print(f"NSE archive folder not found: {DAILY_DIR}")
        return
    files = sorted(
        (p for p in DAILY_DIR.glob("ind_close_all_*.csv") if nse_archive_file_date(p)),
        key=nse_archive_file_date,
    )
    if not files:
        print(f"No ind_close_all_DDMMYYYY.csv files found in {DAILY_DIR}")
        print("Run: python3 download_nse_index_csv.py --start YYYY-MM-DD --end YYYY-MM-DD")
        return

    print("\\n" + "=" * 68)
    print("       LOCAL NSE INDEX CSV -> POSTGRESQL STATISTICS UPDATE")
    print("=" * 68)
    print(f"Folder: {DAILY_DIR}")
    print(f"Files : {len(files):,}")
    print("Only six statistics are updated on existing indices_daily rows.")

    while True:
        start_text = input("\\nStart date YYYY-MM-DD (Enter = all, q = quit): ").strip()
        if start_text.lower() in {"q", "quit"}:
            raise QuitSession
        try:
            start = datetime.strptime(start_text, "%Y-%m-%d").date() if start_text else None
            break
        except ValueError:
            print("Invalid start date.")
    while True:
        end_text = input("End date YYYY-MM-DD (Enter = all, q = quit): ").strip()
        if end_text.lower() in {"q", "quit"}:
            raise QuitSession
        try:
            end = datetime.strptime(end_text, "%Y-%m-%d").date() if end_text else None
            break
        except ValueError:
            print("Invalid end date.")

    if start and end and end < start:
        print("End date must be on or after start date.")
        return
    selected = [p for p in files
                if (start is None or nse_archive_file_date(p) >= start)
                and (end is None or nse_archive_file_date(p) <= end)]
    if not selected:
        print("No archive files match the selected date range.")
        return
    print(f"Selected files: {len(selected):,}")
    print(f"Date range: {nse_archive_file_date(selected[0])} to {nse_archive_file_date(selected[-1])}")
    if input("Update existing PostgreSQL rows? [y/N]: ").strip().lower() not in {"y", "yes"}:
        print("Cancelled.")
        return

    conn = psycopg2.connect(**db_server.DB)
    totals = {"updated": 0, "unchanged_or_missing": 0, "unmatched": 0,
              "ambiguous": 0, "bad_date": 0, "failed_files": 0, "empty_stats": 0}
    unmatched = {}
    update_sql = """
        UPDATE indices_daily
        SET point_change = COALESCE(%s, point_change),
            change = COALESCE(%s, change),
            turnover_rs_cr = COALESCE(%s, turnover_rs_cr),
            p_e = COALESCE(%s, p_e),
            p_b = COALESCE(%s, p_b),
            div_yield = COALESCE(%s, div_yield)
        WHERE instrument_id = %s
          AND candle_time = ((%s::date + TIME '09:15:00') AT TIME ZONE 'Asia/Kolkata')
          AND (
            point_change IS DISTINCT FROM COALESCE(%s, point_change)
            OR change IS DISTINCT FROM COALESCE(%s, change)
            OR turnover_rs_cr IS DISTINCT FROM COALESCE(%s, turnover_rs_cr)
            OR p_e IS DISTINCT FROM COALESCE(%s, p_e)
            OR p_b IS DISTINCT FROM COALESCE(%s, p_b)
            OR div_yield IS DISTINCT FROM COALESCE(%s, div_yield)
          )
    """
    try:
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
                cur.execute("""
                    SELECT i.id, i.ticker, i.instrument_name
                    FROM instruments i
                    JOIN exchanges e ON e.id = i.exchange_id
                    JOIN indices ix ON ix.instrument_id = i.id
                    WHERE e.exchange_code = 'NSE'
                      AND i.instrument_type = 'INDEX'
                      AND i.is_active = TRUE
                """)
                records = cur.fetchall()
                lookup = {}
                for iid, ticker, name in records:
                    for value in (ticker, name):
                        key = _norm_index_name(value)
                        if key:
                            lookup.setdefault(key, set()).add(iid)
                if not records:
                    raise RuntimeError("No active NSE INDEX instruments found in PostgreSQL.")

        for file_no, path in enumerate(selected, 1):
            counts = {"updated": 0, "unchanged_or_missing": 0, "unmatched": 0,
                      "ambiguous": 0, "bad_date": 0, "empty_stats": 0}
            try:
                _, rows = parse_nse_archive(path)
                with conn:
                    with conn.cursor() as cur:
                        for row in rows:
                            name = row.get("Index Name", "").strip()
                            try:
                                instrument_id = _resolve_index_id(name, lookup)
                            except ValueError:
                                counts["ambiguous"] += 1
                                unmatched[name] = unmatched.get(name, 0) + 1
                                continue
                            if instrument_id is None:
                                counts["unmatched"] += 1
                                unmatched[name] = unmatched.get(name, 0) + 1
                                continue
                            try:
                                day = datetime.strptime(row["Index Date"].strip(), "%d-%m-%Y").date()
                            except (ValueError, KeyError):
                                counts["bad_date"] += 1
                                continue
                            raw_values = [row.get(k) for k in (
                                "Points Change", "Change(%)", "Turnover (Rs. Cr.)",
                                "P/E", "P/B", "Div Yield")]
                            values = []
                            for value in raw_values:
                                value = str(value or "").strip().replace(",", "")
                                values.append(None if value in {"", "-", "—", "NA", "N/A"} else float(value))
                            if all(v is None for v in values):
                                counts["empty_stats"] += 1
                                continue
                            params = tuple(values) + (instrument_id, day) + tuple(values)
                            cur.execute(update_sql, params)
                            counts["updated" if cur.rowcount else "unchanged_or_missing"] += 1
                for key, value in counts.items():
                    totals[key] += value
                print(f"[{file_no}/{len(selected)}] {path.name}: "
                      f"updated={counts['updated']:,}, "
                      f"missing/unchanged={counts['unchanged_or_missing']:,}, "
                      f"unmatched={counts['unmatched']:,}, "
                      f"ambiguous={counts['ambiguous']:,}")
            except Exception as exc:
                conn.rollback()
                totals["failed_files"] += 1
                print(f"[{file_no}/{len(selected)}] FAILED {path.name}: {exc}", file=sys.stderr)
    finally:
        conn.close()

    print("\\nNSE INDEX STATISTICS UPDATE SUMMARY")
    for key, value in totals.items():
        print(f"{key.replace('_', ' ').title():28}: {value:,}")
    if unmatched:
        print("\\nUnmatched archive names:")
        for name, count in sorted(unmatched.items()):
            print(f"  {name}: {count:,}")
    print("Completed. OHLCV and shares_traded were not modified.")


def main():
    while True:
        picked = choose_instrument_batch()
        if picked is None:
            continue

        kind, exchange, instruments = picked
        try:
            download_batch(kind, exchange, instruments)
        except QuitSession:
            raise
        except Exception as exc:
            print(f"\nERROR: {exc}", file=sys.stderr)

        print("\nWhat next?")
        print("  1. Download another batch")
        print("  0. Exit")
        choice = input("Enter choice: ").strip().lower()
        if choice != "1":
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
