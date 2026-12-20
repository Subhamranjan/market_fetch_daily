#!/usr/bin/env python3
"""
COMBINED MARKET DATA DOWNLOADER + POSTGRESQL

Supports:
    1. NSE Stocks
    2. BSE Stocks
    3. NSE Indices
    4. MCX Commodity Futures

Data providers:
    Stocks       : Dhan
    BSE Stocks   : Dhan
    Index Daily  : NSE historical API through server.py
    Index Intraday: Dhan
    Commodities  : Dhan

Requirements:
    dhan_loader.py
    server.py
    .env

Run:
    python3 terminal-download.py
"""

import csv
import io
import re
import sys
import time

from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

import dhan_loader as dhan
import server as db_server


# =========================================================
# CONFIGURATION
# =========================================================

BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / "downloads"

TIMEFRAMES = {
    "1": ("1 Minute", "1m"),
    "2": ("5 Minutes", "5m"),
    "3": ("15 Minutes", "15m"),
    "4": ("25 Minutes", "25m"),
    "5": ("60 Minutes", "60m"),
    "6": ("Daily", "1d"),
}

INDEX_COLUMNS = [
    "Date",
    "Open",
    "High",
    "Low",
    "Close",
    "Shares Traded",
    "Turnover (Rs Cr)",
    "P/E",
    "P/B",
    "Div Yield",
    "Point Change",
    "Change %",
]

INDEX_ALIASES = {
    "Date": [
        "date",
        "timestamp",
        "eod_date",
    ],
    "Open": [
        "open",
        "eod_open_index_val",
    ],
    "High": [
        "high",
        "eod_high_index_val",
    ],
    "Low": [
        "low",
        "eod_low_index_val",
    ],
    "Close": [
        "close",
        "closing index value",
        "eod_close_index_val",
    ],
    "Shares Traded": [
        "shares traded",
        "volume",
        "eod_volume",
        "eod_traded_qty",
    ],
    "Turnover (Rs Cr)": [
        "turnover (rs cr)",
        "turnover",
        "turnover_rs_cr",
        "eod_turnover",
    ],
    "P/E": [
        "p/e",
        "pe",
        "pe ratio",
    ],
    "P/B": [
        "p/b",
        "pb",
        "pb ratio",
    ],
    "Div Yield": [
        "div yield",
        "dividend yield",
        "div_yield",
    ],
    "Point Change": [
        "point change",
        "points change",
        "eod_point_change",
    ],
    "Change %": [
        "change %",
        "change percent",
        "change_percent",
        "eod_change_percent",
    ],
}


# =========================================================
# GENERAL EXCEPTIONS
# =========================================================

class QuitSession(Exception):
    pass


# =========================================================
# RETRY CONFIGURATION
# =========================================================

MAX_RETRIES = 5
RETRY_DELAY_SECONDS = 2
REQUEST_DELAY_SECONDS = 3


class NoCandlesReturned(RuntimeError):
    """The provider has no data for this instrument/date range."""


class NoValidNSEOhlc(RuntimeError):
    """An NSE yearly batch contains no complete, numeric OHLC rows."""


def retry_call(
    operation,
    description="data request",
    attempts=MAX_RETRIES,
    delay=RETRY_DELAY_SECONDS,
):
    """Retry a failed request, or a request that returns no usable data."""

    last_error = None

    for attempt in range(1, attempts + 1):
        try:
            result = operation()

            if result is None:
                raise RuntimeError("Provider returned None.")

            if isinstance(result, pd.DataFrame) and result.empty:
                raise RuntimeError("Provider returned an empty dataframe.")

            if isinstance(result, (list, tuple)) and len(result) == 0:
                raise RuntimeError("Provider returned no records.")

            return result

        except (NoCandlesReturned, NoValidNSEOhlc):
            # Empty ranges / batches without valid OHLC are not transient.
            # Skip immediately; the outer year loop continues.
            raise

        except Exception as error:
            last_error = error

            if attempt < attempts:
                wait = delay * attempt
                print(
                    f"\n{description} failed "
                    f"({attempt}/{attempts}): {error}"
                )
                print(f"Retrying in {wait} seconds...")
                time.sleep(wait)

    raise RuntimeError(
        f"{description} failed after {attempts} attempts: {last_error}"
    ) from last_error


# =========================================================
# INPUT HELPERS
# =========================================================

def ask(prompt, default=None):

    suffix = f" [{default}]" if default is not None else ""

    value = input(f"{prompt}{suffix}: ").strip()

    return value if value else (
        str(default) if default is not None else ""
    )


def ask_date(label):

    while True:

        value = ask(label + " (YYYY-MM-DD, q to quit)")

        if value.lower() in ("q", "quit"):
            raise QuitSession

        try:
            parsed = date.fromisoformat(value)

            if parsed > date.today():
                print("Future dates are not allowed.")
                continue

            return parsed.isoformat()

        except ValueError:
            print("Invalid date. Use YYYY-MM-DD.")


def safe_filename(value):

    return re.sub(
        r"[^A-Za-z0-9_.-]+",
        "_",
        str(value),
    ).strip("_")


def choose_timeframe(allow_daily=True):

    print("\nSelect timeframe:")

    for key, (label, _) in TIMEFRAMES.items():

        if allow_daily or key != "6":
            print(f"{key}. {label}")

    print(
        "7. ALL AVAILABLE TIMEFRAMES"
        if allow_daily
        else "7. ALL INTRADAY TIMEFRAMES"
    )

    allowed = (
        set(TIMEFRAMES)
        if allow_daily
        else set(TIMEFRAMES) - {"6"}
    )

    while True:

        choice = input(
            "\nEnter choice (q to quit): "
        ).strip().lower()

        if choice in ("q", "quit"):
            raise QuitSession

        if choice == "7":

            keys = (
                list(TIMEFRAMES)
                if allow_daily
                else [
                    key
                    for key in TIMEFRAMES
                    if key != "6"
                ]
            )

            return [
                TIMEFRAMES[key]
                for key in keys
            ]

        if choice in allowed:
            return [TIMEFRAMES[choice]]

        print("Invalid timeframe choice.")


# =========================================================
# Dhan INSTRUMENT MASTER
# =========================================================

def get_master_frame(exchange=None):

    if exchange in ("NSE", "BSE"):
        dhan.load_master(exchange)
    else:
        dhan.load_master("NSE")

    path = Path(dhan.MASTER_CACHE)

    if not path.exists():

        raise RuntimeError(
            f"Dhan instrument master not found: {path}"
        )

    return pd.read_csv(
        path,
        low_memory=False,
    )


# =========================================================
# STOCK SELECTION
# =========================================================

def stock_options(exchange):

    df = get_master_frame(exchange)

    required = {
        "SEM_EXM_EXCH_ID",
        "SEM_INSTRUMENT_NAME",
        "SEM_TRADING_SYMBOL",
        "SEM_SMST_SECURITY_ID",
    }

    missing = required - set(df.columns)

    if missing:

        raise RuntimeError(
            "Dhan master missing columns: "
            + ", ".join(sorted(missing))
        )

    rows = df[
        (
            df["SEM_EXM_EXCH_ID"]
            .astype(str)
            .str.upper() == exchange
        )
        &
        (
            df["SEM_INSTRUMENT_NAME"]
            .astype(str)
            .str.upper() == "EQUITY"
        )
    ].copy()

    if exchange == "NSE" and "SEM_SERIES" in rows.columns:

        rows = rows[
            rows["SEM_SERIES"]
            .astype(str)
            .str.upper() == "EQ"
        ]

    rows["symbol"] = (
        rows["SEM_TRADING_SYMBOL"]
        .astype(str)
        .str.strip()
        .str.upper()
    )

    name_col = (
        "SEM_CUSTOM_SYMBOL"
        if "SEM_CUSTOM_SYMBOL" in rows.columns
        else None
    )

    if name_col:

        rows["name"] = (
            rows[name_col]
            .fillna("")
            .astype(str)
            .str.strip()
        )

    else:
        rows["name"] = ""

    rows.loc[
        rows["name"].eq("")
        | rows["name"].str.lower().eq("nan"),
        "name",
    ] = rows["symbol"]

    rows = rows[
        rows["symbol"].ne("")
        & ~rows["symbol"].str.lower().eq("nan")
    ]

    return (
        rows
        .drop_duplicates("symbol")
        .sort_values(["name", "symbol"])
    )


def choose_stock(exchange):

    print(
        f"\nLoading {exchange} stocks from Dhan master..."
    )

    rows = stock_options(exchange)

    if rows.empty:
        raise RuntimeError(
            f"No equity instruments found for {exchange}."
        )

    while True:

        query = input(
            "\nSearch stock name or ticker "
            "(e.g. Reliance, TCS, HDFC) [q to quit]: "
        ).strip()

        if query.lower() in ("q", "quit"):
            raise QuitSession

        if not query:
            print("Enter a search term.")
            continue

        matches = rows[
            rows["name"].str.contains(
                query,
                case=False,
                na=False,
                regex=False,
            )
            |
            rows["symbol"].str.contains(
                query,
                case=False,
                na=False,
                regex=False,
            )
        ].head(30)

        if matches.empty:
            print("No matching stock.")
            continue

        print("\nMatching stocks:")

        for i, row in enumerate(
            matches.itertuples(),
            1,
        ):

            print(
                f"{i:3}. {row.name} ({row.symbol})"
            )

        selected = ask(
            "Select number, or press Enter to search again"
        )

        if not selected:
            continue

        if selected.isdigit():

            number = int(selected)

            if 1 <= number <= len(matches):

                row = matches.iloc[number - 1]

                return {
                    "ticker": row["symbol"],
                    "name": row["name"],
                    "provider_symbol": str(
                        row["SEM_SMST_SECURITY_ID"]
                    ).split(".")[0],
                }

        print("Invalid selection.")


# =========================================================
# INDEX SELECTION
# =========================================================

def index_options():

    df = get_master_frame()

    required = {
        "SEM_SEGMENT",
        "SEM_SMST_SECURITY_ID",
    }

    missing = required - set(df.columns)

    if missing:

        raise RuntimeError(
            "Dhan master missing columns: "
            + ", ".join(sorted(missing))
        )

    segment_values = (
        df["SEM_SEGMENT"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.upper()
    )
    rows = df[segment_values.isin({"I", "IDX_I", "INDEX", "IDX"})].copy()

    name_columns = [
        col
        for col in (
            "SEM_CUSTOM_SYMBOL",
            "SEM_TRADING_SYMBOL",
            "SM_SYMBOL_NAME",
        )
        if col in rows.columns
    ]

    if not name_columns:

        raise RuntimeError(
            "No index-name column found in Dhan master."
        )

    rows["index_name"] = ""

    for col in name_columns:

        values = (
            rows[col]
            .fillna("")
            .astype(str)
            .str.strip()
        )

        rows.loc[
            rows["index_name"].eq(""),
            "index_name",
        ] = values

    rows["security_id"] = (
        rows["SEM_SMST_SECURITY_ID"]
        .astype(str)
        .str.split(".")
        .str[0]
    )

    rows = rows[
        rows["index_name"].ne("")
        & ~rows["index_name"].str.lower().eq("nan")
        & rows["security_id"].ne("")
    ]

    return (
        rows
        .drop_duplicates("security_id")
        .sort_values("index_name")
    )


def choose_index():

    print(
        "\nLoading index names from Dhan instrument master..."
    )

    rows = index_options()

    if rows.empty:
        raise RuntimeError("No index instruments found.")

    while True:

        query = input(
            "\nSearch index "
            "(e.g. Nifty, Bank Nifty, Sensex) [q to quit]: "
        ).strip()

        if query.lower() in ("q", "quit"):
            raise QuitSession

        if not query:
            print("Enter an index name.")
            continue

        matches = rows[
            rows["index_name"].str.contains(
                query,
                case=False,
                na=False,
                regex=False,
            )
        ].head(30)

        if matches.empty:
            print("No matching index.")
            continue

        print("\nMatching indices:")

        for i, row in enumerate(
            matches.itertuples(),
            1,
        ):

            print(
                f"{i:3}. {row.index_name}"
            )

        selected = ask(
            "Select number, or press Enter to search again"
        )

        if not selected:
            continue

        if selected.isdigit():

            number = int(selected)

            if 1 <= number <= len(matches):

                row = matches.iloc[number - 1]

                return {
                    "ticker": row["index_name"],
                    "name": row["index_name"],
                    "provider_symbol": row["security_id"],
                }

        print("Invalid selection.")


# =========================================================
# COMMODITY SELECTION
# =========================================================

def choose_commodity():

    print(
        "\nLoading active MCX futures contracts from Dhan..."
    )

    contracts = dhan.load_commodity_contracts()

    if not contracts:
        raise RuntimeError(
            "No active MCX FUTCOM contracts found."
        )

    while True:

        query = input(
            "\nSearch commodity/contract "
            "(GOLD, SILVER, CRUDEOIL) [q to quit]: "
        ).strip()

        if query.lower() in ("q", "quit"):
            raise QuitSession

        if not query:
            print("Enter a search term.")
            continue

        matches = [
            contract
            for contract in contracts
            if query.upper() in contract["symbol"].upper()
            or query.upper() in contract["name"].upper()
        ][:30]

        if not matches:
            print("No matching contract.")
            continue

        print("\nMatching contracts:")

        for i, contract in enumerate(
            matches,
            1,
        ):

            print(
                f"{i:3}. {contract['name']} | "
                f"{contract['symbol']} | "
                f"Expiry {contract['expiry']}"
            )

        selected = ask(
            "Select number, or press Enter to search again"
        )

        if not selected:
            continue

        if selected.isdigit():

            number = int(selected)

            if 1 <= number <= len(matches):

                contract = matches[number - 1]

                return {
                    "ticker": contract["symbol"],
                    "name": contract["name"],
                    "provider_symbol": contract["security_id"],
                    "expiry": contract["expiry"],
                }

        print("Invalid selection.")


# =========================================================
# CANDLE DATAFRAME
# =========================================================

def make_candle_frame(
    df,
    interval,
    include_oi=False,
):

    if df is None or df.empty:

        raise NoCandlesReturned(
            "Dhan returned no candles for the selected "
            "instrument/date range."
        )

    if "datetime" in df.columns:
        date_col = "datetime"

    elif "ts" in df.columns:
        date_col = "ts"

    elif "date" in df.columns:
        date_col = "date"

    else:

        raise RuntimeError(
            f"No datetime column found. "
            f"Available columns: {list(df.columns)}"
        )

    timestamps = pd.to_datetime(
        df[date_col]
    )

    if interval == "1d":

        dates = timestamps.dt.strftime(
            "%Y-%m-%d"
        )

    else:

        dates = timestamps.dt.strftime(
            "%Y-%m-%d %H:%M:%S"
        )

    output = pd.DataFrame({
        "Date": dates,
        "Open": pd.to_numeric(
            df["open"],
            errors="coerce",
        ),
        "High": pd.to_numeric(
            df["high"],
            errors="coerce",
        ),
        "Low": pd.to_numeric(
            df["low"],
            errors="coerce",
        ),
        "Close": pd.to_numeric(
            df["close"],
            errors="coerce",
        ),
        "Volume": pd.to_numeric(
            df["volume"],
            errors="coerce",
        ).fillna(0).astype("int64"),
    })

    if include_oi and "open_interest" in df.columns:

        output["Open Interest"] = pd.to_numeric(
            df["open_interest"],
            errors="coerce",
        ).fillna(0).astype("int64")

    output = output.dropna(
        subset=[
            "Open",
            "High",
            "Low",
            "Close",
        ]
    )

    return output.reset_index(drop=True)


# =========================================================
# NSE INDEX HELPERS
# =========================================================

def normalize_header(value):

    return (
        str(value or "")
        .strip()
        .lower()
        .replace("_", " ")
    )


def get_index_value(row, column):

    aliases = [
        normalize_header(value)
        for value in INDEX_ALIASES[column]
    ]

    for key, value in row.items():

        if normalize_header(key) in aliases:
            return value if value is not None else ""

    return ""


def valid_nse_ohlc_rows(rows):
    """Keep only NSE rows with a valid date and complete numeric OHLC."""
    valid = []
    rejected = 0

    for row in rows:
        parsed_date = parse_index_date(row.get("Date", ""))
        values = []
        try:
            for column in ("Open", "High", "Low", "Close"):
                raw = str(row.get(column, "")).strip().replace(",", "")
                if not raw:
                    raise ValueError(f"{column} is blank")
                number = float(raw)
                if not pd.notna(number) or number <= 0:
                    raise ValueError(f"{column} is not a valid positive number")
                values.append(number)
        except (TypeError, ValueError):
            rejected += 1
            continue

        if not parsed_date:
            rejected += 1
            continue

        # Keep source fields, but normalize OHLC to numeric values so that
        # PostgreSQL validation never receives blank/non-numeric OHLC cells.
        clean = dict(row)
        for column, number in zip(("Open", "High", "Low", "Close"), values):
            clean[column] = number
        valid.append(clean)

    return valid, rejected


def parse_nse_csv(content):

    if isinstance(content, bytes):

        content = content.decode(
            "utf-8-sig"
        )

    if not isinstance(content, str):

        raise TypeError(
            "Expected CSV text from server.history_csv(), "
            f"received {type(content).__name__}"
        )

    content = content.strip()

    if not content:
        return []

    reader = csv.DictReader(
        io.StringIO(content)
    )

    if not reader.fieldnames:
        return []

    result = []

    for row in reader:

        item = {
            column: get_index_value(row, column)
            for column in INDEX_COLUMNS
        }

        if item["Date"]:
            result.append(item)

    return result


def parse_index_date(value):

    value = str(value or "").strip()

    formats = [
        "%d-%m-%Y",
        "%d/%m/%Y",
        "%Y-%m-%d",
        "%d-%b-%Y",
        "%d-%B-%Y",
        "%d-%b",
    ]

    for fmt in formats:

        try:

            parsed = datetime.strptime(
                value,
                fmt,
            )

            if fmt == "%d-%b":
                return parsed.replace(
                    year=date.today().year
                ).date()

            return parsed.date()

        except ValueError:
            continue

    return None


def sort_index_rows(rows):

    return sorted(
        rows,
        key=lambda row: (
            parse_index_date(row["Date"]) or date.min
        ),
    )


def date_batches(start_date, end_date):

    current = start_date

    while current <= end_date:

        next_year = date(
            current.year + 1,
            1,
            1,
        )

        batch_end = min(
            end_date,
            next_year - timedelta(days=1),
        )

        yield current, batch_end

        current = batch_end + timedelta(days=1)


# =========================================================
# PROGRESS BAR
# =========================================================

def print_progress(
    current,
    total,
    label,
):

    if total <= 0:
        return

    percentage = int(
        current / total * 100
    )

    width = 40

    filled = int(
        width * current / total
    )

    bar = (
        "#" * filled
        + "-" * (width - filled)
    )

    print(
        f"\r[{bar}] "
        f"{percentage:3d}% "
        f"{current}/{total} "
        f"{label}",
        end="",
        flush=True,
    )


# =========================================================
# NSE DAILY INDEX DOWNLOAD
# =========================================================

def download_nse_index_history(
    index,
    start_date,
    end_date,
):

    batches = list(
        date_batches(
            start_date,
            end_date,
        )
    )

    all_rows = []
    all_warnings = []

    failed_batches = 0

    print("\n" + "=" * 75)
    print("NSE DAILY INDEX HISTORY")
    print("=" * 75)

    print(f"Index       : {index}")
    print(f"Start date  : {start_date}")
    print(f"End date    : {end_date}")
    print(f"Total batch : {len(batches)}")
    print()

    for number, (
        batch_start,
        batch_end,
    ) in enumerate(batches, 1):

        label = (
            f"{batch_start} to {batch_end}"
        )

        try:

            # Use existing server.py implementation.
            # It accepts DD-MM-YYYY dates.
            def fetch_nse_batch():
                response = db_server.history_csv(
                    index,
                    batch_start.strftime("%d-%m-%Y"),
                    batch_end.strftime("%d-%m-%Y"),
                )

                if isinstance(response, tuple):
                    csv_text = response[0]
                    warning = (
                        response[1]
                        if len(response) > 1
                        else None
                    )
                else:
                    csv_text = response
                    warning = None

                rows = parse_nse_csv(csv_text)
                valid_rows, rejected_rows = valid_nse_ohlc_rows(rows)

                if not valid_rows:
                    raise NoValidNSEOhlc(
                        f"No rows with complete valid OHLC data "
                        f"({len(rows)} source rows; {rejected_rows} rejected)."
                    )

                return valid_rows, warning, rejected_rows

            try:
                rows, warning, rejected_rows = retry_call(
                    fetch_nse_batch,
                    description=f"NSE {index} batch {label}",
                )
            except NoValidNSEOhlc:
                raise

            if warning:
                all_warnings.append(str(warning))

            if rejected_rows:
                print(
                    f"\n{label}: ignored {rejected_rows:,} rows "
                    "with missing/invalid OHLC or date."
                )

            all_rows.extend(rows)
            print(
                f"\n{label}: retained {len(rows):,} valid OHLC rows."
            )

        except NoValidNSEOhlc as error:
            failed_batches += 1
            print(f"\nBatch skipped: {label}")
            print(f"Reason: {error}")

        except Exception as error:

            failed_batches += 1

            print(
                f"\nBatch failed: {label}"
            )

            print(
                f"Error: {error}"
            )

        print_progress(
            number,
            len(batches),
            label,
        )

    print("\n")

    # Deduplicate by parsed trading date.
    unique_rows = {}

    for row in all_rows:

        parsed = parse_index_date(
            row["Date"]
        )

        if parsed:
            unique_rows[parsed] = row

    result = sort_index_rows(
        list(unique_rows.values())
    )

    successful = (
        len(batches) - failed_batches
    )

    print("\nNSE download summary:")

    print(
        f"Successful batches : {successful}/{len(batches)}"
    )

    print(
        f"Failed batches     : {failed_batches}"
    )

    print(
        f"Total records      : {len(result)}"
    )

    if failed_batches == len(batches):

        raise RuntimeError(
            "No NSE index batch returned valid OHLC rows; nothing was uploaded."
        )

    return (
        result,
        all_warnings,
        failed_batches,
    )


# =========================================================
# DOWNLOAD DATA FROM DHAN
# =========================================================

def _download_dhan_frame_range(
    kind,
    instrument,
    exchange,
    interval,
    start,
    end,
    skip_existing=None,
):

    if kind == "stock":

        if interval == "1d":

            df = dhan.fetch_daily(
                instrument["ticker"],
                start,
                end,
                exchange,
                skip_existing=skip_existing,
            )

        else:

            df = dhan.fetch_intraday(
                instrument["ticker"],
                interval.replace("m", ""),
                start,
                end,
                exchange,
                skip_existing=skip_existing,
            )

        frame = make_candle_frame(
            df,
            interval,
        )

        job_info = {
            "kind": "stock",
            "ticker": instrument["ticker"],
            "exchange": exchange,
            "timeframe": interval,
            "provider_symbol": instrument["provider_symbol"],
            "instrument_name": instrument["name"],
        }

        return frame, job_info

    if kind == "index":

        if interval == "1d":

            raise RuntimeError(
                "Daily index history must use the NSE historical API."
            )

        df = dhan.fetch_index_intraday(
            instrument["ticker"],
            interval.replace("m", ""),
            start,
            end,
            skip_existing=skip_existing,
        )

        frame = make_candle_frame(
            df,
            interval,
        )

        job_info = {
            "kind": "index",
            "ticker": instrument["ticker"],
            "exchange": "NSE",
            "timeframe": interval,
            "provider_symbol": instrument["provider_symbol"],
            "instrument_name": instrument["name"],
        }

        return frame, job_info

    if kind == "commodity":

        df = dhan.fetch_commodity(
            instrument["ticker"],
            instrument["provider_symbol"],
            start,
            end,
            interval,
            skip_existing=skip_existing,
        )

        frame = make_candle_frame(
            df,
            interval,
            include_oi=True,
        )

        job_info = {
            "kind": "commodity",
            "ticker": instrument["ticker"],
            "exchange": "MCX",
            "timeframe": interval,
            "provider_symbol": instrument["provider_symbol"],
            "instrument_name": instrument["name"],
        }

        return frame, job_info

    raise ValueError(
        "Unknown instrument type."
    )


def download_dhan_frame(
    kind,
    instrument,
    exchange,
    interval,
    start,
    end,
):
    """Check PostgreSQL before each Dhan date chunk and download missing chunks.

    Existing chunks are skipped; missing chunks are requested independently.
    Valid downloaded chunks are retained even if another chunk has no data
    or fails.
    """
    start_date = date.fromisoformat(start)
    end_date = date.fromisoformat(end)

    if end_date < start_date:
        raise ValueError("End date cannot be earlier than start date.")

    job_info = {
        "kind": kind,
        "ticker": instrument["ticker"],
        "exchange": "MCX" if kind == "commodity" else exchange,
        "timeframe": interval,
        "provider_symbol": instrument["provider_symbol"],
        "instrument_name": instrument["name"],
    }

    all_frames = []
    database_skipped_years = []
    no_data_years = []
    failed_years = []
    total_years = end_date.year - start_date.year + 1

    for year_number, year in enumerate(
        range(start_date.year, end_date.year + 1), 1
    ):
        year_start = max(start_date, date(year, 1, 1))
        year_end = min(end_date, date(year, 12, 31))
        year_label = f"{year_start} to {year_end}"

        print(
            f"\n[{year_number}/{total_years}] "
            f"{instrument['ticker']} {interval}: {year_label}"
        )

        # The Dhan loader calls this before EACH smaller API chunk.
        skipped_chunks = []

        def skip_chunk_if_in_database(chunk_start, chunk_end):
            existing_count = db_server.count_existing_candles(
                ticker=instrument["ticker"],
                exchange=job_info["exchange"],
                timeframe=interval,
                kind=kind,
                start_date=chunk_start.isoformat(),
                end_date=chunk_end.isoformat(),
            )
            if existing_count > 0:
                skipped_chunks.append((chunk_start, chunk_end, existing_count))
                return True
            return False

        request_attempt = 0

        while True:
            request_attempt += 1

            try:
                frame, current_job_info = _download_dhan_frame_range(
                    kind,
                    instrument,
                    exchange,
                    interval,
                    year_start.isoformat(),
                    year_end.isoformat(),
                    skip_existing=skip_chunk_if_in_database,
                )

                required_ohlc = ["Open", "High", "Low", "Close"]
                missing_columns = [
                    column for column in required_ohlc
                    if column not in frame.columns
                ]
                if missing_columns:
                    raise RuntimeError(
                        f"Response missing OHLC columns: {missing_columns}"
                    )

                frame = frame.dropna(subset=required_ohlc)

                if frame.empty:
                    if skipped_chunks:
                        print(
                            f"Year {year}: no new candles requested; "
                            f"{len(skipped_chunks)} chunk(s) already existed in PostgreSQL."
                        )
                        database_skipped_years.append(year)
                        break
                    raise NoCandlesReturned(
                        "Dhan returned no candles for the selected "
                        "instrument/date range."
                    )

                if skipped_chunks:
                    print(
                        f"Year {year}: skipped {len(skipped_chunks)} existing "
                        "database chunk(s); downloaded remaining chunk(s)."
                    )
                all_frames.append(frame)
                job_info = current_job_info
                print(f"Year {year}: loaded {len(frame):,} candles.")
                break

            except NoCandlesReturned as error:
                no_data_years.append(year)
                print(
                    f"Year {year}: no candles returned; "
                    "moving directly to the next year without retries.\n"
                    f"Reason: {error}"
                )
                break

            except Exception as error:
                if request_attempt >= MAX_RETRIES:
                    failed_years.append(year)
                    print(
                        f"Year {year}: failed after {MAX_RETRIES} attempts; "
                        "moving to the next year.\n"
                        f"Reason: {error}"
                    )
                    break

                wait = RETRY_DELAY_SECONDS * request_attempt
                print(
                    f"Dhan {instrument['ticker']} {interval} {year} "
                    f"failed ({request_attempt}/{MAX_RETRIES}): {error}"
                )
                print(f"Retrying in {wait} seconds...")
                time.sleep(wait)

    job_info["database_skipped_years"] = database_skipped_years
    job_info["no_data_years"] = no_data_years
    job_info["failed_years"] = failed_years

    print(f"\nDatabase-skipped years: {database_skipped_years or 'None'}")
    print(f"No-data years         : {no_data_years or 'None'}")
    print(f"Failed years          : {failed_years or 'None'}")

    if not all_frames:
        if database_skipped_years:
            print(
                "No new candles to upload. Existing database years were "
                "skipped and no additional valid Dhan data was returned."
            )
            return pd.DataFrame(
                columns=["Date", "Open", "High", "Low", "Close", "Volume"]
            ), job_info

        raise RuntimeError(
            f"No valid OHLC data found for {instrument['ticker']} "
            f"({start} to {end}) across any requested year."
        )

    combined = pd.concat(all_frames, ignore_index=True)
    combined = combined.drop_duplicates(subset=["Date"], keep="last")
    combined = combined.sort_values("Date").reset_index(drop=True)

    return combined, job_info


# =========================================================
# DOWNLOAD DAILY INDEX FROM NSE
# =========================================================

def download_daily_index(
    instrument,
    start,
    end,
):

    start_date = date.fromisoformat(start)
    end_date = date.fromisoformat(end)

    rows, warnings, failed = download_nse_index_history(
        instrument["ticker"],
        start_date,
        end_date,
    )

    if not rows:

        raise RuntimeError(
            "NSE returned no daily index records."
        )

    frame = pd.DataFrame(
        rows,
        columns=INDEX_COLUMNS,
    )

    job_info = {
        "kind": "index",
        "ticker": instrument["ticker"],
        "exchange": "NSE",
        "timeframe": "1d",
        "provider_symbol": instrument["provider_symbol"],
        "instrument_name": instrument["name"],
    }

    return frame, job_info, warnings, failed


# =========================================================
# CSV EXPORT
# =========================================================

def save_csv(
    frame,
    exchange,
    ticker,
    timeframe,
    start,
    end,
):

    DOWNLOAD_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    filename = "_".join(
        map(
            safe_filename,
            [
                exchange,
                ticker,
                timeframe,
                start,
                end,
            ],
        )
    ) + ".csv"

    path = DOWNLOAD_DIR / filename

    frame.to_csv(
        path,
        index=False,
        quoting=csv.QUOTE_MINIMAL,
    )

    return path


# =========================================================
# POSTGRESQL UPLOAD
# =========================================================

def frame_to_upload_job(
    frame,
    job_info,
):

    columns = list(
        frame.columns
    )

    rows = (
        frame
        .where(pd.notna(frame), None)
        .values
        .tolist()
    )

    job = dict(job_info)

    job["columns"] = columns
    job["rows"] = rows

    return job


def upload_to_database(
    frame,
    job_info,
):

    job = frame_to_upload_job(
        frame,
        job_info,
    )

    return db_server.upload_jobs(
        [job]
    )


# =========================================================
# INDEX VALIDATION
# =========================================================

def display_index_warnings(
    rows,
    download_warnings=None,
):

    print("\n" + "=" * 75)
    print("INDEX VALUATION DATA VALIDATION")
    print("=" * 75)

    if not rows:

        print("No records available.")
        return

    total = len(rows)

    for column in (
        "P/E",
        "P/B",
        "Div Yield",
    ):

        missing = sum(
            1
            for row in rows
            if not str(row.get(column, "")).strip()
        )

        available = total - missing

        percentage = (
            missing / total * 100
        )

        print(
            f"{column:15} "
            f"Available: {available:8,} | "
            f"Missing: {missing:8,} | "
            f"Missing %: {percentage:7.2f}%"
        )

    if download_warnings:

        print("\nNSE download warnings:")

        for warning in dict.fromkeys(
            download_warnings
        ):

            print(f"- {warning}")


# =========================================================
# INDEX TABLE DISPLAY
# =========================================================

def display_index_table(rows):

    if not rows:

        print("\nNo index records found.")
        return

    print("\n" + "=" * 75)
    print("INDEX HISTORICAL DATA")
    print("=" * 75)

    widths = {}

    for column in INDEX_COLUMNS:

        widths[column] = max(
            len(column),
            max(
                len(
                    str(row.get(column, "") or "-")
                )
                for row in rows
            ),
        )

    header = " | ".join(
        column.ljust(widths[column])
        for column in INDEX_COLUMNS
    )

    separator = "-+-".join(
        "-" * widths[column]
        for column in INDEX_COLUMNS
    )

    print(header)
    print(separator)

    preview_rows = rows[:5]

    if len(rows) > 10:
        preview_rows += [None]
        preview_rows += rows[-5:]
    elif len(rows) > 5:
        preview_rows += rows[5:]

    for row in preview_rows:

        if row is None:
            print(" ... (middle records omitted) ...")
            continue

        print(
            " | ".join(
                str(
                    row.get(column, "") or "-"
                ).ljust(widths[column])
                for column in INDEX_COLUMNS
            )
        )

    print(separator)

    print(
        f"Total records: {len(rows):,} "
        f"(showing first 5 and last 5)"
    )


# =========================================================
# DATA DISPLAY
# =========================================================

def display_frame(frame):

    if frame.empty:

        print("No candles available.")
        return

    if len(frame) <= 10:
        print("\nCandles (10 or fewer; showing all):")
        print(frame.to_string(index=False))
    else:
        print("\nFirst 5 candles:")
        print(frame.head(5).to_string(index=False))
        print("\n... middle candles omitted ...")
        print("\nLast 5 candles:")
        print(frame.tail(5).to_string(index=False))

    print(
        f"\nTotal candles: {len(frame):,} "
        f"(showing first 5 and last 5)"
    )


# =========================================================
# INSTRUMENT MENU
# =========================================================

def pick_instrument():

    print("\n" + "=" * 65)
    print("           MARKET DATA DOWNLOADER + POSTGRESQL")
    print("=" * 65)

    print("\nSelect instrument:")

    print("  1. NSE Stock")
    print("  2. BSE Stock")
    print("  3. NSE Index")
    print("  4. MCX Commodity Futures")
    print("  q. Quit")

    choice = input(
        "\nEnter choice: "
    ).strip().lower()

    if choice == "1":

        return (
            "stock",
            "NSE",
            choose_stock("NSE"),
        )

    if choice == "2":

        return (
            "stock",
            "BSE",
            choose_stock("BSE"),
        )

    if choice == "3":

        return (
            "index",
            "NSE",
            choose_index(),
        )

    if choice == "4":

        return (
            "commodity",
            "MCX",
            choose_commodity(),
        )

    if choice in ("q", "quit"):
        raise QuitSession

    print("Invalid selection.")

    return None


# =========================================================
# MULTIPLE INSTRUMENTS
# =========================================================

def add_instruments(
    kind,
    exchange,
    first_instrument,
):

    instruments = [
        first_instrument
    ]

    while True:

        answer = input(
            "\nAdd another instrument from the same "
            "category/exchange? [y/N]: "
        ).strip().lower()

        if answer not in ("y", "yes"):
            return instruments

        if kind == "stock":

            instrument = choose_stock(
                exchange
            )

        elif kind == "index":

            instrument = choose_index()

        else:

            instrument = choose_commodity()

        key = (
            instrument["ticker"].upper(),
            instrument["provider_symbol"],
        )

        existing = {
            (
                item["ticker"].upper(),
                item["provider_symbol"],
            )
            for item in instruments
        }

        if key in existing:

            print(
                "Instrument already selected."
            )

            continue

        instruments.append(
            instrument
        )

        print(
            f"Added {instrument['name']} "
            f"({instrument['ticker']})."
        )

        print(
            f"Total selected: {len(instruments)}"
        )


# =========================================================
# DOWNLOAD SESSION
# =========================================================

def download_once(
    kind,
    exchange,
    instruments,
):

    selected_timeframes = choose_timeframe(
        allow_daily=True
    )

    start = ask_date(
        "Enter start date"
    )

    end = ask_date(
        "Enter end date"
    )

    if end < start:

        print(
            "End date must be on or after start date."
        )

        return

    print("\n" + "=" * 65)
    print("DOWNLOAD CONFIGURATION")
    print("=" * 65)

    print(
        f"Instrument type : {kind}"
    )

    print(
        f"Exchange        : {exchange}"
    )

    print(
        f"Date range      : {start} to {end}"
    )

    print(
        f"Instruments     : {len(instruments)}"
    )

    print(
        f"Timeframes      : {len(selected_timeframes)}"
    )

    print("\nSelected instruments:")

    for instrument in instruments:

        print(
            f"  - {instrument['name']} "
            f"({instrument['ticker']})"
        )

    total_jobs = (
        len(instruments)
        * len(selected_timeframes)
    )

    confirm = input(
        f"\nDownload and upload {total_jobs} "
        "instrument/timeframe job(s) to PostgreSQL? [y/N]: "
    ).strip().lower()

    if confirm not in ("y", "yes"):

        print("Operation cancelled.")

        return

    successful = []
    failed = []

    total_candles = 0
    job_number = 0

    for instrument_number, instrument in enumerate(
        instruments,
        1,
    ):

        print("\n" + "#" * 70)

        print(
            f"INSTRUMENT [{instrument_number}/{len(instruments)}]"
        )

        print(
            f"{instrument['name']} ({instrument['ticker']})"
        )

        print("#" * 70)

        for label, interval in selected_timeframes:

            job_number += 1

            print("\n" + "=" * 70)

            print(
                f"[{job_number}/{total_jobs}] "
                f"{instrument['ticker']} - {label}"
            )

            print("=" * 70)

            try:

                index_warnings = []
                index_failed = 0

                if kind == "index" and interval == "1d":

                    frame, job_info, index_warnings, index_failed = (
                        download_daily_index(
                            instrument,
                            start,
                            end,
                        )
                    )

                else:

                    frame, job_info = download_dhan_frame(
                        kind,
                        instrument,
                        exchange,
                        interval,
                        start,
                        end,
                    )

                if frame.empty:
                    if job_info.get("database_skipped_years"):
                        print(
                            "\nNo new data downloaded. Existing years "
                            "were already present in PostgreSQL; upload skipped."
                        )
                        successful.append({
                            "ticker": instrument["ticker"],
                            "timeframe": label,
                            "count": 0,
                            "csv": "",
                            "failed_batches": index_failed,
                            "database_skipped_years": len(
                                job_info["database_skipped_years"]
                            ),
                        })
                        continue

                    raise RuntimeError("No data returned.")

                csv_path = save_csv(
                    frame,
                    exchange,
                    instrument["ticker"],
                    interval,
                    start,
                    end,
                )

                print(
                    f"\nDownloaded : {len(frame):,} candles"
                )

                print(
                    f"CSV saved  : {csv_path}"
                )

                if kind == "index" and interval == "1d":

                    display_index_warnings(
                        frame.to_dict("records"),
                        index_warnings,
                    )

                    display_index_table(
                        frame.to_dict("records")
                    )

                else:

                    display_frame(
                        frame
                    )

                print(
                    "\nUploading to PostgreSQL..."
                )

                result = upload_to_database(
                    frame,
                    job_info,
                )

                print(result)

                successful.append({
                    "ticker": instrument["ticker"],
                    "timeframe": label,
                    "count": len(frame),
                    "csv": str(csv_path),
                    "failed_batches": index_failed,
                })

                total_candles += len(frame)

            except Exception as error:

                failed.append({
                    "ticker": instrument["ticker"],
                    "timeframe": label,
                    "error": str(error),
                })

                print(
                    f"\nERROR: {instrument['ticker']} "
                    f"/ {label}: {error}",
                    file=sys.stderr,
                )

                print(
                    "Continuing with next job..."
                )

    # -----------------------------------------------------
    # FINAL SUMMARY
    # -----------------------------------------------------

    print("\n" + "=" * 75)
    print("MULTI-INSTRUMENT DOWNLOAD SUMMARY")
    print("=" * 75)

    for item in successful:

        print(
            f"SUCCESS  "
            f"{item['ticker']:20} "
            f"{item['timeframe']:12} "
            f"{item['count']:12,} candles"
        )

        if item.get("database_skipped_years"):
            print(
                f"         PostgreSQL-existing years skipped: "
                f"{item['database_skipped_years']}"
            )

        if item["failed_batches"]:

            print(
                f"         NSE failed batches: "
                f"{item['failed_batches']}"
            )

    for item in failed:

        print(
            f"FAILED   "
            f"{item['ticker']:20} "
            f"{item['timeframe']:12} "
            f"{item['error']}"
        )

    print("-" * 75)

    print(
        f"Instruments selected : {len(instruments)}"
    )

    print(
        f"Successful jobs      : {len(successful)}"
    )

    print(
        f"Failed jobs          : {len(failed)}"
    )

    print(
        f"Total candles        : {total_candles:,}"
    )

    print(
        f"CSV directory        : {DOWNLOAD_DIR}"
    )


# =========================================================
# MAIN
# =========================================================

def main():

    while True:

        picked = pick_instrument()

        if picked is None:
            continue

        kind, exchange, first_instrument = picked

        instruments = add_instruments(
            kind,
            exchange,
            first_instrument,
        )

        try:

            download_once(
                kind,
                exchange,
                instruments,
            )

        except QuitSession:
            raise

        except Exception as error:

            print(
                f"\nERROR: {error}",
                file=sys.stderr,
            )

        print("\nWhat next?")

        print("  1. Download another batch")
        print("  0. Exit")

        choice = input(
            "Enter choice: "
        ).strip().lower()

        if choice != "1":
            raise QuitSession


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    try:

        main()

    except QuitSession:

        print("\nBye.")

    except KeyboardInterrupt:

        print("\nCancelled by user.")

        sys.exit(130)

    except Exception as error:

        print(
            f"\nERROR: {error}",
            file=sys.stderr,
        )

        sys.exit(1)
