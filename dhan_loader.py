"""
dhan_loader.py - NSE / BSE price data from the Dhan Data API.

Used in two ways:
  1) Imported by server.py for history_csv() and today_csv().
  2) Run directly to store daily candles in market.db (SQLite).

Setup:
    pip install requests pandas python-dotenv

Set DHAN_CLIENT_ID and DHAN_ACCESS_TOKEN in a .env file beside this script.
Do not share your access token or upload a populated .env file to GitHub.

CLI:
    python dhan_loader.py RELIANCE TCS INFY
    python dhan_loader.py --file symbols.txt
    python dhan_loader.py RELIANCE --start 2020-01-01
    python dhan_loader.py RELIANCE TCS --exchange BSE
"""

import argparse
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

DHAN_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "").strip()
DHAN_ACCESS_TOKEN = os.getenv("DHAN_ACCESS_TOKEN", "").strip()

DB_PATH = str(BASE_DIR / "market.db")
MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"
MASTER_CACHE = str(BASE_DIR / "dhan_master.csv")
HIST_URL = "https://api.dhan.co/v2/charts/historical"
INTRA_URL = "https://api.dhan.co/v2/charts/intraday"

IST = timezone(timedelta(hours=5, minutes=30))
DEFAULT_START = "2015-01-01"
INTRADAY_INTERVALS = {"1", "5", "15", "25", "60"}
DAILY_INTERVALS = {"1d", "d", "daily"}
EXCHANGES = ("NSE", "BSE")

# Dhan chart timestamps are Unix seconds. The API's timestamps are converted
# to IST below. Leave this at zero unless Dhan's response is known to require
# a timestamp correction.
EPOCH_OFFSET = 0
PAUSE = 0.3

_master = None
_index_master = None
_commodity_contracts = None
_commodity_contracts_loaded_at = 0


class DhanError(Exception):
    """An error communicating with Dhan or interpreting its response."""


# ---------------------------------------------------------------------------
# Authentication and instrument lookup
# ---------------------------------------------------------------------------

def headers():
    """Build authenticated Dhan API headers."""
    cid = (DHAN_CLIENT_ID or os.getenv("DHAN_CLIENT_ID", "")).strip()
    token = (DHAN_ACCESS_TOKEN or os.getenv("DHAN_ACCESS_TOKEN", "")).strip()

    if not cid or not token:
        raise DhanError(
            "Set DHAN_CLIENT_ID and DHAN_ACCESS_TOKEN in the .env file "
            "beside dhan_loader.py."
        )

    return {
        "access-token": token,
        "client-id": cid,
        "Content-Type": "application/json",
    }


def clean_exchange(exchange="NSE"):
    ex = str(exchange or "NSE").strip().upper()
    if ex not in EXCHANGES:
        raise DhanError("Exchange must be NSE or BSE.")
    return ex


def clean_symbol(symbol):
    sym = str(symbol).strip().upper()
    for suffix in (".NS", ".BO"):
        if sym.endswith(suffix):
            sym = sym[:-len(suffix)]
    return sym


def load_master(exchange="NSE"):
    """
    Return {TRADING_SYMBOL: SECURITY_ID} for NSE or BSE equities.
    The instrument master CSV is cached for 24 hours.
    """
    global _master

    ex = clean_exchange(exchange)

    if _master is None:
        stale = (
            not os.path.exists(MASTER_CACHE)
            or time.time() - os.path.getmtime(MASTER_CACHE) > 86400
        )

        if stale:
            response = requests.get(MASTER_URL, timeout=120)
            response.raise_for_status()
            with open(MASTER_CACHE, "wb") as file:
                file.write(response.content)

        df = pd.read_csv(MASTER_CACHE, low_memory=False)

        required = {
            "SEM_EXM_EXCH_ID",
            "SEM_SMST_SECURITY_ID",
            "SEM_TRADING_SYMBOL",
            "SEM_INSTRUMENT_NAME",
        }
        missing = required - set(df.columns)

        if missing:
            raise DhanError(
                "Unexpected Dhan instrument file columns. Missing: "
                + ", ".join(sorted(missing))
            )

        _master = {}

        for exchange_name in EXCHANGES:
            equity = df[
                (df["SEM_EXM_EXCH_ID"] == exchange_name)
                & (df["SEM_INSTRUMENT_NAME"] == "EQUITY")
            ]

            # NSE equities normally use the EQ series.
            if exchange_name == "NSE" and "SEM_SERIES" in equity.columns:
                equity = equity[equity["SEM_SERIES"] == "EQ"]

            equity = equity.assign(
                sym=equity["SEM_TRADING_SYMBOL"].astype(str).str.upper()
            ).drop_duplicates("sym")

            _master[exchange_name] = dict(
                zip(
                    equity["sym"],
                    equity["SEM_SMST_SECURITY_ID"].astype(int).astype(str),
                )
            )

    return _master[ex]


def security_id(symbol, exchange="NSE"):
    ex = clean_exchange(exchange)
    sym = clean_symbol(symbol)
    sid = load_master(ex).get(sym)

    if not sid:
        raise DhanError(
            f"{sym} was not found in Dhan's {ex} equity instrument list."
        )

    return sid


def load_commodity_contracts(force_refresh=False):
    """
    Load active MCX commodity futures (FUTCOM) from Dhan's instrument master.
    Returns rows with security_id, symbol, name, expiry and lot_size.
    """
    global _commodity_contracts, _commodity_contracts_loaded_at

    if (
        _commodity_contracts is not None
        and not force_refresh
        and time.time() - _commodity_contracts_loaded_at < 3600
    ):
        return _commodity_contracts

    stale = (
        not os.path.exists(MASTER_CACHE)
        or time.time() - os.path.getmtime(MASTER_CACHE) > 86400
    )
    if stale:
        response = requests.get(MASTER_URL, timeout=120)
        response.raise_for_status()
        with open(MASTER_CACHE, "wb") as file:
            file.write(response.content)

    df = pd.read_csv(MASTER_CACHE, low_memory=False)
    required = {
        "SEM_EXM_EXCH_ID", "SEM_SMST_SECURITY_ID",
        "SEM_TRADING_SYMBOL", "SEM_INSTRUMENT_NAME", "SEM_EXPIRY_DATE"
    }
    missing = required - set(df.columns)
    if missing:
        raise DhanError(
            "Dhan instrument master is missing columns: "
            + ", ".join(sorted(missing))
        )

    rows = df[
        (df["SEM_EXM_EXCH_ID"].astype(str).str.upper() == "MCX")
        & (df["SEM_INSTRUMENT_NAME"].astype(str).str.upper() == "FUTCOM")
    ].copy()

    if rows.empty:
        raise DhanError(
            "No MCX FUTCOM contracts found in Dhan's instrument master."
        )

    rows["_expiry"] = pd.to_datetime(
        rows["SEM_EXPIRY_DATE"], errors="coerce"
    ).dt.date
    today = datetime.now(IST).date()
    rows = rows[rows["_expiry"].notna() & (rows["_expiry"] >= today)]

    contracts = []
    for _, row in rows.iterrows():
        symbol = str(row.get("SEM_TRADING_SYMBOL") or "").strip().upper()
        if not symbol or symbol.lower() == "nan":
            continue

        sid = str(row["SEM_SMST_SECURITY_ID"]).split(".")[0].strip()
        custom = str(row.get("SEM_CUSTOM_SYMBOL") or "").strip()
        if custom.lower() == "nan":
            custom = ""
        expiry = row.get("_expiry")
        lot = row.get("SEM_LOT_UNITS")
        try:
            lot = float(lot) if pd.notna(lot) else None
        except (TypeError, ValueError):
            lot = None

        contracts.append({
            "security_id": sid,
            "symbol": symbol,
            "name": custom or symbol,
            "expiry": expiry.isoformat() if expiry else "",
            "lot_size": lot,
        })

    # Deduplicate on security ID and keep nearest expiry first.
    unique = {}
    for contract in contracts:
        unique[contract["security_id"]] = contract

    _commodity_contracts = sorted(
        unique.values(),
        key=lambda x: (x["symbol"], x["expiry"])
    )
    _commodity_contracts_loaded_at = time.time()
    return _commodity_contracts


def search_commodity_contracts(query=""):
    """Return active MCX futures, optionally filtered by symbol or name."""
    q = str(query or "").strip().upper()
    contracts = load_commodity_contracts()
    if not q:
        return contracts
    return [
        item for item in contracts
        if q in item["symbol"] or q in item["name"].upper()
    ]


def fetch_commodity(symbol, security_id_value, start, end, interval="1d"):
    """
    Fetch MCX FUTCOM candles for one active contract.
    Intraday requests are chunked to stay within Dhan's 90-day request window.
    """
    interval = str(interval).strip().lower().rstrip("m")
    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt = datetime.strptime(end, "%Y-%m-%d")
    if end_dt < start_dt:
        raise DhanError("End date must be on or after start date.")

    if interval in DAILY_INTERVALS:
        data = _post(HIST_URL, {
            "securityId": str(security_id_value),
            "exchangeSegment": "MCX_COMM",
            "instrument": "FUTCOM",
            "expiryCode": 0,
            "oi": True,
            "fromDate": start,
            "toDate": (end_dt + timedelta(days=1)).strftime("%Y-%m-%d"),
        })
        df = _frame(data)
        if df.empty:
            return df
        df = df[
            (df["ts"].dt.strftime("%Y-%m-%d") >= start)
            & (df["ts"].dt.strftime("%Y-%m-%d") <= end)
        ]
    else:
        if interval not in INTRADAY_INTERVALS:
            raise DhanError(
                "Commodity interval must be 1d, 1, 5, 15, 25 or 60 minutes."
            )
        frames = []
        current = start_dt
        while current <= end_dt:
            chunk_end = min(current + timedelta(days=85), end_dt)
            data = _post(INTRA_URL, {
                "securityId": str(security_id_value),
                "exchangeSegment": "MCX_COMM",
                "instrument": "FUTCOM",
                "interval": interval,
                "oi": True,
                "fromDate": current.strftime("%Y-%m-%d") + " 09:00:00",
                "toDate": chunk_end.strftime("%Y-%m-%d") + " 23:59:00",
            })
            frames.append(_frame(data))
            current = chunk_end + timedelta(days=1)
            if current <= end_dt:
                time.sleep(PAUSE)
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")
    return (
        df.dropna(subset=["ts"])
        .drop_duplicates("ts")
        .sort_values("ts")
        .reset_index(drop=True)
    )


def commodity_history_csv(symbol, security_id_value, start, end, interval="1d"):
    """CSV output for MCX commodity history."""
    df = fetch_commodity(symbol, security_id_value, start, end, interval)
    if df.empty:
        raise DhanError(
            f"No MCX candles returned for {symbol} between {start} and {end}. "
            "Check that the contract is active and the selected dates are supported."
        )

    output = pd.DataFrame({
        "Date": df["ts"].dt.strftime("%Y-%m-%d" if interval in DAILY_INTERVALS else "%Y-%m-%d %H:%M:%S"),
        "Open": df["open"],
        "High": df["high"],
        "Low": df["low"],
        "Close": df["close"],
        "Volume": df["volume"].fillna(0).astype("int64"),
    })
    if "open_interest" in df.columns:
        output["Open Interest"] = df["open_interest"].fillna(0).astype("int64")
    return output.to_csv(index=False)


def _index_key(value):
    """Normalize index names for matching."""
    return "".join(
        ch for ch in str(value or "").upper()
        if ch.isalnum()
    )


def index_security_id(index):
    """
    Resolve an index name to its Dhan security ID.

    Uses the Dhan instrument master index segment (I).
    """
    global _index_master

    if _index_master is None:
        # Ensure the instrument master has been downloaded and cached.
        load_master("NSE")

        df = pd.read_csv(MASTER_CACHE, low_memory=False)

        required = {
            "SEM_EXM_EXCH_ID",
            "SEM_SEGMENT",
            "SEM_SMST_SECURITY_ID",
        }

        missing = required - set(df.columns)
        if missing:
            raise DhanError(
                "Dhan instrument master is missing columns: "
                + ", ".join(sorted(missing))
            )

        # Dhan uses segment I for indices.
        indexes = df[
            df["SEM_SEGMENT"].astype(str).str.upper() == "I"
        ].copy()

        if indexes.empty:
            raise DhanError(
                "No index instruments were found in Dhan's instrument master."
            )

        _index_master = {}

        name_columns = [
            "SEM_TRADING_SYMBOL",
            "SEM_CUSTOM_SYMBOL",
            "SM_SYMBOL_NAME",
        ]

        for _, row in indexes.iterrows():
            sid = str(row["SEM_SMST_SECURITY_ID"]).split(".")[0]

            for col in name_columns:
                if col in indexes.columns:
                    key = _index_key(row.get(col))
                    if key:
                        _index_master.setdefault(key, sid)

    requested = _index_key(index)

    # Common alternative names.
    aliases = {
        "NIFTY": "NIFTY50",
        "NIFTY50": "NIFTY50",
        "BANKNIFTY": "NIFTYBANK",
        "NIFTYBANK": "NIFTYBANK",
        "BANKNIFTYINDEX": "NIFTYBANK",
        "SENSEX": "SENSEX",
    }

    requested = aliases.get(requested, requested)

    sid = _index_master.get(requested)

    if not sid:
        raise DhanError(
            f"Index '{index}' was not found in Dhan's index instrument list. "
            "Check its name in the Dhan instrument master."
        )

    return sid


def fetch_index_intraday(index, interval, start, end):
    """
    Fetch intraday candles for an index using Dhan.

    Supported intervals: 1, 5, 15, 25, 60 minutes.
    start/end: YYYY-MM-DD.
    """
    interval = str(interval).strip().lower().rstrip("m")

    if interval not in INTRADAY_INTERVALS:
        raise DhanError(
            "Index intraday interval must be 1, 5, 15, 25 or 60 minutes."
        )

    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt = datetime.strptime(end, "%Y-%m-%d")

    if end_dt < start_dt:
        raise DhanError("End date must be on or after start date.")

    sid = index_security_id(index)

    current = start_dt
    frames = []

    while current <= end_dt:
        # Dhan intraday requests should be limited to 90 days.
        chunk_end = min(current + timedelta(days=85), end_dt)

        body = {
            "securityId": sid,
            "exchangeSegment": "IDX_I",
            "instrument": "INDEX",
            "interval": interval,
            "oi": False,
            "fromDate": current.strftime("%Y-%m-%d") + " 09:15:00",
            "toDate": chunk_end.strftime("%Y-%m-%d") + " 15:30:00",
        }

        data = _post(INTRA_URL, body)
        frames.append(_frame(data))

        current = chunk_end + timedelta(days=1)

        if current <= end_dt:
            time.sleep(PAUSE)

    if not frames:
        return pd.DataFrame(
            columns=["open", "high", "low", "close", "volume", "ts"]
        )

    df = pd.concat(frames, ignore_index=True)

    if df.empty:
        return df

    # Ensure timestamps remain datetime after concatenating API chunks.
    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")
    df = df.dropna(subset=["ts"])

    return (
        df.drop_duplicates("ts")
        .sort_values("ts")
        .reset_index(drop=True)
    )


def index_history_csv(index, start, end, interval):
    """
    CSV for intraday index data.

    start/end accept either DD-MM-YYYY or YYYY-MM-DD.
    """
    def convert_date(value):
        value = str(value).strip()

        for fmt in ("%d-%m-%Y", "%Y-%m-%d"):
            try:
                return datetime.strptime(value, fmt).strftime("%Y-%m-%d")
            except ValueError:
                pass

        raise DhanError(f"Invalid date: {value}")

    start_iso = convert_date(start)
    end_iso = convert_date(end)

    df = fetch_index_intraday(
        index,
        interval,
        start_iso,
        end_iso,
    )

    if df.empty:
        raise DhanError(
            f"No {interval}-minute candles returned for {index} "
            f"between {start_iso} and {end_iso}."
        )

    output = pd.DataFrame({
        "Date": df["ts"].dt.strftime("%Y-%m-%d %H:%M:%S"),
        "Open": df["open"],
        "High": df["high"],
        "Low": df["low"],
        "Close": df["close"],
        "Volume": df["volume"].astype("int64"),
    })

    return output.to_csv(index=False)
# ---------------------------------------------------------------------------
# Dhan API helpers
# ---------------------------------------------------------------------------

def _post(url, body):
    """POST to Dhan with a small retry for HTTP 429 rate limits."""
    request_headers = headers()

    for attempt in range(3):
        response = requests.post(
            url,
            json=body,
            headers=request_headers,
            timeout=60,
        )

        if response.status_code == 429:
            time.sleep(1.5 * (attempt + 1))
            continue

        if response.status_code != 200:
            raise DhanError(
                f"Dhan HTTP {response.status_code}: {response.text[:500]}"
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise DhanError("Dhan returned a response that was not valid JSON.") from exc

        if not isinstance(payload, dict):
            raise DhanError(f"Unexpected Dhan response: {str(payload)[:300]}")

        if payload.get("status") == "failure":
            raise DhanError(
                str(payload.get("remarks") or payload.get("message") or payload)[:500]
            )

        return payload

    raise DhanError("Rate limited by Dhan (HTTP 429). Wait and try again.")


def _frame(data):
    """Convert Dhan's OHLCV response into a DataFrame with naive IST timestamps."""
    if not isinstance(data, dict) or "timestamp" not in data:
        raise DhanError(f"Unexpected Dhan candle response: {str(data)[:300]}")

    columns = ("open", "high", "low", "close", "volume", "timestamp")

    missing = [key for key in columns if key not in data]
    if missing:
        raise DhanError(
            "Dhan candle response is missing fields: " + ", ".join(missing)
        )

    lengths = {len(data[key]) for key in columns}
    if len(lengths) != 1:
        raise DhanError("Dhan returned candle arrays with different lengths.")

    df = pd.DataFrame({key: data[key] for key in columns})

    # Dhan may include open interest for futures when oi=True.
    if "open_interest" in data and len(data["open_interest"]) == len(df):
        df["open_interest"] = pd.to_numeric(data["open_interest"], errors="coerce")

    if df.empty:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume", "ts"])

    numeric_ts = pd.to_numeric(df["timestamp"], errors="coerce")
    if numeric_ts.isna().any():
        raise DhanError("Dhan returned an invalid candle timestamp.")

    df["ts"] = (
        pd.to_datetime(numeric_ts.astype("int64") + EPOCH_OFFSET, unit="s")
        + pd.Timedelta(hours=5, minutes=30)
    )

    for column in ("open", "high", "low", "close", "volume"):
        df[column] = pd.to_numeric(df[column], errors="coerce")

    df = df.dropna(subset=["open", "high", "low", "close", "volume", "ts"])
    return df.drop(columns="timestamp")


# ---------------------------------------------------------------------------
# Historical and intraday data
# ---------------------------------------------------------------------------

def fetch_daily(symbol, start, end, exchange="NSE"):
    """Fetch daily candles. start/end are YYYY-MM-DD and both inclusive."""
    ex = clean_exchange(exchange)

    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt = datetime.strptime(end, "%Y-%m-%d")

    if end_dt < start_dt:
        raise DhanError("End date must be on or after start date.")

    to_exclusive = (end_dt + timedelta(days=1)).strftime("%Y-%m-%d")

    data = _post(
        HIST_URL,
        {
            "securityId": security_id(symbol, ex),
            "exchangeSegment": f"{ex}_EQ",
            "instrument": "EQUITY",
            "expiryCode": 0,
            "oi": False,
            "fromDate": start,
            "toDate": to_exclusive,
        },
    )

    df = _frame(data)

    if df.empty:
        df["date"] = pd.Series(dtype="object")
        return df

    df["date"] = df["ts"].dt.strftime("%Y-%m-%d")
    return df[
        (df["date"] >= start) & (df["date"] <= end)
    ].reset_index(drop=True)


def fetch_intraday(symbol, interval, start, end, exchange="NSE"):
    """
    Fetch intraday candles for interval 1, 5, 15, 25 or 60 minutes.
    Dhan permits a limited date range per request, so requests are chunked.
    """
    ex = clean_exchange(exchange)
    interval = str(interval).strip()

    if interval not in INTRADAY_INTERVALS:
        raise DhanError(
            "Intraday interval must be 1, 5, 15, 25 or 60 minutes."
        )

    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt = datetime.strptime(end, "%Y-%m-%d")

    if end_dt < start_dt:
        raise DhanError("End date must be on or after start date.")

    sid = security_id(symbol, ex)
    current = start_dt
    frames = []

    while current <= end_dt:
        chunk_end = min(current + timedelta(days=85), end_dt)

        data = _post(
            INTRA_URL,
            {
                "securityId": sid,
                "exchangeSegment": f"{ex}_EQ",
                "instrument": "EQUITY",
                "interval": interval,
                "oi": False,
                "fromDate": current.strftime("%Y-%m-%d") + " 09:15:00",
                "toDate": chunk_end.strftime("%Y-%m-%d") + " 15:30:00",
            },
        )

        frames.append(_frame(data))
        current = chunk_end + timedelta(days=1)

        if current <= end_dt:
            time.sleep(PAUSE)

    if not frames:
        return pd.DataFrame(
            columns=["open", "high", "low", "close", "volume", "ts"]
        )
 
    df = pd.concat(frames, ignore_index=True)

    if df.empty:
        return df
    
    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")
    df = df.dropna(subset=["ts"])

    return (
        df.drop_duplicates("ts")
        .sort_values("ts")
        .reset_index(drop=True)
    )


# ---------------------------------------------------------------------------
# Today's candles
# ---------------------------------------------------------------------------

def today_candle(symbol, exchange="NSE"):
    """Return one daily OHLCV candle built from today's 1-minute candles."""
    today = datetime.now(IST).strftime("%Y-%m-%d")

    df = fetch_intraday(symbol, "1", today, today, exchange)

    if not df.empty:
        df = df[df["ts"].dt.strftime("%Y-%m-%d") == today]

    if df.empty:
        raise DhanError(
            "No intraday candles for today. The market may be closed, "
            "today may be a holiday, or trading may not have started."
        )

    df = df.sort_values("ts")

    return {
        "date": today,
        "open": float(df["open"].iloc[0]),
        "high": float(df["high"].max()),
        "low": float(df["low"].min()),
        "close": float(df["close"].iloc[-1]),
        "volume": int(df["volume"].sum()),
    }


def _today_intraday_frame(symbol, interval, exchange="NSE"):
    """Return today's candles for a selected intraday interval."""
    interval = str(interval).strip()

    if interval not in INTRADAY_INTERVALS:
        raise DhanError(
            "Unsupported interval. Choose 1d, 1, 5, 15, 25 or 60."
        )

    today = datetime.now(IST).strftime("%Y-%m-%d")
    df = fetch_intraday(symbol, interval, today, today, exchange)

    if not df.empty:
        df = df[df["ts"].dt.strftime("%Y-%m-%d") == today]

    if df.empty:
        raise DhanError(
            "No intraday candles for today. The market may be closed, "
            "today may be a holiday, or trading may not have started."
        )

    return df.sort_values("ts").reset_index(drop=True)


# ---------------------------------------------------------------------------
# CSV functions used by server.py
# ---------------------------------------------------------------------------

def history_csv(symbol, start, end, interval="1d", exchange="NSE"):
    """
    CSV text for /stock-history.

    Output columns:
        Date,Open,High,Low,Close,Volume
    """
    interval = str(interval).strip()

    if interval in DAILY_INTERVALS:
        df = fetch_daily(symbol, start, end, exchange)

        if df.empty:
            raise DhanError("No daily data returned for that date range.")

        stamp = df["date"].map(
            lambda value: datetime.strptime(value, "%Y-%m-%d").strftime("%d-%m-%Y")
        )

    else:
        normalized_interval = interval.rstrip("m")

        if normalized_interval not in INTRADAY_INTERVALS:
            raise DhanError(
                "Unsupported interval. Choose 1d, 1, 5, 15, 25 or 60."
            )

        df = fetch_intraday(
            symbol,
            normalized_interval,
            start,
            end,
            exchange,
        )

        if df.empty:
            raise DhanError("No intraday data returned for that date range.")

        stamp = df["ts"].dt.strftime("%Y-%m-%d %H:%M:%S")

    output = pd.DataFrame(
        {
            "Date": stamp,
            "Open": df["open"],
            "High": df["high"],
            "Low": df["low"],
            "Close": df["close"],
            "Volume": df["volume"].astype("int64"),
        }
    )

    return output.to_csv(index=False)


def today_csv(symbol, exchange="NSE", interval="1d"):
    """
    CSV text for /stock-today.

    interval='1d' returns one daily candle.
    interval='1', '5', '15', '25' or '60' returns today's intraday candles.
    """
    interval = str(interval).strip()

    if interval in DAILY_INTERVALS:
        candle = today_candle(symbol, exchange)
        day = datetime.strptime(
            candle["date"], "%Y-%m-%d"
        ).strftime("%d-%m-%Y")

        return (
            "Date,Open,High,Low,Close,Volume\n"
            f"{day},{candle['open']},{candle['high']},"
            f"{candle['low']},{candle['close']},{candle['volume']}\n"
        )

    df = _today_intraday_frame(symbol, interval, exchange)

    output = pd.DataFrame(
        {
            "Date": df["ts"].dt.strftime("%Y-%m-%d %H:%M:%S"),
            "Open": df["open"],
            "High": df["high"],
            "Low": df["low"],
            "Close": df["close"],
            "Volume": df["volume"].astype("int64"),
        }
    )

    return output.to_csv(index=False)


# ---------------------------------------------------------------------------
# Optional CLI: store daily candles in SQLite
# ---------------------------------------------------------------------------

def init_db():
    con = sqlite3.connect(DB_PATH)

    con.execute(
        """
        CREATE TABLE IF NOT EXISTS stocks (
            symbol TEXT PRIMARY KEY,
            security_id TEXT
        )
        """
    )

    con.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_prices (
            symbol TEXT,
            date TEXT,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            volume INTEGER,
            PRIMARY KEY (symbol, date)
        )
        """
    )

    return con


def main():
    parser = argparse.ArgumentParser(
        description="Download NSE/BSE daily stock candles using Dhan."
    )
    parser.add_argument(
        "symbols",
        nargs="*",
        help="Stock symbols, e.g. RELIANCE TCS",
    )
    parser.add_argument(
        "--file",
        help="Text file containing one stock symbol per line.",
    )
    parser.add_argument(
        "--start",
        default=DEFAULT_START,
        help="First date for new symbols (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--exchange",
        default="NSE",
        choices=EXCHANGES,
        help="NSE (default) or BSE.",
    )

    args = parser.parse_args()
    exchange = args.exchange

    symbols = [clean_symbol(symbol) for symbol in args.symbols]

    if args.file:
        with open(args.file, encoding="utf-8") as file:
            symbols.extend(
                clean_symbol(line)
                for line in file
                if line.strip() and not line.strip().startswith("#")
            )

    # Remove duplicates while preserving order.
    symbols = list(dict.fromkeys(symbols))

    if not symbols:
        parser.error("Give at least one symbol or --file.")

    try:
        headers()
        load_master(exchange)
    except Exception as exc:
        sys.exit(str(exc))

    con = init_db()
    today = datetime.now(IST).strftime("%Y-%m-%d")
    failed = []

    try:
        for index, symbol in enumerate(symbols, 1):
            try:
                sid = security_id(symbol, exchange)
                key = symbol if exchange == "NSE" else symbol + ".BO"

                con.execute(
                    "INSERT OR REPLACE INTO stocks VALUES (?, ?)",
                    (key, sid),
                )

                row = con.execute(
                    "SELECT MAX(date) FROM daily_prices WHERE symbol=?",
                    (key,),
                ).fetchone()

                start = args.start

                if row and row[0]:
                    start = (
                        datetime.strptime(row[0], "%Y-%m-%d")
                        + timedelta(days=1)
                    ).strftime("%Y-%m-%d")

                # The historical daily endpoint is T-1. Do not request today
                # through this endpoint; today's candle is handled separately.
                if start >= today:
                    print(f"[{index}/{len(symbols)}] {key}: up to date")
                    continue

                df = fetch_daily(symbol, start, today, exchange)

                con.executemany(
                    """
                    INSERT OR REPLACE INTO daily_prices
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            key,
                            row.date,
                            float(row.open),
                            float(row.high),
                            float(row.low),
                            float(row.close),
                            int(row.volume),
                        )
                        for row in df.itertuples()
                    ],
                )

                con.commit()
                print(f"[{index}/{len(symbols)}] {key}: +{len(df)} rows")

            except Exception as exc:
                failed.append(f"{symbol}: {exc}")
                print(f"[{index}/{len(symbols)}] {symbol}: FAILED - {exc}")

            time.sleep(PAUSE)

        print("\nStored data check:")
        results = con.execute(
            """
            SELECT symbol, MIN(date), MAX(date), COUNT(*)
            FROM daily_prices
            GROUP BY symbol
            ORDER BY symbol
            """
        ).fetchall()

        for symbol, first_date, last_date, count in results:
            last_close_row = con.execute(
                "SELECT close FROM daily_prices WHERE symbol=? AND date=?",
                (symbol, last_date),
            ).fetchone()

            last_close = last_close_row[0] if last_close_row else None

            print(
                f"  {symbol}: {first_date} -> {last_date}, "
                f"{count} rows, last close {last_close}"
            )

        if failed:
            print("\nFailed symbols:")
            for message in failed:
                print("  " + message)

    finally:
        con.close()


if __name__ == "__main__":
    main()
