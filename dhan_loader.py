import os
import time
import requests
import pandas as pd
import re
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from dotenv import load_dotenv


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

HIST_URL = "https://api.dhan.co/v2/charts/historical"
INTRA_URL = "https://api.dhan.co/v2/charts/intraday"

IST = ZoneInfo("Asia/Kolkata")

INTRADAY_INTERVALS = {"1", "5", "15", "25", "60"}

# Request management
MAX_API_ATTEMPTS = 5
API_RETRY_BASE_DELAY = 2
API_MIN_REQUEST_INTERVAL = 3.0

# Dhan historical API supports up to 90 days per intraday request.
# Use 85 days to stay below the limit.
INTRADAY_CHUNK_DAYS = 85

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

_last_api_request = 0.0


# ============================================================
# EXCEPTIONS
# ============================================================

class DhanError(Exception):
    pass


# ============================================================
# AUTHENTICATION
# ============================================================

def headers():

    client_id = os.getenv("DHAN_CLIENT_ID")
    access_token = os.getenv("DHAN_ACCESS_TOKEN")

    if not client_id or not access_token:
        raise DhanError(
            "Missing DHAN_CLIENT_ID or DHAN_ACCESS_TOKEN in .env"
        )

    return {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "access-token": access_token,
        "client-id": client_id,
    }


# ============================================================
# API REQUEST WITH RETRY + RATE LIMITING
# ============================================================

def _post(url, body):

    global _last_api_request

    request_headers = headers()

    for attempt in range(1, MAX_API_ATTEMPTS + 1):

        # ----------------------------------------------------
        # Request throttling
        # ----------------------------------------------------

        elapsed = time.monotonic() - _last_api_request

        wait = API_MIN_REQUEST_INTERVAL - elapsed

        if wait > 0:
            time.sleep(wait)

        try:

            _last_api_request = time.monotonic()

            response = requests.post(
                url,
                json=body,
                headers=request_headers,
                timeout=(15, 90),
            )

        except requests.exceptions.RequestException as exc:

            if attempt >= MAX_API_ATTEMPTS:

                raise DhanError(
                    f"Dhan network request failed after "
                    f"{MAX_API_ATTEMPTS} attempts: {exc}"
                ) from exc

            delay = API_RETRY_BASE_DELAY * (2 ** (attempt - 1))

            print(
                f"[RETRY] Network error | "
                f"Attempt {attempt}/{MAX_API_ATTEMPTS} | "
                f"Waiting {delay}s"
            )

            time.sleep(delay)

            continue

        # ----------------------------------------------------
        # Successful response
        # ----------------------------------------------------

        if response.status_code == 200:

            try:
                payload = response.json()

            except ValueError as exc:

                raise DhanError(
                    "Dhan returned invalid JSON response."
                ) from exc

            if not isinstance(payload, dict):

                raise DhanError(
                    f"Unexpected Dhan response format: {payload}"
                )

            if payload.get("status") == "failure":

                raise DhanError(
                    f"Dhan API failure: {payload}"
                )

            if "timestamp" not in payload:

                raise DhanError(
                    f"Dhan response missing timestamp field: {payload}"
                )

            return payload

        # ----------------------------------------------------
        # Non-retryable HTTP errors
        # ----------------------------------------------------

        if response.status_code not in RETRYABLE_STATUS_CODES:

            raise DhanError(
                f"\nDhan HTTP {response.status_code}\n"
                f"Endpoint: {url}\n"
                f"Request: {body}\n"
                f"Response: {response.text[:1000]}"
            )

        # ----------------------------------------------------
        # Retryable HTTP errors
        # ----------------------------------------------------

        if attempt >= MAX_API_ATTEMPTS:

            raise DhanError(
                f"Dhan HTTP {response.status_code}: "
                f"Failed after {MAX_API_ATTEMPTS} attempts.\n"
                f"Request: {body}\n"
                f"Response: {response.text[:1000]}"
            )

        delay = API_RETRY_BASE_DELAY * (2 ** (attempt - 1))

        retry_after = response.headers.get("Retry-After")

        if retry_after:

            try:
                delay = max(delay, float(retry_after))

            except (ValueError, TypeError):
                pass

        print(
            f"[RETRY] HTTP {response.status_code} | "
            f"Attempt {attempt}/{MAX_API_ATTEMPTS} | "
            f"Waiting {delay}s"
        )

        time.sleep(delay)

    raise DhanError("Dhan API retry limit exceeded.")

# ============================================================
# DHAN INSTRUMENT MASTER
# ============================================================

MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"

MASTER_CACHE_FILE = os.path.join(
    BASE_DIR,
    "dhan_instrument_master.csv"
)
# Compatibility with terminal-download-multi-instrument.py
MASTER_CACHE = MASTER_CACHE_FILE
_MASTER_CACHE = None


def load_master(exchange=None, force_refresh=False):

    global _MASTER_CACHE

    if _MASTER_CACHE is not None and not force_refresh:
        return _MASTER_CACHE.copy()

    try:

        # Use locally cached master if available.
        if (
            os.path.exists(MASTER_CACHE_FILE)
            and not force_refresh
        ):

            master = pd.read_csv(
                MASTER_CACHE_FILE,
                low_memory=False
            )

        else:

            print("\nDownloading Dhan instrument master...")

            response = requests.get(
                MASTER_URL,
                timeout=60
            )

            response.raise_for_status()

            from io import StringIO

            master = pd.read_csv(
                StringIO(response.text),
                low_memory=False
            )

            master.to_csv(
                MASTER_CACHE_FILE,
                index=False
            )

        required_columns = [
            "SEM_EXM_EXCH_ID",
            "SEM_SEGMENT",
            "SEM_SMST_SECURITY_ID",
            "SEM_INSTRUMENT_NAME",
            "SEM_TRADING_SYMBOL",
            "SEM_CUSTOM_SYMBOL",
        ]

        missing = [
            col for col in required_columns
            if col not in master.columns
        ]

        if missing:
            raise DhanError(
                f"Instrument master missing columns: {missing}"
            )

        # Normalize text columns.
        for col in [
            "SEM_EXM_EXCH_ID",
            "SEM_SEGMENT",
            "SEM_INSTRUMENT_NAME",
            "SEM_TRADING_SYMBOL",
            "SEM_CUSTOM_SYMBOL",
        ]:
            master[col] = (
                master[col]
                .fillna("")
                .astype(str)
                .str.strip()
            )

        master["SEM_SMST_SECURITY_ID"] = (
            master["SEM_SMST_SECURITY_ID"]
            .astype(str)
            .str.replace(r"\.0$", "", regex=True)
        )

        _MASTER_CACHE = master

        print(
            f"Loaded {len(master):,} instruments "
            f"from Dhan instrument master."
        )

        return master.copy()

    except Exception as exc:

        raise DhanError(
            f"Failed to load Dhan instrument master: {exc}"
        ) from exc

# ============================================================
# MCX COMMODITY CONTRACT SEARCH
# ============================================================

def search_commodity_contracts(query="", limit=100):

    master = load_master()

    query = str(query or "").strip().upper()

    # --------------------------------------------------------
    # FILTER MCX FUTURES
    # --------------------------------------------------------

    mcx = master[
        (master["SEM_EXM_EXCH_ID"].str.upper() == "MCX") &
        (master["SEM_SEGMENT"].str.upper() == "M")
    ].copy()

    # Only commodity futures.
    mcx = mcx[
        mcx["SEM_INSTRUMENT_NAME"].str.upper().isin(
            ["FUTCOM", "FUTURES"]
        )
    ]

    # --------------------------------------------------------
    # SEARCH
    # --------------------------------------------------------

    if query:

        mcx = mcx[
            mcx["SEM_TRADING_SYMBOL"].str.upper().str.contains(
                query, regex=False
            )
            |
            mcx["SEM_CUSTOM_SYMBOL"].str.upper().str.contains(
                query, regex=False
            )
        ]

    # --------------------------------------------------------
    # PREPARE CONTRACT RESULTS
    # --------------------------------------------------------

    results = []

    for _, row in mcx.iterrows():

        symbol = str(
            row["SEM_TRADING_SYMBOL"]
        ).strip().upper()

        security_id_value = str(
            row["SEM_SMST_SECURITY_ID"]
        ).strip()

        instrument_name = str(
            row["SEM_CUSTOM_SYMBOL"]
        ).strip()

        # Extract expiry from trading symbol.
        # Example: GOLDPETAL-31DEC2026-FUT

        expiry = None

        match = re.search(
            r"-(\d{2}[A-Z]{3}\d{4})-FUT$",
            symbol
        )

        if match:

            expiry_code = match.group(1)

            try:

                expiry = datetime.strptime(
                    expiry_code,
                    "%d%b%Y"
                ).strftime("%Y-%m-%d")

            except ValueError:

                expiry = expiry_code

        # Extract commodity name.
        commodity = re.sub(
            r"-\d{2}[A-Z]{3}\d{4}-FUT$",
            "",
            symbol
        )

        # ----------------------------------------------------
        # RETURN CONTRACT
        # ----------------------------------------------------

        results.append({

            "symbol": symbol,

            "security_id": security_id_value,

            "commodity": commodity,

            "contract": instrument_name,

            "instrument_name": instrument_name,

            "trading_symbol": symbol,

            "expiry": expiry,

            "exchange": "MCX",

        })

    # --------------------------------------------------------
    # SORT BY COMMODITY AND EXPIRY
    # --------------------------------------------------------

    results.sort(
        key=lambda x: (
            x["commodity"],
            x["expiry"] or ""
        )
    )

    return results[:limit]


# ============================================================
# SECURITY ID LOOKUP
# ============================================================

def security_id(symbol, exchange="NSE"):

    master = load_master()

    symbol = str(symbol).strip().upper()
    exchange = str(exchange).strip().upper()

    exchange_rows = master[
        master["SEM_EXM_EXCH_ID"].str.upper() == exchange
    ]

    if exchange == "NSE":
        exchange_rows = exchange_rows[
            exchange_rows["SEM_SEGMENT"].isin(["E", "I"])
        ]

    elif exchange == "BSE":
        exchange_rows = exchange_rows[
            exchange_rows["SEM_SEGMENT"] == "E"
        ]

    elif exchange == "MCX":
        exchange_rows = exchange_rows[
            exchange_rows["SEM_SEGMENT"] == "M"
        ]

    matches = exchange_rows[
        (
            exchange_rows["SEM_TRADING_SYMBOL"].str.upper()
            == symbol
        )
        |
        (
            exchange_rows["SEM_CUSTOM_SYMBOL"].str.upper()
            == symbol
        )
    ]

    if matches.empty:

        raise DhanError(
            f"Security ID not found: {symbol} ({exchange})"
        )

    if len(matches) > 1:

        raise DhanError(
            f"Multiple instruments found for "
            f"{symbol} ({exchange}). "
            f"Use an exact trading symbol."
        )

    return str(
        matches.iloc[0]["SEM_SMST_SECURITY_ID"]
    )


# ============================================================
# DATAFRAME CONVERSION
# ============================================================

def _frame(payload):

    if not payload or not payload.get("timestamp"):

        return pd.DataFrame(
            columns=[
                "datetime",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "open_interest",
            ]
        )

    timestamps = payload.get("timestamp", [])

    data = {
        "datetime": pd.to_datetime(
            timestamps,
            unit="s",
            utc=True,
        ).tz_convert(IST).tz_localize(None),

        "open": payload.get("open", []),
        "high": payload.get("high", []),
        "low": payload.get("low", []),
        "close": payload.get("close", []),

        "volume": payload.get(
            "volume",
            [0] * len(timestamps),
        ),

        "open_interest": payload.get(
            "open_interest",
            [0] * len(timestamps),
        ),
    }

    frame = pd.DataFrame(data)

    frame = frame.sort_values("datetime")

    frame = frame.drop_duplicates(
        subset=["datetime"],
        keep="last",
    )

    frame = frame.reset_index(drop=True)

    return frame


# ============================================================
# DATE CHUNK GENERATOR
# ============================================================

def _date_chunks(start, end, chunk_days=INTRADAY_CHUNK_DAYS):

    current = pd.Timestamp(start).date()
    final = pd.Timestamp(end).date()

    while current <= final:

        chunk_end = min(
            current + timedelta(days=chunk_days - 1),
            final,
        )

        yield current, chunk_end

        current = chunk_end + timedelta(days=1)


# ============================================================
# MERGE DATAFRAMES
# ============================================================

def _combine_frames(frames):

    valid_frames = [
        frame
        for frame in frames
        if frame is not None and not frame.empty
    ]

    if not valid_frames:

        return pd.DataFrame(
            columns=[
                "datetime",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "open_interest",
            ]
        )

    result = pd.concat(
        valid_frames,
        ignore_index=True,
    )

    result = result.sort_values("datetime")

    result = result.drop_duplicates(
        subset=["datetime"],
        keep="last",
    )

    result = result.reset_index(drop=True)

    return result


# ============================================================
# FETCH EQUITY INTRADAY
# ============================================================

def fetch_intraday(
    ticker,
    interval,
    start,
    end,
    exchange="NSE",
    skip_existing=None,
    security_id_value=None,
):

    interval = str(interval)

    if interval not in INTRADAY_INTERVALS:

        raise DhanError(
            f"Unsupported intraday interval: {interval}"
        )

    sid = str(security_id_value) if security_id_value is not None else security_id(ticker, exchange)

    exchange_segment = f"{exchange}_EQ"

    frames = []

    chunks = list(
        _date_chunks(start, end)
    )

    print(
        f"\nDownloading {ticker} | "
        f"{interval} minute | "
        f"{len(chunks)} chunk(s)"
    )

    for index, (chunk_start, chunk_end) in enumerate(
        chunks,
        start=1,
    ):

        if skip_existing and skip_existing(chunk_start, chunk_end):
            print(f"[{index}/{len(chunks)}] {chunk_start} to {chunk_end}: SKIPPED — already in PostgreSQL")
            continue

        body = {
            "securityId": sid,
            "exchangeSegment": exchange_segment,
            "instrument": "EQUITY",
            "interval": interval,
            "oi": False,

            "fromDate": (
                f"{chunk_start} 09:15:00"
            ),

            "toDate": (
                f"{chunk_end} 15:30:00"
            ),
        }

        print(
            f"[{index}/{len(chunks)}] "
            f"{chunk_start} to {chunk_end}"
        )

        payload = _post(
            INTRA_URL,
            body,
        )

        frame = _frame(payload)

        if not frame.empty:
            frames.append(frame)

    return _combine_frames(frames)


# ============================================================
# FETCH NSE INDEX INTRADAY
# ============================================================

def fetch_index_intraday(
    ticker,
    interval,
    start,
    end,
    skip_existing=None,
    security_id_value=None,
):

    interval = str(interval)

    if interval not in INTRADAY_INTERVALS:

        raise DhanError(
            f"Unsupported index interval: {interval}"
        )

    sid = str(security_id_value) if security_id_value is not None else security_id(ticker, "NSE")

    frames = []

    chunks = list(
        _date_chunks(start, end)
    )

    print(
        f"\nDownloading INDEX {ticker} | "
        f"{interval} minute | "
        f"{len(chunks)} chunk(s)"
    )

    for index, (chunk_start, chunk_end) in enumerate(
        chunks,
        start=1,
    ):

        if skip_existing and skip_existing(chunk_start, chunk_end):
            print(f"[{index}/{len(chunks)}] {chunk_start} to {chunk_end}: SKIPPED — already in PostgreSQL")
            continue

        body = {
            "securityId": sid,
            "exchangeSegment": "IDX_I",
            "instrument": "INDEX",
            "interval": interval,
            "oi": False,

            "fromDate": (
                f"{chunk_start} 09:15:00"
            ),

            "toDate": (
                f"{chunk_end} 15:30:00"
            ),
        }

        print(
            f"[{index}/{len(chunks)}] "
            f"{chunk_start} to {chunk_end}"
        )

        payload = _post(
            INTRA_URL,
            body,
        )

        frame = _frame(payload)

        if not frame.empty:
            frames.append(frame)

    return _combine_frames(frames)


# ============================================================
# FETCH MCX COMMODITY INTRADAY
# ============================================================

def fetch_commodity(
    ticker,
    security_id_value,
    interval,
    start,
    end,
    skip_existing=None,
):

    interval = str(interval).strip().lower()

    # --------------------------------------------------------
    # DAILY COMMODITY DATA
    # --------------------------------------------------------

    if interval in ("1d", "d", "day", "daily"):

        if skip_existing and skip_existing(
            pd.Timestamp(start).date(),
            pd.Timestamp(end).date()
        ):
            print(
                f"{start} to {end}: "
                "SKIPPED — already in PostgreSQL"
            )
            return _combine_frames([])

        body = {
            "securityId": str(security_id_value),
            "exchangeSegment": "MCX_COMM",
            "instrument": "FUTCOM",
            "expiryCode": 1,
            "oi": True,
            "fromDate": str(start),
            "toDate": (
                pd.Timestamp(end).date()
                + timedelta(days=1)
            ).strftime("%Y-%m-%d"),
        }

        print(
            f"\nDownloading COMMODITY DAILY {ticker} | "
            f"{start} to {end}"
        )

        payload = _post(HIST_URL, body)

        return _frame(payload)

    # --------------------------------------------------------
    # INTRADAY COMMODITY DATA
    # --------------------------------------------------------

    if interval not in INTRADAY_INTERVALS:
        raise DhanError(
            f"Unsupported commodity interval: {interval}"
        )

    sid = str(security_id_value)

    frames = []

    chunks = list(
        _date_chunks(start, end)
    )

    print(
        f"\nDownloading COMMODITY {ticker} | "
        f"{interval} minute | "
        f"{len(chunks)} chunk(s)"
    )

    for index, (chunk_start, chunk_end) in enumerate(
        chunks,
        start=1,
    ):

        if skip_existing and skip_existing(chunk_start, chunk_end):
            print(f"[{index}/{len(chunks)}] {chunk_start} to {chunk_end}: SKIPPED — already in PostgreSQL")
            continue

        body = {
            "securityId": sid,
            "exchangeSegment": "MCX_COMM",
            "instrument": "FUTCOM",
            "interval": interval,
            "oi": True,

            "fromDate": (
                f"{chunk_start} 09:00:00"
            ),

            "toDate": (
                f"{chunk_end} 23:30:00"
            ),
        }

        print(
            f"[{index}/{len(chunks)}] "
            f"{chunk_start} to {chunk_end}"
        )

        payload = _post(
            INTRA_URL,
            body,
        )

        frame = _frame(payload)

        if not frame.empty:
            frames.append(frame)

    return _combine_frames(frames)


# ============================================================
# FETCH EQUITY DAILY
# ============================================================

def fetch_daily(
    ticker,
    start,
    end,
    exchange="NSE",
    skip_existing=None,
    security_id_value=None,
):

    if skip_existing and skip_existing(pd.Timestamp(start).date(), pd.Timestamp(end).date()):
        print(f"{start} to {end}: SKIPPED — already in PostgreSQL")
        return _combine_frames([])

    sid = str(security_id_value) if security_id_value is not None else security_id(ticker, exchange)

    body = {
        "securityId": sid,
        "exchangeSegment": f"{exchange}_EQ",
        "instrument": "EQUITY",

        "oi": False,

        "fromDate": str(start),

        "toDate": (
            pd.Timestamp(end).date()
            + timedelta(days=1)
        ).strftime("%Y-%m-%d"),
    }

    print(
        f"\nDownloading DAILY {ticker} | "
        f"{start} to {end}"
    )

    payload = _post(
        HIST_URL,
        body,
    )

    return _frame(payload)


# ============================================================
# FETCH INDEX DAILY
# ============================================================

def fetch_index_daily(
    ticker,
    start,
    end,
    security_id_value=None,
):

    sid = str(security_id_value) if security_id_value is not None else security_id(ticker, "NSE")

    body = {
        "securityId": sid,
        "exchangeSegment": "IDX_I",
        "instrument": "INDEX",

        "oi": False,

        "fromDate": str(start),

        "toDate": (
            pd.Timestamp(end).date()
            + timedelta(days=1)
        ).strftime("%Y-%m-%d"),
    }

    print(
        f"\nDownloading INDEX DAILY {ticker} | "
        f"{start} to {end}"
    )

    payload = _post(
        HIST_URL,
        body,
    )

    return _frame(payload)

# ============================================================
# MCX COMMODITY HISTORY CSV
# ============================================================

def commodity_history_csv(
    symbol,
    security_id_value,
    start,
    end,
    interval="1d",
):
    interval = str(interval).strip().lower()

    # --------------------------------------------------------
    # DAILY DATA
    # --------------------------------------------------------

    if interval in ("1d", "d", "day", "daily"):

        body = {
            "securityId": str(security_id_value),
            "exchangeSegment": "MCX_COMM",
            "instrument": "FUTCOM",
            "expiryCode": 1,
            "oi": True,
            "fromDate": str(start),
            "toDate": (
                pd.Timestamp(end).date()
                + timedelta(days=1)
            ).strftime("%Y-%m-%d"),
        }

        print(
            f"\nDownloading MCX DAILY {symbol} | "
            f"{start} to {end}"
        )

        payload = _post(HIST_URL, body)

        frame = _frame(payload)

    # --------------------------------------------------------
    # INTRADAY DATA
    # --------------------------------------------------------

    else:

        interval = interval.replace("m", "")

        frame = fetch_commodity(
            ticker=symbol,
            security_id_value=security_id_value,
            interval=interval,
            start=start,
            end=end,
        )

    # --------------------------------------------------------
    # CSV OUTPUT
    # --------------------------------------------------------

    return frame.to_csv(index=False)
# ============================================================
# END
# ============================================================
