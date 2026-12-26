import re
from psycopg2 import sql
import csv, gzip, json, re, http.cookiejar, io, os, shutil, subprocess, tempfile, time
import urllib.request, urllib.parse
from psycopg2.extensions import adapt
from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
from datetime import datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

try:
    import requests
except ImportError:
    requests = None
import psycopg2
from psycopg2.extras import execute_values

# Dhan stock data (dhan_loader.py must be in the same folder as this file)
try:
    import dhan_loader
    DHAN_IMPORT_ERROR = None
except Exception as _e:                      # e.g. pandas not installed, or file missing
    dhan_loader = None
    DHAN_IMPORT_ERROR = _e

DB = dict(
    host=os.getenv("PGHOST", "192.168.1.11"),
    port=int(os.getenv("PGPORT", "5432")),
    dbname=os.getenv("PGDATABASE", "quant_trading"),
    user=os.getenv("PGUSER", "thzsrx"),
    password=os.getenv("PGPASSWORD", ""),
)
IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
MAX_UPLOAD_BYTES = 50 * 1024 * 1024

# Shared NSE daily index CSV cache. Browser and terminal downloader use this folder.
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DAILY_CACHE_DIR = os.path.join(BASE_DIR, "daily_files")
os.makedirs(DAILY_CACHE_DIR, exist_ok=True)


def _daily_csv_url(day):
    """Build the official NSE archive URL for a date (date or YYYY-MM-DD)."""
    if isinstance(day, str):
        day = datetime.strptime(day, "%Y-%m-%d").date()
    stamp = day.strftime("%d%m%Y")
    return (
        "https://archives.nseindia.com/content/indices/"
        f"ind_close_all_{stamp}.csv"
    )


def _daily_csv_filename(url):
    """Validate and return the NSE archive daily CSV filename."""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != "archives.nseindia.com":
        raise ValueError("Only the official NSE archives host is allowed")
    if parsed.path.count("/") != 3 or not parsed.path.startswith("/content/indices/"):
        raise ValueError("Invalid NSE daily CSV path")
    filename = os.path.basename(parsed.path)
    match = re.fullmatch(r"ind_close_all_(\d{8})\.csv", filename, re.IGNORECASE)
    if not match:
        raise ValueError("Expected ind_close_all_DDMMYYYY.csv")
    datetime.strptime(match.group(1), "%d%m%Y")
    return filename


def _validate_daily_csv(content):
    if isinstance(content, str):
        content = content.encode("utf-8-sig")
    if not content or len(content) > MAX_UPLOAD_BYTES:
        raise ValueError("Empty or oversized NSE CSV")
    text = content.decode("utf-8-sig", errors="replace")
    if text.lstrip().startswith("<"):
        raise ValueError("NSE returned HTML instead of CSV")
    first_line = text.splitlines()[0] if text.splitlines() else ""
    normalized = re.sub(r"[^a-z]", "", first_line.lower())
    if "indexname" not in normalized or "indexdate" not in normalized:
        raise ValueError("CSV does not look like an NSE daily index file")
    return content


def save_daily_csv(url, content):
    """Atomically save a validated NSE daily CSV into the shared cache."""
    filename = _daily_csv_filename(url)
    content = _validate_daily_csv(content)
    os.makedirs(DAILY_CACHE_DIR, exist_ok=True)
    path = os.path.join(DAILY_CACHE_DIR, filename)
    temp_path = path + f".{os.getpid()}.tmp"
    try:
        with open(temp_path, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, path)
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)
    print(f"NSE DAILY CACHE: saved {filename}")
    return path


def get_nse_daily_csv(day, download_if_missing=True):
    """Read shared cache first; download from NSE only when cache is missing."""
    url = _daily_csv_url(day)
    filename = _daily_csv_filename(url)
    path = os.path.join(DAILY_CACHE_DIR, filename)

    if os.path.isfile(path):
        with open(path, "rb") as handle:
            content = _validate_daily_csv(handle.read())
        print(f"NSE DAILY CACHE: using {filename}")
        return content, path, True

    if not download_if_missing:
        raise FileNotFoundError(f"NSE daily CSV is not cached: {filename}")

    print(f"NSE DAILY CACHE: {filename} missing; downloading from NSE...")
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": UA,
            "Accept": "text/csv,*/*;q=0.8",
            "Referer": "https://www.nseindia.com/",
        },
    )
    with urllib.request.urlopen(request, timeout=45) as response:
        content = response.read(MAX_UPLOAD_BYTES + 1)
    path = save_daily_csv(url, content)
    return content, path, False


def get_nse_daily_csv_from_url(url):
    """URL version used by the browser HTTP endpoint."""
    filename = _daily_csv_filename(url)
    path = os.path.join(DAILY_CACHE_DIR, filename)
    if os.path.isfile(path):
        with open(path, "rb") as handle:
            content = _validate_daily_csv(handle.read())
        print(f"NSE DAILY CACHE: serving {filename}")
        return content, path, True

    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": UA,
            "Accept": "text/csv,*/*;q=0.8",
            "Referer": "https://www.nseindia.com/",
        },
    )
    with urllib.request.urlopen(request, timeout=45) as response:
        content = response.read(MAX_UPLOAD_BYTES + 1)
    path = save_daily_csv(url, content)
    return content, path, False


MARKET_TABLES = {"1m":"market_1min", "5m":"market_5min", "15m":"market_15min",
                 "25m":"market_25min", "60m":"market_60min", "1d":"market_daily"}
INDEX_TABLES = {
    "1m": "indices_1min",
    "5m": "indices_5min",
    "15m": "indices_15min",
    "25m": "indices_25min",
    "60m": "indices_60min",
    "1d": "indices_daily",
}
COMMODITY_TABLES = {
    "1m": "commodity_1min",
    "5m": "commodity_5min",
    "15m": "commodity_15min",
    "25m": "commodity_25min",
    "60m": "commodity_60min",
    "1d": "commodity_daily",
}

# Python code uses 
def normalize_timeframe(value):
    timeframe = str(value or "1d").strip().lower()

    aliases = {
        "1": "1m",
        "5": "5m",
        "15": "15m",
        "25": "25m",
        "60": "60m",
        "1min": "1m",
        "5min": "5m",
        "15min": "15m",
        "25min": "25m",
        "60min": "60m",
        "daily": "1d",
    }

    return aliases.get(timeframe, timeframe)

IST_TZ = "Asia/Kolkata"

def _norm(s):
    return re.sub(r"[^a-z0-9]+", "_", str(s or "").strip().lower()).strip("_")

def _as_date(value):
    if isinstance(value, datetime): return value.date()
    if hasattr(value, "year") and hasattr(value, "month"): return value
    s = str(value or "").strip()
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M:%S"):
        try: return datetime.strptime(s[:19], fmt).date()
        except ValueError: pass
    raise ValueError(f"Unsupported candle date: {value!r}")

def _as_timestamp(value, daily=False):
    s = str(value or "").strip()
    if daily:
        d = _as_date(s)
        return datetime(d.year, d.month, d.day, 9, 15, tzinfo=__import__('zoneinfo').ZoneInfo(IST_TZ))
    # Intraday Dhan timestamps are exchange-local wall-clock times (IST).
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=__import__('zoneinfo').ZoneInfo(IST_TZ))
    return dt

def _ensure_exchange(cur, code):
    names = {
        "NSE": "National Stock Exchange of India",
        "BSE": "BSE Limited",
        "MCX": "Multi Commodity Exchange of India",
    }
    name = names.get(code, code)
    cur.execute("""INSERT INTO exchanges(exchange_code, exchange_name) VALUES (%s,%s)
                   ON CONFLICT(exchange_code) DO UPDATE SET exchange_name=EXCLUDED.exchange_name
                   RETURNING id""", (code, name))
    return cur.fetchone()[0]

def _instrument(cur, exchange_id, ticker, name, kind, provider_symbol=None, dhan_security_id=None):
    cur.execute("""INSERT INTO instruments(
                       exchange_id,ticker,instrument_name,provider_symbol,
                       dhan_security_id,instrument_type,is_active
                   )
                   VALUES (%s,%s,%s,%s,%s,%s,TRUE)
                   ON CONFLICT(exchange_id,ticker) DO UPDATE SET
                     instrument_name=EXCLUDED.instrument_name,
                     provider_symbol=COALESCE(EXCLUDED.provider_symbol,instruments.provider_symbol),
                     dhan_security_id=COALESCE(EXCLUDED.dhan_security_id,instruments.dhan_security_id),
                     instrument_type=EXCLUDED.instrument_type, updated_at=NOW()
                   RETURNING id""",
                (exchange_id, ticker, name, provider_symbol, dhan_security_id, kind))
    iid = cur.fetchone()[0]
    if kind == "INDEX":
        cur.execute("INSERT INTO indices(instrument_id) VALUES (%s) ON CONFLICT(instrument_id) DO NOTHING", (iid,))
    return iid

def _ensure_partition(cur, table, stamp):
    # Monthly partitions are created lazily for every partitioned market table.
    month_start = stamp.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if month_start.month == 12:
        next_month = month_start.replace(year=month_start.year+1, month=1)
    else:
        next_month = month_start.replace(month=month_start.month+1)
    part = f"{table}_{month_start:%Y_%m}"
    cur.execute(f"""CREATE TABLE IF NOT EXISTS "{part}" PARTITION OF "{table}"
                    FOR VALUES FROM ('{month_start.isoformat()}') TO ('{next_month.isoformat()}')""")

def _ensure_inventory_statistics_table(cur):
    """Create the small persistent inventory cache if it does not exist."""
    cur.execute("""
        CREATE TABLE IF NOT EXISTS inventory_statistics (
            instrument_id BIGINT NOT NULL
                REFERENCES instruments(id) ON DELETE CASCADE,
            timeframe VARCHAR(10) NOT NULL,
            total_rows BIGINT NOT NULL DEFAULT 0,
            first_candle DATE,
            latest_candle DATE,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (instrument_id, timeframe)
        )
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_inventory_statistics_timeframe
        ON inventory_statistics(timeframe)
    """)


def _update_instrument_inventory(cur, instrument_id, timeframe, table):
    """Refresh cached count/date range for one instrument and one candle table."""
    _ensure_inventory_statistics_table(cur)
    timeframe = normalize_timeframe(timeframe)
    stats_timeframe = "daily" if timeframe == "1d" else timeframe

    # Table names are selected only from the fixed mappings above.
    cur.execute(
        sql.SQL("""
            SELECT COUNT(*), MIN(candle_time)::DATE, MAX(candle_time)::DATE
            FROM {}
            WHERE instrument_id = %s
        """).format(sql.Identifier(table)),
        (instrument_id,),
    )
    total_rows, first_candle, latest_candle = cur.fetchone()

    if not total_rows:
        cur.execute("""
            DELETE FROM inventory_statistics
            WHERE instrument_id = %s AND timeframe = %s
        """, (instrument_id, stats_timeframe))
        return

    cur.execute("""
        INSERT INTO inventory_statistics (
            instrument_id, timeframe, total_rows,
            first_candle, latest_candle, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, NOW())
        ON CONFLICT (instrument_id, timeframe)
        DO UPDATE SET
            total_rows = EXCLUDED.total_rows,
            first_candle = EXCLUDED.first_candle,
            latest_candle = EXCLUDED.latest_candle,
            updated_at = NOW()
    """, (
        instrument_id, stats_timeframe, total_rows,
        first_candle, latest_candle,
    ))


def _find_col(columns, *names):
    """Resolve source columns despite punctuation, BOM, or whitespace differences."""
    def key(value):
        # Compare alphanumeric characters only. This makes e.g.
        # 'Turnover (Rs. Cr.)' and 'Turnover (Rs Cr)' equivalent.
        return re.sub(r"[^a-z0-9]", "", str(value or "").replace("\ufeff", "").strip().lower())

    lookup = {}
    for i, column in enumerate(columns or []):
        lookup.setdefault(key(column), i)

    for name in names:
        idx = lookup.get(key(name))
        if idx is not None:
            return idx
    return -1

def _get(row, i):
    return row[i] if i >= 0 and i < len(row) else None

def _number(v, required=False):
    if v is None or str(v).strip() in ("", "-"):
        if required: raise ValueError("A required OHLC value is blank")
        return None
    return float(str(v).replace(",", "").strip())

def _store_candles(
        cur,
        ticker,
        exchange,
        timeframe,
        columns,
        rows,
        kind="EQUITY",
        provider_symbol=None,
        instrument_name=None,
        dhan_security_id=None,
):
    is_index = str(kind).upper() == "INDEX"
    is_commodity = str(kind).upper() == "COMMODITY"

    timeframe = normalize_timeframe(timeframe)
    # --------------------------------------------------
    # 1. SELECT CANDLE TABLE
    # --------------------------------------------------
    if is_index:
        table = INDEX_TABLES.get(timeframe)
    elif is_commodity:
        table = COMMODITY_TABLES.get(timeframe)
    else:
        table = MARKET_TABLES.get(timeframe)

    if not table:
        raise ValueError(f"Unsupported timeframe: {timeframe}")

    # --------------------------------------------------
    # 2. RESOLVE EXCHANGE
    # --------------------------------------------------
    exid = _ensure_exchange(cur, exchange)

    # --------------------------------------------------
    # 3. RESOLVE INSTRUMENT
    # --------------------------------------------------
    if is_index:

        def normalize(value):
            return re.sub(
                r"[^a-z0-9]",
                "",
                str(value or "").lower()
            )

        ticker_key = normalize(ticker)
        name_key = normalize(instrument_name)
        provider_key = normalize(provider_symbol or ticker)

        # Prefer the dedicated Dhan ID. If this canonical row has not been
        # assigned that ID, fall back to exact provider/ticker/name aliases.
        matches = []
        if dhan_security_id is not None:
            cur.execute(
                """
                SELECT i.id, i.ticker, i.instrument_name,
                       i.provider_symbol, i.dhan_security_id
                FROM instruments i
                JOIN indices ix ON ix.instrument_id = i.id
                WHERE i.exchange_id = %s
                  AND i.instrument_type = 'INDEX'
                  AND i.is_active = TRUE
                  AND i.dhan_security_id = %s
                ORDER BY i.id
                """,
                (exid, str(dhan_security_id)),
            )
            matches = cur.fetchall()

        if not matches:
            cur.execute(
                """
                SELECT i.id, i.ticker, i.instrument_name,
                       i.provider_symbol, i.dhan_security_id
                FROM instruments i
                JOIN indices ix ON ix.instrument_id = i.id
                WHERE i.exchange_id = %s
                  AND i.instrument_type = 'INDEX'
                  AND i.is_active = TRUE
                  AND (
                    (%s <> '' AND regexp_replace(lower(COALESCE(i.provider_symbol, '')), '[^a-z0-9]', '', 'g') = %s)
                    OR (%s <> '' AND regexp_replace(lower(COALESCE(i.ticker, '')), '[^a-z0-9]', '', 'g') = %s)
                    OR (%s <> '' AND regexp_replace(lower(COALESCE(i.instrument_name, '')), '[^a-z0-9]', '', 'g') = %s)
                  )
                ORDER BY
                  CASE
                    WHEN %s <> '' AND regexp_replace(lower(COALESCE(i.provider_symbol, '')), '[^a-z0-9]', '', 'g') = %s THEN 0
                    WHEN %s <> '' AND regexp_replace(lower(COALESCE(i.ticker, '')), '[^a-z0-9]', '', 'g') = %s THEN 1
                    ELSE 2
                  END,
                  i.id
                """,
                (
                    exid,
                    provider_key, provider_key,
                    ticker_key, ticker_key,
                    name_key, name_key,
                    provider_key, provider_key,
                    ticker_key, ticker_key,
                ),
            )
            matches = cur.fetchall()

        if not matches:
            raise ValueError(
                f"Canonical index not found: "
                f"ticker={ticker}, "
                f"name={instrument_name}, "
                f"dhan_security_id={dhan_security_id}, "
                f"exchange={exchange}"
            )

        if len(matches) > 1:
            details = ", ".join(
                f"id={r[0]} ticker={r[1]} "
                f"name={r[2]} dhan_id={r[4]}"
                for r in matches
            )

            raise ValueError(
                f"Ambiguous canonical index mapping: {details}"
            )

        iid = matches[0][0]

    else:

        # Existing stock and commodity instrument behaviour.
        iid = _instrument(
            cur,
            exid,
            ticker,
            instrument_name or ticker,
            kind,
            provider_symbol or ticker,
            dhan_security_id=dhan_security_id,
        )

    # --------------------------------------------------
    # 4. IDENTIFY CSV / CANDLE COLUMNS
    # --------------------------------------------------
    date_i = _find_col(
        columns,
        "Date",
        "Index Date",
        "candle_time",
        "timestamp",
        "index_date",
        "datetime",
        "ts"
    )

    oi = _find_col(
        columns,
        "Open",
        "open_index_value",
        "open_index_val",
        "EOD_OPEN_INDEX_VAL"
    )

    hi = _find_col(
        columns,
        "High",
        "high_index_value",
        "high_index_val",
        "EOD_HIGH_INDEX_VAL"
    )

    lo = _find_col(
        columns,
        "Low",
        "low_index_value",
        "low_index_val",
        "EOD_LOW_INDEX_VAL"
    )

    ci = _find_col(
        columns,
        "Close",
        "closing_index_value",
        "close_index_value",
        "close_index_val",
        "EOD_CLOSE_INDEX_VAL"
    )

    vi = _find_col(
        columns,
        "Volume",
        "Shares Traded",
        "shares_traded",
        "traded_qty",
        "HIT_TRADED_QTY"
    )

    if min(date_i, oi, hi, lo, ci) < 0:
        raise ValueError(
            f"{ticker}: CSV must contain Date, Open, High, Low and Close "
            f"columns; got {columns}"
        )

    # --------------------------------------------------
    # 5. COMMODITY OPEN INTEREST
    # --------------------------------------------------
    oi_col = _find_col(
        columns,
        "Open Interest",
        "open_interest",
        "oi"
    )

    store_open_interest = False

    if is_commodity and oi_col >= 0:

        cur.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = %s
                  AND column_name = 'open_interest'
            )
        """, (table,))

        store_open_interest = bool(cur.fetchone()[0])

    # --------------------------------------------------
    # 6. PREPARE CANDLE DATA
    # --------------------------------------------------
    prepared = []

    if is_index:

        turnover_i = _find_col(
            columns,
            "Turnover (Rs Cr)",
            "Turnover (Rs. Cr.)",
            "turnover_rs_cr"
        )

        point_i = _find_col(
            columns,
            "Points Change",
            "point_change",
            "EOD_POINT_CHANGE"
        )

        change_i = _find_col(
            columns,
            "Change %",
            "Change(%)",
            "change",
            "EOD_CHANGE_PERCENT"
        )

        pe_i = _find_col(columns, "P/E", "pe")
        pb_i = _find_col(columns, "P/B", "pb")

        yield_i = _find_col(
            columns,
            "Div Yield",
            "div_yield",
            "Dividend Yield"
        )

        def optional_int(value):
            if value is None or str(value).strip() in ("", "-"):
                return None

            return int(
                float(str(value).replace(",", "").strip())
            )

        # --------------------------------------------------
        # PREPARE INDEX ROWS
        # --------------------------------------------------
        for row in rows:

            rawdate = _get(row, date_i)

            if rawdate in (None, ""):
                continue

            try:
                stamp = _as_timestamp(
                    rawdate,
                    timeframe == "1d"
                )

            except ValueError:

                if timeframe != "1d":
                    raise

                d = datetime.strptime(
                    str(rawdate).strip(),
                    "%d-%b-%Y"
                ).date()

                stamp = datetime(
                    d.year,
                    d.month,
                    d.day,
                    9,
                    15,
                    tzinfo=__import__(
                        "zoneinfo"
                    ).ZoneInfo(IST_TZ)
                )

            prepared.append((
                iid,
                stamp,
                _number(_get(row, oi), True),
                _number(_get(row, hi), True),
                _number(_get(row, lo), True),
                _number(_get(row, ci), True),
                optional_int(_get(row, vi)) if vi >= 0 else None,
                _number(_get(row, point_i)) if point_i >= 0 else None,
                _number(_get(row, change_i)) if change_i >= 0 else None,
                _number(_get(row, turnover_i)) if turnover_i >= 0 else None,
                _number(_get(row, pe_i)) if pe_i >= 0 else None,
                _number(_get(row, pb_i)) if pb_i >= 0 else None,
                _number(_get(row, yield_i)) if yield_i >= 0 else None,
            ))

        # --------------------------------------------------
        # SORT INDEX DATA
        # --------------------------------------------------
        prepared.sort(key=lambda r: r[1])

        # --------------------------------------------------
        # GET PREVIOUS CLOSE
        # --------------------------------------------------
        previous_close = None

        if prepared:

            cur.execute(
                f"""
                SELECT close
                FROM "{table}"
                WHERE instrument_id = %s
                  AND candle_time < %s
                ORDER BY candle_time DESC
                LIMIT 1
                """,
                (iid, prepared[0][1])
            )

            previous_row = cur.fetchone()

            if previous_row:
                previous_close = float(previous_row[0])

        # --------------------------------------------------
        # CALCULATE POINT CHANGE AND CHANGE %
        # --------------------------------------------------
        calculated = []

        for r in prepared:

            close = r[5]
            point_change = r[7]
            change_pct = r[8]

            if previous_close is not None and previous_close != 0:

                calculated_point = close - previous_close

                calculated_pct = (
                    calculated_point / previous_close
                ) * 100

                if point_change is None:
                    point_change = calculated_point

                if change_pct is None:
                    change_pct = calculated_pct

            calculated.append(
                r[:7] + (
                    point_change,
                    change_pct
                ) + r[9:]
            )

            previous_close = close

        prepared = calculated

        # --------------------------------------------------
        # INSERT INDEX CANDLES
        # --------------------------------------------------
        inserted = 0
        batch_size = 1000

        for offset in range(0, len(prepared), batch_size):

            batch = prepared[
                offset:offset + batch_size
            ]

            if timeframe == "1d":

                result = execute_values(
                    cur,
                    """
                    INSERT INTO indices_daily AS existing (
                        instrument_id,
                        candle_time,
                        open,
                        high,
                        low,
                        close,
                        shares_traded,
                        point_change,
                        change,
                        turnover_rs_cr,
                        p_e,
                        p_b,
                        div_yield
                    )
                    VALUES %s

                    ON CONFLICT (instrument_id, candle_time)
                    DO UPDATE SET
                        -- NSE archive is authoritative for daily index statistics.
                        -- Keep the existing value only when the archive field is NULL.
                        -- OHLCV columns are intentionally never updated here: Dhan remains
                        -- the source of OHLCV candle data.
                        point_change = COALESCE(EXCLUDED.point_change, existing.point_change),
                        change = COALESCE(EXCLUDED.change, existing.change),
                        turnover_rs_cr = COALESCE(EXCLUDED.turnover_rs_cr, existing.turnover_rs_cr),
                        p_e = COALESCE(EXCLUDED.p_e, existing.p_e),
                        p_b = COALESCE(EXCLUDED.p_b, existing.p_b),
                        div_yield = COALESCE(EXCLUDED.div_yield, existing.div_yield)

                    WHERE (EXCLUDED.point_change IS NOT NULL AND existing.point_change IS DISTINCT FROM EXCLUDED.point_change)
                       OR (EXCLUDED.change IS NOT NULL AND existing.change IS DISTINCT FROM EXCLUDED.change)
                       OR (EXCLUDED.turnover_rs_cr IS NOT NULL AND existing.turnover_rs_cr IS DISTINCT FROM EXCLUDED.turnover_rs_cr)
                       OR (EXCLUDED.p_e IS NOT NULL AND existing.p_e IS DISTINCT FROM EXCLUDED.p_e)
                       OR (EXCLUDED.p_b IS NOT NULL AND existing.p_b IS DISTINCT FROM EXCLUDED.p_b)
                       OR (EXCLUDED.div_yield IS NOT NULL AND existing.div_yield IS DISTINCT FROM EXCLUDED.div_yield)

                    RETURNING (xmax = 0) AS was_inserted
                    """,
                    batch,
                    page_size=batch_size,
                    fetch=True
                )

            else:

                result = execute_values(
                    cur,
                    f"""
                    INSERT INTO "{table}" AS existing (
                        instrument_id,
                        candle_time,
                        open,
                        high,
                        low,
                        close,
                        shares_traded,
                        point_change,
                        change
                    )
                    VALUES %s

                    ON CONFLICT (instrument_id, candle_time)
                    DO UPDATE SET

                        point_change = COALESCE(
                            existing.point_change,
                            EXCLUDED.point_change
                        ),

                        change = COALESCE(
                            existing.change,
                            EXCLUDED.change
                        )

                    WHERE existing.point_change IS NULL
                       OR existing.change IS NULL

                    RETURNING (xmax = 0) AS was_inserted
                    """,
                    [r[:9] for r in batch],
                    page_size=batch_size,
                    fetch=True
                )

            inserted += sum(
                1 for row in result if row[0]
            )

    # --------------------------------------------------
    # 7. STOCK AND COMMODITY CANDLE PROCESSING
    # --------------------------------------------------
    else:

        prepared = []

        for row in rows:

            rawdate = _get(row, date_i)

            if rawdate in (None, ""):
                continue

            stamp = _as_timestamp(
                rawdate,
                timeframe == "1d"
            )

            candle = (
                iid,
                stamp,
                _number(_get(row, oi), True),
                _number(_get(row, hi), True),
                _number(_get(row, lo), True),
                _number(_get(row, ci), True),
                int(float(_get(row, vi) or 0))
                if vi >= 0 else None
            )

            if store_open_interest:

                candle += (
                    int(float(_get(row, oi_col) or 0)),
                )

            prepared.append(candle)

        # --------------------------------------------------
        # CREATE MONTHLY PARTITIONS
        # --------------------------------------------------
        for _, stamp, *_ in prepared:
            _ensure_partition(cur, table, stamp)

        # --------------------------------------------------
        # INSERT STOCK / COMMODITY CANDLES
        # --------------------------------------------------
        if prepared:

            if store_open_interest:

                execute_values(
                    cur,
                    f"""
                    INSERT INTO "{table}" (
                        instrument_id,
                        candle_time,
                        open,
                        high,
                        low,
                        close,
                        volume,
                        open_interest
                    )
                    VALUES %s

                    ON CONFLICT (instrument_id, candle_time)
                    DO NOTHING
                    """,
                    prepared,
                    page_size=1000
                )

            else:

                execute_values(
                    cur,
                    f"""
                    INSERT INTO "{table}" (
                        instrument_id,
                        candle_time,
                        open,
                        high,
                        low,
                        close,
                        volume
                    )
                    VALUES %s

                    ON CONFLICT (instrument_id, candle_time)
                    DO NOTHING
                    """,
                    prepared,
                    page_size=1000
                )

            inserted = max(cur.rowcount, 0)

        else:
            inserted = 0

    # --------------------------------------------------
    # 8. LOG DATA INGESTION
    # --------------------------------------------------
    cur.execute("""
        INSERT INTO data_ingestion_runs (
            instrument_id,
            provider,
            timeframe,
            data_start_time,
            data_end_time,
            completed_at,
            status,
            rows_received,
            rows_inserted,
            metadata
        )
        VALUES (
            %s, %s, %s, %s, %s,
            NOW(), 'SUCCESS', %s, %s, %s::jsonb
        )
    """, (
        iid,
        "NSE" if is_index else "Dhan",
        timeframe,
        min((r[1] for r in prepared), default=None),
        max((r[1] for r in prepared), default=None),
        len(prepared),
        inserted,
        json.dumps({
            "exchange": exchange,
            "ticker": ticker,
            "provider_symbol": provider_symbol,
            "dhan_security_id": dhan_security_id,
            "instrument_name": instrument_name,
            "table": table,
            "open_interest_stored": (
                store_open_interest if is_commodity else False
            )
        })
    ))

    # --------------------------------------------------
    # 9. UPDATE PERSISTENT INVENTORY CACHE
    # --------------------------------------------------
    _update_instrument_inventory(cur, iid, timeframe, table)

    # --------------------------------------------------
    # 10. RETURN RESULTS
    # --------------------------------------------------
    return len(prepared), inserted

def upload_jobs(jobs):
    if not isinstance(jobs, list) or not jobs: raise ValueError("No upload jobs supplied")
    conn = psycopg2.connect(**DB)
    try:
        messages=[]
        with conn:
            with conn.cursor() as cur:
                for job in jobs:
                    kind=job.get("kind", "stock")
                    columns=job.get("columns") or []
                    rows=job.get("rows") or []
                    if not rows: continue
                    # Accept both array rows and csv.DictReader-style dictionaries.
                    # Derive headers from dict rows when the client omitted columns.
                    if rows and isinstance(rows[0], dict):
                        if not columns:
                            columns = list(rows[0].keys())
                        rows = [[row.get(col) for col in columns] for row in rows]
                    if kind == "daily_indices":
                        ni=_find_col(columns,"Index Name","index_name")
                        if ni < 0: raise ValueError("Daily NSE file is missing Index Name")
                        groups={}
                        for row in rows:
                            name=str(_get(row,ni) or "").strip()
                            if name: groups.setdefault(name,[]).append(row)
                        for name, group in groups.items():
                            received, inserted=_store_candles(cur,name,"NSE","1d",columns,group,"INDEX",instrument_name=name)
                            messages.append(f"{name}: processed {received} NSE daily rows ({inserted} new rows; existing rows enriched where archive values were present)")
                    else:
                        ticker=str(job.get("ticker") or "").strip().upper()
                        exchange=str(job.get("exchange") or "NSE").upper()
                        timeframe=str(job.get("timeframe") or "1d")
                        if not ticker: raise ValueError("Ticker is missing in upload job")
                        if kind == "commodity":
                            if exchange != "MCX":
                                raise ValueError("Commodity uploads must use MCX.")
                            itype = "COMMODITY"
                        else:
                            if exchange not in ("NSE", "BSE"):
                                raise ValueError("Exchange must be NSE or BSE")
                            itype = "INDEX" if kind == "index" else "EQUITY"
                        received, inserted = _store_candles(
                            cur, ticker, exchange, timeframe, columns, rows, itype,
                            provider_symbol=job.get("provider_symbol"),
                            instrument_name=job.get("instrument_name"),
                            dhan_security_id=job.get("dhan_security_id"),
                        )
                        messages.append(f"{ticker} ({exchange}) {timeframe}: {inserted}/{received} candles inserted")
        _invalidate_database_stats_cache()
        return "Upload completed. " + "; ".join(messages)
    finally:
        conn.close()


def count_existing_candles(
    ticker,
    exchange,
    timeframe,
    kind,
    start_date,
    end_date,
    dhan_security_id=None,
    provider_symbol=None,
    instrument_name=None,
):
    """Count candles using canonical index IDs and exact instrument aliases."""
    exchange = str(exchange).strip().upper()
    timeframe = normalize_timeframe(timeframe)
    kind = str(kind).strip().lower()

    if kind == "index":
        instrument_type = "INDEX"
        table = INDEX_TABLES.get(timeframe)
    elif kind == "commodity":
        instrument_type = "COMMODITY"
        table = COMMODITY_TABLES.get(timeframe)
    elif kind == "stock":
        instrument_type = "EQUITY"
        table = MARKET_TABLES.get(timeframe)
    else:
        raise ValueError(f"Unsupported instrument kind: {kind}")

    if not table:
        raise ValueError(f"Unsupported timeframe: {timeframe}")

    normalize = lambda value: re.sub(r"[^a-z0-9]", "", str(value or "").strip().lower())
    normalized_ticker = normalize(ticker)
    normalized_provider = normalize(provider_symbol or ticker)
    normalized_name = normalize(instrument_name)
    conn = psycopg2.connect(**DB)
    try:
        with conn:
            with conn.cursor() as cur:
                if kind == "index":
                    matches = []
                    if dhan_security_id is not None:
                        cur.execute(
                            """
                            SELECT i.id
                            FROM instruments i
                            JOIN exchanges e ON e.id = i.exchange_id
                            JOIN indices ix ON ix.instrument_id = i.id
                            WHERE e.exchange_code = %s
                              AND i.instrument_type = 'INDEX'
                              AND i.is_active = TRUE
                              AND i.dhan_security_id = %s
                            ORDER BY i.id
                            """,
                            (exchange, str(dhan_security_id)),
                        )
                        matches = cur.fetchall()

                    if not matches:
                        cur.execute(
                            """
                            SELECT i.id
                            FROM instruments i
                            JOIN exchanges e ON e.id = i.exchange_id
                            JOIN indices ix ON ix.instrument_id = i.id
                            WHERE e.exchange_code = %s
                              AND i.instrument_type = 'INDEX'
                              AND i.is_active = TRUE
                              AND (
                                (%s <> '' AND regexp_replace(lower(COALESCE(i.provider_symbol, '')), '[^a-z0-9]', '', 'g') = %s)
                                OR (%s <> '' AND regexp_replace(lower(COALESCE(i.ticker, '')), '[^a-z0-9]', '', 'g') = %s)
                                OR (%s <> '' AND regexp_replace(lower(COALESCE(i.instrument_name, '')), '[^a-z0-9]', '', 'g') = %s)
                              )
                            ORDER BY
                              CASE
                                WHEN %s <> '' AND regexp_replace(lower(COALESCE(i.provider_symbol, '')), '[^a-z0-9]', '', 'g') = %s THEN 0
                                WHEN %s <> '' AND regexp_replace(lower(COALESCE(i.ticker, '')), '[^a-z0-9]', '', 'g') = %s THEN 1
                                ELSE 2
                              END,
                              i.id
                            """,
                            (
                                exchange,
                                normalized_provider, normalized_provider,
                                normalized_ticker, normalized_ticker,
                                normalized_name, normalized_name,
                                normalized_provider, normalized_provider,
                                normalized_ticker, normalized_ticker,
                            ),
                        )
                        matches = cur.fetchall()
                else:
                    cur.execute(
                        """
                        SELECT i.id
                        FROM instruments i
                        JOIN exchanges e ON e.id = i.exchange_id
                        WHERE e.exchange_code = %s
                          AND i.instrument_type = %s
                          AND i.is_active = TRUE
                          AND (
                            UPPER(i.ticker) = UPPER(%s)
                            OR regexp_replace(lower(COALESCE(i.ticker, '')), '[^a-z0-9]', '', 'g') = %s
                            OR regexp_replace(lower(COALESCE(i.instrument_name, '')), '[^a-z0-9]', '', 'g') = %s
                          )
                        ORDER BY i.id
                        """,
                        (exchange, instrument_type, str(ticker).strip(), normalized_ticker, normalized_ticker),
                    )

                if kind != "index":
                    matches = cur.fetchall()
                if not matches:
                    return 0
                if len(matches) > 1:
                    raise ValueError(
                        f"Multiple canonical instruments match {ticker} ({exchange}, {instrument_type}): "
                        f"{[row[0] for row in matches]}"
                    )

                instrument_id = matches[0][0]
                cur.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM \"{table}\"
                    WHERE instrument_id = %s
                      AND candle_time >= %s
                      AND candle_time < (%s::date + INTERVAL '1 day')
                    """,
                    (instrument_id, start_date, end_date),
                )
                return int(cur.fetchone()[0] or 0)
    finally:
        conn.close()


UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
HOME = "https://www.nseindia.com"
PAGE = HOME + "/reports-indices-historical-index-data"
API = HOME + "/api/historicalOR/indicesHistory"
CHUNK_DAYS = 360

PAGE_HEADERS = {
    "User-Agent": UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document", "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none", "Sec-Fetch-User": "?1",
}
API_HEADERS = {
    "User-Agent": UA,
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate",
    "Referer": PAGE,
    "Sec-Fetch-Dest": "empty", "Sec-Fetch-Mode": "cors", "Sec-Fetch-Site": "same-origin",
}


class NSEClient:
    """Browser-like client: keeps cookies; tries requests, falls back to curl."""

    def __init__(self):
        self.session = requests.Session() if requests else None
        self.cookie_file = os.path.join(tempfile.gettempdir(), "nse_cookies.txt")
        if os.path.exists(self.cookie_file):
            os.remove(self.cookie_file)

    def _curl(self, url, headers):
        cmd = ["curl", "-sS", "-f", "-L", "--compressed", "-c", self.cookie_file, "-b", self.cookie_file]
        for k, v in headers.items():
            if k != "Accept-Encoding":
                cmd += ["-H", f"{k}: {v}"]
        out = subprocess.run(cmd + [url], capture_output=True, timeout=90)
        if out.returncode != 0:
            raise RuntimeError(out.stderr.decode(errors="replace").strip() or f"curl exit {out.returncode}")
        return out.stdout

    def get(self, url, headers):
        errors = []
        if self.session:
            try:
                r = self.session.get(url, headers=headers, timeout=60)
                r.raise_for_status()
                return r.content.decode("utf-8-sig", errors="replace")
            except Exception as e:
                errors.append(f"requests: {e}")
        if shutil.which("curl"):
            try:
                return self._curl(url, headers).decode("utf-8-sig", errors="replace")
            except Exception as e:
                errors.append(f"curl: {e}")
        if not self.session:
            errors.append("install 'requests' (pip install requests) for better results")
        raise RuntimeError(f"{url.split('?')[0]} -> " + " | ".join(errors))


def to_date(s):
    for fmt in ("%d-%b-%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s.strip(), fmt).date()
        except ValueError:
            pass


def clean_cell(c):
    c = c.strip()
    t = c.replace(",", "")
    try:
        float(t)
        return t
    except ValueError:
        return c


RENAME = {
    "EOD_TIMESTAMP": "Date",
    "HIT_TIMESTAMP": "Date",
    "TIMESTAMP": "Date",

    "EOD_OPEN_INDEX_VAL": "Open",
    "EOD_HIGH_INDEX_VAL": "High",
    "EOD_LOW_INDEX_VAL": "Low",
    "EOD_CLOSE_INDEX_VAL": "Close",

    # Add these two fields
    "EOD_POINT_CHANGE": "Points Change",
    "EOD_POINTS_CHANGE": "Points Change",
    "EOD_CHANGE_PERCENT": "Change %",
    "EOD_CHANGE_PERCENTAGE": "Change %",

    "HIT_TRADED_QTY": "Shares Traded",
    "HIT_TURN_OVER": "Turnover (Rs Cr)",
}
DROP = {"_id", "__v", "createdAt", "updatedAt", "EOD_INDEX_NAME", "HIT_INDEX_NAME_UPPER",
        "INDEX_NAME", "EOD_INDEX_NAME_UPPER"}
BASE_COLS = ["Date", "Open", "High", "Low", "Close", "Shares Traded", "Turnover (Rs Cr)"]


def norm_date(v):
    v = str(v).strip()
    if len(v) >= 10 and v[4:5] == "-" and v[:4].isdigit():       # 2025-10-13T00:00:00.000Z
        v = datetime.strptime(v[:10], "%Y-%m-%d").strftime("%d-%m-%Y")
    d = to_date(v)
    return d


def records_from_text(text):
    """NSE sends either JSON ({"data": [...]}) or CSV. Return a list of dicts."""
    t = text.lstrip()
    if t[:1] in ("{", "["):
        payload = json.loads(t)
        data = payload.get("data", payload) if isinstance(payload, dict) else payload
        if isinstance(data, dict):                    # {"indexCloseOnlineRecords": [...], "indexTurnoverRecords": [...]}
            data = [r for v in data.values() if isinstance(v, list) for r in v]
        if not isinstance(data, list):
            raise RuntimeError("Unexpected JSON from NSE: " + t[:200])
        return data
    if t[:1] == "<":
        raise RuntimeError("NSE returned an HTML page: " + t[:120])
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    if not rows:
        return []
    head = [h.strip() for h in rows[0]]
    return [dict(zip(head, r)) for r in rows[1:]]


VAL_COLS = ["P/E", "P/B", "Div Yield"]
VAL_URL = "https://niftyindices.com/Backpage.aspx/getpepbHistoricaldataDBtoString"
VAL_PAGE = "https://niftyindices.com/reports/historical-data"
VAL_HEADERS = {
    "User-Agent": UA,
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Content-Type": "application/json; charset=UTF-8",
    "Origin": "https://niftyindices.com",
    "Referer": VAL_PAGE,
    "X-Requested-With": "XMLHttpRequest",
}


def parse_any_date(s):
    for fmt in ("%d %b %Y", "%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(str(s).strip()[:11 if "%b" in fmt else 10].strip(), fmt).date()
        except ValueError:
            pass


def num_or_blank(v):
    v = str(v).strip().replace(",", "")
    try:
        float(v)
        return v
    except ValueError:
        return ""


def fetch_valuation(index, start, end):
    """P/E, P/B and Div Yield per date from niftyindices.com -> {date: (pe, pb, dy)}"""
    out = {}
    sess = requests.Session() if requests else None
    if sess:
        try:
            sess.get(VAL_PAGE, headers={"User-Agent": UA}, timeout=30)
        except Exception:
            pass
    cur = start
    while cur <= end:
        stop = min(cur + timedelta(days=CHUNK_DAYS - 1), end)
        cinfo = "{'name':'%s','startDate':'%s','endDate':'%s','indexName':'%s'}" % (
            index, cur.strftime("%d-%b-%Y"), stop.strftime("%d-%b-%Y"), index)
        body = json.dumps({"cinfo": cinfo})
        if sess:
            r = sess.post(VAL_URL, data=body, headers=VAL_HEADERS, timeout=60)
            r.raise_for_status()
            text, info = r.text, f"HTTP {r.status_code}, {r.headers.get('Content-Type', '?')}"
        else:
            req = urllib.request.Request(VAL_URL, data=body.encode(), headers=VAL_HEADERS, method="POST")
            with urllib.request.urlopen(req, timeout=60) as resp:
                text, info = resp.read().decode("utf-8", errors="replace"), f"HTTP {resp.status}"
        try:
            payload = json.loads(text)
        except ValueError:
            print("niftyindices raw reply:", info, repr(text[:300]))
            raise RuntimeError(f"niftyindices did not send JSON ({info}): {text[:60]!r}")
        recs = payload.get("d", [])
        if isinstance(recs, str):
            try:
                recs = json.loads(recs)
            except ValueError:
                print("niftyindices 'd' field:", repr(recs[:300]))
                raise RuntimeError(f"niftyindices 'd' field is not JSON: {recs[:60]!r}")
        if recs and not out:
            print("niftyindices fields:", list(recs[0].keys()))
        for rec in recs:
            low = {re.sub(r"[^a-z]", "", k.lower()): v for k, v in rec.items()}
            d = parse_any_date(low.get("date") or low.get("historicaldate") or "")
            if d:
                out[d] = (num_or_blank(low.get("pe", "")), num_or_blank(low.get("pb", "")),
                          num_or_blank(low.get("divyield", low.get("dividendyield", ""))))
        cur = stop + timedelta(days=1)
        time.sleep(1)
    return out


ARCHIVE = "https://archives.nseindia.com/content/indices/ind_close_all_{date}.csv"
MAX_FALLBACK_DAYS = 6000       # at most this many daily files are downloaded per index (~15 files/second)
CACHE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "valuation_cache.json")
MAX_DOWNLOADS_PER_RUN = 600     # daily files fetched per click; run again later for the rest (cached files are free)
REQUEST_DELAY = 0.3            # seconds each worker waits before a request, to stay under NSE's limit
GATE_BASE = 5                 # seconds to pause when NSE starts refusing requests (doubles each time, max 60)
VAL_STATE = {"broken": False}  # set once niftyindices.com has refused us, so it is not retried every time


# Until about Nov 2015 the daily files used the old "CNX ..." index names
NAME_ALIASES = {
    "nifty 50": ["cnx nifty", "s&p cnx nifty"],
    "nifty next 50": ["cnx nifty junior", "junior nifty"],
    "nifty bank": ["bank nifty", "cnx bank"],
    "nifty midcap 100": ["cnx midcap"],
    "nifty smallcap 100": ["cnx smallcap"],
    "nifty 100": ["cnx 100"], "nifty 200": ["cnx 200"], "nifty 500": ["cnx 500"],
    "nifty financial services": ["cnx finance", "nifty finance"],
    "nifty services sector": ["cnx service", "cnx services"],
}


def name_variants(want):
    out = {want, *NAME_ALIASES.get(want, [])}
    if want.startswith("nifty "):
        out.add("cnx " + want[6:])
    return out


def load_cache():
    try:
        with open(CACHE_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_cache(cache):
    try:
        with open(CACHE_FILE, "w", encoding="utf-8") as f:
            json.dump(cache, f)
    except Exception as e:
        print("could not write", CACHE_FILE, "-", e)


def valuation_from_daily_files(index, dates):
    """Backup source: the same daily files the 'Today only' button reads.
    Results are cached in valuation_cache.json, so each day is downloaded only once.
    -> ({date: (pe, pb, dy)}, first_error_text)"""
    from concurrent.futures import ThreadPoolExecutor
    want = re.sub(r"\s+", " ", index.strip().lower())
    cache = load_cache()
    variants = name_variants(want)
    ckey = lambda d: f"v2|{want}|{d:%Y-%m-%d}"          # v2: old "CNX ..." names are understood now
    out = {d: tuple(cache[ckey(d)]) for d in dates if cache.get(ckey(d))}
    todo = [d for d in dates if ckey(d) not in cache]          # [] in cache = known to have no data
    VAL_STATE["deferred"] = max(0, len(todo) - MAX_DOWNLOADS_PER_RUN)
    todo = todo[:MAX_DOWNLOADS_PER_RUN]                        # newest days first; the rest next time
    errors, done = [], [0]
    import threading
    lock, gate = threading.Lock(), {"until": 0.0, "hits": 0}

    def wait_gate():                       # every worker pauses while NSE is limiting us
        while True:
            with lock:
                delay = gate["until"] - time.time()
            if delay <= 0:
                return
            time.sleep(min(delay, 1))

    def punish(code):
        with lock:
            gate["hits"] += 1
            pause = min(GATE_BASE * 2 ** (gate["hits"] - 1), 60)
            if time.time() + pause > gate["until"]:
                gate["until"] = time.time() + pause
                print(f"   NSE is limiting requests (HTTP {code}); pausing {pause:g}s")

    def reward():
        with lock:
            gate["hits"] = 0

    good = sorted(out)[-1:]                # dates whose file is known to download fine (control files)

    def control_ok():
        """NSE answers 403 both for 'file does not exist' and for 'too many requests'.
        Re-download a file that is known to exist: if that works, the 403 just means 'no file'."""
        if not good:
            return False
        try:
            c = good[-1]
            req = urllib.request.Request(ARCHIVE.format(date=c.strftime("%d%m%Y")), headers={
                "User-Agent": "Mozilla/5.0", "Accept": "text/csv,*/*;q=0.8", "Referer": "https://www.nseindia.com/"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status == 200
        except Exception:
            return False

    def one(d):
        url = ARCHIVE.format(date=d.strftime("%d%m%Y"))
        for attempt in range(1, 8):
            wait_gate()
            if attempt == 1:
                time.sleep(REQUEST_DELAY)
            try:
                req = urllib.request.Request(url, headers={
                    "User-Agent": "Mozilla/5.0", "Accept": "text/csv,*/*;q=0.8",
                    "Referer": "https://www.nseindia.com/"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    text = resp.read().decode("utf-8-sig", errors="replace")
                rows = list(csv.reader(io.StringIO(text)))
                key = lambda h: re.sub(r"[^a-z]", "", h.lower())
                head = [key(h) for h in rows[0]]
                ni, pe, pb, dy = (head.index(k) if k in head else -1 for k in ("indexname", "pe", "pb", "divyield"))
                for r in rows[1:]:
                    if ni >= 0 and re.sub(r"\s+", " ", r[ni].strip().lower()) in variants:
                        g = lambda i: num_or_blank(r[i]) if 0 <= i < len(r) else ""
                        reward()
                        good.append(d)
                        return d, (g(pe), g(pb), g(dy)), True
                near = [r[ni].strip() for r in rows[1:] if ni >= 0 and re.search(r"nifty|cnx", r[ni], re.I)][:6]
                errors.append(f"{d:%d-%m-%Y}: '{index}' not in file; names there include {near}")
                reward()
                return d, None, True
            except urllib.error.HTTPError as e:
                if e.code == 404:                       # no file that day (holiday etc.)
                    errors.append(f"{d:%d-%m-%Y}: HTTP 404")
                    return d, None, True
                err = f"{d:%d-%m-%Y}: HTTP {e.code}"
                if e.code in (403, 429, 503):
                    if e.code == 403 and attempt == 1:  # first refusal: just try once more
                        time.sleep(0.5)
                        continue
                    if e.code == 403 and control_ok():
                        errors.append(f"{d:%d-%m-%Y}: HTTP 403 (no file for that day)")
                        return d, None, True            # file simply does not exist
                    punish(e.code)                      # real rate limit: everybody backs off, then retries
                    continue
            except Exception as e:
                err = f"{d:%d-%m-%Y}: {e}"
            time.sleep(attempt)
        errors.append(err)
        return d, None, False                           # temporary failure: do not cache

    if todo:
        print(f"   downloading {len(todo)} daily files ({len(dates) - len(todo)} already cached)")
    with ThreadPoolExecutor(max_workers=2) as ex:
        for d, v, final in ex.map(one, todo):
            done[0] += 1
            if v and any(v):
                out[d] = v
                cache[ckey(d)] = list(v)
            elif final:
                cache[ckey(d)] = []
            if done[0] % 100 == 0:
                print(f"   daily files: {done[0]}/{len(todo)}")
                save_cache(cache)
    if todo:
        save_cache(cache)
    return out, next((e for e in errors if "404" not in e), errors[0] if errors else "")


def history_csv(index, d_from, d_to, client=None):
    start = datetime.strptime(d_from, "%d-%m-%Y").date()
    end = datetime.strptime(d_to, "%d-%m-%Y").date()
    client = client or NSEClient()
    client.get(HOME, PAGE_HEADERS)                        # cookies
    client.get(PAGE, {**PAGE_HEADERS, "Sec-Fetch-Site": "same-origin", "Referer": HOME})
    table, extra, first = {}, [], True                    # table: date -> {column: value}
    cur = start
    while cur <= end:
        stop = min(cur + timedelta(days=CHUNK_DAYS - 1), end)
        q = urllib.parse.urlencode({"indexType": index, "from": cur.strftime("%d-%m-%Y"),
                                    "to": stop.strftime("%d-%m-%Y"), "csv": "true"},
                                   quote_via=urllib.parse.quote)
        for attempt in (1, 2, 3):
            try:
                recs = records_from_text(client.get(f"{API}?{q}", API_HEADERS))
                break
            except Exception:
                if attempt == 3:
                    raise
                time.sleep(2 * attempt)
                client.get(PAGE, {**PAGE_HEADERS, "Sec-Fetch-Site": "same-origin", "Referer": HOME})
        if first and recs:
            print("NSE fields:", list(recs[0].keys()))   # helps if columns need adjusting
            first = False
        for rec in recs:
            row, date = {}, None
            for k, v in rec.items():
                k = k.strip()
                if k in DROP or ("TIMESTAMP" in k.upper() and k not in RENAME):
                    continue
                name = RENAME.get(k, k)
                if name == "Date":
                    date = date or norm_date(v)
                    continue
                if isinstance(v, str):
                    v = clean_cell(v)
                row[name] = v
                if name not in BASE_COLS and name not in extra:
                    extra.append(name)
            if date is None:
                continue
            table.setdefault(date, {}).update(row)
        cur = stop + timedelta(days=1)
        time.sleep(1)
    if not table:
        raise ValueError("No data returned for this index / date range")

    warning = ""
    try:
        val = {} if VAL_STATE["broken"] else fetch_valuation(index, start, end)
        if not val and not VAL_STATE["broken"]:
            warning = "niftyindices.com returned no P/E, P/B, Div Yield data for this index/range"
        for d, (pe, pb, dy) in val.items():
            if d in table:
                table[d].update({"P/E": pe, "P/B": pb, "Div Yield": dy})
    except Exception as e:
        VAL_STATE["broken"] = True
        print("niftyindices is not usable, using the NSE daily files instead:", e)
        warning = ""
    # backup: fill days that still have no P/E, P/B, Div Yield from the NSE daily files
    empty = sorted((d for d, r in table.items()
                    if not (r.get("P/E") or r.get("P/B") or r.get("Div Yield"))), reverse=True)
    if empty:
        todo = empty[:MAX_FALLBACK_DAYS]
        got, first_err = valuation_from_daily_files(index, todo)
        for d, (pe, pb, dy) in got.items():
            table[d].update({"P/E": pe, "P/B": pb, "Div Yield": dy})
        left = len(empty) - len(got)
        if got:
            warning = (warning + " - " if warning else "") + f"{len(got)} days filled from NSE daily files"
        if VAL_STATE.get("deferred"):
            warning = (warning + "; " if warning else "") + (
                f"{VAL_STATE['deferred']} older days not downloaded yet (limit of {MAX_DOWNLOADS_PER_RUN} files per click "
                f"keeps NSE from blocking you) - click Download history again in a few minutes")
        elif left:
            warning = (warning + "; " if warning else "") + f"{left} days still have no P/E, P/B, Div Yield"
            if first_err:
                warning += f" (e.g. {first_err})"
    if warning:
        print("VALUATION NOTE:", index, "-", warning)

    used = {c for r in table.values() for c in r}
    cols = ([c for c in BASE_COLS[1:] if c in used] + ["Points Change", "Change %"] + VAL_COLS + [c for c in extra if c not in VAL_COLS and c not in ("Points Change", "Change %")])
    # Avoid duplicate column names
    cols = list(dict.fromkeys(cols))
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n")
    w.writerow(["Date"] + cols)
    for d in sorted(table):
        w.writerow([d.strftime("%d-%m-%Y")] + [table[d].get(c, "") for c in cols])
    return out.getvalue(), warning


# ---------------- Yahoo Finance (old stock source, no longer used by the page) ----------------
YAHOO_HOSTS = ["https://query1.finance.yahoo.com", "https://query2.finance.yahoo.com"]
YAHOO_HEADERS = {"User-Agent": UA, "Accept": "application/json,text/plain,*/*",
                 "Accept-Language": "en-US,en;q=0.9"}


def http_get_text(url, headers):
    if requests:
        r = requests.get(url, headers=headers, timeout=30)
        if r.status_code == 429:
            raise RuntimeError("Yahoo rate limit (429) - wait a minute and try again")
        r.raise_for_status()
        return r.text
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8", errors="replace")


def fmt_num(v, nd):
    if v is None:
        return ""
    return ("%.*f" % (nd, v)).rstrip("0").rstrip(".") if nd else str(int(v))


def yahoo_csv(symbol, d_from, d_to, interval="1d"):
    start = datetime.strptime(d_from, "%d-%m-%Y")
    end = datetime.strptime(d_to, "%d-%m-%Y") + timedelta(days=1)       # make "to" inclusive
    epoch = datetime(1970, 1, 1)
    q = urllib.parse.urlencode({"period1": int((start - epoch).total_seconds()),
                                "period2": int((end - epoch).total_seconds()),
                                "interval": interval, "events": "history", "includeAdjustedClose": "true"})
    path = "/v8/finance/chart/" + urllib.parse.quote(symbol, safe="") + "?" + q
    last_err = None
    for host in YAHOO_HOSTS:
        try:
            payload = json.loads(http_get_text(host + path, YAHOO_HEADERS))
            break
        except Exception as e:
            last_err = e
    else:
        raise RuntimeError(f"Yahoo request failed for {symbol}: {last_err}")

    chart = payload.get("chart", {})
    if chart.get("error"):
        raise ValueError(f"{symbol}: {chart['error'].get('description') or chart['error']}")
    res = (chart.get("result") or [None])[0]
    if not res or not res.get("timestamp"):
        raise ValueError(f"{symbol}: no data for this date range (check the symbol, e.g. RELIANCE.NS)")
    off = (res.get("meta") or {}).get("gmtoffset", 0) or 0
    quote = res["indicators"]["quote"][0]
    adj = ((res["indicators"].get("adjclose") or [{}])[0]).get("adjclose") or [None] * len(res["timestamp"])
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n")
    w.writerow(["Date", "Open", "High", "Low", "Close", "Adj Close", "Volume"])
    for i, ts in enumerate(res["timestamp"]):
        if quote["close"][i] is None:                  # holiday / missing candle
            continue
        d = (epoch + timedelta(seconds=ts + off)).strftime("%d-%m-%Y" if interval in ("1d", "1wk", "1mo") else "%Y-%m-%d %H:%M:%S")
        w.writerow([d, fmt_num(quote["open"][i], 2), fmt_num(quote["high"][i], 2), fmt_num(quote["low"][i], 2),
                    fmt_num(quote["close"][i], 2), fmt_num(adj[i], 4), fmt_num(quote["volume"][i], 0)])
    return out.getvalue()

def pg_size_pretty(size_bytes):
    units = ["bytes", "kB", "MB", "GB", "TB"]
    size = float(size_bytes)

    for unit in units:
        if size < 1024 or unit == "TB":
            if unit == "bytes":
                return f"{int(size)} bytes"
            return f"{size:.1f} {unit}"
        size /= 1024


def get_historical_inventory(cur):
    """Read inventory_statistics; never scan candle history for the monitor."""
    _ensure_inventory_statistics_table(cur)

    timeframes = ["daily", "60m", "25m", "15m", "5m", "1m"]
    inventory = {"indices": {}, "stocks": {}, "commodities": {}}

    cur.execute("""
        SELECT
            i.id,
            i.exchange_id,
            e.exchange_code,
            i.ticker,
            COALESCE(i.instrument_name, i.ticker) AS instrument,
            i.instrument_type,
            s.timeframe,
            s.total_rows,
            s.first_candle,
            s.latest_candle
        FROM inventory_statistics s
        JOIN instruments i ON i.id = s.instrument_id
        JOIN exchanges e ON e.id = i.exchange_id
        WHERE i.is_active = TRUE
          AND i.instrument_type IN ('INDEX', 'EQUITY', 'COMMODITY')
        ORDER BY i.instrument_name, s.timeframe
    """)

    for row in cur.fetchall():
        (instrument_id, exchange_id, exchange_code, ticker,
         instrument_name, instrument_type, timeframe, total_rows,
         first_date, latest_date) = row

        if instrument_type == "INDEX":
            category = "indices"
        elif instrument_type == "EQUITY":
            category = "stocks"
        elif instrument_type == "COMMODITY":
            category = "commodities"
        else:
            continue

        item = inventory[category].get(instrument_id)
        if item is None:
            item = {
                "id": instrument_id,
                "exchange_id": exchange_id,
                "exchange": exchange_code,
                "instrument": instrument_name,
            }
            for tf in timeframes:
                item[tf] = {
                    "count": 0,
                    "start_year": None,
                    "end_year": None,
                    "first_date": None,
                    "latest_date": None,
                }

            if category == "commodities":
                ticker_upper = str(ticker or "").strip().upper()
                match = re.search(r"-(\d{2}[A-Z]{3}\d{4})-FUT$", ticker_upper)
                expiry = None
                if match:
                    expiry_code = match.group(1)
                    try:
                        expiry = datetime.strptime(
                            expiry_code, "%d%b%Y"
                        ).strftime("%Y-%m-%d")
                    except ValueError:
                        expiry = expiry_code
                commodity = re.sub(
                    r"-\d{2}[A-Z]{3}\d{4}-FUT$", "", ticker_upper
                )
                item.update({
                    "commodity": commodity,
                    "contract": instrument_name,
                    "expiry": expiry,
                })

            inventory[category][instrument_id] = item

        if timeframe not in item:
            continue

        item[timeframe] = {
            "count": int(total_rows or 0),
            "start_year": first_date.year if first_date else None,
            "end_year": latest_date.year if latest_date else None,
            "first_date": first_date.strftime("%d-%m-%Y") if first_date else None,
            "latest_date": latest_date.strftime("%d-%m-%Y") if latest_date else None,
        }

    return {
        "indices": sorted(
            inventory["indices"].values(), key=lambda x: x["instrument"]
        ),
        "stocks": sorted(
            inventory["stocks"].values(), key=lambda x: x["instrument"]
        ),
        "commodities": sorted(
            inventory["commodities"].values(),
            key=lambda x: (x["commodity"], x["expiry"] or "")
        ),
    }


def rebuild_inventory_statistics():
    """One-time/full rebuild of inventory_statistics from all candle tables."""
    timeframe_tables = {
        "daily": {
            "indices": "indices_daily",
            "stocks": "market_daily",
            "commodities": "commodity_daily",
        },
        "60m": {
            "indices": "indices_60min",
            "stocks": "market_60min",
            "commodities": "commodity_60min",
        },
        "25m": {
            "indices": "indices_25min",
            "stocks": "market_25min",
            "commodities": "commodity_25min",
        },
        "15m": {
            "indices": "indices_15min",
            "stocks": "market_15min",
            "commodities": "commodity_15min",
        },
        "5m": {
            "indices": "indices_5min",
            "stocks": "market_5min",
            "commodities": "commodity_5min",
        },
        "1m": {
            "indices": "indices_1min",
            "stocks": "market_1min",
            "commodities": "commodity_1min",
        },
    }
    category_types = {
        "indices": "INDEX",
        "stocks": "EQUITY",
        "commodities": "COMMODITY",
    }

    conn = psycopg2.connect(**DB)
    try:
        with conn:
            with conn.cursor() as cur:
                _ensure_inventory_statistics_table(cur)
                cur.execute("TRUNCATE TABLE inventory_statistics")

                for timeframe, categories in timeframe_tables.items():
                    for category, table in categories.items():
                        cur.execute(
                            "SELECT to_regclass(%s)",
                            (f"public.{table}",),
                        )
                        if cur.fetchone()[0] is None:
                            print(f"SKIPPED {table}: table does not exist")
                            continue

                        instrument_type = category_types[category]
                        print(f"Rebuilding {table} ({timeframe})...")
                        cur.execute(
                            sql.SQL("""
                                INSERT INTO inventory_statistics (
                                    instrument_id, timeframe, total_rows,
                                    first_candle, latest_candle, updated_at
                                )
                                SELECT
                                    h.instrument_id,
                                    %s,
                                    COUNT(*),
                                    MIN(h.candle_time)::DATE,
                                    MAX(h.candle_time)::DATE,
                                    NOW()
                                FROM {} h
                                JOIN instruments i ON i.id = h.instrument_id
                                WHERE i.instrument_type = %s
                                GROUP BY h.instrument_id
                                ON CONFLICT (instrument_id, timeframe)
                                DO UPDATE SET
                                    total_rows = EXCLUDED.total_rows,
                                    first_candle = EXCLUDED.first_candle,
                                    latest_candle = EXCLUDED.latest_candle,
                                    updated_at = NOW()
                            """).format(sql.Identifier(table)),
                            (timeframe, instrument_type),
                        )
                        print(f"  Updated {cur.rowcount:,} instruments")

        print("Inventory statistics rebuild completed.")
    finally:
        conn.close()

    _invalidate_database_stats_cache()


def migrate_legacy_commodity_candles():
    """Copy legacy COMMODITY rows from market_* into commodity_* without deleting source rows."""
    timeframe_tables = {
        "1d": ("market_daily", "commodity_daily"),
        "60m": ("market_60min", "commodity_60min"),
        "25m": ("market_25min", "commodity_25min"),
        "15m": ("market_15min", "commodity_15min"),
        "5m": ("market_5min", "commodity_5min"),
        "1m": ("market_1min", "commodity_1min"),
    }
    required = {
        "instrument_id", "candle_time", "open", "high",
        "low", "close", "volume",
    }

    conn = psycopg2.connect(**DB)
    try:
        with conn:
            with conn.cursor() as cur:
                for timeframe, (source, target) in timeframe_tables.items():
                    cur.execute(
                        "SELECT to_regclass(%s), to_regclass(%s)",
                        (f"public.{source}", f"public.{target}"),
                    )
                    source_exists, target_exists = cur.fetchone()
                    if source_exists is None or target_exists is None:
                        print(f"SKIPPED {timeframe}: {source} or {target} is missing")
                        continue

                    cur.execute("""
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = %s
                          AND is_generated = 'NEVER'
                          AND is_identity = 'NO'
                        ORDER BY ordinal_position
                    """, (source,))
                    source_columns = {r[0] for r in cur.fetchall()}
                    cur.execute("""
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = %s
                          AND is_generated = 'NEVER'
                          AND is_identity = 'NO'
                        ORDER BY ordinal_position
                    """, (target,))
                    target_columns = {r[0] for r in cur.fetchall()}
                    common = source_columns & target_columns
                    if not required.issubset(common):
                        print(f"SKIPPED {timeframe}: required candle columns differ")
                        continue

                    # Create all destination monthly partitions before inserting.
                    cur.execute("""
                        SELECT c.relkind
                        FROM pg_class c
                        WHERE c.oid = to_regclass(%s)
                    """, (f"public.{target}",))
                    target_is_partitioned = cur.fetchone()[0] == "p"
                    if target_is_partitioned:
                        cur.execute(
                            sql.SQL("""
                                SELECT DISTINCT date_trunc('month', h.candle_time)
                                FROM {} h
                                JOIN instruments i ON i.id = h.instrument_id
                                WHERE i.instrument_type = 'COMMODITY'
                                ORDER BY 1
                            """).format(sql.Identifier(source))
                        )
                        for (month_start,) in cur.fetchall():
                            _ensure_partition(cur, target, month_start)

                    columns = sorted(common)
                    insert_columns = sql.SQL(", ").join(
                        sql.Identifier(c) for c in columns
                    )
                    select_columns = sql.SQL(", ").join(
                        sql.SQL("h.{}").format(sql.Identifier(c)) for c in columns
                    )
                    cur.execute(
                        sql.SQL("""
                            INSERT INTO {} ({})
                            SELECT {}
                            FROM {} h
                            JOIN instruments i ON i.id = h.instrument_id
                            WHERE i.instrument_type = 'COMMODITY'
                            ON CONFLICT (instrument_id, candle_time) DO NOTHING
                        """).format(
                            sql.Identifier(target), insert_columns,
                            select_columns, sql.Identifier(source),
                        )
                    )
                    print(
                        f"{timeframe}: copied {cur.rowcount:,} rows "
                        f"from {source} to {target}"
                    )
        print("Legacy commodity migration completed; source rows were retained.")
    finally:
        conn.close()

    _invalidate_database_stats_cache()


def get_database_stats():
    conn = psycopg2.connect(**DB)

    try:
        with conn.cursor() as cur:

            # --------------------------------
            # GET HISTORICAL INVENTORY
            # --------------------------------
            historical_inventory = get_historical_inventory(cur)

            # --------------------------------
            # DATABASE SUMMARY
            # --------------------------------
            cur.execute("""
                SELECT
                    current_database(),
                    COUNT(*),
                    pg_size_pretty(pg_database_size(current_database())),
                    ROUND(
                        pg_database_size(current_database())
                        / 1024.0 / 1024 / 1024,
                        2
                    )
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_type = 'BASE TABLE';
            """)

            db_name, total_tables, db_size, db_size_gb = cur.fetchone()

            # --------------------------------
            # GET PARENT TABLES
            # Exclude child partitions
            # --------------------------------
            cur.execute("""
                SELECT
                    p.oid,
                    p.relname,
                    p.relkind,
                    COALESCE(s.n_live_tup, 0) AS estimated_rows,
                    pg_table_size(p.oid) AS data_bytes,
                    pg_indexes_size(p.oid) AS index_bytes,
                    pg_total_relation_size(p.oid) AS total_bytes,

                    EXISTS (
                        SELECT 1
                        FROM pg_inherits i
                        WHERE i.inhparent = p.oid
                    ) AS has_partitions

                FROM pg_class p

                JOIN pg_namespace n
                    ON n.oid = p.relnamespace

                LEFT JOIN pg_stat_user_tables s
                    ON s.relid = p.oid

                WHERE n.nspname = 'public'
                  AND p.relkind IN ('r', 'p')

                  AND NOT EXISTS (
                      SELECT 1
                      FROM pg_inherits i
                      WHERE i.inhrelid = p.oid
                  )

                ORDER BY p.relname;
            """)

            parent_rows = cur.fetchall()

            tables = []

            # --------------------------------
            # PROCESS EACH PARENT TABLE
            # USE EXACT ROW COUNTS
            # --------------------------------
            for parent in parent_rows:

                (
                    parent_oid,
                    parent_name,
                    relkind,
                    estimated_rows,
                    data_bytes,
                    index_bytes,
                    total_bytes,
                    has_partitions
                ) = parent

                partitions = []

                if has_partitions:

                    cur.execute("""
                        SELECT
                            c.relname,
                            pg_table_size(c.oid),
                            pg_indexes_size(c.oid),
                            pg_total_relation_size(c.oid)

                        FROM pg_inherits i

                        JOIN pg_class c
                            ON c.oid = i.inhrelid

                        WHERE i.inhparent = %s

                        ORDER BY c.relname;
                    """, (parent_oid,))

                    child_rows = cur.fetchall()

                    estimated_rows = 0
                    data_bytes = 0
                    index_bytes = 0
                    total_bytes = 0

                    for child in child_rows:

                        (
                            child_name,
                            child_data,
                            child_index,
                            child_total
                        ) = child

                        # Fast planner estimate: avoid a full COUNT(*) scan
                        # over every monthly partition during a monitor refresh.
                        cur.execute("""
                            SELECT GREATEST(c.reltuples, 0)::bigint
                            FROM pg_class c
                            JOIN pg_namespace n ON n.oid = c.relnamespace
                            WHERE n.nspname = 'public' AND c.relname = %s
                        """, (child_name,))
                        child_row_count = int(cur.fetchone()[0] or 0)

                        estimated_rows += child_row_count
                        data_bytes += child_data
                        index_bytes += child_index
                        total_bytes += child_total

                        partitions.append({
                            "table": child_name,
                            "estimated_rows": child_row_count,
                            "data_size": pg_size_pretty(child_data),
                            "index_size": pg_size_pretty(child_index),
                            "total_size": pg_size_pretty(child_total),
                            "total_bytes": child_total
                        })

                else:

                    # Fast planner estimate for the storage overview.
                    cur.execute("""
                        SELECT GREATEST(reltuples, 0)::bigint
                        FROM pg_class
                        WHERE oid = %s
                    """, (parent_oid,))
                    estimated_rows = int(cur.fetchone()[0] or 0)

                tables.append({
                    "table": parent_name,
                    "estimated_rows": estimated_rows,
                    "data_size": pg_size_pretty(data_bytes),
                    "index_size": pg_size_pretty(index_bytes),
                    "total_size": pg_size_pretty(total_bytes),
                    "total_bytes": total_bytes,
                    "is_partitioned": has_partitions,
                    "partitions": partitions
                })

            # --------------------------------
            # RETURN DATABASE STATISTICS
            # --------------------------------
            return {
                "database": db_name,
                "total_tables": total_tables,
                "database_size": db_size,
                "database_size_gb": float(db_size_gb),
                "historical_inventory": historical_inventory,
                "tables": tables
            }

    finally:
        conn.close()



# Database monitor cache. A normal tab revisit reuses recent results; the
# Refresh Statistics button can call /db-stats?refresh=1 to force recalculation.
_DB_STATS_CACHE = {"created": 0.0, "data": None}
_DB_STATS_CACHE_TTL = 60.0
_DB_STATS_CACHE_LOCK = __import__("threading").Lock()


def _invalidate_database_stats_cache():
    with _DB_STATS_CACHE_LOCK:
        _DB_STATS_CACHE["data"] = None
        _DB_STATS_CACHE["created"] = 0.0


def get_cached_database_stats(force_refresh=False):
    now = time.monotonic()
    with _DB_STATS_CACHE_LOCK:
        cached = _DB_STATS_CACHE["data"]
        age = now - _DB_STATS_CACHE["created"]
        if not force_refresh and cached is not None and age < _DB_STATS_CACHE_TTL:
            return cached

        stats = get_database_stats()
        _DB_STATS_CACHE["data"] = stats
        _DB_STATS_CACHE["created"] = time.monotonic()
        return stats


class H(SimpleHTTPRequestHandler):

    def send_csv(self, data, warning=""):
        body = data if isinstance(data, bytes) else data.encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "text/csv; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))

        if warning:
            self.send_header(
                "X-Valuation-Warning",
                warning.encode("ascii", "ignore").decode().replace("\n", " ")[:300]
            )

        self.end_headers()
        self.wfile.write(body)

    def send_json(self, data, status=200):
        body = json.dumps(data).encode("utf-8")

        self.send_response(status)
        self.send_header(
            "Content-Type",
            "application/json; charset=utf-8"
        )
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)

        # --------------------------------
        # DATABASE STATISTICS
        # --------------------------------
        if u.path == "/db-stats":
            try:
                stats = get_cached_database_stats(force_refresh=q.get("refresh", ["0"])[0] == "1")
                self.send_json(stats)

            except Exception as e:
                print("DB STATS ERROR:", e)
                self.send_error(500, str(e))

        # --------------------------------
        # NSE DAILY CSV
        # --------------------------------
        elif u.path == "/csv":
            url = q.get("url", [""])[0]
            try:
                content, _path, _cached = get_nse_daily_csv_from_url(url)
                self.send_csv(content)
            except urllib.error.HTTPError as e:
                if e.code in (403, 503):
                    print(
                        f"NSE answered {e.code} for",
                        url.rsplit("/", 1)[-1],
                        "- NSE may be blocking or overloaded."
                    )
                self.send_error(502, f"HTTP Error {e.code}: {e.reason}")
            except Exception as e:
                self.send_error(502, str(e))

        # --------------------------------
        # DHAN STOCK HISTORY / TODAY
        # --------------------------------
        elif u.path in ("/stock-history", "/stock-today"):
            try:
                if dhan_loader is None:
                    raise RuntimeError(
                        f"dhan_loader could not be imported: {DHAN_IMPORT_ERROR}"
                    )

                ticker = q["ticker"][0]
                exchange = q.get("exchange", ["NSE"])[0]

                if u.path == "/stock-today":
                    interval = q.get("interval", ["1d"])[0]

                    print(
                        f"STOCK TODAY: {ticker}, "
                        f"exchange={exchange}, interval={interval}"
                    )

                    self.send_csv(
                        dhan_loader.today_csv(ticker, exchange, interval)
                    )

                else:
                    self.send_csv(
                        dhan_loader.history_csv(
                            ticker,
                            q["from"][0],
                            q["to"][0],
                            q.get("interval", ["1d"])[0],
                            exchange
                        )
                    )

            except Exception as e:
                msg = str(e).replace("\n", " ")[:300]
                print("STOCK ERROR:", msg)
                self.send_error(502, msg)

        # --------------------------------
        # MCX COMMODITY CONTRACT LOOKUP
        # --------------------------------
        elif u.path == "/commodity-contracts":
            try:
                if dhan_loader is None:
                    raise RuntimeError(
                        f"dhan_loader unavailable: {DHAN_IMPORT_ERROR}"
                    )
                contracts = dhan_loader.search_commodity_contracts(
                    q.get("search", [""])[0]
                )
                self.send_json(contracts)
            except Exception as e:
                msg = str(e).replace("\\n", " ")[:300]
                print("COMMODITY CONTRACT ERROR:", msg)
                self.send_error(502, msg)

        # --------------------------------
        # MCX COMMODITY HISTORY / TODAY
        # --------------------------------
        elif u.path in ("/commodity-history", "/commodity-today"):
            try:
                if dhan_loader is None:
                    raise RuntimeError(
                        f"dhan_loader unavailable: {DHAN_IMPORT_ERROR}"
                    )
                symbol = q["symbol"][0]
                security_id_value = q["security_id"][0]
                interval = q.get("interval", ["1d"])[0]
                if u.path == "/commodity-today":
                    today = datetime.now(dhan_loader.IST).strftime("%Y-%m-%d")
                    start = end = today
                else:
                    start = q["from"][0]
                    end = q["to"][0]
                print(
                    f"MCX COMMODITY: {symbol}, security_id={security_id_value}, "
                    f"interval={interval}, from={start}, to={end}"
                )
                self.send_csv(dhan_loader.commodity_history_csv(
                    symbol, security_id_value, start, end, interval
                ))
            except Exception as e:
                msg = str(e).replace("\\n", " ")[:300]
                print("COMMODITY ERROR:", msg)
                self.send_error(502, msg)

        # --------------------------------
        # YAHOO FINANCE
        # --------------------------------
        elif u.path == "/yahoo":
            try:
                self.send_csv(
                    yahoo_csv(
                        q["symbol"][0],
                        q["from"][0],
                        q["to"][0]
                    )
                )

            except Exception as e:
                msg = str(e).replace("\n", " ")[:300]
                print("YAHOO ERROR:", msg)
                self.send_error(502, msg)

        # --------------------------------
        # NSE HISTORICAL INDEX DATA
        # --------------------------------
        elif u.path == "/history":
            try:
                index = q["index"][0]
                start = q["from"][0]
                end = q["to"][0]
                interval = q.get("interval", ["1d"])[0].strip()

                print(f"INDEX HISTORY: {index}, interval={interval}")

                if interval in ("1d", "d", "daily"):
                    text, warning = history_csv(
                        index,
                        start,
                        end
                    )

                else:
                    if dhan_loader is None:
                        raise RuntimeError(
                            f"dhan_loader unavailable: {DHAN_IMPORT_ERROR}"
                        )

                    text = dhan_loader.index_history_csv(
                        index,
                        start,
                        end,
                        interval
                    )

                    warning = ""

                self.send_csv(text, warning)

            except Exception as e:
                msg = str(e).replace("\n", " ")[:300]
                print("HISTORY ERROR:", msg)
                self.send_error(502, msg)

        # --------------------------------
        # DEFAULT FILE SERVER
        # --------------------------------
        else:
            super().do_GET()

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)

        # Browser fallback/manual CSV persistence into the shared cache.
        if u.path == "/cache-daily":
            try:
                n = int(self.headers.get("Content-Length", 0))
                if n <= 0 or n > MAX_UPLOAD_BYTES:
                    raise ValueError("Empty or oversized cache request")
                body = json.loads(self.rfile.read(n))
                path = save_daily_csv(body.get("url", ""), body.get("text", ""))
                self.send_json({
                    "success": True,
                    "filename": os.path.basename(path),
                    "path": path,
                })
            except Exception as e:
                msg = str(e).replace("\n", " ")[:300]
                print("DAILY CACHE ERROR:", msg)
                self.send_json({"success": False, "error": msg}, 400)
            return

        if u.path != "/upload":
            self.send_error(404)
            return

        try:
            n = int(self.headers.get("Content-Length", 0))

            if n <= 0 or n > MAX_UPLOAD_BYTES:
                raise ValueError("Empty or too large request")

            body = json.loads(self.rfile.read(n))

            msg = upload_jobs(body["jobs"])
            code = 200

        except Exception as e:
            msg = str(e).replace("\n", " ")[:300]
            code = 400
            print("UPLOAD ERROR:", msg)

        data = msg.encode("utf-8")

        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()

        self.wfile.write(data)


# ========================================
# START SERVER
# ========================================

if __name__ == "__main__":

    print(
        "requests installed:", bool(requests),
        "| curl found:", bool(shutil.which("curl"))
    )

    if dhan_loader is None:
        print(
            "dhan_loader NOT available (stock tab will not work):",
            DHAN_IMPORT_ERROR
        )
    else:
        print("dhan_loader loaded (stock tab uses the Dhan API)")

    print("Open http://localhost:8000/workday_url.html")

    server = ThreadingHTTPServer(("0.0.0.0", 8000), H)
    server.daemon_threads = True
    server.request_queue_size = 32

    print("Server running at http://0.0.0.0:8000")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nServer stopped.")
    finally:
        server.server_close()
