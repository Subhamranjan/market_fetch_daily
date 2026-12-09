"""
db.py - PostgreSQL layer for the NSE/BSE loader.

Setup:
    pip install psycopg2-binary
    export DATABASE_URL="postgresql://USER:PASSWORD@HOST:5432/DBNAME"

In server.py, for POST /upload:
    from db import handle_upload
    status, text = handle_upload(request_body_bytes)   # body is the raw JSON bytes
    -> send `text` back with HTTP `status`
"""
import json
import os
import re
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import execute_values

IST = ZoneInfo("Asia/Kolkata")
UTC = timezone.utc
DSN = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/postgres")

# interval sent by the web page -> target table
MARKET_TABLES = {
    "1d": "market_daily",
    "60": "market_60min",
    "25": "market_25min",
    "15": "market_15min",
    "5": "market_5min",
    "1": "market_1min",
}

# canonical field -> accepted column names (first match wins)
ALIASES = {
    "time": ["datetime", "timestamp", "candle_time", "date", "index_date", "time"],
    "open": ["open", "open_index_value"],
    "high": ["high", "high_index_value"],
    "low": ["low", "low_index_value"],
    "close": ["close", "closing_index_value"],
    "volume": ["volume", "shares_traded"],
    "ticker": ["ticker", "index_name", "symbol"],
    "exchange": ["exchange"],
}


def connect():
    return psycopg2.connect(DSN)


def _find(cols, field):
    for name in ALIASES[field]:
        if name in cols:
            return cols.index(name)
    return -1


def parse_ts(v):
    """Return a tz-aware datetime. Date-only / naive values are treated as IST."""
    if isinstance(v, (int, float)):                       # epoch seconds or ms
        return datetime.fromtimestamp(v / 1000 if v > 1e11 else v, tz=UTC)
    s = str(v).strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return datetime.fromisoformat(s).replace(tzinfo=IST)
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=IST)


def _num(v):
    return None if v is None or v == "" else float(v)


def _int(v):
    return None if v is None or v == "" else int(float(v))


def ensure_partition(cur, table, ts):
    """Create the partition that holds ts (UTC bounds). Daily = yearly, intraday = monthly."""
    u = ts.astimezone(UTC)
    if table == "market_daily":
        name = f"{table}_{u.year}"
        lo, hi = datetime(u.year, 1, 1, tzinfo=UTC), datetime(u.year + 1, 1, 1, tzinfo=UTC)
    else:
        name = f"{table}_{u.year}_{u.month:02d}"
        ny, nm = (u.year + 1, 1) if u.month == 12 else (u.year, u.month + 1)
        lo, hi = datetime(u.year, u.month, 1, tzinfo=UTC), datetime(ny, nm, 1, tzinfo=UTC)
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {name} PARTITION OF {table} "
        f"FOR VALUES FROM ('{lo.isoformat(sep=' ')}') TO ('{hi.isoformat(sep=' ')}')"
    )


def get_instrument_id(cur, cache, exchange, ticker, kind):
    key = (exchange, ticker)
    if key in cache:
        return cache[key]
    cur.execute("SELECT id FROM exchanges WHERE exchange_code = %s", (exchange,))
    row = cur.fetchone()
    if not row:
        cur.execute(
            "INSERT INTO exchanges (exchange_code, exchange_name) VALUES (%s, %s) RETURNING id",
            (exchange, exchange),
        )
        row = cur.fetchone()
    exchange_id = row[0]
    cur.execute(
        """
        INSERT INTO instruments (exchange_id, ticker, instrument_name, instrument_type)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (exchange_id, ticker) DO UPDATE SET updated_at = NOW()
        RETURNING id
        """,
        (exchange_id, ticker, ticker, "INDEX" if kind == "index" else "EQUITY"),
    )
    cache[key] = cur.fetchone()[0]
    return cache[key]


def upload_jobs(jobs):
    summary = []
    with connect() as conn:                      # one transaction: all or nothing
        with conn.cursor() as cur:
            cache = {}
            for job in jobs:
                cols = job["columns"]
                kind = job.get("kind") or ("index" if "exchange" not in cols else "stock")
                interval = str(job.get("interval") or "1d")
                table = MARKET_TABLES.get(interval)
                if not table:
                    raise ValueError(f"Unsupported interval: {interval}")

                idx = {f: _find(cols, f) for f in ALIASES}
                for need in ("time", "open", "high", "low", "close", "ticker"):
                    if idx[need] < 0:
                        raise ValueError(f"Missing '{need}' column. Got: {cols}")

                batch, months = {}, set()
                for r in job["rows"]:
                    if r[idx["time"]] is None or r[idx["close"]] is None:
                        continue
                    ts = parse_ts(r[idx["time"]])
                    exch = (r[idx["exchange"]] if idx["exchange"] >= 0 else None) or "NSE"
                    inst = get_instrument_id(cur, cache, exch, str(r[idx["ticker"]]).strip(), kind)
                    vol = _int(r[idx["volume"]]) if idx["volume"] >= 0 else None
                    batch[(inst, ts)] = (
                        inst, ts,
                        _num(r[idx["open"]]), _num(r[idx["high"]]),
                        _num(r[idx["low"]]), _num(r[idx["close"]]), vol,
                    )
                    u = ts.astimezone(UTC)
                    months.add((u.year, u.month, ts))

                seen = set()
                for y, m, ts in months:
                    if (y, m if table != "market_daily" else 0) not in seen:
                        seen.add((y, m if table != "market_daily" else 0))
                        ensure_partition(cur, table, ts)

                if batch:
                    execute_values(
                        cur,
                        f"""
                        INSERT INTO {table} (instrument_id, candle_time, open, high, low, close, volume)
                        VALUES %s
                        ON CONFLICT (instrument_id, candle_time) DO UPDATE SET
                            open = EXCLUDED.open, high = EXCLUDED.high,
                            low = EXCLUDED.low, close = EXCLUDED.close,
                            volume = EXCLUDED.volume
                        """,
                        list(batch.values()),
                        page_size=5000,
                    )
                summary.append(f"{table}: {len(batch)} rows")
    return "Uploaded -> " + "; ".join(summary)


def handle_upload(body: bytes):
    try:
        return 200, upload_jobs(json.loads(body)["jobs"])
    except Exception as e:                       # report any failure back to the page
        return 400, f"Upload failed: {e}"
