"""Run:  python server.py   then open http://localhost:8000/workday_url.html
Serves the HTML page and fetches NSE data for it (no browser CORS problem).
  /csv?url=...                       daily index file from archives.nseindia.com
  /history?index=NIFTY 50&from=dd-mm-yyyy&to=dd-mm-yyyy
                                     historical index data (merged, oldest first)
  /stock-history?ticker=RELIANCE&from=yyyy-mm-dd&to=yyyy-mm-dd&interval=1d&exchange=NSE
                                     NSE/BSE stock candles from the Dhan API (see dhan_loader.py)
  /stock-today?ticker=RELIANCE&exchange=NSE
                                     today's candle from Dhan (built from 1-minute data)

Optional but recommended:  pip install requests
For the stock tab:         pip install requests pandas   (and fill in dhan_loader.py credentials)
"""
import csv, gzip, json, re, http.cookiejar, io, os, shutil, subprocess, tempfile, time
import urllib.request, urllib.parse
from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
from datetime import datetime, timedelta
from http.server import SimpleHTTPRequestHandler, HTTPServer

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
    name = "National Stock Exchange of India" if code == "NSE" else "BSE Limited"
    cur.execute("""INSERT INTO exchanges(exchange_code, exchange_name) VALUES (%s,%s)
                   ON CONFLICT(exchange_code) DO UPDATE SET exchange_name=EXCLUDED.exchange_name
                   RETURNING id""", (code, name))
    return cur.fetchone()[0]

def _instrument(cur, exchange_id, ticker, name, kind, provider_symbol=None):
    cur.execute("""INSERT INTO instruments(exchange_id,ticker,instrument_name,provider_symbol,instrument_type,is_active)
                   VALUES (%s,%s,%s,%s,%s,TRUE)
                   ON CONFLICT(exchange_id,ticker) DO UPDATE SET
                     instrument_name=EXCLUDED.instrument_name,
                     provider_symbol=COALESCE(EXCLUDED.provider_symbol,instruments.provider_symbol),
                     instrument_type=EXCLUDED.instrument_type, updated_at=NOW()
                   RETURNING id""", (exchange_id, ticker, name, provider_symbol, kind))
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

def _find_col(columns, *names):
    lookup = {_norm(c): i for i,c in enumerate(columns)}
    for name in names:
        if _norm(name) in lookup: return lookup[_norm(name)]
    return -1

def _get(row, i):
    return row[i] if i >= 0 and i < len(row) else None

def _number(v, required=False):
    if v is None or str(v).strip() in ("", "-"):
        if required: raise ValueError("A required OHLC value is blank")
        return None
    return float(str(v).replace(",", "").strip())

def _store_candles(cur, ticker, exchange, timeframe, columns, rows, kind="EQUITY"):
    is_index = kind == "INDEX"

    if is_index:
        table = INDEX_TABLES.get(timeframe)
    else:
        table = MARKET_TABLES.get(timeframe)

    if not table:
        raise ValueError(f"Unsupported timeframe: {timeframe}")

    exid = _ensure_exchange(cur, exchange)

    if is_index:
        # Match an existing index by ticker OR instrument name.
        # This avoids creating duplicate index instruments.
        search_key = re.sub(r"[^a-z0-9]", "", str(ticker).lower())

        cur.execute("""
            SELECT id, ticker, instrument_name
            FROM instruments
            WHERE exchange_id = %s
              AND instrument_type = 'INDEX'
              AND (
                  regexp_replace(lower(ticker), '[^a-z0-9]', '', 'g') = %s
                  OR
                  regexp_replace(lower(instrument_name), '[^a-z0-9]', '', 'g') = %s
              )
            ORDER BY id
        """, (exid, search_key, search_key))

        matches = cur.fetchall()

        if not matches:
            raise ValueError(
                f"Index '{ticker}' was not found in instruments for {exchange}. "
                "Check its ticker or instrument_name."
            )

        if len(matches) > 1:
            details = ", ".join(
                f"id={r[0]} ticker={r[1]} name={r[2]}" for r in matches
            )
            raise ValueError(
                f"Index '{ticker}' matches multiple instruments: {details}"
            )

        iid = matches[0][0]

        cur.execute(
            "INSERT INTO indices(instrument_id) VALUES (%s) "
            "ON CONFLICT(instrument_id) DO NOTHING",
            (iid,)
        )

    else:
        # Keep the existing stock instrument behaviour.
        iid = _instrument(cur, exid, ticker, ticker, kind, ticker)

    date_i = _find_col(
        columns, "Date", "Index Date", "candle_time", "timestamp", "index_date"
    )
    oi = _find_col(columns, "Open", "open_index_value", "open_index_val")
    hi = _find_col(columns, "High", "high_index_value", "high_index_val")
    lo = _find_col(columns, "Low", "low_index_value", "low_index_val")
    ci = _find_col(
        columns, "Close", "closing_index_value",
        "close_index_value", "close_index_val"
    )
    vi = _find_col(
        columns, "Volume", "Shares Traded", "shares_traded", "traded_qty"
    )

    if min(date_i, oi, hi, lo, ci) < 0:
        raise ValueError(
            f"{ticker}: CSV must contain Date, Open, High, Low and Close "
            f"columns; got {columns}"
        )

    prepared = []

    if is_index:
        turnover_i = _find_col(
            columns, "Turnover (Rs Cr)", "Turnover (Rs. Cr.)", "turnover_rs_cr"
        )
        point_i = _find_col(
            columns, "Points Change", "point_change", "EOD_POINT_CHANGE"
        )
        change_i = _find_col(
            columns, "Change %", "Change(%)", "change",
            "EOD_CHANGE_PERCENT"
        )
        pe_i = _find_col(columns, "P/E", "pe")
        pb_i = _find_col(columns, "P/B", "pb")
        yield_i = _find_col(
            columns, "Div Yield", "div_yield", "Dividend Yield"
        )

        def optional_int(value):
            if value is None or str(value).strip() in ("", "-"):
                return None
            return int(float(str(value).replace(",", "").strip()))

        for row in rows:
            rawdate = _get(row, date_i)
            if rawdate in (None, ""):
                continue

            try:
                stamp = _as_timestamp(rawdate, timeframe == "1d")
            except ValueError:
                # Also accept NSE dates such as 09-Dec-2026.
                if timeframe != "1d":
                    raise
                d = datetime.strptime(
                    str(rawdate).strip(), "%d-%b-%Y"
                ).date()
                stamp = datetime(
                    d.year, d.month, d.day,
                    9, 15,
                    tzinfo=__import__("zoneinfo").ZoneInfo(IST_TZ)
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

        if prepared:
            if timeframe == "1d":
                execute_values(cur, """
                    INSERT INTO indices_daily (
                        instrument_id, candle_time, open, high, low, close,
                        shares_traded, point_change, change,
                        turnover_rs_cr, p_e, p_b, div_yield
                    )
                    VALUES %s
                    ON CONFLICT (instrument_id, candle_time) DO NOTHING
                """, prepared, page_size=1000)
            else:
                execute_values(cur, f"""
                    INSERT INTO "{table}" (
                        instrument_id, candle_time, open, high, low, close,
                        shares_traded, point_change, change
                    )
                    VALUES %s
                    ON CONFLICT (instrument_id, candle_time) DO NOTHING
                """, [r[:9] for r in prepared], page_size=1000)

            inserted = max(cur.rowcount, 0)
        else:
            inserted = 0

    else:
        # Existing stock candle handling.
        prepared = []

        for row in rows:
            rawdate = _get(row, date_i)
            if rawdate in (None, ""):
                continue

            stamp = _as_timestamp(rawdate, timeframe == "1d")
            prepared.append((
                iid,
                stamp,
                _number(_get(row, oi), True),
                _number(_get(row, hi), True),
                _number(_get(row, lo), True),
                _number(_get(row, ci), True),
                int(float(_get(row, vi) or 0)) if vi >= 0 else None
            ))

        for _, stamp, *_ in prepared:
            _ensure_partition(cur, table, stamp)

        if prepared:
            execute_values(cur, f"""
                INSERT INTO "{table}" (
                    instrument_id, candle_time, open, high, low, close, volume
                )
                VALUES %s
                ON CONFLICT (instrument_id, candle_time) DO NOTHING
            """, prepared, page_size=1000)

            inserted = max(cur.rowcount, 0)
        else:
            inserted = 0

    cur.execute("""
        INSERT INTO data_ingestion_runs (
            instrument_id, provider, timeframe,
            data_start_time, data_end_time, completed_at,
            status, rows_received, rows_inserted, metadata
        )
        VALUES (%s,%s,%s,%s,%s,NOW(),'SUCCESS',%s,%s,%s::jsonb)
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
            "table": table
        })
    ))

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
                    if kind == "daily_indices":
                        ni=_find_col(columns,"Index Name","index_name")
                        if ni < 0: raise ValueError("Daily NSE file is missing Index Name")
                        groups={}
                        for row in rows:
                            name=str(_get(row,ni) or "").strip()
                            if name: groups.setdefault(name,[]).append(row)
                        for name, group in groups.items():
                            received, inserted=_store_candles(cur,name,"NSE","1d",columns,group,"INDEX")
                            messages.append(f"{name}: {inserted}/{received} daily candles inserted")
                    else:
                        ticker=str(job.get("ticker") or "").strip().upper()
                        exchange=str(job.get("exchange") or "NSE").upper()
                        timeframe=str(job.get("timeframe") or "1d")
                        if not ticker: raise ValueError("Ticker is missing in upload job")
                        if exchange not in ("NSE","BSE"): raise ValueError("Exchange must be NSE or BSE")
                        itype="INDEX" if kind == "index" else "EQUITY"
                        received, inserted=_store_candles(cur,ticker,exchange,timeframe,columns,rows,itype)
                        messages.append(f"{ticker} ({exchange}) {timeframe}: {inserted}/{received} candles inserted")
        return "Upload completed. " + "; ".join(messages)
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
                out[d] = (num_or_blank(low.get("pe", "")), num_or_blank(low<!DOCTYPE html>
<html lang="en">


<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>NSE + Yahoo Finance Historical Data</title>
    <style>
        * {
            box-sizing: border-box
        }


        body {
            font-family: system-ui, Arial, sans-serif;
            max-width: 1000px;
            margin: 24px auto;
            padding: 0 16px;
            color: #222
        }


        button,
        input,
        textarea,
        select {
            font: inherit
        }


        label {
            display: block;
            margin-top: 14px;
            font-weight: 600
        }


        input,
        textarea {
            width: 100%;
            padding: 8px;
            border: 1px solid #bbb;
            border-radius: 4px
        }


        textarea {
            height: 130px;
            font-family: monospace
        }


        button {
            margin-top: 12px;
            padding: 9px 15px;
            cursor: pointer;
            border: 1px solid #bbb;
            background: #f5f5f5;
            border-radius: 6px
        }


        button:hover {
            background: #e5e7eb
        }


        .row {
            display: flex;
            gap: 12px;
            flex-wrap: wrap
        }


        .row>div {
            flex: 1;
            min-width: 160px
        }


        .bar {
            display: flex;
            gap: 8px;
            flex-wrap: wrap;
            align-items: center;
            border-bottom: 2px solid #ddd;
            padding-bottom: 10px;
            position: sticky;
            top: 0;
            background: white;
            z-index: 5
        }


        .bar button {
            margin: 0
        }


        .bar .spacer {
            flex: 1
        }


        .tab.active {
            background: #1f2937;
            color: white
        }


        .panel {
            display: none
        }


        .panel.active {
            display: block
        }


        .status {
            margin-top: 14px;
            font-size: 14px;
            overflow-wrap: anywhere
        }


        .err {
            color: #b91c1c
        }


        #out {
            margin-top: 20px;
            padding: 12px;
            background: #f3f4f6;
            border-radius: 6px;
            overflow-wrap: anywhere
        }


        .tablewrap {
            margin-top: 10px;
            overflow: auto;
            max-height: 480px;
            border: 1px solid #ddd
        }


        table {
            border-collapse: collapse;
            font-size: 13px;
            width: 100%
        }


        th,
        td {
            border: 1px solid #ddd;
            padding: 5px 8px;
            white-space: nowrap;
            text-align: left
        }


        th {
            background: #f3f4f6;
            position: sticky;
            top: 0
        }


        .outbox {
            height: 260px;
            font-size: 12px
        }


        .outhead {
            display: flex;
            gap: 10px;
            align-items: center;
            margin-top: 25px;
            flex-wrap: wrap
        }


        .outhead h3 {
            margin: 0
        }


        .outhead input {
            width: 180px
        }


        .outbtns button {
            margin-right: 8px
        }


        .idxlist {
            margin-top: 8px;
            max-height: 280px;
            overflow: auto;
            border: 1px solid #ddd;
            border-radius: 6px;
            padding: 8px;
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 4px 12px
        }


        .idxlist label {
            margin: 0;
            font-weight: 400;
            font-size: 13px;
            cursor: pointer
        }


        .idxlist input {
            width: auto;
            margin-right: 6px
        }


        small {
            color: #555
        }


        select {
            padding: 8px;
            border: 1px solid #bbb;
            border-radius: 4px;
            width: 100%
        }


        /* Download progress bar */
        .download-progress {
            margin-top: 14px;
            margin-bottom: 14px;
            width: 100%;
        }


        .progress-info {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 6px;
            font-size: 13px;
        }


        .progress-info span:last-child {
            font-weight: 600;
        }


        .download-progress progress {
            width: 100%;
            height: 16px;
            border: none;
            border-radius: 10px;
            overflow: hidden;
            appearance: none;
            -webkit-appearance: none;
        }


        .download-progress progress::-webkit-progress-bar {
            background: #e5e7eb;
            border-radius: 10px;
        }


        .download-progress progress::-webkit-progress-value {
            background: #2563eb;
            border-radius: 10px;
            transition: width 0.3s ease;
        }


        .download-progress progress::-moz-progress-bar {
            background: #2563eb;
            border-radius: 10px;
        }


        @media(max-width:600px) {
            body {
                margin: 12px auto
            }


            .bar .spacer {
                display: none
            }


            .bar button {
                font-size: 12px
            }


            .row {
                gap: 4px
            }
        }
    </style>
</head>


<body>


    <div class="bar">
        <button class="tab active" id="tabBtnDaily" onclick="showTab('Daily')">Workday + Dynamic URL</button>
        <button class="tab" id="tabBtnHist" onclick="showTab('Hist')">Historical index data</button>
        <button class="tab" id="tabBtnStock" onclick="showTab('Stock')">Dhan stocks (NSE / BSE)</button>
        <span class="spacer"></span>
        <button id="fmtBtn" onclick="toggleFormat()">Output: SQL ⇄ JSON</button>
    </div>


    <!-- DAILY CSV -->
    <div class="panel active" id="panelDaily">
        <h2>Workday + Dynamic URL</h2>


        <label>URL template (use {date} for ddmmyyyy)</label>
        <input id="tpl" value="
https://archives.nseindia.com/content/indices/ind_close_all_{date}.csv">


        <div class="row">
            <div>
                <label>Start date (dd/mm/yyyy)</label>
                <input id="start" placeholder="empty = today">
            </div>
            <div><label>Days (+1 next, -1 previous)</label><input id="days" type="number" value="-1"></div>
        </div>


        <label>Holidays (dd/mm/yyyy, one per line)</label>
        <textarea id="hol">15/01/2026
            26/01/2026
            19/02/2026
            03/03/2026
            19/03/2026
            26/03/2026
            31/03/2026
            01/04/2026
            03/04/2026
            14/04/2026
            01/05/2026
            28/05/2026
            26/06/2026
            26/08/2026
            14/09/2026
            02/10/2026
            20/10/2026
            10/11/2026
            24/11/2026
            25/12/2026</textarea>


        <button onclick="run()">Generate and load CSV</button>
        <div id="out"></div>
        <div id="status" class="status"></div>


        <div id="fallback" style="display:none">
            <p>Automatic loading failed. Start <code>python server.py</code> and open the app through its local server,
                or load a CSV manually.</p>
            <input type="file" id="file" accept=".csv,text/csv">
        </div>


        <div id="csvwrap" class="tablewrap" style="display:none"></div>


        <div id="dOutBox" style="display:none">
            <div class="outhead">
                <h3 id="dOutTitle">SQL</h3>
                <span id="dTblWrap">Table: <input id="dTbl" value="market_daily" oninput="refreshOut('d')"></span>
                <label style="display:inline;font-weight:400;margin:0"><input type="checkbox" id="dOnly"
                        style="width:auto" onchange="refreshOut('d')"> Only selected indices (<span
                        id="dOnlyName">1</span>)</label>
            </div>
            <textarea id="dOut" class="outbox" readonly></textarea>
            <div class="outbtns">
                <button onclick="copyOut('d')">Copy</button>
                <!-- daily (dOutBox) -->
                <button onclick="uploadDB('d')">Upload to DB</button>
                <button onclick="downloadOut('d')">Download</button>
            </div>
        </div>
    </div>


    <!-- HISTORICAL INDEX DATA -->
    <div class="panel" id="panelHist">
        <h2>Historical index data</h2>


        <p>
            <small>
                Requires server.py. SQL output combines selected indices into one table
                using a ticker column. Upload to DB keeps each index in its own table.
            </small>
        </p>


        <!-- Date and interval controls -->
        <div class="row">
            <div>
                <label>From</label>
                <input id="hFrom" type="date" value="2025-10-13">
            </div>


            <div>
                <label>To</label>
                <input id="hTo" type="date" value="2026-10-12">
            </div>


            <div>
                <label>Daily file date</label>
                <input id="hDay" type="date">
            </div>


            <div>
                <label>Interval</label>
                <select id="hInterval">
                    <option value="1d">Daily</option>
                    <option value="60">60 minutes</option>
                    <option value="25">25 minutes</option>
                    <option value="15">15 minutes</option>
                    <option value="5">5 minutes</option>
                    <option value="1">1 minute</option>
                </select>
            </div>
        </div>


        <!-- Existing index selection controls -->
        <label>
            Filter indices <span id="idxCount"></span>
        </label>


        <input id="idxFilter" placeholder="bank, pharma, nifty 50..." oninput="renderIndexList()">


        <button onclick="pickAll(true)">Select shown</button>
        <button onclick="pickAll(false)">Clear shown</button>
        <button onclick="loadIndexNames()">Load names from daily file</button>


        <div id="idxList" class="idxlist"></div>


        <!-- Download buttons -->
        <button onclick="loadHistory()">Download history</button>
        <button onclick="loadTodayOnly()">Today only</button>


        <div id="hStatus" class="status"></div>
        <div id="hProgressWrap" class="download-progress" hidden>
            <div class="progress-info">
                <span id="hProgressText">Waiting...</span>
                <span id="hProgressPct">0%</span>
            </div>
            <progress id="hProgress" value="0" max="100"></progress>
        </div>


        <!-- Downloaded data -->
        <div id="hTools" style="display:none">
            <label style="display:inline">
                Show index
                <select id="hViewSel" onchange="hView=this.value;renderHTable()"></select>
            </label>


            <button onclick="hDownloadCSV()">Save CSV</button>
            <button onclick="copyText(hCSV())">Copy CSV</button>
        </div>


        <div id="hWrap" class="tablewrap" style="display:none"></div>


        <!-- SQL / JSON output: same controls as the Stock tab -->
        <div id="hOutBox" style="display:none">
            <div class="outhead">
                <h3 id="hOutTitle">SQL</h3>
                <span id="hTblWrap">
                    Table:
                    <input id="hTbl" value="index_history" oninput="refreshOut('h')">
                </span>
            </div>
            <textarea id="hOut" class="outbox" readonly></textarea>
            <div class="outbtns">
                <button onclick="copyOut('h')">Copy</button>
                <button onclick="downloadOut('h')">Download</button>
                <button onclick="uploadDB('h')">Upload to DB</button>
                <button onclick="appendToday()">Append latest day</button>
            </div>
        </div>
    </div>


    <!-- STOCK DATA -->
    <div class="panel" id="panelStock">
        <h2>NSE / BSE stock history (Dhan API)</h2>
        <p><small>Use exchange symbols such as RELIANCE or TCS (a trailing .NS or .BO is removed automatically; the
                Exchange box decides NSE or BSE). SQL and JSON output include an exchange column (NSE or BSE) so
                NSE and BSE rows stay separate. Requires server.py with dhan_loader.py and your Dhan credentials. Daily
                history is up to the previous trading day; use "Today only" for today's candle (built from 1-minute
                data).</small></p>


        <label>Stock symbols</label>
        <input id="sTickers" value="RELIANCE,TCS" placeholder="RELIANCE,TCS,INFY">


        <div class="row">
            <div><label>From</label><input id="sFrom" type="date" value="2025-10-13"></div>
            <div><label>To (inclusive)</label><input id="sTo" type="date" value="2026-10-12"></div>
            <div><label>Interval</label>
                <select id="sInterval">
                    <option value="1d">Daily</option>
                    <option value="60">60 minutes</option>
                    <option value="25">25 minutes</option>
                    <option value="15">15 minutes</option>
                    <option value="5">5 minutes</option>
                    <option value="1">1 minute</option>
                </select>
            </div>
            <div><label>Exchange</label>
                <select id="sExchange">
                    <option value="NSE">NSE</option>
                    <option value="BSE">BSE</option>
                </select>
            </div>
        </div>


        <button onclick="loadStockHistory()">Download stock history</button>


        <!-- Today data  -->
        <button onclick="loadStockTodayOnly()">Today only (Selected Interval)</button>


        <div id="sStatus" class="status"></div>
        <div id="sProgressWrap" class="download-progress" hidden>
            <div class="progress-info">
                <span id="sProgressText">Waiting...</span>
                <span id="sProgressPct">0%</span>
            </div>
            <progress id="sProgress" value="0" max="100"></progress>
        </div>
        <div id="sTools" style="display:none">
            <label style="display:inline">Show ticker <select id="sViewSel"
                    onchange="sView=this.value;renderSTable()"></select></label>
            <button onclick="sDownloadCSV()">Save CSV</button>
            <button onclick="copyText(sCSV())">Copy CSV</button>
        </div>
        <div id="sWrap" class="tablewrap" style="display:none"></div>
        <div id="sOutBox" style="display:none">
            <div class="outhead">
                <h3 id="sOutTitle">SQL</h3>
                <span id="sTblWrap">
                    Table:
                    <input id="sTbl" value="stock_history" oninput="refreshOut('s')">
                </span>
            </div>
            <textarea id="sOut" class="outbox" readonly></textarea>
            <div class="outbtns">
                <button onclick="copyOut('s')">Copy</button>
                <button onclick="downloadOut('s')">Download</button>
                <button onclick="uploadDB('s')">Upload to DB</button>
            </div>
        </div>
    </div>


    <script>
        "use strict";


        let outFormat = "sql";
        const DATA = {d: null, h: null, s: null};
        const OUTNAME = {d: "market_daily", h: "index_history", s: "stock_history"};
        document.getElementById("start").value = new Date().toLocaleDateString("en-GB");


        function showTab(name) {
            for (const n of ["Daily", "Hist", "Stock"]) {
                document.getElementById("panel" + n).classList.toggle("active", n === name);
                document.getElementById("tabBtn" + n).classList.toggle("active", n === name);
            }
        }


        function formatBytes(bytes) {
            if (bytes < 1024) return bytes + " B";
            if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + " KB";
            return (bytes / (1024 * 1024)).toFixed(2) + " MB";
        }


        async function readResponseWithProgress(response, prefix, label = "Downloading") {
            const progress = document.getElementById(prefix + "Progress");
            const text = document.getElementById(prefix + "ProgressText");
            const pct = document.getElementById(prefix + "ProgressPct");
            const wrap = document.getElementById(prefix + "ProgressWrap");


            wrap.hidden = false;


            const total = Number(response.headers.get("Content-Length")) || 0;
            const reader = response.body.getReader();
            const decoder = new TextDecoder("utf-8");


            let received = 0;
            let result = "";


            while (true) {
                const {done, value} = await reader.read();


                if (done) break;


                received += value.length;
                result += decoder.decode(value, {stream: true});


                if (total > 0) {
                    const percentage = Math.min(100, Math.round(received / total * 100));


                    progress.max = 100;
                    progress.value = percentage;
                    pct.textContent = percentage + "%";


                    text.textContent =
                        `${label}: ${formatBytes(received)} / ${formatBytes(total)}`;
                } else {
                    // Content-Length is missing: show downloaded bytes,
                    // but don't display a misleading percentage.
                    progress.removeAttribute("value");
                    pct.textContent = formatBytes(received);
                    text.textContent = `${label}: ${formatBytes(received)} received`;
                }
            }


            result += decoder.decode();


            // The response has finished downloading.
            progress.max = 100;
            progress.value = 100;
            pct.textContent = "100%";
            text.textContent = `Downloaded ${formatBytes(received)}`;


            return result;
        }


        function addChangeColumns(rows, minDate) {
            if (!rows || rows.length < 2) return rows;


            // Tab 1 name -> Tab 2 name (first match in the source wins)
            const MAP = [
                ["Date", ["index_date", "date"]],
                ["Open", ["open_index_value", "open"]],
                ["High", ["high_index_value", "high"]],
                ["Low", ["low_index_value", "low"]],
                ["Close", ["closing_index_value", "close"]],
                ["Shares Traded", ["volume", "shares_traded"]],
                ["Turnover (Rs Cr)", ["turnover_rs_cr", "turnover"]],
                ["P/E", ["p_e"]],
                ["P/B", ["p_b"]],
                ["Div Yield", ["div_yield"]]
            ];
            const PT = ["points_change", "point_change"];
            const PCT = ["change", "change_percent", "change_percentage"];


            const src = rows[0].map(colName);
            const find = c => {for (const x of c) {const i = src.indexOf(x); if (i !== -1) return i;} return -1;};


            const used = new Set();
            const cols = [];                                   // [header, sourceIndex]
            for (const [name, cands] of MAP) {
                const i = find(cands);
                if (i !== -1) {cols.push([name, i]); used.add(i);}
            }
            const iPt = find(PT), iPct = find(PCT);
            if (iPt !== -1) used.add(iPt);
            if (iPct !== -1) used.add(iPct);
            const iName = src.indexOf("index_name");
            if (iName !== -1) used.add(iName);
            // keep any other unmapped columns (Index Name is dropped)
            src.forEach((_, i) => {if (!used.has(i)) cols.push([String(rows[0][i]).trim(), i]);});


            const headers = [...cols.map(c => c[0]), "Point Change", "Change %"];
            const iDate = headers.indexOf("Date");
            const iClose = headers.indexOf("Close");
            const iP = headers.length - 2, iC = headers.length - 1;


            const fixNum = v => {                              // "-.44" -> "-0.44"
                v = String(v ?? "").trim();
                return /^-?\.\d+$/.test(v) ? v.replace(".", "0.") : v;
            };


            const body = rows.slice(1).map(r => [
                ...cols.map(([, i]) => String(r[i] ?? "").trim()),
                iPt !== -1 ? fixNum(r[iPt]) : "",
                iPct !== -1 ? fixNum(r[iPct]) : ""
            ]);


            // chronological order so previous close is correct
            const dk = s => {
                const value = String(s).trim();


                let m = value.match(/^(\d{2})-(\d{2})-(\d{4})(?:[T\s].*)?$/);
                if (m) return +(m[3] + m[2] + m[1]);


                m = value.match(/^(\d{4})-(\d{2})-(\d{2})(?:[T\s].*)?$/);
                return m ? +(m[1] + m[2] + m[3]) : NaN;
            };
            const order = body.map((_, i) => i);
            if (iDate !== -1) order.sort((a, b) => dk(body[a][iDate]) - dk(body[b][iDate]) || a - b);


            let prev = null;
            for (const idx of order) {
                const row = body[idx];
                const close = Number(row[iClose]);
                if (Number.isFinite(close) && row[iClose] !== "") {
                    if (prev !== null) {
                        if (row[iP] === "") row[iP] = (close - prev).toFixed(2);
                        if (row[iC] === "" && prev !== 0) row[iC] = (((close - prev) / prev) * 100).toFixed(2);
                    }
                    prev = close;
                }
            }
            if (minDate && iDate !== -1) {
                const mk = +minDate.replace(/-/g, "");
                return [headers, ...body.filter(r => dk(r[iDate]) >= mk)];
            }
            return [headers, ...body];
        }


        function toggleFormat() {
            outFormat = outFormat === "sql" ? "json" : "sql";
            ["d", "h", "s"].forEach(refreshOut);
        }
        const colName = h => String(h ?? "").trim().replace(/^\uFEFF/, "").toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
        const normName = x => String(x ?? "").toLowerCase().replace(/\s+/g, " ").trim();


        function sqlValue(value) {
            const v = String(value ?? "").trim();
            if (v === "" || v === "-") return "NULL";
            const m = v.match(/^(\d{2})-(\d{2})-(\d{4})$/);
            if (m) return `'${m[3]}-${m[2]}-${m[1]}'`;
            if (/^-?\d+(\.\d+)?$/.test(v)) return v;
            return "'" + v.replace(/'/g, "''") + "'";
        }
        function quoteIdentifier(name) {
            return '"' + String(name).replace(/"/g, '""') + '"';
        }
        function toSQL(rows, table) {
            if (!Array.isArray(rows) || rows.length < 2) return "-- No data rows available.";
            const cols = rows[0].map(colName);
            if (cols.some(c => !c)) throw new Error("Empty or invalid column name.");
            if (new Set(cols).size !== cols.length) throw new Error("Duplicate column names found.");
            const t = String(table ?? "").trim();
            if (!/^[a-z_][a-z0-9_]*$/.test(t)) {
                throw new Error("Invalid table name. Use lowercase letters, digits and underscores.");
            }
            const values = rows.slice(1).map(row => {
                if (row.length !== rows[0].length) throw new Error("CSV row column count mismatch.");
                return "(" + row.map(sqlValue).join(", ") + ")";
            }).join(",\n");
            return `INSERT INTO ${quoteIdentifier(t)} (${cols.map(quoteIdentifier).join(", ")}) VALUES\n${values};`;
        }
        function toJSON(rows) {
            if (!rows || !rows.length) return [];
            const keys = rows[0].map(k => String(k ?? "").trim().replace(/^\uFEFF/, ""));
            return rows.slice(1).map(row => {
                const obj = {};
                keys.forEach((k, i) => {
                    const v = String(row[i] ?? "").trim();
                    obj[k] = v !== "" && Number.isFinite(Number(v)) ? Number(v) : v;
                });
                return obj;
            });
        }
        function stockTableFor(ticker) {
            let t = String(ticker).toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
            if (!t || /^[0-9]/.test(t)) t = "stock_" + t;
            return t;
        }
        function tableFor(name) {
            const t = colName(name);
            return /^[0-9]/.test(t) ? "i_" + t : t;
        }
        function selectedNames() {
            return INDEX_LIST.filter(n => sel.has(normName(n)));
        }



        // Historical indices are selected only through the checkbox list.
        function historyIndexNames() {
            return selectedNames().map(n => n.toUpperCase());
        }
        function onlySelected(rows) {
            if (!rows?.length) return [];
            const i = rows[0].findIndex(h => colName(h) === "index_name");
            if (i < 0) return rows;
            return [rows[0], ...rows.slice(1).filter(r => sel.has(normName(r[i])))];
        }
        function outText(p) {
            let rows = DATA[p];
            if (!rows) return "";
            if (p === "d" && document.getElementById("dOnly").checked) {
                rows = onlySelected(rows);
                if (rows.length < 2) return "-- None of the selected indices were found.";
            }
            if (p === "h") {
                const valid = Object.entries(rows).filter(([, data]) => data && data.length > 1);
                if (outFormat === "json") {
                    return JSON.stringify(valid.flatMap(([name, data]) =>
                        toJSON(data).map(row => ({ticker: name, ...row}))
                    ), null, 2);
                }
                const first = valid[0]?.[1];
                if (!first) return "-- No data rows available.";
                const combined = [
                    ["ticker", ...first[0]],
                    ...valid.flatMap(([name, data]) => data.slice(1).map(row => [name, ...row]))
                ];
                return toSQL(combined, document.getElementById("hTbl").value);
            }
            if (p === "s") {
                return Object.entries(rows).map(([name, data]) => {
                    if (!data || data.length < 2) return "";
                    if (outFormat === "json") return JSON.stringify({[name]: toJSON(data).map(o => ({exchange: SEXCH, ...o}))}, null, 2);
                    const withTicker = [
                        ["ticker", "exchange", ...data[0]],
                        ...data.slice(1).map(r => [name, SEXCH, ...r])
                    ];
                    return toSQL(withTicker, document.getElementById("sTbl").value);
                }).filter(Boolean).join("\n\n");
            }
            if (outFormat === "json") return JSON.stringify(toJSON(rows), null, 2);
            const table = document.getElementById("dTbl").value.trim() || OUTNAME.d;
            return toSQL(rows, table);
        }
        function refreshOut(p) {
            const box = document.getElementById(p + "OutBox");
            if (!box) return;
            box.style.display = DATA[p] ? "block" : "none";
            const title = document.getElementById(p + "OutTitle");
            if (title) title.textContent = outFormat === "sql" ? "SQL" : "JSON";
            for (const id of ["dTblWrap", "hTblWrap", "sTblWrap"]) {
                const tableWrap = document.getElementById(id);
                if (tableWrap) tableWrap.style.display = outFormat === "sql" ? "inline" : "none";
            }
            const output = document.getElementById(p + "Out");
            if (output) {
                try {output.value = outText(p);}
                catch (e) {output.value = "-- Generation error: " + e.message;}
            }
            document.getElementById("fmtBtn").textContent = "Output: " + outFormat.toUpperCase() + " ⇄";
        }
        async function copyText(text) {
            try {
                await navigator.clipboard.writeText(text);
            } catch (e) {
                window.prompt("Copy the text below:", text);
            }
        }
        function copyOut(p) {return copyText(document.getElementById(p + "Out").value);}
        function downloadBlob(content, filename, type) {
            const blob = new Blob([content], {type});
            const url = URL.createObjectURL(blob);
            const a = document.createElement("a");
            a.href = url; a.download = filename;
            document.body.appendChild(a); a.click(); a.remove();
            setTimeout(() => URL.revokeObjectURL(url), 1000);
        }
        function downloadOut(p) {
            const text = document.getElementById(p + "Out").value;
            const ext = outFormat === "sql" ? "sql" : "json";
            let name = p === "d" ? "ind_close_all" : p === "h" ? "indices_history" : "stocks_history";
            const data = DATA[p];
            if (p === "h" && data && Object.keys(data).length === 1) name = tableFor(Object.keys(data)[0]);
            if (p === "s" && data && Object.keys(data).length === 1) name = stockTableFor(Object.keys(data)[0]);
            downloadBlob(text, name + "." + ext, ext === "sql" ? "text/plain;charset=utf-8" : "application/json");
        }


        function parseCSV(text) {
            text = String(text ?? "").replace(/^\uFEFF/, "");
            const rows = []; let row = [], field = "", quoted = false;
            for (let i = 0; i < text.length; i++) {
                const c = text[i];
                if (quoted) {
                    if (c === '"' && text[i + 1] === '"') {field += '"'; i++;}
                    else if (c === '"') quoted = false;
                    else field += c;
                } else if (c === '"') quoted = true;
                else if (c === ",") {row.push(field); field = "";}
                else if (c === "\n" || c === "\r") {
                    if (c === "\r" && text[i + 1] === "\n") i++;
                    row.push(field); field = "";
                    if (row.some(x => x.trim() !== "")) rows.push(row);
                    row = [];
                } else field += c;
            }
            row.push(field);
            if (row.some(x => x.trim() !== "")) rows.push(row);
            return rows;
        }
        const esc = s => String(s ?? "").replace(/[&<>"]/g, c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
        function tableHTML(rows) {
            if (!rows?.length) return "";


            return "<table><thead><tr>" +
                rows[0].map(c => `<th>${esc(c)}</th>`).join("") +
                "</tr></thead><tbody>" +
                rows.slice(1).map(r =>
                    "<tr>" +
                    rows[0].map((_, i) => `<td>${esc(r[i] ?? "")}</td>`).join("") +
                    "</tr>"
                ).join("") +
                "</tbody></table>";
        }


        const pad = n => String(n).padStart(2, "0");
        const fmtDMY = d => pad(d.getDate()) + "/" + pad(d.getMonth() + 1) + "/" + d.getFullYear();
        const key = d => d.getFullYear() * 10000 + (d.getMonth() + 1) * 100 + d.getDate();
        const isoDate = d => d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate());
        function parseDMY(s) {
            const m = String(s ?? "").trim().match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
            if (!m) return null;
            const day = +m[1], month = +m[2], year = +m[3];
            const d = new Date(year, month - 1, day);
            return d.getFullYear() === year && d.getMonth() === month - 1 && d.getDate() === day ? d : null;
        }
        function workday(start, days, holidays) {
            let left = Math.abs(days), step = days >= 0 ? 1 : -1;
            const cur = new Date(start);
            while (left > 0) {
                cur.setDate(cur.getDate() + step);
                const wd = cur.getDay();
                if (wd !== 0 && wd !== 6 && !holidays.has(key(cur))) left--;
            }
            return cur;
        }
        const textDate = d => pad(d.getDate()) + pad(d.getMonth() + 1) + d.getFullYear();
        function holidaySet() {
            const hs = new Set();
            for (const line of document.getElementById("hol").value.split(/[\n,]+/)) {
                const d = parseDMY(line); if (d) hs.add(key(d));
            }
            return hs;
        }
        function run() {
            const out = document.getElementById("out");
            const input = document.getElementById("start").value.trim();
            const start = input ? parseDMY(input) : new Date();
            if (!start) {out.textContent = "Invalid start date. Use a valid dd/mm/yyyy date."; return;}
            const daysRaw = document.getElementById("days").value;
            const days = daysRaw === "" ? 0 : Number(daysRaw);
            if (!Number.isInteger(days) || Math.abs(days) > 10000) {out.textContent = "Enter a whole number of days between -10000 and 10000."; return;}
            const result = workday(start, days, holidaySet());
            const url = document.getElementById("tpl").value.replace("{date}", textDate(result));
            window._dailyUrl = url;
            out.innerHTML = `<b>Start:</b> ${fmtDMY(start)}<br><b>Workday:</b> ${fmtDMY(result)}<br><b>Text date:</b> ${textDate(result)}<br><b>URL:</b> <a href="${esc(url)}" target="_blank" rel="noopener">${esc(url)}</a>`;
            loadCsv(url);
        }
        function showCSV(text) {
            const rows = parseCSV(text), wrap = document.getElementById("csvwrap"), st = document.getElementById("status");
            if (rows.length < 2) {
                DATA.d = null; wrap.innerHTML = ""; wrap.style.display = "none"; refreshOut("d");
                st.className = "status err"; st.textContent = "CSV has no data rows.";
                return false;
            }
            wrap.innerHTML = tableHTML(rows); wrap.style.display = "block";
            DATA.d = rows; refreshOut("d");
            return rows.length - 1;
        }
        async function fetchText(url) {
            const r = await fetch(url);
            if (!r.ok) throw new Error("HTTP " + r.status);
            return await r.text();
        }
        async function loadCsv(url) {
            const st = document.getElementById("status"), fb = document.getElementById("fallback");
            document.getElementById("csvwrap").style.display = "none";
            DATA.d = null; refreshOut("d"); fb.style.display = "none";
            st.className = "status"; st.textContent = "Fetching CSV...";
            const attempts = ["/csv?url=" + encodeURIComponent(url), url, "https://api.allorigins.win/raw?url=" + encodeURIComponent(url)];
            const errors = [];
            for (const u of attempts) {
                try {
                    const text = await fetchText(u);
                    if (text.trim().startsWith("<")) throw new Error("Response is HTML, not CSV.");
                    const count = showCSV(text);
                    if (count === false) throw new Error("CSV contains no records.");
                    st.className = "status"; st.textContent = "Loaded " + count + " rows."; return;
                } catch (e) {errors.push(e.message);}
            }
            st.className = "status err";
            st.textContent = "Could not load the CSV. Check server.py, the date, or network access.";
            fb.style.display = "block";
        }
        document.getElementById("file").addEventListener("change", e => {
            const f = e.target.files?.[0]; if (!f) return;
            const reader = new FileReader();
            reader.onload = () => {
                const n = showCSV(reader.result);
                const st = document.getElementById("status");
                if (n !== false) {st.className = "status"; st.textContent = `Loaded ${n} rows from ${f.name}`;}
            };
            reader.onerror = () => {const st = document.getElementById("status"); st.className = "status err"; st.textContent = "Could not read the selected file.";};
            reader.readAsText(f);
        });


        // HISTORICAL INDEX DATA
        let INDEX_LIST = [
            "NIFTY 50", "NIFTY NEXT 50", "NIFTY 100", "NIFTY 200", "NIFTY 500",
            "NIFTY MIDCAP 50", "NIFTY MIDCAP 100", "NIFTY MIDCAP 150",
            "NIFTY SMALLCAP 50", "NIFTY SMALLCAP 100", "NIFTY SMALLCAP 250",
            "NIFTY BANK", "NIFTY PRIVATE BANK", "NIFTY PSU BANK", "NIFTY FINANCIAL SERVICES",
            "NIFTY AUTO", "NIFTY FMCG", "NIFTY IT", "NIFTY MEDIA", "NIFTY METAL", "NIFTY PHARMA",
            "NIFTY HEALTHCARE INDEX", "NIFTY CONSUMER DURABLES", "NIFTY OIL & GAS", "NIFTY REALTY",
            "NIFTY ENERGY", "NIFTY INFRASTRUCTURE", "NIFTY COMMODITIES", "NIFTY CPSE", "NIFTY PSE",
            "NIFTY MNC", "NIFTY SERVICES SECTOR"
        ];
        const sel = new Set([normName("NIFTY 50")]), HDATA = {};
        let hView = null;
        const hStatus = (msg, isErr = false) => {const e = document.getElementById("hStatus"); e.className = "status" + (isErr ? " err" : ""); e.textContent = msg;};
        function updateCount() {
            const f = normName(document.getElementById("idxFilter").value);
            const shown = INDEX_LIST.filter(n => !f || normName(n).includes(f)).length;
            document.getElementById("idxCount").textContent = `(${shown} shown; ${selectedNames().length} selected)`;
        }
        function renderIndexList() {
            const f = normName(document.getElementById("idxFilter").value);
            const shown = INDEX_LIST.filter(n => !f || normName(n).includes(f));
            document.getElementById("idxList").innerHTML = shown.map(n =>
                `<label><input type="checkbox" ${sel.has(normName(n)) ? "checked" : ""} onchange="toggleIndex('${esc(n).replace(/'/g, "&#39;")}',this.checked)">${esc(n)}</label>`
            ).join("") || "<i>No match</i>";
            updateCount();
        }
        function toggleIndex(n, on) {if (on) sel.add(normName(n)); else sel.delete(normName(n)); renderIndexList(); refreshOut("d");}
        function pickAll(on) {
            const f = normName(document.getElementById("idxFilter").value);
            INDEX_LIST.filter(n => !f || normName(n).includes(f)).forEach(n => on ? sel.add(normName(n)) : sel.delete(normName(n)));
            renderIndexList(); refreshOut("d");
        }
        function rowsToCSV(rows) {
            const q = c => {const s = String(c ?? ""); return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;};
            return rows.map(r => r.map(q).join(",")).join("\r\n") + "\r\n";
        }
        function dropTimestampCols(rows) {
            if (!rows.length) return rows;
            const keep = rows[0].map(h => !/timestamp/i.test(h) || colName(h) === "date");
            return rows.map(r => r.filter((_, i) => keep[i]));
        }
        function clearH() {Object.keys(HDATA).forEach(k => delete HDATA[k]);}
        function finishH(msg, isErr = false) {
            const names = Object.keys(HDATA);
            DATA.h = names.length ? HDATA : null;
            if (!names.includes(hView)) hView = names[0] || null;
            document.getElementById("hViewSel").innerHTML = names.map(n => `<option value="${esc(n)}" ${n === hView ? "selected" : ""}>${esc(n)}</option>`).join("");
            document.getElementById("hTools").style.display = names.length ? "block" : "none";
            renderHTable(); refreshOut("h"); hStatus(msg, isErr);
        }
        function renderHTable() {
            const w = document.getElementById("hWrap");
            if (!hView || !HDATA[hView]) {w.style.display = "none"; return;}
            w.innerHTML = tableHTML(HDATA[hView]); w.style.display = "block";
        }
        const hCSV = () => hView && HDATA[hView] ? rowsToCSV(HDATA[hView]) : "";
        function hDownloadCSV() {if (hView && HDATA[hView]) downloadBlob(hCSV(), tableFor(hView) + "_history.csv", "text/csv;charset=utf-8");}
        function chosenDay() {
            const v = document.getElementById("hDay").value; if (!v) return null;
            const [y, m, d] = v.split("-").map(Number);
            const date = new Date(y, m - 1, d);
            return date.getFullYear() === y && date.getMonth() === m - 1 && date.getDate() === d ? date : null;
        }
        async function dailyRowsFor(maxBack = 0) {
            let d = chosenDay(); if (!d) throw new Error("Choose a valid daily file date.");
            const first = new Date(d), hs = holidaySet();
            for (let i = 0; i <= maxBack; i++) {
                const url = document.getElementById("tpl").value.replace("{date}", textDate(d));
                for (const u of ["/csv?url=" + encodeURIComponent(url), url]) {
                    try {
                        const text = await fetchText(u);
                        if (text.trim().startsWith("<")) continue;
                        const rows = parseCSV(text);
                        if (rows.length > 1) {window._dailyDayUsed = new Date(d); return rows;}
                    } catch (e) { }
                }
                d = workday(d, -1, hs);
            }
            throw new Error("No daily CSV found for " + fmtDMY(first) + " or the previous " + maxBack + " working days.");
        }
        async function loadIndexNames() {
            try {
                const rows = await dailyRowsFor(7);
                const c = rows[0].findIndex(h => colName(h) === "index_name");
                if (c < 0) throw new Error("No Index Name column in daily CSV.");
                INDEX_LIST = [...new Set(rows.slice(1).map(r => (r[c] || "").trim()).filter(Boolean))];
                renderIndexList();
                hStatus(`Loaded ${INDEX_LIST.length} index names from ${fmtDMY(window._dailyDayUsed)}.`);
            } catch (e) {hStatus(e.message, true);}
        }
        const shiftISO = (iso, days) => {
            const [y, m, d] = iso.split("-").map(Number);
            const x = new Date(y, m - 1, d + days);
            return x.getFullYear() + "-" + pad(x.getMonth() + 1) + "-" + pad(x.getDate());
        };
        async function loadHistory() {
            const names = historyIndexNames();


            const f = document.getElementById("hFrom").value;
            const t = document.getElementById("hTo").value;
            const interval = document.getElementById("hInterval").value;


            if (!names.length) {
                return hStatus("Select at least one index.", true);
            }


            if (!f || !t) {
                return hStatus("Choose both dates.", true);
            }


            if (t < f) {
                return hStatus("To date must not be before From date.", true);
            }


            clearH();
            finishH("Starting downloads...");


            const failed = [];
            const warnings = [];
            const fetchFrom = shiftISO(f, -10);


            updateDownloadProgress("h", 0, names.length, "Preparing downloads...");


            for (let i = 0; i < names.length; i++) {
                const n = names[i];


                hStatus(`Downloading ${i + 1}/${names.length}: ${n} (${interval})...`);


                try {
                    const url = "/history?index=" + encodeURIComponent(n.toUpperCase())
                        + "&from=" + encodeURIComponent(fetchFrom.split("-").reverse().join("-"))
                        + "&to=" + encodeURIComponent(t.split("-").reverse().join("-"))
                        + "&interval=" + encodeURIComponent(interval);


                    const response = await fetch(url);


                    if (!response.ok) {
                        throw new Error("HTTP " + response.status + ": " + await errText(response));
                    }


                    const warning = response.headers.get("X-Valuation-Warning");


                    if (warning) {
                        warnings.push(n + ": " + warning);
                    }


                    const rows = addChangeColumns(
                        dropTimestampCols(parseCSV(await response.text())),
                        f
                    );


                    if (rows.length < 2) {
                        throw new Error("No data returned");
                    }


                    HDATA[n] = rows;


                    finishH(`Downloaded ${Object.keys(HDATA).length}/${names.length}...`);


                } catch (e) {
                    failed.push(n + ": " + e.message);
                }


                // Update after every index, successful or failed.
                updateDownloadProgress(
                    "h",
                    i + 1,
                    names.length,
                    i + 1 < names.length ? "Preparing next index..." : "Finishing..."
                );
            }


            const ok = Object.keys(HDATA).length;


            finishH(
                `Loaded ${ok} of ${names.length} indices.` +
                (failed.length ? " Failed: " + failed.join("; ") : "") +
                (warnings.length ? " Warnings: " + warnings.join("; ") : ""),
                ok === 0
            );


            updateDownloadProgress("h", names.length, names.length, "Completed");
        }
        const findIndexRow = (rows, name) => {
            const i = rows[0].findIndex(h => colName(h) === "index_name");
            if (i < 0) return null;
            return rows.slice(1).find(r => normName(r[i]) === normName(name));
        };
        async function loadTodayOnly() {
            const names = historyIndexNames();


            if (!names.length) {
                return hStatus("Select at least one index.", true);
            }


            const interval = document.getElementById("hInterval").value;


            clearH();
            finishH("Starting today's downloads...");


            const failed = [];
            const missing = [];


            updateDownloadProgress("h", 0, names.length, "Preparing downloads...");


            // Daily data comes from the NSE daily CSV.
            if (interval === "1d") {
                let rows;


                try {
                    rows = await dailyRowsFor();
                } catch (e) {
                    hStatus(e.message, true);
                    updateDownloadProgress("h", 0, names.length, "Failed");
                    return;
                }


                let date = "";


                for (let i = 0; i < names.length; i++) {
                    const n = names[i];


                    try {
                        const hit = findIndexRow(rows, n);


                        if (!hit) {
                            missing.push(n);
                        } else {
                            const standardized = addChangeColumns([rows[0], hit]);


                            date = standardized[1][0];
                            HDATA[n] = standardized;
                        }
                    } catch (e) {
                        failed.push(n + ": " + e.message);
                    }


                    updateDownloadProgress(
                        "h",
                        i + 1,
                        names.length,
                        i + 1 < names.length ? "Processing next index..." : "Finishing..."
                    );
                }


                const count = Object.keys(HDATA).length;


                finishH(
                    `Loaded ${date || ""} for ${count}/${names.length} indices.` +
                    (missing.length ? " Missing: " + missing.join(", ") : "") +
                    (failed.length ? " Failed: " + failed.join("; ") : ""),
                    count === 0
                );


                updateDownloadProgress("h", names.length, names.length, "Completed");
                return;
            }


            // Intraday data.
            const today = isoDate(new Date());


            for (let i = 0; i < names.length; i++) {
                const n = names[i];


                hStatus(
                    `Downloading ${i + 1}/${names.length}: ${n} (${interval} minutes)...`
                );


                try {
                    const url = "/history?index=" + encodeURIComponent(n)
                        + "&from=" + encodeURIComponent(today.split("-").reverse().join("-"))
                        + "&to=" + encodeURIComponent(today.split("-").reverse().join("-"))
                        + "&interval=" + encodeURIComponent(interval);


                    const response = await fetch(url);


                    if (!response.ok) {
                        throw new Error(
                            (await response.text()).slice(0, 200) || "HTTP " + response.status
                        );
                    }


                    const rows = dropTimestampCols(
                        parseCSV(await response.text())
                    );


                    if (rows.length < 2) {
                        throw new Error("No data returned");
                    }


                    HDATA[n] = rows;


                    finishH(`Downloaded ${Object.keys(HDATA).length}/${names.length}...`);


                } catch (e) {
                    failed.push(n + ": " + e.message);
                }


                // Always advance, even when the download fails.
                updateDownloadProgress(
                    "h",
                    i + 1,
                    names.length,
                    i + 1 < names.length ? "Preparing next index..." : "Finishing..."
                );
            }


            const count = Object.keys(HDATA).length;


            finishH(
                `Loaded today's data for ${count}/${names.length} indices.` +
                (failed.length ? " Failed: " + failed.join("; ") : ""),
                count === 0
            );


            updateDownloadProgress("h", names.length, names.length, "Completed");
        }


        const DAILY_TO_HIST = {
            date: ["index_date", "date"],
            open: ["open_index_value", "open"],
            high: ["high_index_value", "high"],
            low: ["low_index_value", "low"],
            close: ["closing_index_value", "close"],
            shares_traded: ["volume", "shares_traded"],
            turnover_rs_cr: ["turnover_rs_cr", "turnover"],
            point_change: ["points_change", "point_change"],
            change: ["change", "change_percent", "change_percentage"],
            change_percent: ["change", "change_percent", "change_percentage"],
            p_e: ["p_e"],
            p_b: ["p_b"],
            div_yield: ["div_yield"]
        };
        async function appendToday() {
            const names = Object.keys(HDATA);


            if (!names.length) {
                return hStatus("Download history first.", true);
            }


            let rows;


            try {
                rows = await dailyRowsFor();
            } catch (e) {
                return hStatus(e.message, true);
            }


            const dailyHeaders = rows[0].map(colName);
            const added = [];
            const had = [];
            const missing = [];


            let date = "";


            for (const n of names) {
                const hit = findIndexRow(rows, n);


                if (!hit) {
                    missing.push(n);
                    continue;
                }


                const headers = HDATA[n][0];
                const normalizedHeaders = headers.map(colName);


                const values = normalizedHeaders.map(c => {
                    const candidates = DAILY_TO_HIST[c] || [c];


                    for (const candidate of candidates) {
                        const i = dailyHeaders.indexOf(candidate);


                        if (i >= 0) {
                            return (hit[i] ?? "").trim();
                        }
                    }


                    return "";
                });


                const dateIndex = normalizedHeaders.indexOf("date");
                date = dateIndex >= 0 ? values[dateIndex] : "";


                if (
                    dateIndex >= 0 &&
                    HDATA[n].slice(1).some(r =>
                        (r[dateIndex] || "").trim() === date
                    )
                ) {
                    had.push(n);
                    continue;
                }


                HDATA[n].push(values);
                added.push(n);
            }


            finishH(
                `Appended ${date || "selected date"} to ${added.length} indices.` +
                ` Already present: ${had.length}.` +
                (missing.length ? " Missing: " + missing.join(", ") : "")
            );
        }


        // DHAN STOCK DATA
        function cellValue(v) {
            v = String(v ?? "").trim();
            if (v === "" || v === "-") return null;
            const m = v.match(/^(\d{2})-(\d{2})-(\d{4})$/);
            if (m) return `${m[3]}-${m[2]}-${m[1]}`;
            if (/^-?(\d+\.?\d*|\.\d+)$/.test(v)) return Number(v);   // also accepts "-.44"
            return v;
        }


        function uploadPayload(p) {
            const source = DATA[p];
            if (!source) return [];


            const jobs = [];


            if (p === "d") {
                const rows = document.getElementById("dOnly").checked
                    ? onlySelected(source)
                    : source;


                if (rows.length < 2) return [];


                jobs.push({
                    kind: "daily_indices",
                    exchange: "NSE",
                    timeframe: "1d",
                    columns: rows[0],
                    rows: rows.slice(1).map(r => r.map(cellValue))
                });


            } else {
                for (const [name, data] of Object.entries(source)) {
                    if (!data || data.length < 2) continue;


                    const ticker = String(name).trim().toUpperCase();


                    jobs.push({
                        kind: p === "h" ? "index" : "stock",
                        ticker: ticker,
                        exchange: p === "h" ? "NSE" : SEXCH,
                        timeframe: p === "h"
                            ? (document.getElementById("hInterval").value === "1d"
                                ? "1d"
                                : document.getElementById("hInterval").value + "m")
                            : (document.getElementById("sInterval").value === "1d"
                                ? "1d"
                                : document.getElementById("sInterval").value + "m"),
                        columns: data[0],
                        rows: data.slice(1).map(r => r.map(cellValue))
                    });
                }
            }


            console.log("UPLOAD JOBS:", jobs);
            return jobs;
        }


        async function uploadDB(p) {
            const st = document.getElementById(p === "d" ? "status" : p + "Status");
            const jobs = uploadPayload(p);
            console.log("Upload jobs:", JSON.stringify(jobs, null, 2));
            if (!jobs.length) {st.className = "status err"; st.textContent = "Nothing to upload."; return;}
            const total = jobs.reduce((a, j) => a + j.rows.length, 0);
            if (!confirm(`Upload ${total} rows into ${jobs.length} table(s)?`)) return;
            st.className = "status"; st.textContent = "Uploading...";
            try {
                const r = await fetch("/upload", {
                    method: "POST",
                    headers: {"Content-Type": "application/json"},
                    body: JSON.stringify({jobs})
                });
                st.className = "status" + (r.ok ? "" : " err");
                st.textContent = await r.text();
            } catch (e) {
                st.className = "status err"; st.textContent = "Upload failed: " + e.message;
            }
        }


        const SDATA = {}; let sView = null; let SEXCH = "NSE";
        const sStatus = (msg, isErr = false) => {const e = document.getElementById("sStatus"); e.className = "status" + (isErr ? " err" : ""); e.textContent = msg;};


        function updateDownloadProgress(prefix, completed, total, current = "") {
            const wrap = document.getElementById(prefix + "ProgressWrap");
            const progress = document.getElementById(prefix + "Progress");
            const text = document.getElementById(prefix + "ProgressText");
            const pct = document.getElementById(prefix + "ProgressPct");


            const percentage = total > 0
                ? Math.round((completed / total) * 100)
                : 0;


            wrap.hidden = false;


            progress.max = 100;
            progress.value = percentage;


            text.textContent = current
                ? `${completed}/${total} completed — ${current}`
                : `${completed}/${total} completed`;


            pct.textContent = percentage + "%";
        }


        function renderSTable() {
            const w = document.getElementById("sWrap");
            if (!sView || !SDATA[sView]) {w.style.display = "none"; return;}
            w.innerHTML = tableHTML(SDATA[sView]); w.style.display = "block";
        }
        const sCSV = () => sView && SDATA[sView] ? rowsToCSV(SDATA[sView]) : "";
        function sDownloadCSV() {if (sView && SDATA[sView]) downloadBlob(sCSV(), stockTableFor(sView) + "_history.csv", "text/csv;charset=utf-8");}
        function finishS(msg, isErr = false) {
            const names = Object.keys(SDATA); DATA.s = names.length ? SDATA : null;
            if (!names.includes(sView)) sView = names[0] || null;
            document.getElementById("sViewSel").innerHTML = names.map(n => `<option value="${esc(n)}" ${n === sView ? "selected" : ""}>${esc(n)}</option>`).join("");
            document.getElementById("sTools").style.display = names.length ? "block" : "none";
            renderSTable(); refreshOut("s"); sStatus(msg, isErr);
        }


        // Turns an error response (plain text or an HTML error page) into a short readable message.
        async function errText(response) {
            const raw = await response.text();
            const text = raw
                .replace(/<head[\s\S]*?<\/head>/gi, " ")
                .replace(/<style[\s\S]*?<\/style>/gi, " ")
                .replace(/<[^>]+>/g, " ")
                .replace(/\s+/g, " ")
                .trim();
            return (text || "no details returned").slice(0, 300);
        }


        // Shared helper: parse the ticker box into a unique, upper-case list.
        // A trailing .NS or .BO is removed; the Exchange dropdown decides NSE or BSE.
        function stockTickers() {
            return [
                ...new Set(
                    document.getElementById("sTickers").value
                        .split(",")
                        .map(x => x.trim().toUpperCase().replace(/\.(NS|BO)$/, ""))
                        .filter(Boolean)
                )
            ];
        }


        // Shared helper: download a date range for every ticker.
        // todayMode = true calls /stock-today (today's candle built from 1-minute data).
        // The exchange (NSE/BSE) is kept in SEXCH and added as a column to SQL, JSON and uploads.
        async function downloadStocks(tickers, from, to, interval, label, todayMode = false) {
            Object.keys(SDATA).forEach(k => delete SDATA[k]);


            const exchange = document.getElementById("sExchange").value;
            SEXCH = exchange;


            const failed = [];


            finishS("Starting " + label + " download...");


            for (let i = 0; i < tickers.length; i++) {
                const ticker = tickers[i];


                // Reset byte progress for this stock.
                updateDownloadProgress("s", 0, 1, "Preparing " + ticker + "...");


                sStatus(`Downloading ${label}: ${ticker} (${exchange})...`);


                try {
                    const url = todayMode
                        ? "/stock-today?ticker=" + encodeURIComponent(ticker) +
                        "&exchange=" + encodeURIComponent(exchange) +
                        "&interval=" + encodeURIComponent(interval)


                        : "/stock-history?ticker=" + encodeURIComponent(ticker) +
                        "&from=" + encodeURIComponent(from) +
                        "&to=" + encodeURIComponent(to) +
                        "&interval=" + encodeURIComponent(interval) +
                        "&exchange=" + encodeURIComponent(exchange);


                    const response = await fetch(url);


                    if (!response.ok) {
                        throw new Error(
                            "HTTP " + response.status + ": " + await errText(response)
                        );
                    }


                    // Read the response while tracking actual downloaded bytes.
                    const csvText = await readResponseWithProgress(
                        response,
                        "s",
                        ticker
                    );


                    const rows = parseCSV(csvText);


                    if (rows.length < 2) {
                        throw new Error("No data returned.");
                    }


                    SDATA[ticker] = rows;


                } catch (e) {
                    failed.push(ticker + ": " + e.message);
                }
            }


            const loaded = Object.keys(SDATA).length;


            finishS(
                `Loaded ${label} for ${loaded}/${tickers.length} stocks (${exchange}).` +
                (failed.length ? " Failed: " + failed.join("; ") : ""),
                loaded === 0
            );
        }


        async function loadStockHistory() {
            const tickers = stockTickers();
            const from = document.getElementById("sFrom").value;
            const to = document.getElementById("sTo").value;
            const interval = document.getElementById("sInterval").value;


            if (!tickers.length) return sStatus("Enter at least one ticker.", true);
            if (!from || !to) return sStatus("Choose both dates.", true);
            if (to < from) return sStatus("To date must not be before From date.", true);


            await downloadStocks(tickers, from, to, interval, "history");
        }


        async function loadStockTodayOnly() {
            const tickers = stockTickers();


            if (!tickers.length) {
                return sStatus("Enter at least one ticker.", true);
            }


            const today = isoDate(new Date());
            const interval = document.getElementById("sInterval").value;


            await downloadStocks(tickers, today, today, interval, "today's data", true);
        }


        (function init() {
            const today = new Date();
            let d = new Date(today);
            while (d.getDay() === 0 || d.getDay() === 6) d.setDate(d.getDate() - 1);
            document.getElementById("hDay").value = isoDate(d);


            // Default stock range: last 5 years up to today (EMA 200 needs a long history).
            const from = new Date(today);
            from.setFullYear(from.getFullYear() - 5);
            document.getElementById("sTo").value = isoDate(today);
            document.getElementById("sFrom").value = isoDate(from);


            renderIndexList();
            refreshOut("d"); refreshOut("h"); refreshOut("s");
        })();
    </script>
</body>


</html>.get("pb", "")),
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

def get_database_stats():
    conn = psycopg2.connect(**DB)

    try:
        with conn.cursor() as cur:

            # Database summary
            cur.execute("""
                SELECT
                    current_database(),
                    COUNT(*) AS total_tables,
                    pg_size_pretty(pg_database_size(current_database())),
                    ROUND(
                        pg_database_size(current_database()) / 1024.0 / 1024 / 1024,
                        2
                    )
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_type = 'BASE TABLE';
            """)

            db_name, total_tables, db_size, db_size_gb = cur.fetchone()

            # Individual table statistics
            cur.execute("""
                SELECT
                    schemaname,
                    relname,
                    n_live_tup AS estimated_rows,
                    pg_size_pretty(pg_table_size(relid)) AS data_size,
                    pg_size_pretty(pg_indexes_size(relid)) AS index_size,
                    pg_size_pretty(pg_total_relation_size(relid)) AS total_size,
                    pg_total_relation_size(relid) AS total_bytes
                FROM pg_stat_user_tables
                ORDER BY pg_total_relation_size(relid) DESC;
            """)

            tables = []

            for row in cur.fetchall():
                tables.append({
                    "schema": row[0],
                    "table": row[1],
                    "estimated_rows": row[2],
                    "data_size": row[3],
                    "index_size": row[4],
                    "total_size": row[5],
                    "total_bytes": row[6]
                })

            return {
                "database": db_name,
                "total_tables": total_tables,
                "database_size": db_size,
                "database_size_gb": float(db_size_gb),
                "tables": tables
            }

    finally:
        conn.close()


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
            stats = get_database_stats()
            self.send_json(stats)

        except Exception as e:
            print("DB STATS ERROR:", e)
            self.send_error(500, str(e))

    # --------------------------------
    # NSE DAILY CSV
    # --------------------------------
    elif u.path == "/csv":
        url = q.get("url", [""])[0]

        if not url.startswith("https://archives.nseindia.com/"):
            self.send_error(400, "Only archives.nseindia.com allowed")
            return

        try:
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": UA,
                    "Accept": "text/csv,*/*;q=0.8",
                    "Referer": "https://www.nseindia.com/"
                }
            )

            with urllib.request.urlopen(req, timeout=30) as r:
                self.send_csv(r.read())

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

    HTTPServer(("0.0.0.0", 8000), H).serve_forever()
