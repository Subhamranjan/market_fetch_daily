import csv, io, re
from datetime import datetime, timedelta

DATE_FMT = "%d/%m/%Y"

# ---- INPUTS ---------------------------------------------------------------
URL_TEMPLATE = "https://archives.nseindia.com/content/indices/ind_close_all_{date}.csv"

HOLIDAYS = """
15/01/2026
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
25/12/2026
"""

START_DATE = "12/10/2026"   # use None for today's date
DAYS = -1                   # -1 = previous working day (yesterday), +1 = next working day
TABLE_NAME = "market_daily"
# ---------------------------------------------------------------------------


def parse_holidays(text):
    return {datetime.strptime(x.strip(), DATE_FMT).date()
            for x in text.replace(",", "\n").splitlines() if x.strip()}


def workday(start, days, holidays=()):
    """Same as Excel =WORKDAY(start, days, holidays): skips Sat/Sun and holidays."""
    holidays = set(holidays)
    step = 1 if days >= 0 else -1
    current = start
    remaining = abs(days)
    while remaining:
        current += timedelta(days=step)
        if current.weekday() < 5 and current not in holidays:
            remaining -= 1
    return current


def build_url(template, d):
    # same as =TEXT(date,"ddmmyyyy")
    return template.replace("{date}", d.strftime("%d%m%Y"))


def col_name(h):
    """'Closing Index Value' -> closing_index_value, 'P/E' -> p_e"""
    return re.sub(r"[^a-z0-9]+", "_", h.strip().lower()).strip("_")


def sql_value(v):
    v = v.strip()
    if v in ("", "-"):
        return "NULL"
    m = re.fullmatch(r"(\d{2})-(\d{2})-(\d{4})", v)          # dd-mm-yyyy -> yyyy-mm-dd
    if m:
        return f"'{m[3]}-{m[2]}-{m[1]}'"
    if re.fullmatch(r"-?\d+(\.\d+)?", v):
        return v
    return "'" + v.replace("'", "''") + "'"


def csv_to_sql(text, table=TABLE_NAME):
    """One multi-row INSERT:  INSERT INTO t (cols) VALUES (...), (...), ...;"""
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    if len(rows) < 2:
        return ""
    cols = [col_name(h) for h in rows[0]]
    values = ",\n".join(
        "(" + ", ".join(sql_value(c) for c in r) + ")" for r in rows[1:]
    )
    return f"INSERT INTO {table} ({', '.join(cols)}) VALUES\n{values};"


if __name__ == "__main__":
    start = (datetime.strptime(START_DATE, DATE_FMT).date()
             if START_DATE else datetime.today().date())
    holidays = parse_holidays(HOLIDAYS)

    result = workday(start, DAYS, holidays)
    url = build_url(URL_TEMPLATE, result)

    print("Start date :", start.strftime(DATE_FMT))
    print("Workday    :", result.strftime(DATE_FMT))
    print("URL        :", url)

    # Download the CSV, then save CSV + SQL + JSON files
    import json, urllib.request
    tag = result.strftime("%d%m%Y")
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            text = r.read().decode("utf-8", errors="replace")
    except Exception as e:
        raise SystemExit(f"Download failed: {e}")

    def save(name, content):
        with open(name, "w", encoding="utf-8") as f:
            f.write(content)
        print("Saved      :", name)

    save(f"ind_close_all_{tag}.csv", text)

    sql = csv_to_sql(text)
    if not sql:
        print("WARNING: no data rows found in the CSV, so no SQL was generated.")
        print("First 300 chars of response:\n", text[:300])
    else:
        save(f"market_daily_{tag}.sql", sql)

    data = []
    for row in csv.DictReader(io.StringIO(text)):
        data.append({(k or "").strip(): (v or "").strip() for k, v in row.items()})
    save(f"ind_close_all_{tag}.json", json.dumps(data, indent=2))

    if sql:
        print("\n----- SQL -----\n" + sql)
