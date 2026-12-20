from pathlib import Path
import shutil

path = Path("server.py")
source = path.read_text(encoding="utf-8")

start_marker = '''    if is_index:
        turnover_i = _find_col(
'''

end_marker = '''    else:
        # Existing stock candle handling.
'''

if source.count(start_marker) != 1:
    raise SystemExit("ERROR: Could not uniquely locate index block.")

start = source.index(start_marker)
end = source.index(end_marker, start)

replacement = '''    if is_index:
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

        # Calculate missing point change and percentage.
        # Sort first so calculations work across the complete CSV,
        # including when data arrives in multiple API chunks.
        prepared.sort(key=lambda r: r[1])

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

        calculated = []

        for r in prepared:
            close = r[5]
            point_change = r[7]
            change_pct = r[8]

            if previous_close is not None and previous_close != 0:
                calculated_point = close - previous_close
                calculated_pct = (calculated_point / previous_close) * 100

                if point_change is None:
                    point_change = calculated_point

                if change_pct is None:
                    change_pct = calculated_pct

            calculated.append(
                r[:7] + (
                    point_change,
                    change_pct,
                ) + r[9:]
            )

            previous_close = close

        prepared = calculated

        # Insert in manageable batches.
        # RETURNING (xmax = 0) counts genuinely new rows, while
        # existing rows with NULL change values are backfilled.
        inserted = 0
        batch_size = 1000

        for offset in range(0, len(prepared), batch_size):
            batch = prepared[offset:offset + batch_size]

            if timeframe == "1d":
                result = execute_values(cur, """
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
                """, batch, page_size=batch_size, fetch=True)

            else:
                result = execute_values(cur, f"""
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
                """, [r[:9] for r in batch],
                    page_size=batch_size, fetch=True)

            inserted += sum(1 for row in result if row[0])

'''

backup = Path("server.py.before_index_fix")
shutil.copy2(path, backup)

path.write_text(
    source[:start] + replacement + source[end:],
    encoding="utf-8"
)

print("Index upload block replaced.")
print(f"Backup: {backup}")
