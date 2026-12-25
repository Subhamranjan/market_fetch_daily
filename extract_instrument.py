#!/usr/bin/env python3

import pandas as pd
from pathlib import Path

INPUT_FILE = "dhan_instrument_master.csv"

OUTPUT_CSV = "extracted_instruments.csv"
OUTPUT_SQL = "instruments_insert.sql"

EXCHANGE_MAP = {
    "NSE": 1,
    "BSE": 2,
}


def sql_value(value):
    if pd.isna(value) or str(value).strip() in ("", "NA", "N/A"):
        return "NULL"

    return "'" + str(value).strip().replace("'", "''") + "'"


def main():

    print("Loading Dhan instrument master...")

    df = pd.read_csv(
        INPUT_FILE,
        dtype=str,
        low_memory=False
    )

    df.columns = df.columns.str.strip()

    required = [
        "EXCH_ID",
        "SECURITY_ID",
        "ISIN",
        "INSTRUMENT",
        "SYMBOL_NAME",
        "DISPLAY_NAME",
    ]

    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    # Clean values
    for col in required:
        df[col] = df[col].fillna("").str.strip()

    # NSE and BSE only
    df["EXCH_ID"] = df["EXCH_ID"].str.upper()

    df = df[df["EXCH_ID"].isin(EXCHANGE_MAP)].copy()

    # Exchange ID
    df["exchange_id"] = df["EXCH_ID"].map(EXCHANGE_MAP)

    # Map Dhan instrument classification
    df["instrument_type"] = df["INSTRUMENT"].str.upper()

    # Extract database columns
    result = pd.DataFrame({
        "exchange_id": df["exchange_id"],
        "ticker": df["SYMBOL_NAME"],
        "instrument_name": df["DISPLAY_NAME"],
        "isin": df["ISIN"],
        "provider_symbol": df["SECURITY_ID"],
        "instrument_type": df["instrument_type"],
    })

    # Remove invalid records
    result = result[
        (result["ticker"] != "") &
        (result["instrument_name"] != "") &
        (result["provider_symbol"] != "")
    ].copy()

    # Remove duplicates
    result = result.drop_duplicates(
        subset=["exchange_id", "ticker", "provider_symbol"]
    )

    result = result.sort_values(
        ["exchange_id", "ticker"]
    ).reset_index(drop=True)

    # CSV output
    result.to_csv(OUTPUT_CSV, index=False)

    # SQL output
    sql = [
        "-- Generated from Dhan instrument master",
        "BEGIN;",
        ""
    ]

    for _, row in result.iterrows():

        exchange_id = int(row["exchange_id"])

        ticker = sql_value(row["ticker"])
        instrument_name = sql_value(row["instrument_name"])
        isin = sql_value(row["isin"])
        provider_symbol = sql_value(row["provider_symbol"])
        instrument_type = sql_value(row["instrument_type"])

        statement = f"""
INSERT INTO instruments (
    exchange_id,
    ticker,
    instrument_name,
    isin,
    provider_symbol,
    instrument_type,
    sector,
    industry,
    is_active
)
VALUES (
    {exchange_id},
    {ticker},
    {instrument_name},
    {isin},
    {provider_symbol},
    {instrument_type},
    NULL,
    NULL,
    TRUE
)
ON CONFLICT DO NOTHING;
"""

        sql.append(statement)

    sql.append("COMMIT;")

    Path(OUTPUT_SQL).write_text(
        "\n".join(sql),
        encoding="utf-8"
    )

    # Summary
    print("\n========== EXTRACTION SUMMARY ==========")

    print(f"Total instruments: {len(result)}")

    print(
        "NSE:",
        len(result[result["exchange_id"] == 1])
    )

    print(
        "BSE:",
        len(result[result["exchange_id"] == 2])
    )

    print("\nInstrument types:")

    print(result["instrument_type"].value_counts())

    print("\nGenerated files:")
    print(f"1. {OUTPUT_CSV}")
    print(f"2. {OUTPUT_SQL}")


if __name__ == "__main__":
    main()

