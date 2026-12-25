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

    if pd.isna(value):
        return "NULL"

    value = str(value).strip()

    if value.upper() in ("", "NA", "N/A", "NAN", "NONE"):
        return "NULL"

    return "'" + value.replace("'", "''") + "'"


def main():

    print("Loading Dhan instrument master...")

    df = pd.read_csv(
        INPUT_FILE,
        dtype=str,
        low_memory=False
    )

    df.columns = df.columns.str.strip()

    # Actual Dhan master columns
    required = [
        "SEM_EXM_EXCH_ID",
        "SEM_SMST_SECURITY_ID",
        "SEM_INSTRUMENT_NAME",
        "SEM_TRADING_SYMBOL",
        "SEM_CUSTOM_SYMBOL",
        "SEM_EXCH_INSTRUMENT_TYPE",
    ]

    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(
            f"Missing columns: {missing}\n"
            f"Available columns: {list(df.columns)}"
        )

    # Clean data
    for col in required:
        df[col] = df[col].fillna("").str.strip()

    # NSE and BSE only
    df["SEM_EXM_EXCH_ID"] = (
        df["SEM_EXM_EXCH_ID"].str.upper()
    )

    df = df[
        df["SEM_EXM_EXCH_ID"].isin(EXCHANGE_MAP)
    ].copy()

    # Exchange mapping
    df["exchange_id"] = (
        df["SEM_EXM_EXCH_ID"].map(EXCHANGE_MAP)
    )

    # Extract database fields
    result = pd.DataFrame({

        "exchange_id": df["exchange_id"],

        # Dhan trading symbol
        "ticker": df["SEM_TRADING_SYMBOL"],

        # Human-readable instrument name
        "instrument_name": df["SEM_CUSTOM_SYMBOL"],

        # ISIN is not present in this Dhan master
        "isin": None,

        # Dhan security ID
        "provider_symbol": df["SEM_SMST_SECURITY_ID"],

        # Instrument classification
        "instrument_type": df["SEM_EXCH_INSTRUMENT_TYPE"],

        # Additional information for CSV
        "segment": df["SEM_SEGMENT"],
        "dhan_instrument_name": df["SEM_INSTRUMENT_NAME"],
    })

    # Remove invalid rows
    result = result[
        (result["ticker"] != "") &
        (result["instrument_name"] != "") &
        (result["provider_symbol"] != "")
    ].copy()

    # Remove duplicates
    result = result.drop_duplicates(
        subset=["exchange_id", "ticker"]
    )

    result = result.sort_values(
        ["exchange_id", "ticker"]
    ).reset_index(drop=True)

    # Export CSV
    result.to_csv(
        OUTPUT_CSV,
        index=False
    )

    print(f"CSV created: {OUTPUT_CSV}")

    # Generate SQL
    sql = [
        "-- Generated from Dhan instrument master",
        "-- NSE = 1, BSE = 2",
        "",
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

    print("\nInstrument classifications:")

    print(
        result["instrument_type"]
        .value_counts()
        .to_string()
    )

    print("\nGenerated files:")
    print(f"1. {OUTPUT_CSV}")
    print(f"2. {OUTPUT_SQL}")


if __name__ == "__main__":
    main()
