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


# --------------------------------------------------
# NORMALIZE INSTRUMENT TYPE
# --------------------------------------------------

def normalize_instrument_type(row):

    segment = str(row["SEM_SEGMENT"]).upper().strip()

    instrument = str(
        row["SEM_INSTRUMENT_NAME"]
    ).upper().strip()

    exchange_type = str(
        row["SEM_EXCH_INSTRUMENT_TYPE"]
    ).upper().strip()

    # NSE / BSE indices
    if segment == "I":
        return "INDEX"

    # Commodity instruments
    if segment == "M":
        return "COMMODITY"

    # Currency instruments
    if segment == "C":
        return "CURRENCY"

    # Equity and stock derivatives
    if segment == "E":
        return "EQUITY"

    # Fallback classification
    if instrument in ("INDEX", "IDX"):
        return "INDEX"

    if instrument in ("EQUITY", "EQ"):
        return "EQUITY"

    return None


# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    print("Loading Dhan instrument master...")

    df = pd.read_csv(
        INPUT_FILE,
        dtype=str,
        low_memory=False
    )

    df.columns = df.columns.str.strip()

    # Required Dhan columns
    required = [
        "SEM_EXM_EXCH_ID",
        "SEM_SEGMENT",
        "SEM_SMST_SECURITY_ID",
        "SEM_INSTRUMENT_NAME",
        "SEM_TRADING_SYMBOL",
        "SEM_CUSTOM_SYMBOL",
        "SEM_EXCH_INSTRUMENT_TYPE",
    ]

    missing = [
        c for c in required
        if c not in df.columns
    ]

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

    # Normalize instrument type
    df["normalized_type"] = df.apply(
        normalize_instrument_type,
        axis=1
    )

    # Keep unclassified rows for reporting
    unknown = df[
        df["normalized_type"].isna()
    ].copy()

    # Extract database fields
    result = pd.DataFrame({

        "exchange_id": df["exchange_id"],

        "ticker": df["SEM_TRADING_SYMBOL"],

        "instrument_name": df["SEM_CUSTOM_SYMBOL"],

        # ISIN unavailable in this Dhan master
        "isin": None,

        "provider_symbol": df["SEM_SMST_SECURITY_ID"],

        "instrument_type": df["normalized_type"],

        # Additional Dhan information
        "segment": df["SEM_SEGMENT"],

        "dhan_instrument_name": df["SEM_INSTRUMENT_NAME"],

        "exchange_instrument_type": df[
            "SEM_EXCH_INSTRUMENT_TYPE"
        ],
    })

    # Remove invalid rows
    result = result[
        (result["ticker"] != "") &
        (result["instrument_name"] != "") &
        (result["provider_symbol"] != "") &
        (result["instrument_type"].notna())
    ].copy()

    # Remove duplicates
    result = result.drop_duplicates(
        subset=["exchange_id", "ticker"]
    )

    result = result.sort_values(
        ["exchange_id", "ticker"]
    ).reset_index(drop=True)

    # --------------------------------------------------
    # EXPORT CSV
    # --------------------------------------------------

    result.to_csv(
        OUTPUT_CSV,
        index=False
    )

    print(f"\nCSV created: {OUTPUT_CSV}")

    # --------------------------------------------------
    # GENERATE SINGLE INSERT WITH MULTIPLE VALUES
    # --------------------------------------------------

    sql = [
        "-- Generated from Dhan instrument master",
        "-- NSE = 1, BSE = 2",
        "",
        "BEGIN;",
        "",
        "INSERT INTO instruments (",
        "    exchange_id,",
        "    ticker,",
        "    instrument_name,",
        "    isin,",
        "    provider_symbol,",
        "    instrument_type,",
        "    sector,",
        "    industry,",
        "    is_active",
        ")",
        "VALUES"
    ]

    value_rows = []

    for _, row in result.iterrows():

        exchange_id = int(row["exchange_id"])

        ticker = sql_value(row["ticker"])
        instrument_name = sql_value(row["instrument_name"])
        isin = sql_value(row["isin"])
        provider_symbol = sql_value(row["provider_symbol"])
        instrument_type = sql_value(row["instrument_type"])

        values = (
            f"    ({exchange_id}, "
            f"{ticker}, "
            f"{instrument_name}, "
            f"{isin}, "
            f"{provider_symbol}, "
            f"{instrument_type}, "
            f"NULL, "
            f"NULL, "
            f"TRUE)"
        )

        value_rows.append(values)

    if value_rows:

        sql.append(",\n".join(value_rows))
        sql.append("ON CONFLICT DO NOTHING;")

    else:

        sql.append("-- No valid instruments found.")

    sql.append("")
    sql.append("COMMIT;")

    Path(OUTPUT_SQL).write_text(
        "\n".join(sql),
        encoding="utf-8"
    )

    print(f"SQL created: {OUTPUT_SQL}")

    # --------------------------------------------------
    # EXPORT UNKNOWN INSTRUMENTS
    # --------------------------------------------------

    if not unknown.empty:

        unknown.to_csv(
            "unknown_instruments.csv",
            index=False
        )

        print(
            f"\nUnknown instruments: {len(unknown)}"
        )

        print("Saved: unknown_instruments.csv")

    # --------------------------------------------------
    # SUMMARY
    # --------------------------------------------------

    print("\n========== EXTRACTION SUMMARY ==========")

    print(f"Total valid instruments: {len(result)}")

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

    if not unknown.empty:
        print("3. unknown_instruments.csv")


if __name__ == "__main__":
    main()

