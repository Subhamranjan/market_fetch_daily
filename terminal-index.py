#!/usr/bin/env python3

import csv
import io
import sys
import time
from datetime import date, datetime, timedelta

from server import NSEClient


# ---------------------------------------------------------
# INDEX MENU
# ---------------------------------------------------------

INDICES = [
    "NIFTY 50",
    "NIFTY BANK",
    "NIFTY FINANCIAL SERVICES",
    "NIFTY NEXT 50",
    "NIFTY MIDCAP 50",
    "NIFTY MIDCAP 100",
    "NIFTY SMALLCAP 100",
    "NIFTY 100",
    "NIFTY 200",
    "NIFTY 500",
    "NIFTY AUTO",
    "NIFTY IT",
    "NIFTY FMCG",
    "NIFTY METAL",
    "NIFTY PHARMA",
    "NIFTY REALTY",
    "NIFTY ENERGY",
    "NIFTY MEDIA",
    "NIFTY PSU BANK",
    "NIFTY PRIVATE BANK",
    "NIFTY CPSE",
    "NIFTY PSE",
    "NIFTY MNC",
    "NIFTY SERVICES SECTOR",
]


OUTPUT_COLUMNS = [
    "Date",
    "Open",
    "High",
    "Low",
    "Close",
    "Shares Traded",
    "Turnover (Rs Cr)",
    "P/E",
    "P/B",
    "Div Yield",
    "Point Change",
    "Change %",
]


ALIASES = {
    "Date": ["date", "timestamp", "eod_date"],
    "Open": ["open", "eod_open_index_val"],
    "High": ["high", "eod_high_index_val"],
    "Low": ["low", "eod_low_index_val"],
    "Close": ["close", "closing index value", "eod_close_index_val"],
    "Shares Traded": [
        "shares traded",
        "volume",
        "eod_volume",
        "eod_traded_qty",
    ],
    "Turnover (Rs Cr)": [
        "turnover (rs cr)",
        "turnover",
        "turnover_rs_cr",
        "eod_turnover",
    ],
    "P/E": ["p/e", "pe", "pe ratio"],
    "P/B": ["p/b", "pb", "pb ratio"],
    "Div Yield": ["div yield", "dividend yield", "div_yield"],
    "Point Change": [
        "point change",
        "points change",
        "change",
        "eod_point_change",
    ],
    "Change %": [
        "change %",
        "change percent",
        "change_percent",
        "eod_change_percent",
    ],
}


# ---------------------------------------------------------
# HELPERS
# ---------------------------------------------------------

def normalize(value):
    return str(value or "").strip().lower().replace("_", " ")


def get_value(row, column):
    aliases = [normalize(x) for x in ALIASES[column]]

    for key, value in row.items():
        if normalize(key) in aliases:
            return value

    return ""


def parse_csv(content):
    if isinstance(content, bytes):
        content = content.decode("utf-8-sig")

    if not isinstance(content, str):
        raise TypeError(
            f"Expected CSV text from NSEClient.history_csv(), "
            f"received {type(content).__name__}"
        )

    content = content.strip()

    if not content:
        return []

    reader = csv.DictReader(io.StringIO(content))

    if not reader.fieldnames:
        return []

    return list(reader)


def normalize_rows(rows):
    output = []

    for row in rows:
        item = {
            column: get_value(row, column)
            for column in OUTPUT_COLUMNS
        }

        if item["Date"]:
            output.append(item)

    return output


def print_progress(current, total, label):
    percent = int(current / total * 100)

    width = 40
    filled = int(width * current / total)

    bar = "#" * filled + "-" * (width - filled)

    print(
        f"\r[{bar}] {percent:3d}% "
        f"{current}/{total} {label}",
        end="",
        flush=True,
    )


def date_batches(start_date, end_date):
    """
    Split the requested range into yearly batches.
    """

    current = start_date

    while current <= end_date:
        next_year = date(current.year + 1, 1, 1)
        batch_end = min(end_date, next_year - timedelta(days=1))

        yield current, batch_end

        current = batch_end + timedelta(days=1)


def download_history(client, index, start_date, end_date):
    batches = list(date_batches(start_date, end_date))

    all_rows = []

    print(f"\nDownloading: {index}")
    print(f"From       : {start_date}")
    print(f"To         : {end_date}")
    print(f"Batches    : {len(batches)}\n")

    for number, (batch_start, batch_end) in enumerate(batches, 1):

        label = (
            f"{batch_start} to {batch_end}"
        )

        try:
            content = client.history_csv(
                index,
                batch_start,
                batch_end,
            )

            rows = parse_csv(content)
            all_rows.extend(normalize_rows(rows))

        except Exception as error:
            print(f"\nBatch failed: {label}")
            print(f"Error: {error}")

        print_progress(number, len(batches), label)

    print("\n")

    # Remove duplicate dates.
    unique = {}

    for row in all_rows:
        unique[row["Date"]] = row

    result = list(unique.values())

    result.sort(
        key=lambda x: datetime.strptime(
            x["Date"], "%d-%m-%Y"
        ) if "-" in x["Date"] and len(x["Date"]) == 10
        else x["Date"]
    )

    return result


# ---------------------------------------------------------
# DISPLAY
# ---------------------------------------------------------

def display_warnings(rows):
    print("\nData validation warnings:")

    total = len(rows)

    for column in ["P/E", "P/B", "Div Yield"]:
        missing = sum(
            1 for row in rows
            if not str(row[column]).strip()
        )

        percent = (
            missing / total * 100
            if total else 0
        )

        print(
            f"  {column:12}: "
            f"{missing} missing / {total} "
            f"({percent:.2f}%)"
        )


def format_value(value):
    value = str(value or "").strip()

    if not value:
        return "-"

    return value


def display_table(rows):
    if not rows:
        print("\nNo historical records found.")
        return

    widths = {
        column: max(
            len(column),
            max(
                len(format_value(row[column]))
                for row in rows
            ),
        )
        for column in OUTPUT_COLUMNS
    }

    header = " | ".join(
        column.ljust(widths[column])
        for column in OUTPUT_COLUMNS
    )

    separator = "-+-".join(
        "-" * widths[column]
        for column in OUTPUT_COLUMNS
    )

    print("\n" + header)
    print(separator)

    for row in rows:
        print(
            " | ".join(
                format_value(row[column]).ljust(widths[column])
                for column in OUTPUT_COLUMNS
            )
        )

    print(f"\nTotal records: {len(rows)}")


# ---------------------------------------------------------
# MAIN
# ---------------------------------------------------------

def main():

    print("=" * 75)
    print("             NSE INDEX HISTORICAL DATA DOWNLOADER")
    print("=" * 75)

    print("\nSelect index:\n")

    for number, index in enumerate(INDICES, 1):
        print(f"{number:2}. {index}")

    print()

    while True:
        choice = input("Enter index number (q to quit): ").strip()

        if choice.lower() == "q":
            return

        if choice.isdigit() and 1 <= int(choice) <= len(INDICES):
            index = INDICES[int(choice) - 1]
            break

        print("Invalid selection.")

    print(f"\nSelected: {index}")

    print("\nSelect download mode:")
    print("1. Download History")
    print("2. Today Only")

    while True:
        mode = input("\nEnter choice: ").strip()

        if mode in ("1", "2"):
            break

        print("Invalid choice.")

    today = date.today()

    if mode == "1":

        print("\nEnter date range.")

        while True:
            try:
                start_text = input(
                    "Start date (YYYY-MM-DD): "
                ).strip()

                start_date = date.fromisoformat(start_text)

                end_text = input(
                    f"End date (YYYY-MM-DD) [{today}]: "
                ).strip()

                end_date = (
                    date.fromisoformat(end_text)
                    if end_text else today
                )

                if start_date > end_date:
                    print("Start date cannot be after end date.")
                    continue

                break

            except ValueError:
                print("Invalid date. Use YYYY-MM-DD.")

    else:
        start_date = today
        end_date = today

    print("\nConnecting to NSE...")

    try:
        client = NSEClient()
    except Exception as error:
        print(f"Unable to initialize NSE client: {error}")
        return

    try:
        rows = download_history(
            client,
            index,
            start_date,
            end_date,
        )

    except Exception as error:
        print(f"\nDownload failed: {error}")
        return

    print("=" * 75)
    print("DOWNLOAD SUMMARY")
    print("=" * 75)

    print(f"Index       : {index}")
    print(f"Records     : {len(rows)}")
    print(f"Start date  : {start_date}")
    print(f"End date    : {end_date}")
    print("Status      : Completed")

    display_warnings(rows)
    display_table(rows)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nDownload cancelled.")
        sys.exit(0)
