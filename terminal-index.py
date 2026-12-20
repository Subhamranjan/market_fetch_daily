#!/usr/bin/env python3

import csv
import io
import sys
from datetime import date, datetime, timedelta

from server import history_csv


# =========================================================
# CONFIGURATION
# =========================================================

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

COLUMNS = [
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
    "Date": [
        "date",
        "timestamp",
        "eod_date",
    ],
    "Open": [
        "open",
        "eod_open_index_val",
    ],
    "High": [
        "high",
        "eod_high_index_val",
    ],
    "Low": [
        "low",
        "eod_low_index_val",
    ],
    "Close": [
        "close",
        "closing index value",
        "eod_close_index_val",
    ],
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
    "P/E": [
        "p/e",
        "pe",
        "pe ratio",
    ],
    "P/B": [
        "p/b",
        "pb",
        "pb ratio",
    ],
    "Div Yield": [
        "div yield",
        "dividend yield",
        "div_yield",
    ],
    "Point Change": [
        "point change",
        "points change",
        "eod_point_change",
    ],
    "Change %": [
        "change %",
        "change percent",
        "change_percent",
        "eod_change_percent",
    ],
}


# =========================================================
# GENERAL HELPERS
# =========================================================

def normalize(value):
    return (
        str(value or "")
        .strip()
        .lower()
        .replace("_", " ")
    )


def get_value(row, column):

    aliases = [
        normalize(value)
        for value in ALIASES[column]
    ]

    for key, value in row.items():

        if normalize(key) in aliases:
            return value if value is not None else ""

    return ""


def parse_csv(csv_text):

    if isinstance(csv_text, bytes):
        csv_text = csv_text.decode("utf-8-sig")

    if not isinstance(csv_text, str):
        raise TypeError(
            f"Expected CSV text, received {type(csv_text).__name__}"
        )

    csv_text = csv_text.strip()

    if not csv_text:
        return []

    reader = csv.DictReader(
        io.StringIO(csv_text)
    )

    if not reader.fieldnames:
        return []

    return list(reader)


def normalize_rows(rows):

    result = []

    for row in rows:

        item = {
            column: get_value(row, column)
            for column in COLUMNS
        }

        if item["Date"]:
            result.append(item)

    return result


def parse_date(value):

    value = str(value).strip()

    formats = [
        "%d-%m-%Y",
        "%d/%m/%Y",
        "%Y-%m-%d",
        "%d-%b-%Y",
        "%d-%B-%Y",
        "%d-%b",
    ]

    for fmt in formats:

        try:
            parsed = datetime.strptime(value, fmt)

            if fmt == "%d-%b":
                return parsed.replace(year=date.today().year).date()

            return parsed.date()

        except ValueError:
            continue

    return None


def sort_rows(rows):

    return sorted(
        rows,
        key=lambda row: (
            parse_date(row["Date"]) or date.min
        )
    )


# =========================================================
# DATE BATCHES
# =========================================================

def date_batches(start_date, end_date):

    current = start_date

    while current <= end_date:

        next_year = date(
            current.year + 1,
            1,
            1,
        )

        batch_end = min(
            end_date,
            next_year - timedelta(days=1),
        )

        yield current, batch_end

        current = batch_end + timedelta(days=1)


# =========================================================
# PROGRESS BAR
# =========================================================

def print_progress(current, total, label):

    percentage = int(
        current / total * 100
    )

    width = 40

    filled = int(
        width * current / total
    )

    bar = (
        "#" * filled
        + "-" * (width - filled)
    )

    print(
        f"\r[{bar}] "
        f"{percentage:3d}% "
        f"{current}/{total} "
        f"{label}",
        end="",
        flush=True,
    )


# =========================================================
# DOWNLOAD HISTORY
# =========================================================

def download_history(index, start_date, end_date):

    batches = list(
        date_batches(start_date, end_date)
    )

    all_rows = []
    all_warnings = []

    failed_batches = 0

    print("\n" + "=" * 80)
    print("NSE INDEX HISTORICAL DATA DOWNLOAD")
    print("=" * 80)

    print(f"Index       : {index}")
    print(f"Start date  : {start_date}")
    print(f"End date    : {end_date}")
    print(f"Total batch : {len(batches)}")
    print()

    for number, (batch_start, batch_end) in enumerate(
        batches,
        start=1,
    ):

        label = (
            f"{batch_start} to {batch_end}"
        )

        try:

            # Existing server.py function.
            # Its date arguments use DD-MM-YYYY.
            csv_text, warning = history_csv(
                index,
                batch_start.strftime("%d-%m-%Y"),
                batch_end.strftime("%d-%m-%Y"),
            )

            if warning:
                all_warnings.append(str(warning))

            rows = parse_csv(csv_text)

            normalized = normalize_rows(rows)

            all_rows.extend(normalized)

        except Exception as error:

            failed_batches += 1

            print(
                f"\nBatch failed: {label}"
            )

            print(
                f"Error: {error}"
            )

        print_progress(
            number,
            len(batches),
            label,
        )

    print("\n")

    # Remove duplicate dates.
    unique_rows = {}

    for row in all_rows:

        unique_rows[row["Date"]] = row

    result = sort_rows(
        list(unique_rows.values())
    )

    successful_batches = (
        len(batches) - failed_batches
    )

    print("\nDownload completed.")

    print(
        f"Successful batches: "
        f"{successful_batches}/{len(batches)}"
    )

    print(
        f"Failed batches    : "
        f"{failed_batches}"
    )

    print(
        f"Total records     : "
        f"{len(result)}"
    )

    return result, all_warnings, failed_batches


# =========================================================
# TODAY ONLY
# =========================================================

def download_today(index):

    today = date.today()

    print("\nDownloading today's index data...")

    return download_history(
        index,
        today,
        today,
    )


# =========================================================
# WARNINGS
# =========================================================

def display_warnings(rows, download_warnings):

    print("\n" + "=" * 80)
    print("DATA VALIDATION WARNINGS")
    print("=" * 80)

    total = len(rows)

    if total == 0:
        print("No records available for validation.")
        return

    for column in [
        "P/E",
        "P/B",
        "Div Yield",
    ]:

        missing = sum(
            1
            for row in rows
            if not str(row[column]).strip()
        )

        available = total - missing

        percentage = (
            missing / total * 100
        )

        print(
            f"{column:15} "
            f"Available: {available:6} | "
            f"Missing: {missing:6} | "
            f"Missing %: {percentage:6.2f}%"
        )

    if download_warnings:

        print("\nNSE download warnings:")

        for warning in dict.fromkeys(download_warnings):
            print(f"- {warning}")


# =========================================================
# TABLE DISPLAY
# =========================================================

def display_table(rows):

    if not rows:
        print("\nNo historical records found.")
        return

    widths = {}

    for column in COLUMNS:

        widths[column] = max(
            len(column),
            max(
                len(str(row[column] or "-"))
                for row in rows
            ),
        )

    header = " | ".join(
        column.ljust(widths[column])
        for column in COLUMNS
    )

    separator = "-+-".join(
        "-" * widths[column]
        for column in COLUMNS
    )

    print("\n" + "=" * 80)
    print("INDEX HISTORICAL DATA")
    print("=" * 80)

    print(header)
    print(separator)

    for row in rows:

        print(
            " | ".join(
                str(row[column] or "-").ljust(
                    widths[column]
                )
                for column in COLUMNS
            )
        )

    print(separator)

    print(
        f"Total records: {len(rows)}"
    )


# =========================================================
# INDEX SELECTION
# =========================================================

def select_index():

    print("\n" + "=" * 80)
    print("SELECT INDEX")
    print("=" * 80)

    for number, index in enumerate(
        INDICES,
        start=1,
    ):

        print(
            f"{number:2}. {index}"
        )

    print()

    while True:

        choice = input(
            "Enter index number (q to quit): "
        ).strip()

        if choice.lower() == "q":
            return None

        if choice.isdigit():

            number = int(choice)

            if 1 <= number <= len(INDICES):

                return INDICES[number - 1]

        print("Invalid selection. Try again.")


# =========================================================
# DOWNLOAD MODE
# =========================================================

def select_mode():

    print("\nSELECT DOWNLOAD MODE")
    print("-" * 40)

    print("1. Download History")
    print("2. Today Only")

    while True:

        choice = input(
            "\nEnter choice: "
        ).strip()

        if choice in ("1", "2"):
            return choice

        print("Invalid choice.")


# =========================================================
# DATE INPUT
# =========================================================

def select_dates():

    print("\nENTER DATE RANGE")
    print("Format: YYYY-MM-DD")

    while True:

        try:

            start_text = input(
                "Start date: "
            ).strip()

            start_date = date.fromisoformat(
                start_text
            )

            end_text = input(
                f"End date [{date.today()}]: "
            ).strip()

            if end_text:

                end_date = date.fromisoformat(
                    end_text
                )

            else:

                end_date = date.today()

            if start_date > end_date:

                print(
                    "Start date cannot be after end date."
                )

                continue

            if end_date > date.today():

                print(
                    "End date cannot be in the future."
                )

                continue

            return start_date, end_date

        except ValueError:

            print(
                "Invalid date. Use YYYY-MM-DD."
            )


# =========================================================
# MAIN
# =========================================================

def main():

    print("\n")
    print("=" * 80)
    print("                 NSE INDEX TERMINAL DOWNLOADER")
    print("=" * 80)

    index = select_index()

    if index is None:
        print("\nExiting.")
        return

    print(f"\nSelected index: {index}")

    mode = select_mode()

    if mode == "1":

        start_date, end_date = select_dates()

    else:

        start_date = date.today()
        end_date = date.today()

    print("\nPreparing download...")

    try:

        rows, warnings, failed = download_history(
            index,
            start_date,
            end_date,
        )

    except Exception as error:

        print(f"\nDownload failed: {error}")
        return

    print("\n" + "=" * 80)
    print("DOWNLOAD SUMMARY")
    print("=" * 80)

    print(f"Index          : {index}")
    print(f"Start date     : {start_date}")
    print(f"End date       : {end_date}")
    print(f"Total records  : {len(rows)}")
    print(f"Failed batches : {failed}")
    print(
        f"Status         : "
        f"{'Completed' if failed == 0 else 'Partially completed'}"
    )

    display_warnings(
        rows,
        warnings,
    )

    display_table(rows)


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    try:

        main()

    except KeyboardInterrupt:

        print("\n\nDownload cancelled.")
        sys.exit(0)
