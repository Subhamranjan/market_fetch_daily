
    
  
"""
dhan_loader.py - NSE / BSE price data from the Dhan Data API.

Used in two ways:
  1) Imported by server.py for history_csv() and today_csv().
  2) Run directly to store daily candles in market.db (SQLite).

Setup:
    pip install requests pandas python-dotenv

Set DHAN_CLIENT_ID and DHAN_ACCESS_TOKEN in a .env file beside this script.
Do not share your access token or upload a populated .env file to GitHub.

CLI:
    python dhan_loader.py RELIANCE TCS INFY
    python dhan_loader.py --file symbols.txt
    python dhan_loader.py RELIANCE --start 2020-01-01
    python dhan_loader.py RELIANCE TCS --exchange BSE
"""

import argparse
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

DHAN_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "").strip()
DHAN_ACCESS_TOKEN = os.getenv("DHAN_ACCESS_TOKEN", "").strip()

DB_PATH = str(BASE_DIR / "market.db")
MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"
MASTER_CACHE = str(BASE_DIR / "dhan_master.csv")
HIST_URL = "https://api.dhan.co/v2/charts/historical"
INTRA_URL = "https://api.dhan.co/v2/charts/intraday"

IST = timezone(timedelta(hours=5, minutes=30))
DEFAULT_START = "2015-01-01"
INTRADAY_INTERVALS = {"1", "5", "15", "25", "60"}
DAILY_INTERVALS = {"1d", "d", "daily"}
EXCHANGES = ("NSE", "BSE")

# Dhan chart timestamps are Unix seconds. The API's timestamps are converted
# to IST below. Leave this at zero unless Dhan's response is known to require
# a timestamp correction.
EPOCH_OFFSET = 0
PAUSE = 0.3

_master = None
_index_master = None
_commodity_contracts = None
_commodity_contracts_loaded_at = 0


class DhanError(Exception):
    """An error communicating with Dhan or interpreting its response."""


# ---------------------------------------------------------------------------
# Authentication and instrument lookup
# ---------------------------------------------------------------------------

def headers():
    """Build authenticated Dhan API headers."""
    cid = (DHAN_CLIENT_ID or os.getenv("DHAN_CLIENT_ID", "")).strip()
    token = (DHAN_ACCESS_TOKEN or os.getenv("DHAN_ACCESS_TOKEN", "")).strip()

    if not cid or not token:
        raise DhanError(
            "Set DHAN_CLIENT_ID and DHAN_ACCESS_TOKEN in the .env file "
            "beside dhan_loader.py."
        )

    return {
        "access-token": token,
        "client-id": cid,
        "Content-Type": "application/json",
    }


def clean_exchange(exchange="NSE"):
    ex = str(exchange or "NSE").strip().upper()
    if ex not in EXCHANGES:

