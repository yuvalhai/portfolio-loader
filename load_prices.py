"""
Daily price and FX loader for the portfolio database.

Flow:
  1. Get an OAuth token from ORDS (client credentials).
  2. Read the list of Yahoo symbols from the database (/loader/symbols).
  3. Download daily prices from Yahoo via yfinance, in batches. Symbols that return
     nothing are tried once more. Futures (=F) ask for a month in the daily run and
     keep the last bars, because Yahoo returns nothing for them with a 5d period.
  4. Send prices to the database (/loader/prices), in chunks.
  5. Read Bank of Israel representative rates and send them (/loader/fx): today's rates,
     plus the last FX_BACKFILL_DAYS days from the BOI series database, so a night
     when BOI did not answer is filled on the next night. /loader/fx is always
     called, also when BOI cannot be read (rates empty, "error" set), because the
     nightly maintenance in the database (ATR, recommendation expiry, MI and RS
     requests) runs in that call.
  6. For securities whose name did not come from Yahoo yet, read the name
     from Yahoo and send it (/loader/names). Names always come from Yahoo.

A run during a trading session (for example the "load prices" button on the
Issues page) never saves the bar of a session that has not closed yet: Yahoo
returns the intraday price as that day's bar, and a saved bar makes the system
treat the day as closed (no live change on the Home and Allocation pages).

Environment variables (set as GitHub secrets):
  ORDS_BASE            e.g. https://<host>/ords/portfolio
  ORDS_CLIENT_ID
  ORDS_CLIENT_SECRET
  HISTORY_PERIOD       optional, default "5d". Use e.g. "3y" once for backfill.
                       Securities with little history (need_history = Y from the
                       database) always get FULL_HISTORY_PERIOD, so a new security
                       has ATR from its first night.
"""

import os
import io
import csv
import sys
import math
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests
import pandas as pd
import yfinance as yf

ORDS_BASE = os.environ["ORDS_BASE"].rstrip("/")
CLIENT_ID = os.environ["ORDS_CLIENT_ID"]
CLIENT_SECRET = os.environ["ORDS_CLIENT_SECRET"]
PERIOD = os.environ.get("HISTORY_PERIOD", "5d") or "5d"
FULL_HISTORY_PERIOD = "3y"

DOWNLOAD_BATCH = 50      # tickers per yfinance download call
RETRY_WAIT_SEC = 20      # wait before the second try of symbols that returned nothing
FUTURES_PERIOD = "1mo"   # futures in the daily run (Yahoo returns no bars for 5d)
FUTURES_KEEP_BARS = 5    # last bars of a future that are sent in the daily run
POST_CHUNK_ROWS = 5000   # price rows per POST to the database
BOI_URL = "https://boi.org.il/PublicApi/GetExchangeRates"
BOI_SERIES_URL = "https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/data/dataflow/BOI.STATISTICS/EXR/1.0/"
FX_CURRENCIES = {"USD", "GBP", "EUR"}
FX_BACKFILL_DAYS = 10

# Local session close (with a small margin) by Yahoo suffix; anything else is US.
SESSION_CLOSE = {".TA": ("Asia/Jerusalem", 17, 45), ".L": ("Europe/London", 16, 45)}
US_CLOSE = ("America/New_York", 16, 15)


def open_session_date(symbol):
    """Local date of a session still open for this symbol, or None when today's session has closed."""
    tz, hh, mm = next((v for k, v in SESSION_CLOSE.items() if symbol.endswith(k)), US_CLOSE)
    now = datetime.now(ZoneInfo(tz))
    if now.hour * 60 + now.minute < hh * 60 + mm:
        return now.strftime("%Y-%m-%d")
    return None


def get_token():
    r = requests.post(
        f"{ORDS_BASE}/oauth/token",
        data={"grant_type": "client_credentials"},
        auth=(CLIENT_ID, CLIENT_SECRET),
        timeout=30,
    )
    r.raise_for_status()
    return r.json()["access_token"]


def api_get(token, path):
    r = requests.get(
        f"{ORDS_BASE}/loader/{path}",
        headers={"Authorization": f"Bearer {token}"},
        timeout=60,
    )
    r.raise_for_status()
    return r.json()


def api_post(token, path, payload):
    r = requests.post(
        f"{ORDS_BASE}/loader/{path}",
        json=payload,
        headers={"Authorization": f"Bearer {token}"},
        timeout=120,
    )
    r.raise_for_status()
    result = r.json()
    if result.get("status") != "OK":
        raise RuntimeError(f"Database rejected {path}: {result}")
    return result


def num(x):
    """Convert to a JSON-safe float, or None for missing values."""
    if x is None:
        return None
    try:
        f = float(x)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else round(f, 6)


def frame_for(data, symbol, batch_size):
    """Extract one ticker's frame from a yfinance download result."""
    if data is None or data.empty:
        return None
    if not isinstance(data.columns, pd.MultiIndex):
        return data if batch_size == 1 else None
    if symbol not in data.columns.get_level_values(0):
        return None
    return data[symbol]


def download_pass(symbols, period, keep_bars=None):
    """One download of the symbols, in batches. keep_bars: send only the last bars of each symbol."""
    rows, failed = [], []
    skipped_open = 0
    for i in range(0, len(symbols), DOWNLOAD_BATCH):
        batch = symbols[i:i + DOWNLOAD_BATCH]
        data = yf.download(
            batch,
            period=period,
            interval="1d",
            group_by="ticker",
            auto_adjust=False,
            threads=True,
            progress=False,
        )
        for sym in batch:
            df = frame_for(data, sym, len(batch))
            if df is None or df.empty or df["Close"].dropna().empty:
                failed.append(sym)
                continue
            df = df.dropna(subset=["Close"]).copy()
            df["Prev_Close"] = df["Close"].shift(1)
            if keep_bars:
                df = df.tail(keep_bars)
            open_date = open_session_date(sym)
            for dt, rec in df.iterrows():
                d = pd.Timestamp(dt).strftime("%Y-%m-%d")
                if open_date and d >= open_date:
                    skipped_open += 1
                    continue
                rows.append({
                    "yahoo_symbol": sym,
                    "date": d,
                    "open": num(rec.get("Open")),
                    "high": num(rec.get("High")),
                    "low": num(rec.get("Low")),
                    "close": num(rec.get("Close")),
                    "prev_close": num(rec.get("Prev_Close")),
                    "volume": num(rec.get("Volume")),
                })
        time.sleep(1)
    if skipped_open:
        print(f"Skipped {skipped_open} bars of sessions still open")
    return rows, failed


def download_with_retry(symbols, period, keep_bars=None):
    """Download, then try once more the symbols that returned nothing."""
    rows, failed = download_pass(symbols, period, keep_bars)
    if failed:
        print(f"Trying again: {failed}")
        time.sleep(RETRY_WAIT_SEC)
        more, failed = download_pass(failed, period, keep_bars)
        rows += more
    return rows, failed


def download_prices(symbols, period):
    # 31/12/2026 (user): Yahoo returns no bars for futures with a 5d period, so the daily run asks
    # for a month and keeps the last bars. Any other period is asked as given.
    futures = [s for s in symbols if s.endswith("=F")] if period == "5d" else []
    others = [s for s in symbols if s not in set(futures)]
    rows, failed = download_with_retry(others, period)
    if futures:
        f_rows, f_failed = download_with_retry(futures, FUTURES_PERIOD, FUTURES_KEEP_BARS)
        rows += f_rows
        failed += f_failed
    return rows, failed


def boi_current():
    """Today's representative rates from the BOI public API."""
    r = requests.get(BOI_URL, timeout=30)
    r.raise_for_status()
    rates = []
    for item in r.json()["exchangeRates"]:
        if item["key"] not in FX_CURRENCIES:
            continue
        rate_date = datetime.fromisoformat(item["lastUpdate"].replace("Z", "")[:19]).strftime("%Y-%m-%d")
        rates.append({
            "currency": item["key"],
            "date": rate_date,
            "rate_to_ils": item["currentExchangeRate"] / item["unit"],
        })
    return rates


def boi_history(days=FX_BACKFILL_DAYS):
    """Representative rates of the last days from the BOI series database (CSV), to fill missed nights."""
    end = datetime.now(ZoneInfo("Asia/Jerusalem")).date()
    start = end - timedelta(days=days)
    series = ",".join(f"RER_{c}_ILS" for c in sorted(FX_CURRENCIES))
    r = requests.get(f"{BOI_SERIES_URL}{series}",
                     params={"startperiod": start.isoformat(), "endperiod": end.isoformat(), "format": "csv"},
                     timeout=60)
    r.raise_for_status()
    rates = []
    reader = csv.DictReader(io.StringIO(r.content.decode("utf-8-sig")))
    for row in reader:
        code = row.get("SERIES_CODE") or next((v for v in row.values() if isinstance(v, str) and v.startswith("RER_")), "")
        cur = code[4:7] if code.startswith("RER_") else ""
        day = (row.get("TIME_PERIOD") or "")[:10]
        val = num(row.get("OBS_VALUE"))
        if cur in FX_CURRENCIES and len(day) == 10 and val:
            rates.append({"currency": cur, "date": day, "rate_to_ils": val})
    if not rates:  # a format change must show as an FX error, not as a quiet empty backfill
        raise ValueError(f"no rates parsed from the series CSV; columns: {reader.fieldnames}")
    return rates


def load_fx(token):
    """Send BOI rates to the database. Always calls /loader/fx (the nightly maintenance runs there), never raises."""
    by_key, errors = {}, []
    for name, fetch in (("history", boi_history), ("current", boi_current)):
        try:
            for rate in fetch():  # current comes last and wins for the same day
                by_key[(rate["currency"], rate["date"])] = rate
        except Exception as e:  # BOI down, timeout, format change
            errors.append(f"BOI {name}: {e}"[:500])
            print(f"FX {name} failed: {e}")
    payload = {"source": "BOI", "rates": list(by_key.values())}
    if errors:
        payload["error"] = "; ".join(errors)
    try:
        return api_post(token, "fx", payload)
    except Exception as e:
        print(f"FX post failed: {e}")
        return {"status": "ERROR", "error": str(e)}


def fetch_names(symbols):
    """Read the company name and quote type (EQUITY / ETF) from Yahoo. Failures are skipped."""
    names = []
    for sym in symbols:
        try:
            info = yf.Ticker(sym).get_info() or {}
            name = info.get("longName") or info.get("shortName")
            if name:
                names.append({"yahoo_symbol": sym, "name": str(name).strip(),
                              "quote_type": info.get("quoteType")})
        except Exception as e:  # rate limit, unknown symbol, network
            print(f"Name lookup failed for {sym}: {e}")
        time.sleep(0.3)
    return names


def main():
    token = get_token()

    sym_rows = api_get(token, "symbols")
    symbols = [s["yahoo_symbol"] for s in sym_rows]
    need_name = [s["yahoo_symbol"] for s in sym_rows if s.get("need_name") == "Y"]
    print(f"Symbols from database: {len(symbols)}; period: {PERIOD}")

    need_history = [s["yahoo_symbol"] for s in sym_rows if s.get("need_history") == "Y"]
    if PERIOD == FULL_HISTORY_PERIOD:
        need_history = []
    regular = [s for s in symbols if s not in set(need_history)]

    rows, failed = download_prices(regular, PERIOD)
    if need_history:
        print(f"Full history ({FULL_HISTORY_PERIOD}) for {len(need_history)} symbols: {need_history}")
        h_rows, h_failed = download_prices(need_history, FULL_HISTORY_PERIOD)
        rows += h_rows
        failed += h_failed
    print(f"Price rows: {len(rows)}; failed symbols: {failed}")

    if not rows:
        api_post(token, "prices", {"source": "yfinance", "prices": [], "failed": failed})
        print("No prices downloaded.")
        token = get_token()
        print("FX:", load_fx(token))  # the nightly maintenance still runs
        sys.exit(1)

    for i in range(0, len(rows), POST_CHUNK_ROWS):
        chunk = rows[i:i + POST_CHUNK_ROWS]
        is_last = i + POST_CHUNK_ROWS >= len(rows)
        res = api_post(token, "prices", {
            "source": "yfinance",
            "prices": chunk,
            "failed": failed if is_last else [],
        })
        print(f"Posted {len(chunk)} rows: {res}")

    token = get_token()  # the price step may have taken long
    print("FX:", load_fx(token))

    if need_name:
        names = fetch_names(need_name)
        print(f"Names found: {len(names)} of {len(need_name)}")
        if names:
            token = get_token()  # the price step may have taken long
            print("Names:", api_post(token, "names", {"names": names}))


if __name__ == "__main__":
    main()
