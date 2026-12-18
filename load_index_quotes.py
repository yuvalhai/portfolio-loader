"""Refresh only INDEX quotes; no research or full portfolio refresh.

Post-close run (18/12/2026, user): as in load_quotes, the window stays open AFTER_CLOSE_MIN minutes
after the NYSE close (the DB dispatches at 21:00 and 21:15 UTC). In that run a Yahoo security that
trades in the NYSE session gets the regular-session close (daily bar of the session date, else the
last 1-minute bar before the close) and the quote time is the close, so the last minutes of the
session are not missed. Bitcoin, Ethereum and TradingView symbols (commodities, FX) stay live.
"""
import datetime as dt
import math
from market_session import quote_window, session_close
from zoneinfo import ZoneInfo
import requests
import yfinance as yf
from load_quotes import ORDS_BASE, get_token, frame_for, iso_with_colon, before_close, daily_close

AFTER_CLOSE_MIN = 20
CRYPTO = ("BTC-USD", "ETH-USD")


def collect(rows, close_ts=None):
    quotes = []
    tv_rows = [r for r in rows if r.get("tv") and r["yahoo_symbol"] not in CRYPTO]
    yahoo_rows = [r for r in rows if r not in tv_rows]
    if yahoo_rows:
        symbols = [r["yahoo_symbol"] for r in yahoo_rows]
        data = yf.download(symbols, period="5d", interval="1m", group_by="ticker",
                           auto_adjust=False, prepost=True, progress=False)
        daily = yf.download(symbols, period="5d", interval="1d", group_by="ticker",
                            auto_adjust=False, progress=False)
        for sym in symbols:
            df, hist = frame_for(data, sym, len(symbols)), frame_for(daily, sym, len(symbols))
            if df is None or hist is None:
                continue
            last = df["Close"].dropna()
            if last.empty:
                continue
            price, stamp = float(last.iloc[-1]), last.index[-1]
            if close_ts is not None and sym not in CRYPTO:
                closed = daily_close(daily, sym, len(symbols), close_ts)
                if closed is None:
                    reg = before_close(last, close_ts)
                    if reg.empty:
                        continue
                    closed = float(reg.iloc[-1])
                price, stamp = float(closed), close_ts
            prior = hist["Close"].dropna()
            today = dt.datetime.now(ZoneInfo("UTC" if sym in CRYPTO else "America/New_York")).date()
            prior = prior[[x.date() < today for x in prior.index]]
            if prior.empty or not math.isfinite(price):
                continue
            pct = 100 * (price / float(prior.iloc[-1]) - 1)
            quotes.append({"yahoo_symbol": sym, "price": price, "change_pct": pct,
                           "time": iso_with_colon(stamp), "source": "yfinance"})
    if tv_rows:
        response = requests.post("https://scanner.tradingview.com/global/scan",
            json={"symbols": {"tickers": [r["tv"] for r in tv_rows], "query": {"types": []}},
                  "columns": ["close", "change"]}, timeout=30)
        response.raise_for_status()
        by_tv = {r["tv"]: r["yahoo_symbol"] for r in tv_rows}
        observed = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        for item in response.json().get("data", []):
            price, pct = item["d"]
            if price is None or pct is None:
                continue
            quotes.append({"yahoo_symbol": by_tv[item["s"]], "price": price,
                           "change_pct": pct, "time": observed, "source": "TV_observed"})
    return quotes


def main():
    if not quote_window(after_close_min=AFTER_CLOSE_MIN):
        print("Outside NYSE quote window; skipped")
        return
    close_ts = session_close()
    after_close = close_ts is not None and dt.datetime.now(dt.timezone.utc) >= close_ts
    if after_close:
        print(f"Post-close run: regular-session close of {close_ts.isoformat()}")
    token = get_token()
    headers = {"Authorization": f"Bearer {token}"}
    r = requests.get(f"{ORDS_BASE}/loader/index_symbols", headers=headers, timeout=60)
    r.raise_for_status()
    rows = r.json()
    quotes = collect(rows, close_ts if after_close else None)
    received = {q["yahoo_symbol"] for q in quotes}
    missing = [r["yahoo_symbol"] for r in rows if r["yahoo_symbol"] not in received]
    print(f"Index quotes: {len(quotes)}/{len(rows)}; missing: {missing}")
    if not quotes:
        raise RuntimeError("No index quotes received")
    r = requests.post(f"{ORDS_BASE}/loader/index_quotes", headers=headers,
                      json={"quotes": quotes}, timeout=60)
    r.raise_for_status()
    result = r.json()
    print(result)
    if result.get("status") != "OK" or result.get("rows", 0) != len(quotes):
        raise RuntimeError("Index quote write failed")


if __name__ == "__main__":
    main()
