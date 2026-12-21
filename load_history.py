"""
One-off price history loader for chosen securities.

Uses the same download (yfinance, unadjusted daily bars, open sessions skipped)
and the same database endpoint (/loader/prices) as the daily loader
(load_prices.py). It does NOT call /loader/fx (no FX rates and no nightly
maintenance) and does NOT call /loader/names.

Environment variables:
  ORDS_BASE, ORDS_CLIENT_ID, ORDS_CLIENT_SECRET   (GitHub secrets)
  TICKERS          Yahoo symbols as in the database, separated by commas or spaces (e.g. "GLD, TEVA.TA")
  HISTORY_PERIOD   optional, default "max" (any yfinance period, e.g. "10y")
"""

import os
import re
import sys

from load_prices import get_token, api_get, api_post, download_prices, POST_CHUNK_ROWS


def main():
    tickers = [t for t in re.split(r"[,\s]+", os.environ.get("TICKERS", "").strip().upper()) if t]
    period = os.environ.get("HISTORY_PERIOD", "max").strip() or "max"
    if not tickers:
        print("No tickers given.")
        sys.exit(1)

    token = get_token()
    known = {s["yahoo_symbol"] for s in api_get(token, "symbols")}
    unknown = [t for t in tickers if t not in known]
    tickers = [t for t in tickers if t in known]
    if unknown:
        print(f"Not in the database (skipped): {unknown}")
    if not tickers:
        sys.exit(1)

    print(f"History {period} for: {tickers}")
    rows, failed = download_prices(tickers, period)
    print(f"Price rows: {len(rows)}; failed symbols: {failed}")
    if not rows:
        sys.exit(1)

    for i in range(0, len(rows), POST_CHUNK_ROWS):
        chunk = rows[i:i + POST_CHUNK_ROWS]
        is_last = i + POST_CHUNK_ROWS >= len(rows)
        token = get_token()  # a long download may outlive the token
        res = api_post(token, "prices", {
            "source": "yfinance",
            "prices": chunk,
            "failed": failed if is_last else [],
        })
        print(f"Posted {len(chunk)} rows: {res}")

    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
