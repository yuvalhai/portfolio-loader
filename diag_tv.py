"""
Diagnostic (manual run, temporary): a dry run of news_feeds.py. Reads the feeds of some stocks and writes what it found
to one row of the load log. Loads nothing.
The TradingView timing diagnostic that was here before is in the git history (commit 5ceb5ce).
"""
import json
import time
from collections import Counter

import load_news as ln
import news_feeds


def main():
    ords = ln.Ords()
    stocks = ords.get("news/symbols?limit=60&src=FEED")
    stats = {"failed": [], "feeds": {}}
    logs = []
    found = news_feeds.collect(stocks, lambda m: (logs.append(m), ln.log(m)), stats, time.time() + 600)
    items = [dict(i, s=s["s"]) for s in stocks for i in found.get(s["id"], [])]
    out = logs + stats["failed"]
    out.append(json.dumps(Counter(i["p"] for i in items).most_common(60)))
    for i in items:
        if i["p"] == "sec":
            out.append(f"SEC {i['s']} {time.strftime('%m-%d %H:%M', time.gmtime(i['ts']))} | {i['t'][:200]} | {len(i['text'])} | {i['text'][:120]!r}")
    for i in [x for x in items if x["p"] != "sec"][::4]:
        out.append(f"{i['s']} {i['p']} {time.strftime('%m-%d', time.gmtime(i['ts']))} {i['pw']} | {i['t'][:140]} | {len(i['text'] or '')}")
    ords.post("news/run", {"status": "OK", "rows": 0, "failed": out, "message": "DIAG news sources"})


if __name__ == "__main__":
    main()
