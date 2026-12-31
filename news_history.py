"""
Completion of the news missing since 17/11/2026 (user order of 31/12/2026, free of charge only).
The same three free feeds as news_feeds.py, read further back: SEC filings and the Seeking Alpha news desk reach the start of
the gap for almost every stock, Yahoo gives only its 20 newest headlines.
The DB decides what is read: table PF_NEWS_HISTORY (a row per stock and stage) and setting NEWS_HISTORY_STAGE, 0 = nothing to do.
Everything here runs after the current news of the run, and the queues of the AI steps are newest first, so current news never waits.
"""
import time

import news_feeds

CHUNK = 15                  # stocks read together; a site that closes in the middle leaves only these for the next run


def collect(stocks, log, deadline):
    """({security id: [items]}, True when a site refused in the middle: the stocks stay open for the next run)."""
    for s in stocks:
        s["last"] = s["from"] + max(news_feeds.OVERLAP.values())       # collect() reads from last - overlap
    st = {"failed": [], "feeds": {}}
    found = news_feeds.collect(stocks, log, st, deadline)
    return found, any("stopped for this run" in x for x in st["failed"]) or time.time() > deadline, st["failed"]


def load(ords, stats, limit, deadline, check, save_text, log):
    """Reads the next stocks of the open stage and loads them. Returns the number of stocks read."""
    stocks = ords.get(f"news/symbols?limit={limit}&src=HIST")
    done = 0
    for i in range(0, len(stocks), CHUNK):
        if time.time() > deadline:
            break
        part = stocks[i:i + CHUNK]
        found, closed, failed = collect(part, log, deadline)
        stats["failed"].extend("history " + x for x in failed)
        for s in part:
            if s["id"] not in found:
                continue
            items = found[s["id"]]
            texts = {x["id"]: x["text"] for x in items if x.get("text")}
            try:
                res = check(ords.post("news/load", {"id": s["id"], "src": "HIST", "stage": s["stage"], "partial": "Y" if closed else "N",
                                                    "items": [{k: v for k, v in x.items() if k != "text"} for x in items]}), "news/load")
                if (res.get("result") or {}).get("status") != "OK":
                    raise RuntimeError(f"news/load: {res}")
                stats["hist_new"] = stats.get("hist_new", 0) + res["result"].get("new", 0)
                for nid in res.get("need_body") or []:
                    save_text(ords, nid, texts, stats)
                done += 1
            except Exception as e:
                stats["failed"].append(f"history {s['s']}: {str(e)[:200]}")
        if closed:
            break
    if stocks:
        stats["notes"].append(f"History: {done} of {len(stocks)} stocks read, {stats.get('hist_new', 0)} new")
        log(stats["notes"][-1])
    return done
