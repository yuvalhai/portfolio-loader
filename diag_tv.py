"""
Diagnostic (manual run), 31/12/2026: what the history completion would load, per stock. The DB counts and undoes everything (src HISTCHK).
The answer is written as one NEWS run row, so it can be read from the DB. The original diagnostic is in the git history.
"""
import json
import time

import load_news as ln
import news_history as nh


def main():
    t = time.time()
    ords = ln.Ords()
    stocks = ords.get("news/symbols?src=HISTCHK")
    out = []
    for i in range(0, len(stocks), nh.CHUNK):
        part = stocks[i:i + nh.CHUNK]
        found, closed, failed = nh.collect(part, ln.log, t + 660)
        out.extend("FAILED " + x for x in failed)
        for s in part:
            if s["id"] not in found:
                out.append(f"{s['s']}: no answer")
                continue
            try:
                r = ords.post("news/load", {"id": s["id"], "src": "HISTCHK", "stage": s["stage"],
                                            "items": [{k: v for k, v in x.items() if k != "text"} for x in found[s["id"]]]})
                out.append(json.dumps({"s": s["s"], "g": s["stage"], "r": r["result"], "c": r["cnt"]}))
            except Exception as e:
                out.append(f"{s['s']}: {str(e)[:200]}")
        if closed:
            out.append("CLOSED")
            break
    ords.post("news/run", {"status": "OK", "rows": 0, "failed": out, "message": f"DIAG2: count of the history, nothing loaded, {int(time.time() - t)}s"})


if __name__ == "__main__":
    main()
