"""
One-off run (diag.yml, started by hand): the history completion between the regular news runs, 31/12/2026.
Loads the next stocks of the open stage (news_history.py), then lets the LIGHT models go on with the queue, current news first.
01/01/2027 (user: bring everything that is free): as many stocks as fit in the run, the rest in the next one.
The original TradingView diagnostic is in the git history (commit bda58e1).
"""
import time

import load_news as ln
import news_history as nh

TOTAL_SEC = 12 * 60         # the workflow is stopped after 15 minutes
LOAD_SEC = 10 * 60


def main():
    t = time.time()
    ords = ln.Ords()
    stats = {"new": 0, "bodies": 0, "headline_only": 0, "failed": [], "notes": [], "ai": 0, "ai_deep": 0, "ai_light": 0, "escalated": 0,
             "no_summary": 0, "busy_skipped": 0}
    try:
        nh.load(ords, stats, 400, t + LOAD_SEC, ln.check, ln.save_text, ln.log)
        ln.run_ai(ords, stats, t + TOTAL_SEC, "LIGHT", ln.GEMINI_MODELS_LIGHT)
    except Exception as e:
        stats["failed"].append(ln.leaf_errors(e)[:300])
    ords.post("news/run", {"status": "PARTIAL" if stats["failed"] else "OK", "rows": stats.get("hist_new", 0), "failed": stats["failed"],
                           "message": "HISTORY " + ". ".join(stats["notes"]) + f". bodies {stats['bodies']}, headline only {stats['headline_only']}, "
                                      f"AI decided {stats['ai']}, {int(time.time() - t)}s"})


if __name__ == "__main__":
    main()
