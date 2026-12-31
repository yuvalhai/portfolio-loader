"""
Diagnostic (manual run), 31/12/2026: how far back the free sources reach for the stocks of the missing month. Loads nothing.
The answer is written as one NEWS run row, so it can be read from the DB. The original diagnostic is in the git history.
"""
import collections
import json
import time
from concurrent.futures import ThreadPoolExecutor

import load_news as ln
import news_feeds as nf
import news_history as nh

HELD = ("ADPT AIRJ ALGM AMAT AMD AMKR AMPX AMZN ANET APPN ASX ATRO AVAV AVT BE BR BWXT CACI CEG CIEN CLS CMP COHR CRCL CRL CRS "
        "CRWD CSCO CVLT DELL DINO ECG ECPG ENTG EOG EOLS EQIX ESLT ETN ETON FIGR FLEX FN GDYN GE GEV GLW GRAL HNGE ICHR KTOS LITE "
        "LLY LMT LSCC MCK MDB MKSI MLI MOH MRVL MTRN MTSI MU NEXA OSCR OXY PLTR POWL PWR Q QMCO RMBS ROG SEI SMCI SMWB SNDK SOUN "
        "STRL TEM TNK TXN VIAV VICR VRT WOLF ZETA").split()
PROBE = "ZETA KTOS MTRN COHR FLEX PLTR AIRJ BWXT ETON MU MOH POWL".split()


def day(ts):
    return time.strftime("%m%d", time.gmtime(ts)) if ts else "-"


def depth(src, fn, stocks):
    host, out = nf.Host(src), []
    for s in stocks:
        try:
            items = fn(host, s, 0)
        except Exception as e:
            out.append(f"{s['s']}:{type(e).__name__}")
            continue
        if host.closed:
            out.append("closed " + host.closed)
            break
        out.append(f"{s['s']}:{len(items)}:{day(min((i['ts'] for i in items), default=0))}")
    return f"{src} " + " ".join(out)


def gdelt(stocks):
    g, out = nh.Gdelt(), []
    for s in stocks:
        n = nh.names(s)
        n = f'"{n[0]}"' if len(n) == 1 else "(" + " OR ".join(f'"{x}"' for x in n) + ")"
        q = f'{n} (stock OR shares OR analyst OR earnings OR contract) sourcelang:english'
        try:
            a = g.search(q, "20261117000000", "20261229064500")
        except Exception as e:
            out.append(f"GDELT {s['s']} {q}: {str(e)[:200]}")
            continue
        if a is None:
            out.append(f"GDELT {s['s']} {q}: refused {g.closed}")
            break
        hit = [x for x in a if nh.names_stock(x["title"], s)]
        dom = collections.Counter(x["domain"] for x in hit).most_common(12)
        out.append(f"GDELT {s['s']} [{n}] got {len(a)} named {len(hit)} {day(min((x['ts'] for x in a), default=0))}-"
                   f"{day(max((x['ts'] for x in a), default=0))} domains {dom} | " + " || ".join(day(x["ts"]) + " " + x["title"][:110] for x in hit[:14]))
    return out


def main():
    ords = ln.Ords()
    every = {s["s"]: s for s in ords.get("news/symbols?src=FEED")}
    held = [every[x] for x in HELD if x in every]
    with ThreadPoolExecutor(3) as pool:
        y = pool.submit(depth, "YAHOO", nf.yahoo, held)
        a = pool.submit(depth, "SA", nf.seeking_alpha, held)
        g = pool.submit(gdelt, [every[x] for x in PROBE if x in every])
        lines = g.result() + [y.result(), a.result()]
    print("\n".join(lines), flush=True)
    ords.post("news/run", {"status": "OK", "rows": 0, "failed": lines, "message": "DIAG: depth of the free sources, nothing loaded"})


if __name__ == "__main__":
    main()
