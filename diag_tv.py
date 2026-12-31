"""
Diagnostic (manual run, temporary): which free news feeds answer from the runner, what they return per ticker,
and whether a story text comes with them. Writes one row to the load log and changes nothing else.
The TradingView timing diagnostic that was here before is in the git history (commit 5ceb5ce).
"""
import json
import re
import time
import xml.etree.ElementTree as ET

import httpx

import load_news as ln

TICKERS = ["MSFT", "NVDA", "CRM", "OXY", "LMND", "TWST", "KDK", "AMPX", "EOSE", "LITE", "NTR", "ORA", "STNG", "BLDP"]
UA = {"User-Agent": "personal-news-reader/1.0", "Accept-Encoding": "gzip, deflate"}
out = []


def get(c, url):
    t = time.time()
    try:
        r = c.get(url, follow_redirects=True)
        return r.status_code, r.text, round(time.time() - t, 1)
    except Exception as e:
        return 0, f"{type(e).__name__}: {str(e)[:150]}", round(time.time() - t, 1)


def rss(text):
    rows = []
    for it in ET.fromstring(text.encode()).iter("item"):
        g = lambda k: (it.findtext(k) or "").strip()
        src = next((x for x in it if x.tag.endswith("source") or x.tag.endswith("creator")), None)
        rows.append({"t": g("title")[:110], "d": g("pubDate"), "len": len(re.sub("<[^>]+>", "", g("description"))),
                     "l": g("link")[:120], "g": g("guid")[:60], "s": (src.text if src is not None else None)})
    return rows


def feed(c, name, url_t, gap):
    for s in TICKERS:
        code, text, sec = get(c, url_t.format(s))
        row = {"f": name, "s": s, "code": code, "sec": sec}
        try:
            items = rss(text)
            row["n"] = len(items)
            if items:
                row["first"], row["last"] = items[0]["d"], items[-1]["d"]
                row["avg_len"] = sum(i["len"] for i in items) // len(items)
                row["ex"] = items[:3] if s in ("MSFT", "KDK", "TWST") else [i["t"] for i in items[:2]]
        except Exception as e:
            row["err"] = f"{type(e).__name__} {str(e)[:80]} | {text[:120]}"
        out.append(row)
        time.sleep(gap)
        if code in (403, 429):
            break


def sec(c):
    code, text, s = get(c, "https://www.sec.gov/files/company_tickers.json")
    out.append({"f": "SEC map", "code": code, "sec": s, "n": len(text), "ex": None if code == 200 else text[:200]})
    if code != 200:
        return
    ciks = {v["ticker"]: v["cik_str"] for v in json.loads(text).values()}
    for t in TICKERS:
        if t not in ciks:
            out.append({"f": "SEC", "s": t, "err": "no CIK"})
            continue
        code, text, s = get(c, f"https://data.sec.gov/submissions/CIK{ciks[t]:010d}.json")
        row = {"f": "SEC", "s": t, "code": code, "sec": s}
        if code == 200:
            f = json.loads(text)["filings"]["recent"]
            rows = [i for i in range(len(f["form"])) if f["form"][i] in ("8-K", "6-K")]
            row["oct"] = sum(1 for i in rows if "2026-10-01" <= f["filingDate"][i] < "2026-11-01")
            row["since_nov17"] = sum(1 for i in rows if f["filingDate"][i] >= "2026-11-17")
            row["ex"] = [[f["form"][i], f["acceptanceDateTime"][i], f["items"][i], f["primaryDocument"][i]] for i in rows[:3]]
            if rows:
                i = rows[0]
                base = f"https://www.sec.gov/Archives/edgar/data/{ciks[t]}/{f['accessionNumber'][i].replace('-', '')}/"
                time.sleep(0.3)
                code2, idx, _ = get(c, base + f["accessionNumber"][i] + "-index.html")
                row["index"] = code2
                row["docs"] = re.findall(r'<td scope="row">([^<]*)</td>\s*<td scope="row"><a href="([^"]+)"[^>]*>[^<]*</a>[^<]*(?:<[^>]*>[^<]*)*?</td>\s*<td scope="row">([^<]*)</td>', idx)[:4]
        out.append(row)
        time.sleep(0.3)


def main():
    ords = ln.Ords()
    with httpx.Client(headers=UA, timeout=25) as c:
        for f in (lambda: sec(c),
                  lambda: feed(c, "Yahoo RSS", "https://feeds.finance.yahoo.com/rss/2.0/headline?s={}&region=US&lang=en-US", 1.0),
                  lambda: feed(c, "SA RSS", "https://seekingalpha.com/api/sa/combined/{}.xml", 1.5),
                  lambda: feed(c, "Nasdaq RSS", "https://www.nasdaq.com/feed/rssoutbound?symbol={}", 1.5)):
            try:
                f()
            except Exception as e:
                out.append({"err": f"{type(e).__name__}: {str(e)[:200]}"})
    print(json.dumps(out)[:3000])
    ords.post("news/run", {"status": "OK", "rows": 0, "failed": [json.dumps(o) for o in out], "message": "DIAG news sources"})


if __name__ == "__main__":
    main()
