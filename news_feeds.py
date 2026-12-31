"""
Free news feeds for load_news.py (no account, no key). Decision 31/12/2026, PF_LOGIC 'News sources - free feeds'.
  SEC   8-K and 6-K filings: the company's own release (exhibit 99) with its full text. Public, free to reuse,
        scripted access allowed up to 10 requests a second.
  YAHOO headline feed per ticker: up to 20 newest headlines, each with a short excerpt (not the full story).
  SA    Seeking Alpha feed per ticker: headlines only. News desk items; opinion articles are left out (user rule).
A feed is read as published and never beyond it: no article page is opened, no paywall or block is worked around.
A host that answers 403 or 429 is left alone for the rest of the run.
"""
import html
import re
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime
from datetime import datetime
from urllib.parse import urlsplit

import httpx

UA = {"User-Agent": "personal-news-reader/1.0", "Accept-Encoding": "gzip, deflate"}
GAP = {"SEC": 0.25, "YAHOO": 1.0, "SA": 1.0}     # seconds between requests to one host
OVERLAP = {"SEC": 3 * 86400, "YAHOO": 3 * 86400, "SA": 3 * 86400}   # re-read before the last scan (the DB ignores duplicates)
FIRST_DAYS = 2                                   # first scan of a stock: look-back (user 31/12/2026: start from the last two days)
MAX_TEXT = 12000                                 # the AI step reads 12,000 characters; more would only take DB space
EXCERPT_NOTE = "\n[תקציר מהמקור בלבד, לא הידיעה המלאה.]"

YAHOO_URL = "https://feeds.finance.yahoo.com/rss/2.0/headline?s={}&region=US&lang=en-US"
SA_URL = "https://seekingalpha.com/api/sa/combined/{}.xml"
SEC_MAP_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_SUB_URL = "https://data.sec.gov/submissions/CIK{:010d}.json"
SEC_DIR = "https://www.sec.gov/Archives/edgar/data/{}/{}/"

# link domain -> (provider id, provider name, paywalled); ids match the existing rules in PF_NEWS_RULE
DOMAINS = {
    "fool.com": ("fool", "Motley Fool", False), "stocktwits.com": ("stocktwits", "Stocktwits", False),
    "zacks.com": ("zacks", "Zacks", False), "finance.yahoo.com": ("yahoo", "Yahoo Finance", False),
    "barrons.com": ("barrons", "Barron's", True), "wsj.com": ("wsj", "Wall Street Journal", True),
    "ft.com": ("ft", "Financial Times", True), "investors.com": ("ibd", "Investor's Business Daily", True),
    "bloomberg.com": ("bloomberg", "Bloomberg", True), "marketwatch.com": ("market-watch", "MarketWatch", True),
}
WIRES = [(r"business ?wire", "business_wire", "Business Wire"), (r"globe ?newswire", "globenewswire", "GlobeNewswire"),
         (r"pr ?newswire", "prnewswire", "PR Newswire"), (r"accesswire|access newswire", "acceswire", "ACCESS Newswire"),
         (r"newsfile", "tmx_newsfile", "Newsfile")]
# Yahoo carries Zacks stories without naming Zacks. The user filters out all of Zacks, so the typical Zacks headlines are
# marked as Zacks and fall under the existing rule. Checked on the October headlines: catches about 70% of Zacks,
# and touches under 2% of the stories of other providers that ended as useful.
ZACKS_TITLE = re.compile(
    r"zacks|q[1-4] earnings (beat|miss|surpass|outpace|top|lag|call highlights|surge|rise|fall)"
    r"|earnings (beat|miss|surpass|top|lag|outpace) estimates"
    r"|in the cards|in store|in the offing|gears up to report|set to report|to report q[1-4]|before q[1-4]|ahead of q[1-4]"
    r"|after q[1-4] earnings|to release q[1-4]|post q[1-4]|since last earnings report|new buy stock|better value stock"
    r"|(^|: )(can|will|is|are|does|should|what|which|how|time|worth|reason)[^?]*\?\s*$"
    r"|(buy|sell|hold|invest|worth|buying|book profits|play the stock|investors (know|do))[^?]*\?\s*$", re.I)

# 8-K items that carry no news by themselves: votes, by-laws, employee plan blackout, code of ethics, exhibits
SEC_QUIET = {"5.07", "5.03", "5.04", "5.05", "9.01"}
SEC_ITEMS = {
    "1.01": "signs a material agreement", "1.02": "ends a material agreement", "1.03": "bankruptcy or receivership",
    "1.05": "material cybersecurity incident", "2.01": "completes an acquisition or a sale of assets",
    "2.02": "quarterly results", "2.03": "takes on a material debt obligation", "2.04": "debt acceleration event",
    "2.05": "exit or restructuring costs", "2.06": "material impairment", "3.01": "exchange listing notice",
    "3.02": "private placement of shares", "3.03": "change to the rights of shareholders",
    "4.01": "changes its auditor", "4.02": "past financial statements can no longer be relied on",
    "5.01": "change of control", "5.02": "change of directors or officers", "7.01": "company update", "8.01": "company update"}
SEC_NOISE = re.compile(r"own shares|total voting rights|voting rights and capital|holding\(s\) in company|pdmr|"
                       r"persons discharging|base prospectus|supplementary prospectus|final terms|net asset value|"
                       r"block listing|form 8\.3|monthly return", re.I)
SKIP_LINE = re.compile(
    r"^(exhibit|ex-?\s?99|for immediate release|immediate release|news release|press release|media release|earnings release|"
    r"contacts?\b|investor|media\b|source\b|page \d|www\.|http|tel\b|phone|e-?mail|table of contents|unaudited|"
    r"filed by|pursuant to|united states|securities and exchange|washington|form \d|not for (release|distribution)|"
    r"this (press|news) release|cautionary|forward.looking|safe harbor|disclaimer|stock symbol|for (further|more) information|\(?\d{3}\)? ?[\d-]{3,}|\d+[\w-]* [\w. ]*(blvd|boulevard|street|avenue|road|suite|drive)|"
    r"\(?(nyse|nasdaq|tsx|otc)|tsx|news\b.{0,12}$|to:|from:|re:|date:|dated?\b)", re.I)
DATE_LINE = re.compile(r"^(\w+,?\s+)?(january|february|march|april|may|june|july|august|september|october|november|december|"
                       r"\d{1,2}[ ./-])[\w ,./-]{0,20}\d{4}\W*$", re.I)


class Host:
    """One site: spaced requests, and no more requests in this run after a 403 or 429."""
    def __init__(self, name):
        self.name, self.last, self.closed, self.errors = name, 0.0, "", 0
        self.client = httpx.Client(headers=UA, timeout=30, follow_redirects=True)

    def get(self, url):
        if self.closed:
            return None
        for attempt in range(2):
            wait = GAP[self.name] - (time.time() - self.last)
            if wait > 0:
                time.sleep(wait)
            self.last = time.time()
            try:
                r = self.client.get(url)
            except httpx.HTTPError as e:
                err = type(e).__name__
            else:
                if r.status_code == 200:
                    self.errors = 0
                    return r
                if r.status_code == 404:
                    return None
                if r.status_code in (403, 429):
                    self.closed = f"HTTP {r.status_code}"
                    return None
                err = f"HTTP {r.status_code}"
            if attempt == 0:
                time.sleep(3)
        self.errors += 1
        if self.errors >= 5:      # five stocks in a row: the site is down, the next run tries again
            self.closed = f"{err}, 5 in a row"
        raise RuntimeError(f"{self.name}: {err}")


def unix(s):
    try:
        return int(parsedate_to_datetime(s).timestamp())
    except (TypeError, ValueError):
        return None


def clean(s):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", s or ""))).strip()


def rss_items(content):
    for it in ET.fromstring(content).iter("item"):
        yield {k: (it.findtext(k) or "").strip() for k in ("title", "link", "guid", "pubDate", "description")}


def link_provider(url, text):
    host = (urlsplit(url).hostname or "").lower()
    for rx, pid, name in WIRES:
        if re.search(rx, text[:400], re.I):
            return pid, name, False
    for d, p in DOMAINS.items():
        if host == d or host.endswith("." + d):
            return p
    host = re.sub(r"^www\.", "", host) or "yahoo"
    return host[:100], host[:100], False


# Yahoo tickers whose feed also carries a foreign company with the same ticker (31/12/2026: the ROG feed brings Roche,
# SIX: ROG). For these, only a story that names our company in the title or excerpt is kept.
YAHOO_SHARED_TICKERS = {"ROG": re.compile(r"\brogers\b", re.I)}


# ---------------- feeds ----------------
def yahoo(host, s, cutoff):
    r = host.get(YAHOO_URL.format(s["y"]))
    out = []
    for it in rss_items(r.content) if r else []:
        ts, title, text = unix(it["pubDate"]), clean(it["title"]), clean(it["description"])
        if not title or not ts or ts < cutoff or not it["guid"]:
            continue
        own = YAHOO_SHARED_TICKERS.get(s["y"].upper())
        if own and not own.search(title + " " + text):
            continue
        url = it["link"].split("?")[0]
        pid, name, pay = link_provider(url, text)
        if pid == "yahoo" and (ZACKS_TITLE.search(title) or re.search(r"\bzacks\b", text, re.I)):
            pid, name = "zacks", "Zacks (Yahoo Finance)"
        out.append({"id": "yahoo:" + it["guid"][:200], "t": title[:1000], "p": pid, "pn": name, "ts": ts, "u": url[:1000],
                    "pw": "Y" if pay else "N", "pm": "headline" if pay else None,
                    "text": (text[:MAX_TEXT] + EXCERPT_NOTE) if len(text) > 40 else None})
    return out


def seeking_alpha(host, s, cutoff):
    r = host.get(SA_URL.format(s["y"].replace("-", ".")))
    out = []
    for it in rss_items(r.content) if r else []:
        m = re.search(r"MarketCurrent:(\d+)", it["guid"])      # news desk only; "Article:" is opinion, filtered by the user
        ts, title = unix(it["pubDate"]), clean(it["title"])
        if not m or not title or not ts or ts < cutoff:
            continue
        out.append({"id": "seekingalpha:mc" + m.group(1), "t": title[:1000], "p": "seekingalpha", "pn": "Seeking Alpha",
                    "ts": ts, "u": it["link"].split("?")[0][:1000], "pw": "N", "pm": None, "text": None})
    return out


def html_text(raw):
    raw = re.split(r"(?i)<text>", raw, maxsplit=1)[-1]        # without the document header (type, sequence, file name)
    if re.search(r"(?i)<(p|div|br|table)\b", raw):
        raw = re.sub(r"\s+", " ", raw)                        # in HTML a line of the file is not a line of the page
    raw = re.sub(r"(?is)<(script|style|head|ix:header)\b.*?</\1>", " ", raw)
    raw = re.sub(r"(?i)<br\s*/?>|</(p|div|tr|li|h[1-6]|table)>", "\n", raw)
    raw = re.sub(r"(?i)</t[dh]>", " ", raw)
    raw = html.unescape(re.sub(r"<[^>]+>", "", raw)).replace("\xa0", " ").replace("\u200b", "")
    lines = [re.sub(r"\s+", " ", x).strip() for x in raw.split("\n")]
    return [x for x in lines if x]


OPEN_END = re.compile(r"\b(and|of|for|to|the|in|with|a|an|on|by|its|from|as|at|new|approximately|totaling|proposed)$|[,&-]$", re.I)
DATELINE = re.compile(r"^.{3,70}(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.? \d{1,2}, ?\d{4}", re.I)
BODY_START = re.compile(r"^.{3,60}(\(|--|\u2013|\u2014|/)\s?(business wire|globe ?newswire|pr ?newswire)", re.I)


def headline(lines):
    """The title of a company release: the first lines that read like one. A title is often broken over several short lines.
    None when no line does."""
    def usable(x):
        return not (SKIP_LINE.search(x) or DATE_LINE.search(x) or "@" in x or len(x) < 2)

    top, i = lines[:40], 0
    while i < len(top):
        x = top[i]
        i += 1
        if len(x) > 260 or BODY_START.search(x) or len(x) > 100 and DATELINE.search(x):
            return None                       # the text itself has started: a release without a title
        if not usable(x) or x[0].isdigit() and len(x.split()) < 5:
            continue
        while i < len(top) and (len(x) < 60 or OPEN_END.search(x) or top[i][0].islower()):
            nxt = top[i]
            if not usable(nxt) or len(x) + len(nxt) > 250 or nxt[0].isdigit() or nxt[0] in "\u2022-*\u00b7" \
                    or BODY_START.search(nxt) or DATELINE.search(nxt):
                break
            x += " " + nxt
            i += 1
        if len(x) >= 25 and len(x.split()) >= 5:
            return x
    return None


def sec_docs(page):
    """[(type, href)] of a filing index page."""
    out = []
    for tr in re.findall(r"(?is)<tr\b.*?</tr>", page):
        tds = re.findall(r"(?is)<td\b[^>]*>(.*?)</td>", tr)
        m = re.search(r'href="([^"]+)"', tr)
        if len(tds) >= 4 and m:
            out.append((clean(tds[3]).upper(), m.group(1).replace("/ix?doc=", "")))
    return out


class Sec:
    def __init__(self, host):
        self.host, self.ciks = host, None

    def load_map(self):
        r = self.host.get(SEC_MAP_URL)
        self.ciks = {v["ticker"]: v["cik_str"] for v in r.json().values()} if r else {}

    def __call__(self, host, s, cutoff):
        cik = self.ciks.get(s["y"].upper())
        if not cik:
            return []
        r = host.get(SEC_SUB_URL.format(cik))
        if not r:
            return []
        f = r.json()["filings"]["recent"]
        out = []
        for i, form in enumerate(f["form"]):
            if form not in ("8-K", "6-K"):
                continue
            ts = int(datetime.fromisoformat(f["acceptanceDateTime"][i].replace("Z", "+00:00")).timestamp())
            if ts < cutoff:
                break
            items = {x.strip() for x in (f["items"][i] or "").split(",") if x.strip()}
            if form == "8-K" and items and items <= SEC_QUIET:
                continue
            it = self.filing(cik, f["accessionNumber"][i], form, items, s)
            if it:
                out.append(dict(it, ts=ts))
        return out

    def filing(self, cik, acc, form, items, s):
        base = SEC_DIR.format(cik, acc.replace("-", ""))
        page = self.host.get(base + acc + "-index.html")
        docs = [(t, h) for t, h in sec_docs(page.text) if re.search(r"\.(htm|html|txt)$", h, re.I)] if page else []
        rel = [h for t, h in docs if t.startswith("EX-99")][:2]
        if not rel and form == "6-K":
            return None                       # a cover page only
        use = rel or [h for t, h in docs if t == form][:1]
        title, parts = None, []
        for h in use:
            d = self.host.get("https://www.sec.gov" + h)
            if not d:
                continue
            lines = html_text(d.text)
            if rel:
                title = title or headline(lines)
            else:                             # the filing itself: from its first "Item", without the cover page
                k = next((n for n, x in enumerate(lines) if re.match(r"item\s+\d\.\d\d", x, re.I)), 0)
                lines = lines[k:]
            parts.append("\n".join(lines))
        if not parts:
            return None
        if title and SEC_NOISE.search(title) or not title and form == "6-K" and SEC_NOISE.search(parts[0][:3000]):
            return None
        name = re.sub(r",?( and)? (inc|corp|corporation|company|co|ltd|plc|n\.v|s\.a|se|ag|oyj)\b\.?.*$", "", s.get("nm") or s["s"], flags=re.I)
        what = [SEC_ITEMS[x] for x in sorted(items) if x in SEC_ITEMS]
        if not title:
            title = f"{name}: " + (", ".join(dict.fromkeys(what)) or "report to the SEC") + f" (SEC form {form})"
        elif "2.02" in items and not re.search(r"quarterly results|earnings|\bq[1-4]\b", title, re.I):   # so the EARNINGS rule finds it
            title += " (quarterly results)"
        return {"id": f"sec:{acc}", "t": title[:1000], "p": "sec", "pn": "SEC filing (company release)",
                "u": base + acc + "-index.html", "pw": "N", "pm": None, "text": "\n\n".join(parts)[:MAX_TEXT]}


# ---------------- all feeds for the stocks of one run ----------------
def collect(stocks, log, stats, deadline):
    """{security id: [items]}. Each site runs in its own thread; one that fails does not stop the others."""
    now = time.time()
    found = {s["id"]: [] for s in stocks}
    seen = {"SEC": set(), "YAHOO": set(), "SA": set()}

    def cutoff(src, s):
        if s.get("last"):
            return s["last"] - OVERLAP[src]
        return now - FIRST_DAYS * 86400

    def run(src, make):
        host = Host(src)
        t, n, bad = time.time(), 0, 0
        try:
            fn = make(host)
        except Exception as e:
            stats["failed"].append(f"{src}: {type(e).__name__}: {str(e)[:150]}")
            return
        for s in stocks:
            if host.closed or time.time() > deadline:
                break
            try:
                items = fn(host, s, cutoff(src, s))
            except Exception as e:
                bad += 1
                if bad <= 5:
                    stats["failed"].append(f"{src} {s['s']}: {type(e).__name__}: {str(e)[:120]}")
                continue
            if host.closed:
                break
            seen[src].add(s["id"])
            found[s["id"]].extend(items)
            n += len(items)
        if host.closed:
            stats["failed"].append(f"{src}: stopped for this run after {len(seen[src])} stocks ({host.closed})")
        stats["feeds"][src] = n
        log(f"feed {src}: {len(seen[src])} of {len(stocks)} stocks, {n} items, {int(time.time() - t)}s")

    def make_sec(host):
        sec = Sec(host)
        sec.load_map()
        return sec

    with ThreadPoolExecutor(3) as pool:
        for f in [pool.submit(run, "SEC", make_sec), pool.submit(run, "YAHOO", lambda h: yahoo),
                  pool.submit(run, "SA", lambda h: seeking_alpha)]:
            f.result()
    # the stocks of this run that carry the same story, for the "more than 5 tickers" rule
    tv = {s["id"]: s.get("tv") or s["s"] for s in stocks}
    where = {}
    for sid, items in found.items():
        for it in items:
            where.setdefault(it["id"], []).append(tv[sid])
    for items in found.values():
        for it in items:
            it["rs"] = ",".join(where[it["id"]])[:2000]
    # a stock that no site answered for is not marked as scanned
    return {sid: items for sid, items in found.items() if any(sid in x for x in seen.values())}
