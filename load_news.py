"""
Portfolio news loader (GitHub Actions).
0. Since 31/12/2026 most of the news comes from free feeds (news_feeds.py: SEC filings, Yahoo, Seeking Alpha), because
   TradingView limits its MCP server to a few dozen calls a day since 17/11/2026. Each run reads the feeds of
   FEED_STOCKS_PER_RUN stocks. TradingView gets TV_CALLS_PER_RUN calls a run, headlines only (up to 200 a call, everything
   since the last visit to the stock), mainly for analyst actions, which the free feeds hardly carry. No story text is
   asked from TradingView any more, and no market or financial data (its MCP server stopped giving fundamentals).
   PF_LOGIC 'News sources - free feeds'. What follows describes the TradingView part.
1. Reads the TradingView refresh token from the DB (ORDS /loader/oauth_token/TRADINGVIEW).
2. Refreshes it and saves the new one immediately (TradingView rotates refresh tokens).
3. For every held/watched stock: fills a missing TV_SYMBOL, pulls new headlines from the
   TradingView MCP server and loads them to PF_NEWS_INBOX (stage 1, title rules run in the DB).
   Overlap (user decision 12/10/2026): each visit re-reads OVERLAP_DAILY_SEC (one day) before the last one, to catch
   stories TradingView publishes late.
   Pace (user decision 13/10/2026): calls start MIN_CALL_GAP apart (70% of the earlier pace), WORKERS in flight.
   A 429 breaks the connection: the run waits TV_429_WAIT and reconnects. That wait is a note, not a failure, and
   does not make the run PARTIAL (user decision 13/10/2026). A second 429 with no progress since the first stops
   all TradingView work for this run (a failure: status PARTIAL), and the run goes on to stage 3.
   After the headlines, one batch call fetches market cap and 30-day average traded value for the
   stocks of this run and sends them to /loader/security/market_data (the DB converts to USD).
4. For headlines still KEEP/REVIEW without a body: pulls the story text and runs stage 2 (body rules).
   Each run starts with the stories of earlier runs that still have no text, of any stock (ORDS news/pending_bodies,
   user decision 13/10/2026), so a run cut short does not leave them waiting for the stock's next rotation.
   Then (thesis financial data layer, PF_LOGIC 'Thesis evaluation - financial data layer'): one more batch
   call fetches current fundamentals for the same stocks and sends them to /loader/security/fin_snapshot;
   and for the stocks the DB lists as due (/loader/security/fin_history_due: never fetched, or a newer report
   is expected) the quarterly and annual history goes to /loader/security/fin_history. Market data is not
   touched by this part. If the DB endpoints are not there yet, this part is skipped quietly.
   Daily (user decision 29/09/2026): /loader/security/fin_history_due decides. Only the first run after
   FIN_DAILY_HOURS gets daily_due=true, the due history items and the full universe (all held/watched stocks);
   that run loads market data and the snapshot for the whole universe in batches of 50. Every other run skips
   market data and financial data. Scanner calls (get_symbol_data_batch, get_financial_history) are spaced
   SCANNER_GAP apart; a 429 waits SCANNER_429_WAIT and retries once, then the rest of the scanner work waits
   for the next day.
5. Logs the run to PF_LOAD_RUN (RUN_TYPE NEWS).
6. Stage 3: sends each KEEP/REVIEW item with a body to Gemini and stores its proposal in PF_NEWS_AI,
   together with a Hebrew factual summary of the story (body_he) that the external auditor reads
   instead of the full story, because the MCP connector truncates anything over 4000 bytes.
   Two tiers, newest first: DEEP (good models, first) on the categories that need understanding and on
   escalations; LIGHT (cheap models) on the rest. A LIGHT decision other than DISCARD/ANALYST escalates.
   Model answers are parsed leniently (text or a second object after the JSON, plain double quotes inside
   Hebrew text such as ארה"ב), because such answers used to fail again on every run.
Secrets: ORDS_BASE, ORDS_CLIENT_ID, ORDS_CLIENT_SECRET, GEMINI_API_KEY (optional)
"""
import asyncio
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait as wait_futures

import httpx
import news_feeds
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client

ORDS_BASE = os.environ["ORDS_BASE"].rstrip("/")
ORDS_CLIENT_ID = os.environ["ORDS_CLIENT_ID"]
ORDS_CLIENT_SECRET = os.environ["ORDS_CLIENT_SECRET"]

TV_MCP_URL = "https://mcp.tradingview.com/mcp"
TV_TOKEN_URL = "https://www.tradingview.com/mcp/oauth/token"
PROVIDER = "TRADINGVIEW"

FEED_STOCKS_PER_RUN = 160     # free feeds: the stocks read longest ago; every stock about 4 times a day
FEED_BUDGET_SEC = 12 * 60     # safety net only: reading the free feeds must end by then
TV_CALLS_PER_RUN = 3          # 12 runs a day = 36 of the 50 daily TradingView calls; the rest is left for the user's own chats
TV_ANALYST_DAYS = 45          # TradingView headlines: analyst actions are taken up to this many days back (they expire after 60)
TV_NEWS_DAYS = 7              # ... and any other story only this many days back
TV_FIN_ENABLED = False        # market cap and fundamentals: not given by the TradingView MCP server any more
HEAD_BUDGET_SEC = 25 * 60     # safety net only: the feeds and TradingView together must end by then
OVERLAP_DAILY_SEC = 86400     # re-read one day before the last visit, to catch stories published late (the DB ignores duplicates)
PAGE = 200                    # one call brings everything TradingView keeps for the stock (its cap is 200)
MAX_HEADLINES = 200
MIN_CALL_GAP = 2.0            # 30 calls/minute (user decision 02/11/2026, TradingView suspends MCP access); was 1.2 from 30/10, 1.0 from 13/10, 0.875 on 12/10, 0.7 before
WORKERS = 6                   # TradingView calls in flight at the same time
MAX_RECONNECTS = 5            # a broken TradingView connection (not 429) is reopened this many times per run
TOKEN_SAVE_WAITS = [0, 5, 15, 30, 60]          # saving a rotated refresh token: tries and waits (about 2 minutes)
TOKEN_SAVE_END_WAITS = [0, 30, 60, 120, 180]   # the last tries at the end of the run (about 6 minutes)
TV_429_WAIT = 60              # a 429: wait this long before reconnecting; a second 429 with no progress stops TradingView for the run
SESSION_MAX_SEC = 12 * 60     # access token lives 15 minutes; renew before that
US_EXCHANGES = ["NASDAQ", "NYSE", "AMEX", "CBOE", "OTC"]
MD_COLUMNS = ["market_cap_basic", "fundamental_currency_code", "close", "average_volume_30d_calc", "currency"]
# thesis financial data layer: current values (one row per stock) and history (per stock and period)
FIN_COLUMNS = ["fundamental_currency_code", "total_revenue_ttm", "gross_margin_ttm",
               "cash_f_operating_activities_ttm", "neg_capital_expenditures_ttm", "free_cash_flow_ttm",
               "cash_n_short_term_invest_fq", "effective_interest_rate_on_debt_ttm",
               "share_buyback_ratio_fy", "fiscal_period_end_fy"]
FIN_HISTORY_PER_RUN = 40      # stocks per daily run whose history is fetched (2 calls each); the rest waits for the next day
SCANNER_GAP = 3.0             # seconds between TradingView scanner calls (the scanner answers 429 when called faster)
SCANNER_429_WAIT = 60         # a 429 from the scanner: wait this long and retry once
SCANNER_TOOLS = ("get_symbol_data_batch", "get_financial_history")
_scan = {"last": 0.0, "blocked": False}   # shared by all Tv sessions of the run
_tv = {"blocked": False, "overlap": OVERLAP_DAILY_SEC, "why": "TradingView 429"}   # blocked: a repeated 429 stopped TradingView work for this run
# 30/10/2026 (user): TradingView suspends the account's MCP access (TOOL_QUOTA_EXCEEDED, "until 00:00 UTC").
# The first such answer stops all TradingView calls for the rest of the run, instead of failing every job.
TV_SUSPENDED = "TOOL_QUOTA_EXCEEDED"
FIN_HISTORY_QUARTERS_DAYS = 800   # look-back for quarterly history (8+ quarters)
FIN_HISTORY_YEARS_DAYS = 1500     # look-back for annual history (3+ fiscal years)

# stage 3 by Gemini (skipped when GEMINI_API_KEY is not set)
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
# Two tiers (PF_LOGIC 'News AI tiers'). DEEP runs first, on the items that almost surely need
# understanding and on what the LIGHT model escalated; when its daily free quota ends, the rest waits
# for a later run. LIGHT then handles everything else. Best model first in each list.
# Override with GEMINI_MODELS_DEEP / GEMINI_MODELS_LIGHT="a,b,c".
def _models(env, default):
    return [m.strip() for m in (os.environ.get(env) or default).split(",") if m.strip()]


GEMINI_MODELS_DEEP = _models("GEMINI_MODELS_DEEP", "gemini-3-flash-preview,gemini-flash-latest")
GEMINI_MODELS_LIGHT = _models("GEMINI_MODELS_LIGHT", "gemini-3.1-flash-lite,gemini-flash-lite-latest,gemma-4-26b-a4b-it")
GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta"
AI_BATCH = 50                 # items per queue request
AI_BUDGET_SEC = 30 * 60       # stage 3 time budget per run, both tiers together (was 12 min; user decision 24/09/2026)
AI_DEEP_MAX_SEC = 6 * 60      # DEEP may use at most this much of it, so LIGHT always gets a turn
AI_WORKERS = 4                # items asked at once; AI_CALL_GAP still spaces the call starts (~13 per minute at most)
AI_BUSY_PAUSE_SEC = 30        # all models of a tier busy on an item -> skip it and wait this long
AI_BUSY_STOP = 3              # ...and stop the tier after this many such items in a row
AI_CALL_GAP = 4.5             # stay well under the free-tier requests-per-minute limit
DECISIONS = {"NEW_CATALYST", "CONFIRMS", "REFUTES", "STANDALONE", "ANALYST", "DISCARD", "ASK", "NO_NEW"}  # NO_NEW: 30/10/2026 (in the prompt since 20/10/2026)


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


# ---------------- ORDS ----------------
class Ords:
    def __init__(self):
        self.client = httpx.Client(timeout=120)
        self.lock = threading.Lock()
        r = self.client.post(f"{ORDS_BASE}/oauth/token", data={"grant_type": "client_credentials"},
                             auth=(ORDS_CLIENT_ID, ORDS_CLIENT_SECRET))
        r.raise_for_status()
        self.client.headers["Authorization"] = "Bearer " + r.json()["access_token"]

    def get(self, path):
        r = self.client.get(f"{ORDS_BASE}/loader/{path}")
        r.raise_for_status()
        return r.json()

    def post(self, path, body):
        with self.lock:   # called from several worker threads
            return self._post(path, body)

    def _post(self, path, body):
        r = self.client.post(f"{ORDS_BASE}/loader/{path}", content=json.dumps(body),
                             headers={"Content-Type": "application/json"})
        r.raise_for_status()
        return r.json()


# ---------------- TradingView token ----------------
class TvToken:
    def __init__(self, ords: Ords):
        self.ords = ords
        row = ords.get(f"oauth_token/{PROVIDER}")
        if "error" in row:
            raise SystemExit(f"No TradingView token in DB: {row}")
        self.client_id = row["client_id"]
        self.client_secret = row.get("client_secret")
        self.refresh_token = row["refresh_token"]
        self.access_token = None
        self.issued = 0.0
        self.unsaved = False   # 30/10/2026: a rotated refresh token that the DB did not accept yet

    def refresh(self):
        form = {"grant_type": "refresh_token", "refresh_token": self.refresh_token,
                "client_id": self.client_id, "resource": TV_MCP_URL}
        auth = (self.client_id, self.client_secret) if self.client_secret else None
        r = httpx.post(TV_TOKEN_URL, data=form, auth=auth, timeout=60)
        if r.status_code >= 300:
            err = f"TradingView refresh failed {r.status_code}: {r.text[:500]}"
            self.ords.post("oauth_token", {"provider": PROVIDER, "error": err})
            raise SystemExit(err)
        tok = r.json()
        self.access_token = tok["access_token"]
        self.issued = time.time()
        new_rt = tok.get("refresh_token")
        if new_rt and new_rt != self.refresh_token:
            self.refresh_token = new_rt
        # save at once: the old refresh token is no longer valid
        if self.save(TOKEN_SAVE_WAITS):
            log("TradingView token refreshed and saved")
        else:
            # 30/10/2026 (user): the run goes on with the token in memory and tries again at the end of the run.
            # Stopping here lost the only valid refresh token (08/10, 30/10: a DB error 572 on the save).
            self.unsaved = True
            log("TradingView token refreshed but NOT saved yet - will try again at the end of the run")

    def save(self, waits):
        """Saves the refresh token in the DB, trying again after each wait (seconds). True when saved."""
        last = None
        for i, w in enumerate(waits):
            if w:
                time.sleep(w)
            try:
                res = self.ords.post("oauth_token", {"provider": PROVIDER, "refresh_token": self.refresh_token})
                if isinstance(res, dict) and res.get("status") == "OK":
                    self.unsaved = False
                    if i:
                        log(f"refresh token saved on attempt {i + 1}")
                    return True
                last = res
            except Exception as e:
                last = leaf_errors(e)
            log(f"refresh token save failed (attempt {i + 1}): {str(last)[:200]}")
        return False

    def expiring(self):
        return time.time() - self.issued > SESSION_MAX_SEC


# ---------------- helpers ----------------
def ast_to_text(node):
    if isinstance(node, str):
        return node
    if isinstance(node, list):
        return "".join(ast_to_text(n) for n in node)
    if isinstance(node, dict):
        if node.get("type") == "url":
            return (node.get("params") or {}).get("linkText", "")
        inner = ast_to_text(node.get("children", []))
        return inner + ("\n" if node.get("type") in ("p", "li", "h1", "h2", "h3", "table", "tr") else "")
    return ""


def story_text(story):
    ast = story.get("ast_description")
    if ast:
        try:
            txt = ast_to_text(json.loads(ast) if isinstance(ast, str) else ast).strip()
            if txt:
                return re.sub(r"\n{3,}", "\n\n", txt)
        except (ValueError, TypeError):
            pass
    return (story.get("summary") or story.get("short_description") or "").strip()


def norm(s):
    return re.sub(r"[^A-Z0-9]", "", (s or "").upper())


def is_429(e):
    return bool(re.search(r"429|too many requests", leaf_errors(e), re.I))


class Tv:
    def __init__(self, session: ClientSession, tools):
        self.session = session
        self.tools = tools
        self.last = 0.0
        self.lock = asyncio.Lock()

    def tool(self, suffix):
        name = next((t for t in self.tools if t.replace("-", "_").endswith(suffix)), None)
        if not name:
            raise SystemExit(f"TradingView tool not found: {suffix}")
        return name

    async def call(self, suffix, args):
        if suffix in SCANNER_TOOLS:
            return await self.scan_call(suffix, args)
        return await self._call(suffix, args)

    async def scan_call(self, suffix, args):
        """Scanner calls: spaced SCANNER_GAP apart; on 429 wait and retry once, then mark the scanner blocked."""
        if _scan["blocked"]:
            raise RuntimeError("429: TradingView scanner blocked earlier in this run")
        for attempt in range(2):
            wait = SCANNER_GAP - (time.time() - _scan["last"])
            if wait > 0:
                await asyncio.sleep(wait)
            _scan["last"] = time.time()
            try:
                return await self._call(suffix, args)
            except RuntimeError as e:
                if "429" not in str(e):
                    raise
                if attempt == 0:
                    log(f"scanner 429 on {suffix}: waiting {SCANNER_429_WAIT}s")
                    await asyncio.sleep(SCANNER_429_WAIT)
                    continue
                _scan["blocked"] = True
                raise

    async def _call(self, suffix, args):
        async with self.lock:                      # start calls at most every MIN_CALL_GAP seconds (all workers)
            wait = MIN_CALL_GAP - (time.time() - self.last)
            if wait > 0:
                await asyncio.sleep(wait)
            self.last = time.time()
        res = await self.session.call_tool(self.tool(suffix), args)
        text = "".join(getattr(c, "text", "") for c in res.content)
        if res.isError:
            raise RuntimeError(text[:300])
        # 31/12/2026: TradingView adds a second text after the JSON for some stocks (MSFT, GOOGL, CRM, ZS); only the JSON is read
        return mcp_payload(json.JSONDecoder().raw_decode(text.lstrip())[0])

    async def resolve(self, symbol):
        data = await self.call("search_symbols", {"query": symbol, "type_filter": "stock"})
        cands = [c for c in data.get("symbols", [])
                 if c.get("exchange") in US_EXCHANGES and norm(c["symbol"].split(":", 1)[-1]) == norm(symbol)]
        cands.sort(key=lambda c: US_EXCHANGES.index(c["exchange"]))
        return cands[0]["symbol"] if cands else None

    async def headlines(self, tv_symbol, last):
        """Headlines since the last TradingView visit to the stock (one call)."""
        cutoff = max((last - _tv["overlap"]) if last else 0, time.time() - TV_ANALYST_DAYS * 86400)
        out, offset = [], 0
        while offset < MAX_HEADLINES:
            data = await self.call("get_news", {"symbol": tv_symbol, "limit": PAGE, "offset": offset})
            batch = data.get("headlines", [])
            fresh = [h for h in batch if (h.get("published") or 0) >= cutoff]
            out.extend(fresh)
            if len(fresh) < len(batch) or not data.get("has_more") or not batch:
                break
            offset += PAGE
        return out

    async def story(self, news_id):
        return story_text(await self.call("get_news_story", {"id": news_id}))

    async def market_data(self, tv_symbols):
        """Market cap and 30-day average traded value (volume x close, in the price currency)
        for up to 50 symbols in one call. Returns {tv_symbol: {"cap","cap_cur","adv","adv_cur"}}."""
        rows = batch_rows(await self.call("get_symbol_data_batch", {"symbols": tv_symbols[:50], "columns": MD_COLUMNS}))
        out = {}
        for r in rows:
            if not isinstance(r, dict):
                continue
            sym = r.get("symbol") or r.get("s") or r.get("ticker")
            v = r.get("values") or r.get("d") or r
            if isinstance(v, list):      # screener style: values in MD_COLUMNS order
                v = dict(zip(MD_COLUMNS, v))
            close, vol = v.get("close"), v.get("average_volume_30d_calc")
            item = {"cap": v.get("market_cap_basic"),
                    "cap_cur": v.get("fundamental_currency_code") or v.get("currency") or "USD",
                    "adv": close * vol if close and vol else None,
                    "adv_cur": v.get("currency") or "USD"}
            if sym and (item["cap"] or item["adv"]):
                out[sym] = item
        return out

    async def fin_snapshot(self, tv_symbols):
        """Current fundamentals for up to 50 symbols in one call. Returns {tv_symbol: {column: value}}."""
        rows = batch_rows(await self.call("get_symbol_data_batch", {"symbols": tv_symbols[:50], "columns": FIN_COLUMNS}))
        out = {}
        for r in rows:
            if not isinstance(r, dict):
                continue
            sym = r.get("symbol") or r.get("s") or r.get("ticker")
            v = r.get("values") or r.get("d") or r
            if isinstance(v, list):
                v = dict(zip(FIN_COLUMNS, v))
            vals = {c: v.get(c) for c in FIN_COLUMNS if v.get(c) is not None}
            if sym and len(vals) > 1:
                out[sym] = vals
        return out

    async def fin_history(self, tv_symbol, period, days):
        """Quarterly (fq) or annual (fy) history: labels and series (revenue, gross_profit, fcf, total_debt ...)."""
        since = time.strftime("%Y-%m-%d", time.gmtime(time.time() - days * 86400))
        return await self.call("get_financial_history", {"symbol": tv_symbol, "period": period, "date_from": since})


def mcp_payload(data):
    """Reject errors returned inside a successful MCP transport response."""
    payload = data.get("data", data) if isinstance(data, dict) else data
    for obj in (data, payload):
        if isinstance(obj, dict) and (obj.get("success") is False or obj.get("error")):
            detail = json.dumps(obj, ensure_ascii=False)[:600]
            if re.search(r"429|rate.?limit|too many requests", detail, re.I):
                raise RuntimeError("429: TradingView " + detail)
            raise RuntimeError("TradingView " + detail)
    return payload


def batch_rows(data):
    """Rows of a get_symbol_data_batch answer, whatever shape TradingView used."""
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        # TradingView answers {"EXCHANGE:TICKER": {column: value}}; call() already unwrapped "data"
        if any(":" in k for k in data):
            return [dict(v, symbol=k) for k, v in data.items() if ":" in k and isinstance(v, dict)]
        rows = data.get("symbols") or data.get("rows") or data.get("results") or data.get("data") or []
        if isinstance(rows, dict):   # keyed by symbol
            rows = [dict(v, symbol=k) for k, v in rows.items() if isinstance(v, dict)]
        return rows
    return []


def to_item(h):
    return {
        "id": h["id"],
        "t": h.get("title"),
        "p": (h.get("provider") or {}).get("id"),
        "pn": (h.get("provider") or {}).get("name"),
        "ts": h.get("published"),
        "u": h.get("link"),
        "pw": "Y" if h.get("paywall") else "N",
        "pm": h.get("permission"),
        "rs": ",".join(r["symbol"] for r in h.get("relatedSymbols") or [] if r.get("symbol")),
    }


# ---------------- stage 3: Gemini ----------------
def repair_quotes(s):
    """Escapes plain double quotes that sit inside a JSON string value (for example the Hebrew
    abbreviation ארה"ב, or a quotation copied from the story). A quote is taken as the end of the
    string only when a JSON separator (, : } ]) or the end of the text follows it."""
    out = []
    in_str = False
    i = 0
    while i < len(s):
        c = s[i]
        if in_str and c == "\\":
            out.append(s[i:i + 2])
            i += 2
            continue
        if c == '"':
            if not in_str:
                in_str = True
                out.append(c)
            else:
                rest = s[i + 1:].lstrip()
                if not rest or rest[0] in ",:}]":
                    in_str = False
                    out.append(c)
                else:
                    out.append('\\"')
            i += 1
            continue
        out.append(c)
        i += 1
    return "".join(out)


def loads_lenient(text):
    """The first JSON object in a model answer. Tolerates text before it, anything after it
    (a second object, a note) and plain double quotes inside string values."""
    start = text.find("{")
    if start < 0:
        return json.loads(text)
    s = text[start:]
    dec = json.JSONDecoder()
    try:
        return dec.raw_decode(s)[0]
    except ValueError:
        return dec.raw_decode(repair_quotes(s))[0]


class Gemini:
    """Tries the given models in order. Busy (503) -> next model for this item;
    no quota (429) or not available (404) -> that model is skipped for the rest of the run."""

    def __init__(self, models):
        self.client = httpx.Client(timeout=120, headers={"x-goog-api-key": GEMINI_API_KEY})
        self.models = list(models)
        self.dead = set()
        self.model = self.models[0]
        self.last = 0.0
        self.gap_lock = threading.Lock()   # several items are asked at once; calls still start AI_CALL_GAP apart

    def _body(self, model, instructions, item):
        text = json.dumps(item, ensure_ascii=False)
        if model.startswith("gemma"):   # Gemma: no system instruction and no JSON mode
            return {"contents": [{"role": "user", "parts": [{"text": instructions + "\n\nINPUT:\n" + text
                                                             + "\n\nAnswer with one JSON object only, nothing after it."
                                                             + " Never put a plain double quote inside a text value:"
                                                             + " write Hebrew abbreviations with ״ (for example ארה״ב)."}]}],
                    "generationConfig": {"temperature": 0.2}}
        return {"system_instruction": {"parts": [{"text": instructions}]},
                "contents": [{"role": "user", "parts": [{"text": text}]}],
                "generationConfig": {"responseMimeType": "application/json", "temperature": 0.2}}

    @staticmethod
    def _parse(data):
        text = "".join(p.get("text", "") for c in data.get("candidates", [])[:1]
                       for p in c.get("content", {}).get("parts", []))
        res = loads_lenient(text)
        if isinstance(res, list):
            res = res[0]
        if str(res.get("decision", "")).upper() not in DECISIONS:
            # 30/10/2026: name the value first; the text starts with body_he and hid it
            raise RuntimeError(f"bad decision {str(res.get('decision'))[:40]!r}: {text[:200]}")
        # the auditor reads this instead of the story, so it must be there and must fit the column
        res["body_he"] = (res.get("body_he") or "")[:2400]
        return res

    def ask(self, instructions, item):
        errors = []
        for model in [m for m in self.models if m not in self.dead]:
            for attempt in range(2):
                if model in self.dead:          # another item may have found it out of quota meanwhile
                    break
                with self.gap_lock:
                    wait = AI_CALL_GAP - (time.time() - self.last)
                    if wait > 0:
                        time.sleep(wait)
                    self.last = time.time()
                r = self.client.post(f"{GEMINI_URL}/models/{model}:generateContent",
                                     json=self._body(model, instructions, item))
                if r.status_code == 200:
                    if model != self.model:
                        log(f"Gemini model now: {model}")
                        self.model = model
                    try:
                        return self._parse(r.json())
                    except ValueError as e:
                        # name the model, so the run log shows which one writes broken JSON
                        raise RuntimeError(f"{model}: {e}") from e
                errors.append(f"{model} {r.status_code}")
                if r.status_code in (404, 429):
                    self.dead.add(model)
                    log(f"Gemini {model}: {r.status_code} - skipped for this run")
                    break
                if r.status_code in (500, 503):
                    log(f"Gemini {model}: {r.status_code} busy (attempt {attempt + 1})")
                if r.status_code in (500, 503) and attempt == 0:
                    time.sleep(5)
                    continue
                if r.status_code in (500, 503):
                    break
                r.raise_for_status()
        # every model is out of quota or missing -> nothing more this run; otherwise some were only busy
        if all(m in self.dead for m in self.models):
            raise QuotaError("no Gemini model answered: " + (", ".join(errors[-6:]) or "all out of quota"))
        raise BusyError("all Gemini models busy: " + ", ".join(errors[-6:]))


class QuotaError(Exception):
    """All models of the tier are out of quota (429) or unavailable (404): stop the tier for this run."""
    pass


class BusyError(Exception):
    """The models that still have quota are all busy (500/503) right now: skip the item, pause, go on."""
    pass


def run_ai(ords, stats, deadline, tier, models):
    """One tier of stage 3. The DB decides which items belong to the tier (newest first).
    A LIGHT decision other than DISCARD or ANALYST comes back in the DEEP queue of a later run."""
    if not GEMINI_API_KEY:
        log("GEMINI_API_KEY not set - stage 3 skipped")
        return
    gem = Gemini(models)
    done_ids = set()
    n = 0
    busy_streak = 0
    stop = False
    # Most of the time per item is waiting for Gemini to write its answer, far below the per-minute
    # limit, so AI_WORKERS items are asked at once. Results are written to the DB here, one at a time.
    with ThreadPoolExecutor(AI_WORKERS) as pool:
        while not stop and time.time() < deadline:
            q = ords.get(f"news/ai_queue?limit={AI_BATCH}&tier={tier}")
            items = iter([i for i in q.get("items") or [] if i["inbox_id"] not in done_ids])
            pending = set()
            fetched_any = False
            while True:
                while not stop and len(pending) < AI_WORKERS and time.time() < deadline:
                    item = next(items, None)
                    if item is None:
                        break
                    fetched_any = True
                    done_ids.add(item["inbox_id"])
                    f = pool.submit(gem.ask, q["instructions"], item)
                    f.item = item
                    pending.add(f)
                if not pending:
                    break
                finished, pending = wait_futures(pending, return_when=FIRST_COMPLETED)
                for f in finished:
                    item = f.item
                    try:
                        res = f.result()
                        busy_streak = 0
                        check(ords.post("news/ai_result", {"inbox_id": item["inbox_id"], "model": gem.model,
                                                           "tier": tier, "result": res}), "news/ai_result")
                        n += 1
                        stats["ai"] += 1
                        stats["ai_" + tier.lower()] += 1
                        if not res["body_he"]:
                            stats["no_summary"] += 1
                        if tier == "LIGHT" and str(res.get("decision", "")).upper() not in ("DISCARD", "ANALYST"):
                            stats["escalated"] += 1
                    except QuotaError as e:
                        if not stop:
                            if tier == "DEEP":
                                # expected: the good models' daily free quota is small; their queue waits
                                stats["notes"].append("DEEP quota used up, the rest waits")
                                log(f"stage 3 {tier}: quota used up - {e}")
                            else:
                                stats["failed"].append(f"AI {tier} stopped: {e}")
                        stop = True
                    except BusyError:
                        # a busy spell at Google is temporary: the item stays in the queue for a later run
                        busy_streak += 1
                        stats["busy_skipped"] += 1
                        log(f"stage 3 {tier}: item {item['inbox_id']} skipped, models busy ({busy_streak} in a row)")
                        if busy_streak >= AI_BUSY_STOP and not stop:
                            stats["failed"].append(f"AI {tier} stopped: models busy on {busy_streak} items in a row")
                            stop = True
                        elif not stop:
                            time.sleep(AI_BUSY_PAUSE_SEC)
                    except Exception as e:
                        stats["failed"].append(f"AI {tier} {item.get('symbol')} {item['inbox_id']}: {str(e)[:150]}")
            if not fetched_any:
                break
    log(f"stage 3 {tier}: {n} items decided, last model {gem.model}")


# ---------------- main ----------------
class Job:
    """HEAD job: resolve TV symbol + load headlines for one stock. BODY job: story text of one headline."""
    def __init__(self, kind, stock, news_id=None):
        self.kind, self.stock, self.news_id = kind, stock, news_id


def check(res, what):
    if not isinstance(res, dict) or res.get("status") == "ERROR":
        raise RuntimeError(f"{what}: {res}")
    return res


async def do_head(ords, tv, s, stats, bodies):
    if not s.get("tv"):
        s["tv"] = await tv.resolve(s["s"])
        if not s["tv"]:
            stats["failed"].append(f"{s['s']}: TV symbol not found")
            return
        check(await asyncio.to_thread(ords.post, "news/tv", {"id": s["id"], "tv": s["tv"]}), "news/tv")
        stats["tv_filled"] += 1
    try:
        items = tv_filter([to_item(h) for h in await tv.headlines(s["tv"], s.get("last"))])
    except RuntimeError as e:
        if "does not cover" not in str(e):
            raise
        items = []      # TradingView has no news for this stock: marked as visited, so it does not stay first in the queue
        stats["notes"].append(f"TradingView has no news feed for {s['s']}")
    stats["tv_visited"] += 1
    res = check(await asyncio.to_thread(ords.post, "news/load", {"id": s["id"], "items": items}), "news/load")
    if (res.get("result") or {}).get("status") != "OK":
        raise RuntimeError(f"news/load: {res}")
    stats["headlines"] += len(items)
    stats["new"] += res["result"].get("new", 0)
    # no story text from TradingView (a call per story): the headline is the text; analyst actions are all in the headline
    for nid in res.get("need_body") or []:
        check(await asyncio.to_thread(ords.post, "news/body", {"news_id": nid, "headline_only": "Y"}), "news/body")
        stats["headline_only"] += 1


ANALYST_TITLE = re.compile(r"price target|upgrade|downgrade|initiat|reiterat|maintain|overweight|underweight|outperform|"
                           r"underperform|equal.?weight|market perform|sector perform|(buy|sell|hold|neutral) rating|"
                           r"rating (on|to|at)|is resumed|resumes coverage|^cut to|cut to (hold|sell|neutral)|raised to (buy|hold)", re.I)
FIRM = re.compile(r" by ([A-Z][\w.&' -]+)$|^([A-Z][\w.&' -]+?) (?:maintains|reiterates|raises|lowers|cuts|upgrades|downgrades|"
                  r"initiates|resumes|assumes|adjusts|sets|keeps|starts|trims|boosts|increases|decreases|hikes)\b")


def tv_filter(items):
    """Stories of the last TV_NEWS_DAYS, and older analyst actions. Of the older actions of one firm only the newest stays
    (with its second headline of the same days), because the record of a firm must end with its latest action."""
    now, out, newest = time.time(), [], {}
    for it in sorted(items, key=lambda x: -(x["ts"] or 0)):
        ts, title = it["ts"] or 0, it["t"] or ""
        analyst = bool(ANALYST_TITLE.search(title))
        m = FIRM.search(title) if analyst else None
        firm = norm(m.group(1) or m.group(2))[:8] if m else None
        old = ts < now - TV_NEWS_DAYS * 86400
        if old and (not analyst or not firm or newest.get(firm, ts) - ts > 2 * 86400):
            continue
        if firm:
            newest.setdefault(firm, ts)
        out.append(it)
    return out


async def do_body(ords, tv, job, stats):
    t1 = time.time()
    try:
        text = await tv.story(job.news_id)
    except RuntimeError as e:
        if re.search(r"news-mediator\S*: (404|410):", str(e)):
            # TradingView no longer serves this story (user decision 13/10/2026): the DB discards it, never asked again
            check(await asyncio.to_thread(ords.post, "news/body", {"news_id": job.news_id, "gone": "Y"}), "news/body")
            stats["gone"] += 1
            return
        if re.search(r"Result size \d+ exceeds limit", str(e)):
            # 02/11/2026: over TradingView's 1MB tool limit, fails on every run; the DB stores the headline as the text
            check(await asyncio.to_thread(ords.post, "news/body", {"news_id": job.news_id, "too_big": "Y"}), "news/body")
            stats["too_big"] += 1
            return
        raise
    t2 = time.time()
    check(await asyncio.to_thread(ords.post, "news/body", {"news_id": job.news_id, "text": text}), "news/body")
    t3 = time.time()
    stats["bodies"] += 1
    stats["t_story"] += t2 - t1
    stats["t_ords"] += t3 - t2
    if stats["bodies"] <= 3 or stats["bodies"] % 25 == 0:
        log(f"body {stats['bodies']} {job.stock['s']}: TradingView {t2 - t1:.1f}s, DB {t3 - t2:.1f}s")


async def process(ords, token, queue, bodies, stats, deadline):
    """Works through the queue; returns when done, out of time, or when the access token needs renewal.
    A job cut off by a 429 or by a broken connection goes back to the front of the queue."""
    headers = {"Authorization": f"Bearer {token.access_token}"}
    async with httpx.AsyncClient(headers=headers, timeout=httpx.Timeout(60, read=300)) as client:
        async with streamable_http_client(TV_MCP_URL, http_client=client) as streams:
            async with ClientSession(streams[0], streams[1]) as session:
                await session.initialize()
                tv = Tv(session, [t.name for t in (await session.list_tools()).tools])

                async def worker():
                    while queue:
                        if token.expiring() or time.time() > deadline or _tv["blocked"]:
                            return
                        job = queue.pop(0)
                        try:
                            if job.kind == "HEAD":
                                await do_head(ords, tv, job.stock, stats, bodies)
                            else:
                                await do_body(ords, tv, job, stats)
                        except asyncio.CancelledError:
                            queue.insert(0, job)   # the connection went down while this job was in flight
                            raise
                        except Exception as e:
                            if is_429(e):
                                queue.insert(0, job)   # not done: retried after the wait in run_queue
                                raise
                            if TV_SUSPENDED in str(e):
                                queue.insert(0, job)   # not done: waits for the next run
                                if not _tv["blocked"]:
                                    _tv["blocked"] = True
                                    _tv["why"] = "TradingView quota used up"
                                    # 31/12/2026: the daily quota is small and shared with the user's chats: a note, not a failure
                                    stats["notes"].append(f"TradingView quota used up: {len(queue)} stocks wait for the next run")
                                    log("TradingView suspended MCP access - TradingView stopped for this run")
                                return
                            what = job.stock["s"] + (f" body {job.news_id}" if job.news_id else "")
                            stats["failed"].append(f"{what}: {str(e)[:200]}")

                # TradingView answers slowly at times (up to ~30 s per call); several calls in flight keep the pace
                await asyncio.gather(*(worker() for _ in range(WORKERS)))


def leaf_errors(e):
    """Readable text of an exception, unwrapping exception groups (the MCP transport raises those)."""
    if isinstance(e, BaseExceptionGroup):
        return "; ".join(leaf_errors(x) for x in e.exceptions)
    return f"{type(e).__name__}: {str(e)[:200]}"


def run_queue(ords, token, queue, bodies, stats, deadline):
    """Runs the queue. A 429: wait TV_429_WAIT and reconnect; a second 429 with no progress since the first
    stops TradingView work for the rest of the run. Any other broken connection: reconnect after 10 s,
    up to MAX_RECONNECTS times."""
    breaks = 0
    left_at_429 = None    # queue length at the previous 429
    while queue and time.time() < deadline and not _tv["blocked"]:
        if token.expiring():
            token.refresh()
        try:
            asyncio.run(process(ords, token, queue, bodies, stats, deadline))
        except Exception as e:
            err = leaf_errors(e)
            if is_429(e):
                if left_at_429 is not None and len(queue) >= left_at_429:
                    _tv["blocked"] = True
                    stats["failed"].append(f"TradingView 429 again after a {TV_429_WAIT}s wait: "
                                           f"TradingView stopped for this run, {len(queue)} jobs wait for the next run")
                    log(f"TradingView 429 again with no progress - TradingView stopped for this run")
                    return
                left_at_429 = len(queue)
                # a single 429 followed by a wait is not a failure (user decision 13/10/2026): a note only
                stats["notes"].append(f"TradingView 429: waited {TV_429_WAIT}s ({len(queue)} jobs left)")
                log(f"TradingView 429: waiting {TV_429_WAIT}s before reconnecting")
                time.sleep(TV_429_WAIT)
                continue
            breaks += 1
            log(f"TradingView connection broke ({breaks}): {err}")
            stats["failed"].append(f"connection break: {err}")
            if breaks >= MAX_RECONNECTS:
                raise RuntimeError(f"TradingView connection broke {breaks} times; last: {err}")
            time.sleep(10)


def load_market_data(ords, token, stocks, stats):
    """One batch call per run for the stocks of this run (market cap + average traded value).
    The DB converts to USD. A failure here never stops the run."""
    syms = {s["tv"]: s["id"] for s in stocks if s.get("tv")}
    if not syms:
        return

    async def fetch():
        headers = {"Authorization": f"Bearer {token.access_token}"}
        out = {}
        async with httpx.AsyncClient(headers=headers, timeout=httpx.Timeout(60, read=120)) as client:
            async with streamable_http_client(TV_MCP_URL, http_client=client) as streams:
                async with ClientSession(streams[0], streams[1]) as session:
                    await session.initialize()
                    tv = Tv(session, [t.name for t in (await session.list_tools()).tools])
                    keys = list(syms)
                    for i in range(0, len(keys), 50):   # the daily run covers the whole universe
                        try:
                            out.update(await tv.market_data(keys[i:i + 50]))
                        except RuntimeError as e:
                            if "429" in str(e):
                                stats["failed"].append(f"market data: TradingView 429 after {i} stocks, the rest waits")
                                for k in keys[i:]:
                                    syms.pop(k, None)   # not reached: do not record them as no data
                                break
                            raise
        return out

    try:
        if token.expiring():
            token.refresh()
        data = asyncio.run(fetch())
        items = [dict(id=syms[k], **v) for k, v in data.items() if k in syms]
        if not items:   # nothing at all came back: a transient TradingView failure, not missing data
            stats["failed"].append("market data: no values returned")
            return
        # Values came back for some stocks but not for these: TradingView has no data for them.
        # The DB records the attempt (MARKET_NO_DATA_AT) instead of the run failing.
        missing = [{"id": i, "no_data": True} for k, i in syms.items() if k not in data]
        items += missing
        if missing:
            stats["notes"].append(f"market data: no values for {len(missing)} stocks")
        res = check(ords.post("security/market_data", {"items": items}), "security/market_data")
        stats["caps"] = res.get("updated", 0)
        log(f"market data: {len(items)} sent, {stats['caps']} updated")
    except Exception as e:
        stats["failed"].append(f"market data: {leaf_errors(e)[:150]}")


def load_fin_data(ords, token, stocks, stats, due=None):
    """Thesis financial data layer. Current fundamentals for the stocks of this run (one batch call), then
    history for the stocks the DB says are due. Never touches market data; a failure never stops the run.
    If the DB endpoints do not exist yet (404), the part is skipped with one log line."""
    syms = {s["tv"]: s["id"] for s in stocks if s.get("tv")}

    async def fetch_snapshot():
        headers = {"Authorization": f"Bearer {token.access_token}"}
        out = {}
        async with httpx.AsyncClient(headers=headers, timeout=httpx.Timeout(60, read=120)) as client:
            async with streamable_http_client(TV_MCP_URL, http_client=client) as streams:
                async with ClientSession(streams[0], streams[1]) as session:
                    await session.initialize()
                    tv = Tv(session, [t.name for t in (await session.list_tools()).tools])
                    keys = list(syms)
                    for i in range(0, len(keys), 50):
                        try:
                            out.update(await tv.fin_snapshot(keys[i:i + 50]))
                        except RuntimeError as e:
                            if "429" in str(e):
                                stats["failed"].append(f"fin snapshot: TradingView 429 after {i} stocks, the rest waits")
                                break
                            raise
        return out

    async def fetch_history(due):
        headers = {"Authorization": f"Bearer {token.access_token}"}
        out = []
        async with httpx.AsyncClient(headers=headers, timeout=httpx.Timeout(60, read=120)) as client:
            async with streamable_http_client(TV_MCP_URL, http_client=client) as streams:
                async with ClientSession(streams[0], streams[1]) as session:
                    await session.initialize()
                    tv = Tv(session, [t.name for t in (await session.list_tools()).tools])
                    for d in due:
                        try:
                            fq = await tv.fin_history(d["tv"], "fq", FIN_HISTORY_QUARTERS_DAYS)
                            fy = await tv.fin_history(d["tv"], "fy", FIN_HISTORY_YEARS_DAYS)
                            out.append({"id": d["id"], "fq": fq, "fy": fy})
                        except Exception as e:
                            if "429" in str(e):   # TradingView scanner limit: stop, the rest waits (no issue for the stock)
                                stats["failed"].append("fin history: TradingView 429, the rest waits for the next day")
                                break
                            out.append({"id": d["id"], "error": str(e)[:300]})
        return out

    try:
        if syms:
            if token.expiring():
                token.refresh()
            data = asyncio.run(fetch_snapshot())
            items = [{"id": syms[k], "values": v} for k, v in data.items() if k in syms]
            if items:
                res = check(ords.post("security/fin_snapshot", {"items": items}), "security/fin_snapshot")
                stats["fin_snap"] = res.get("updated", 0)
        if due is None:   # older DB without the daily plan
            due = ords.get(f"security/fin_history_due?limit={FIN_HISTORY_PER_RUN}").get("items") or []
        if due:
            if token.expiring():
                token.refresh()
            for h in asyncio.run(fetch_history(due)):
                res = check(ords.post("security/fin_history", h), "security/fin_history")
                if "error" in h:
                    stats["failed"].append(f"fin history {h['id']}: {h['error'][:120]}")
                elif res.get("failed"):
                    if res.get("transient"):
                        stats["notes"].append(f"fin history {h['id']} deferred (temporary)")
                    else:
                        stats["notes"].append(f"fin history {h['id']} moved to Issues")
                else:
                    stats["fin_hist"] += 1
        log(f"fin data: snapshot {stats['fin_snap']}, history {stats['fin_hist']}")
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            log("fin data: DB endpoints not installed yet - skipped")
        else:
            stats["failed"].append(f"fin data: {leaf_errors(e)[:150]}")
    except Exception as e:
        stats["failed"].append(f"fin data: {leaf_errors(e)[:150]}")


def fin_plan(ords):
    """The daily plan from the DB: {"daily_due", "items", "universe"}. None when the DB is older
    (no daily_due key) or the endpoint is missing; then the run keeps the old per-run behaviour."""
    try:
        plan = ords.get(f"security/fin_history_due?limit={FIN_HISTORY_PER_RUN}")
    except httpx.HTTPStatusError:
        return None
    if not isinstance(plan, dict) or "daily_due" not in plan:
        return None
    return plan


def load_feeds(ords, stats, t0):
    """The free feeds: headlines and texts of the stocks read longest ago."""
    stocks = ords.get(f"news/symbols?limit={FEED_STOCKS_PER_RUN}&src=FEED")
    log(f"free feeds: {len(stocks)} stocks")
    found = news_feeds.collect(stocks, log, stats, t0 + FEED_BUDGET_SEC)
    t = time.time()
    texts = {}
    for s in stocks:
        if s["id"] not in found:
            continue
        items = sorted(found[s["id"]], key=lambda x: x["ts"])
        texts.update({i["id"]: i["text"] for i in items if i.get("text")})
        try:
            res = check(ords.post("news/load", {"id": s["id"], "src": "FEED",
                                                "items": [{k: v for k, v in i.items() if k != "text"} for i in items]}), "news/load")
            if (res.get("result") or {}).get("status") != "OK":
                raise RuntimeError(f"news/load: {res}")
            stats["headlines"] += len(items)
            stats["new"] += res["result"].get("new", 0)
            stats["feed_stocks"] += 1
            for nid in res.get("need_body") or []:
                save_text(ords, nid, texts, stats)
        except Exception as e:
            stats["failed"].append(f"{s['s']}: {leaf_errors(e)[:200]}")
    log(f"free feeds: {stats['feed_stocks']} stocks loaded in {int(time.time() - t)}s, {stats['new']} new")
    return texts


def save_text(ords, news_id, texts, stats):
    if texts.get(news_id):
        check(ords.post("news/body", {"news_id": news_id, "text": texts[news_id]}), "news/body")
        stats["bodies"] += 1
    else:
        check(ords.post("news/body", {"news_id": news_id, "headline_only": "Y"}), "news/body")
        stats["headline_only"] += 1


def load_tradingview(ords, stats, t0):
    """The small TradingView quota: headlines of the stocks waiting longest (a held stock counts 4 times its wait)."""
    token = TvToken(ords)
    token.refresh()
    try:
        stocks = ords.get(f"news/symbols?limit={TV_CALLS_PER_RUN}&src=TV")
        heads = [Job("HEAD", s) for s in stocks]
        run_queue(ords, token, heads, [], stats, t0 + HEAD_BUDGET_SEC)
        if TV_FIN_ENABLED and not _tv["blocked"]:
            plan = fin_plan(ords)
            if plan is None or plan.get("daily_due"):
                universe = (plan or {}).get("universe") or stocks
                load_market_data(ords, token, universe, stats)
                load_fin_data(ords, token, universe, stats, due=(plan or {}).get("items") if plan else None)
    finally:
        # 30/10/2026: a rotated refresh token not saved yet gets its last tries; losing it needs a manual reconnect
        if token.unsaved and not token.save(TOKEN_SAVE_END_WAITS):
            raise SystemExit("The new TradingView refresh token could not be saved in the DB; reconnect TradingView.")


def main():
    t0 = time.time()
    ords = Ords()
    stats = {"headlines": 0, "new": 0, "bodies": 0, "tv_filled": 0, "caps": 0, "failed": [], "t_story": 0.0,
             "t_ords": 0.0, "ai": 0, "ai_deep": 0, "ai_light": 0, "escalated": 0, "no_summary": 0,
             "busy_skipped": 0, "notes": [], "fin_snap": 0, "fin_hist": 0, "gone": 0, "too_big": 0,
             "headline_only": 0, "feed_stocks": 0, "tv_visited": 0, "feeds": {}}
    status, message = "OK", ""
    try:
        texts = load_feeds(ords, stats, t0)
        try:
            load_tradingview(ords, stats, t0)
        except SystemExit as e:             # TradingView refused the login: the free feeds and the AI step go on
            status, message = "ERROR", str(e) + " "
        except Exception as e:
            stats["failed"].append(f"TradingView: {leaf_errors(e)[:200]}")
        # stories of a run that was cut short, still without text
        for p in ords.get("news/pending_bodies"):
            save_text(ords, p["n"], texts, stats)
        ai_start = time.time()
        run_ai(ords, stats, ai_start + min(AI_DEEP_MAX_SEC, AI_BUDGET_SEC), "DEEP", GEMINI_MODELS_DEEP)
        run_ai(ords, stats, ai_start + AI_BUDGET_SEC, "LIGHT", GEMINI_MODELS_LIGHT)
        if stats["notes"]:
            message += " ".join(stats["notes"]) + ". "
    except SystemExit as e:
        status, message = "ERROR", str(e)
    except Exception as e:
        status, message = "ERROR", leaf_errors(e)[:500]
    if status == "OK" and stats["failed"]:
        status = "PARTIAL"
    feeds = ", ".join(f"{k} {v}" for k, v in stats["feeds"].items())
    summary = (f"headlines {stats['headlines']}, new {stats['new']}, bodies {stats['bodies']}, "
               f"headline only {stats['headline_only']}, stocks {stats['feed_stocks']} (items: {feeds}), "
               f"TradingView stocks {stats['tv_visited']}, tv filled {stats['tv_filled']}, AI decided {stats['ai']} "
               f"(deep {stats['ai_deep']}, light {stats['ai_light']}, escalated {stats['escalated']}, "
               f"busy skipped {stats['busy_skipped']}, no summary {stats['no_summary']}), "
               f"{int(time.time() - t0)}s. {message}").strip()
    log(f"{status}: {summary}")
    for f in stats["failed"]:
        log("FAILED " + f)
    try:
        ords.post("news/run", {"status": status, "rows": stats["new"], "failed": stats["failed"], "message": summary})
    except Exception as e:
        log(f"Could not log the run: {e}")
    sys.exit(1 if status == "ERROR" else 0)


if __name__ == "__main__":
    main()
