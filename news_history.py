"""
Completion of the news missing since 17/11/2026 (one-off, user order of 31/12/2026, free sources only).
  GDELT DOC API: headlines of world news sites, three months back, no account. Free for any use with a citation:
  data from the GDELT Project, https://www.gdeltproject.org/ . At most one request every 6 seconds here.
Headlines only: no article page is opened.
"""
import re
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

import httpx

GDELT_URL = "https://api.gdeltproject.org/api/v2/doc/doc"
GAP = 6.0
SUFFIX = re.compile(r"[, ]+(incorporated|inc|corporation|corp|company|co|ltd|limited|plc|n\.v|s\.a|se|ag|oyj|holdings?|group|"
                    r"international|the|and)\b\.?$|\.com$", re.I)


# names the press uses, where they differ from the registered name
ALIAS = {"KTOS": ["Kratos"], "MTSI": ["MACOM"], "LLY": ["Eli Lilly", "Lilly"], "AMD": ["AMD", "Advanced Micro Devices"], "SMCI": ["Super Micro", "Supermicro"],
         "BWXT": ["BWX Technologies", "BWXT"], "PLTR": ["Palantir"], "CRL": ["Charles River"], "BR": ["Broadridge"], "TXN": ["Texas Instruments"],
         "DELL": ["Dell"], "CSCO": ["Cisco"], "MU": ["Micron"], "MRVL": ["Marvell"], "ANET": ["Arista"], "FIGR": ["Figure Technology", "Figure Lending"],
         "CRCL": ["Circle Internet", "Circle"], "OXY": ["Occidental", "Occidental Petroleum"], "AVAV": ["AeroVironment"], "ADPT": ["Adaptive Biotechnologies"],
         "ETN": ["Eaton"], "CEG": ["Constellation Energy"], "LMT": ["Lockheed Martin", "Lockheed"], "TEM": ["Tempus AI", "Tempus"],
         "HPE": ["Hewlett Packard Enterprise", "HPE"], "AFRM": ["Affirm"], "LHX": ["L3Harris"], "JCI": ["Johnson Controls"], "KLIC": ["Kulicke"],
         "PACB": ["Pacific Biosciences", "PacBio"], "TMO": ["Thermo Fisher"], "PRU": ["Prudential Financial"], "SOFI": ["SoFi"], "MSFT": ["Microsoft"],
         "NVDA": ["Nvidia"], "AVGO": ["Broadcom"], "ILMN": ["Illumina"], "SMR": ["NuScale"], "RXRX": ["Recursion"], "SKHY": ["SK hynix"],
         "TDY": ["Teledyne"], "TPR": ["Tapestry"], "ZM": ["Zoom"], "XYZ": ["Block"], "RS": ["Reliance Inc", "Reliance Steel"]}


def names(s):
    return ALIAS.get(s["s"]) or [core_name(s["nm"])]


def core_name(name):
    """'Zeta Global Holdings Corp.' -> 'Zeta Global'. A name that would be left with one short word keeps its last suffix out."""
    x = re.sub(r"^the ", "", (name or "").strip(), flags=re.I).rstrip(".")
    while True:
        y = SUFFIX.sub("", x).rstrip(" .,&")
        if y == x or len(y) < 3:
            return x
        x = y


class Gdelt:
    def __init__(self):
        self.client = httpx.Client(timeout=60, headers={"User-Agent": "personal-news-reader/1.0"}, follow_redirects=True)
        self.last, self.closed, self.calls = 0.0, "", 0

    def search(self, query, start, end, n=250):
        """[{title, url, domain, ts}] of one query; None when the site refused."""
        if self.closed:
            return None
        for attempt in range(3):
            time.sleep(max(0.0, GAP * (1 + 2 * attempt) - (time.time() - self.last)))
            self.last = time.time()
            self.calls += 1
            try:
                r = self.client.get(GDELT_URL, params={
                    "query": query, "mode": "artlist", "format": "json", "maxrecords": n, "sort": "hybridrel",
                    "startdatetime": start, "enddatetime": end})
            except httpx.HTTPError as e:
                err = type(e).__name__
                continue
            if r.status_code == 200:
                try:
                    arts = r.json().get("articles") or []
                except ValueError:
                    raise RuntimeError("GDELT: " + r.text[:200])
                return [{"title": re.sub(r"\s+", " ", a.get("title") or "").strip(), "url": a.get("url") or "",
                         "domain": (a.get("domain") or urlsplit(a.get("url") or "").hostname or "").lower(),
                         "ts": int(datetime.strptime(a["seendate"], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).timestamp())}
                        for a in arts if a.get("seendate")]
            err = f"HTTP {r.status_code} {r.text[:80]}"
            if r.status_code == 403:
                break
        self.closed = err
        return None


def names_stock(title, s):
    """The headline is about the stock: its core name or its ticker in brackets or upper case."""
    core = "(?:" + "|".join(re.escape(x) for x in names(s)) + ")"
    sym = re.escape(s["s"])
    return bool(re.search(rf"\b{core}\b", title, re.I) or re.search(rf"[(:$ ]{sym}\)|\b{sym} (stock|shares)\b|: ?{sym}\b", title))
