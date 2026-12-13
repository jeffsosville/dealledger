"""
commercialplus_scraper.py — commercialplus.com (Commercial Plus, LLC; Q1 2026-12-11).

SITE SHAPE
  Index   /properties/ then /properties/page/N/ ("Page 1 of 2" on 2026-12-11, 9 cards
          on page 1, 5 on page 2; /page/3/ answers 200 with no cards). A card is
          section.listing-sec-1 a[href] > div.box > h4 (title). NO price on cards.
  URL     /{slug}_{code}-{state}/ . code: cw = car wash, b = business, cr = commercial
          real estate (NNN). Chat rule (Dec 11): cw and b IN, cr OUT.
  Title   "(Under Contract) ..." = active with the label. "(Closed YYYY) ..." = not for
          sale (emitted as sold evidence; never counted).
  Detail  Price shapes seen: "$X ASKING PRICE" / "ASKING PRICE $X" / "Asking Price: $X";
          an unlabeled "$X | Click Here to Submit a Non-Disclosure Agreement" line
          (Dairy Queen, Saraland); "PRICE UPON REQUEST" / "Pricing: Available Upon
          Request" (price withheld). Revenue / NOI / cap-rate / rent figures are NEVER
          the price. Detail pages are fetched for every card (<=14, 3 s apart).

QUALIFY (CLAUDE.md rule 1, "qualify the deal"): the URL code is the first cut; cr is out.
  A cw card whose title is an NNN investment property ("Fee-Simple NNN Investment
  Property ...", leased to a car wash operator) is standalone investment real estate
  and is out too: the scraper does not emit it (see out/q1_commercialplus_notes.md).

COUNT = qualifying for-sale + Under Contract cards (the site shows no count).
"""

import re
import time
from typing import Dict, List, Optional
from urllib.parse import urlsplit, urlunsplit

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

DOMAIN = "commercialplus.com"
BASE = "https://commercialplus.com"
INDEX_URL = BASE + "/properties/"
MAX_PAGES = 30
DELAY = 3.0

_CODE = re.compile(r"_([a-z]+)\d*-([a-z]{2})/?$")
_MONEY = r"\$\s*[\d,]+(?:\.\d+)?\s*[MK]?"
_STATES = {"al": "Alabama", "az": "Arizona", "ny": "New York", "pa": "Pennsylvania", "ok": "Oklahoma",
           "il": "Illinois", "ut": "Utah", "ky": "Kentucky"}


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _canon(url: str) -> str:
    p = urlsplit(url)
    path = p.path if p.path.endswith("/") else p.path + "/"
    return urlunsplit(("https", p.netloc.lower().replace("www.", ""), path, "", ""))


def _num(s: str) -> Optional[float]:
    m = re.match(r"\$\s*([\d,]+(?:\.\d+)?)\s*([MK]?)", s or "")
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    return v * {"M": 1e6, "K": 1e3, "": 1}[m.group(2)]


def parse_index(html: str) -> Dict:
    soup = BeautifulSoup(html or "", "html.parser")
    cards = []
    for a in soup.select("section.listing-sec-1 a[href]"):
        h4 = a.select_one("h4")
        if not h4 or not _CODE.search(a["href"]):
            continue
        cards.append({"url": _canon(a["href"]), "title": _clean(h4.get_text())})
    m = re.search(r"Page\s+\d+\s+of\s+(\d+)", html or "")
    return {"cards": cards, "pages": int(m.group(1)) if m else None}


def classify(card: Dict) -> Dict:
    """-> {code, state, label, title, in_scope, reason}. Status from the title prefix."""
    m = _CODE.search(card["url"])
    code, st = (m.group(1), m.group(2)) if m else (None, None)
    title = card["title"]
    label = None
    lm = re.match(r"\(\s*(Under Contract|Closed[^)]*|Sold[^)]*|Pending[^)]*)\)\s*", title, re.I)
    if lm:
        label, title = _clean(lm.group(1)), title[lm.end():]
    in_scope, reason = True, None
    if code == "cr":
        in_scope, reason = False, "code cr: commercial real estate"
    elif code not in ("cw", "b"):
        in_scope, reason = False, f"code {code}: not cw/b"
    elif re.search(r"\bNNN\b", title, re.I) and re.search(r"investment", title, re.I):
        in_scope, reason = False, "NNN investment property (standalone real estate)"
    return {"code": code, "state": st, "label": label, "title": title, "in_scope": in_scope, "reason": reason}


def parse_detail(html: str) -> Dict:
    """-> {price, price_label, price_not_disclosed}. Asking price only."""
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style", "noscript"]):
        t.decompose()
    txt = _clean(soup.get_text(" ", strip=True))
    i = txt.find("License Information")
    j = txt.find("Subscribe to Available Listings")
    body = txt[i + 20:j] if i >= 0 and j > i else txt
    # 1. "$X ASKING PRICE"  /  "ASKING PRICE $X"  /  "Asking Price: $X"
    for pat in (rf"({_MONEY})\s+ASKING PRICE", rf"ASKING PRICE\s*:?\s*({_MONEY})", rf"Asking Price\s*:?\s*({_MONEY})"):
        m = re.search(pat, body)
        if m and _num(m.group(1)):
            return {"price": _num(m.group(1)), "price_label": "Asking Price", "price_not_disclosed": False}
    # 2. unlabeled price line beside the NDA link
    m = re.search(rf"({_MONEY})\s*\|\s*Click Here to Submit a Non-Disclosure", body)
    if m and _num(m.group(1)):
        return {"price": _num(m.group(1)), "price_label": "unlabeled price line beside NDA link", "price_not_disclosed": False}
    # 3. explicitly withheld
    if re.search(r"PRICE UPON REQUEST|Pricing\s*:\s*Available Upon Request|Price\s*:\s*Upon Request", body, re.I):
        return {"price": None, "price_label": "Price Upon Request", "price_not_disclosed": True}
    return {"price": None, "price_label": None, "price_not_disclosed": False}


def to_row(card: Dict, cls: Dict, detail: Dict, account: str = "commercialplus") -> Dict:
    status = "sold" if cls["label"] and not re.match(r"Under Contract|Pending", cls["label"], re.I) else "active"
    loc = re.search(r"\bin\s+(.+)$", cls["title"])
    row = format_listing(
        card["url"], account, title=cls["title"], state=_STATES.get(cls["state"], cls["state"]),
        location=loc.group(1) if loc else None,
        business_type="Car Wash" if cls["code"] == "cw" else None,
        price=detail.get("price"), status=status)
    row["broker_status_text"] = cls["label"]
    row["price_label"] = detail.get("price_label")
    row["financials_text"] = (f"Listing code: {cls['code']}-{cls['state']}"
                              + (f" · {detail['price_label']}: ${detail['price']:,.0f}" if detail.get("price") else "")
                              + (" · Price upon request" if detail.get("price_not_disclosed") else ""))
    if detail.get("price_not_disclosed") and status == "active":
        row["price_not_disclosed"] = True
        row["price_not_disclosed_basis"] = "broker_text"
    return row


class CommercialPlusScraper:
    last_displayed: Optional[Dict] = None

    def fetch(self, url: str) -> str:
        import os
        from curl_cffi import requests as curl_requests
        px = os.environ.get("PROXY_URL")
        if not px and os.environ.get("PROXY_HOST"):
            px = f"http://{os.environ.get('PROXY_USER', '')}:{os.environ.get('PROXY_PASS', '')}@{os.environ['PROXY_HOST']}"
        kw = {"proxies": {"http": px, "https": px}} if px else {}
        for attempt in (1, 2):
            try:
                r = curl_requests.get(url, impersonate="chrome", timeout=45, **kw)
                if r.status_code == 200:
                    return r.text
                err = f"HTTP {r.status_code}"
            except Exception as e:
                err = type(e).__name__
            if attempt == 1:
                time.sleep(DELAY)
        raise RuntimeError(f"{err} for {url}")

    def scrape(self, account: str = "commercialplus", include_sold: bool = True) -> List[Dict]:
        CommercialPlusScraper.last_displayed = None
        cards, pages = [], None
        for n in range(1, MAX_PAGES + 1):
            if pages and n > pages:
                break
            if n > 1:
                time.sleep(DELAY)
            try:
                html = self.fetch(INDEX_URL if n == 1 else f"{INDEX_URL}page/{n}/")
            except RuntimeError:
                if n == 1:
                    raise
                break
            idx = parse_index(html)
            if n == 1:
                pages = idx["pages"]
            if not idx["cards"]:
                break
            cards += idx["cards"]
        seen, rows, out = set(), [], []
        for c in cards:
            if c["url"] in seen:
                continue
            seen.add(c["url"])
            cls = classify(c)
            if not cls["in_scope"]:
                out.append((c["title"], cls["reason"]))
                continue
            time.sleep(DELAY)
            try:
                det = parse_detail(self.fetch(c["url"]))
            except RuntimeError:
                det = {}
            rows.append(to_row(c, cls, det, account))
        active = [r for r in rows if r["status"] == "active"]
        CommercialPlusScraper.last_displayed = {
            "count": len(active), "source": "counted",
            "note": (f"qualifying for-sale + Under Contract cards (codes cw/b) across {len(cards)} index cards; "
                     f"{len(rows) - len(active)} closed, {len(out)} out of scope (cr / NNN investment); site shows no count")}
        print(f"[commercialplus] {len(cards)} cards -> {len(active)} active, {len(rows) - len(active)} closed, {len(out)} out")
        return rows if include_sold else active
