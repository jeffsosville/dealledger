"""
naz-business.com (Naz Business Group / Home Wire Inc), Q1-A round 2, 2026-12-11.

SITE SHAPE (GoDaddy website builder, ONE page, no scroll/XHR endpoint)
  https://naz-business.com/listings  -> all 81 cards (#2293 ... #2082) are server-rendered in
  the first HTML (the "load on scroll" is only lazy images). Each card is
  <div data-ux="ContentCard"> holding: the real <h4> (the FIRST h4; the other two are hidden
  carousel copies of neighbouring cards), a 4-digit listing number, "Asking Price: $ x", for the
  newer cards "Gross Revenue: $ x", and a "Detail" button. 16 of the buttons link out to
  BizBuySell (marketplace gate: never stored); the rest have no link. V6's generic path kept 56
  of 81 and read the price out of the title ("$1.8M+ Sales ...").

COUNT = ContentCards on the page (81; no figure printed). Identity = <index_url>#dl-<number>
(the broker's own listing number, principle 4). Price: "$ 1.100,000" = 1,100,000 (the broker's
typo for a comma); a blank price is missing (None), not "not disclosed". Gross Revenue ->
revenue. "for Lease" cards are kept (Jeff rule 2: the figure is the price of the business).
"""
import os
import re
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

DOMAIN = "naz-business.com"
INDEX_URL = "https://naz-business.com/listings"

_STATES = {"wisconsin": "WI", "illinois": "IL", "florida": "FL", "wi": "WI", "il": "IL", "fl": "FL"}


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def money(text: str) -> Optional[float]:
    """First dollar figure after the label text: '$ 1,100,000' / '$ 1.100,000' (typo) / '' -> None."""
    m = re.search(r"\$?\s*(\d[\d.,]*)", text or "")
    if not m:
        return None
    digits = re.sub(r"[.,]", "", m.group(1))
    return float(digits) if digits else None


def state_of(title: str) -> Optional[str]:
    t = _clean(title)
    m = re.search(r"[,\s]\s*(WI|IL|FL)\b\.?\s*$", t, re.I) or re.search(r",\s*(WI|IL|FL)\b", t, re.I)
    if m:
        return m.group(1).upper()
    for name in ("wisconsin", "illinois", "illinios", "florida"):
        if name in t.lower():
            return {"wisconsin": "WI", "illinois": "IL", "illinios": "IL", "florida": "FL"}[name]
    if re.search(r"\b(wi)\b", t, re.I):
        return "WI"
    # county-only titles on this broker are Wisconsin ("Washington County", "Milwaukee County")
    if re.search(r"\bcounty\b", t, re.I) and not re.search(r"lake county, illinois|kane county, il", t, re.I):
        return "WI"
    return None


def parse_page(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    cards = []
    for c in soup.select("[data-ux='ContentCard']"):
        h = c.find("h4")
        title = _clean(h.get_text(" ", strip=True)) if h else ""
        paras = list(dict.fromkeys(_clean(p.get_text(" ", strip=True)) for p in c.find_all("p")))
        ref = next((p for p in paras if re.fullmatch(r"\d{4}", p)), None)
        asking = next((p for p in paras if re.match(r"asking\s+price", p, re.I)), "")
        gross = next((p for p in paras if re.match(r"gross\s+revenue", p, re.I)), "")
        asking_val = re.sub(r"^asking\s+price\s*:?", "", asking, flags=re.I)
        gross_val = re.sub(r"^gross\s+revenue\s*:?", "", gross, flags=re.I)
        cards.append({"title": title, "ref": ref, "price": money(asking_val), "revenue": money(gross_val),
                      "state": state_of(title), "lease": bool(re.search(r"\bfor\s+lease\b", title, re.I))})
    return cards


def to_row(card: Dict, account: str = "naz-business") -> Dict:
    url = f"{INDEX_URL}#dl-{card['ref']}"
    return format_listing(
        url, account, title=card["title"], price=card["price"], state=card["state"],
        revenue=card["revenue"], business_type="Retail / gas station / liquor", status="active")


class NazBusinessScraper:
    """run_specialized entry: NazBusinessScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def fetch(self, url: str) -> str:
        from curl_cffi import requests as curl_requests
        kw = {"impersonate": "chrome", "timeout": 60}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        r = curl_requests.get(url, **kw)
        r.raise_for_status()
        return r.text

    def scrape(self, account: str = "naz-business", html: Optional[str] = None) -> List[Dict]:
        NazBusinessScraper.last_displayed = None
        html = html if html is not None else self.fetch(INDEX_URL)
        cards = parse_page(html)
        if not cards:
            raise RuntimeError("naz-business: no ContentCards on /listings (layout changed?)")
        keyed = [c for c in cards if c["ref"]]
        if len(keyed) != len(cards):
            raise RuntimeError(f"naz-business: {len(cards) - len(keyed)} cards without a 4-digit listing number")
        seen, rows = set(), []
        for c in keyed:
            if c["ref"] in seen:
                continue
            seen.add(c["ref"])
            rows.append(to_row(c, account))
        NazBusinessScraper.last_stats = {"cards": len(cards), "rows": len(rows),
                                         "for_lease_kept": sum(1 for c in keyed if c["lease"])}
        NazBusinessScraper.last_displayed = {
            "count": len(cards), "source": "counted",
            "note": "ContentCards on /listings (no printed count); all server-rendered, no scroll endpoint"}
        print(f"[naz-business] {len(rows)} rows; {NazBusinessScraper.last_stats}")
        return rows
