"""
thefirmadv.com (The Firm Advisors, Omaha NE; professional-services / A&E / contracting niche), Q1-A.

SITE SHAPE (Umbraco/ASP, jQuery; NOT infinite scroll)
  /business-buyer/opportunities shows ~12 industry groups collapsed behind "Show More" buttons and
  repeats featured cards, so its HTML holds only 40 distinct listings. The page's own "Show all"
  / sort buttons POST  /umbraco/surface/ListingsSurface/Index  with  showAll=true  and get back the
  whole book as <li data-listingid=...> cards (61 distinct on 2026-12-11).  The broker's own count
  is  GET /Umbraco/Api/Data/GetPostedListingCount -> {"postedListingCount":61,"soldListingCount":391}
  (the home page's "current listings" counter); 61 = the showAll card count. Sold cards are NOT
  in the list (the home page shows a few "SOLD" featured cards that the list omits).
  Card: <li data-listingid data-price data-cashflow data-industry>, h4.listing-title a -> /Listing/<slug>-For-Sale,
  .listing-subtitle summary, p.price "PRICE $x  CASH FLOW $y". No location field (detail pages
  are NDA-gated and carry none), so city/state stay empty.

SCOPE (standing rule 1): drop non-US (Canadian) firms, Amazon/e-commerce drop-ship and SaaS platform
  listings. "Pet Wellness & Grooming Brand E-Commerce" stays (a brand with product operations).
COUNT = postedListingCount minus the cards dropped for scope; compared to the cards emitted.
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

DOMAIN = "thefirmadv.com"
BASE = "https://thefirmadv.com"
INDEX_URL = BASE + "/business-buyer/opportunities"
ALL_URL = BASE + "/umbraco/surface/ListingsSurface/Index"
COUNT_URL = BASE + "/Umbraco/Api/Data/GetPostedListingCount"

_NON_US = re.compile(r"\b(Canada|Canadian|Alberta|Ontario|Saskatchewan|Manitoba|Quebec|British Columbia|"
                     r"Toronto|GTA|SK|CAD)\b")
_OUT_TITLE = re.compile(r"\bamazon\b|\bsaas\b", re.I)


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _num(v) -> Optional[float]:
    try:
        f = float(v)
        return f if f > 0 else None
    except (TypeError, ValueError):
        return None


def out_of_scope(title: str, summary: str) -> Optional[str]:
    if _OUT_TITLE.search(title or ""):
        return "amazon/e-commerce drop-ship" if re.search(r"amazon", title, re.I) else "saas platform"
    if _NON_US.search(f"{title} {summary}"):
        return "non-US (Canada)"
    return None


def parse_cards(html: str) -> List[Dict]:
    """Distinct cards (the page repeats featured ones) in first-seen order."""
    soup = BeautifulSoup(html or "", "html.parser")
    out, seen = [], set()
    for li in soup.select("li[data-listingid]"):
        lid = li["data-listingid"]
        a = li.select_one(".listing-title a[href]")
        if lid in seen or a is None:
            continue
        seen.add(lid)
        href = a["href"].strip()
        if href.startswith("/"):
            href = BASE + href
        summary = _clean((li.select_one(".listing-subtitle") or li).get_text(" ", strip=True))
        out.append({"id": lid, "url": href, "title": _clean(a.get_text(" ", strip=True)),
                    "price": _num(li.get("data-price")), "cash_flow": _num(li.get("data-cashflow")),
                    "industry": _clean(li.get("data-industry")), "summary": summary})
    return out


def to_row(card: Dict, account: str = "thefirmadv") -> Dict:
    return format_listing(card["url"], account, title=card["title"], price=card["price"],
                          description=card["summary"], business_type=card["industry"] or None,
                          cash_flow=card["cash_flow"], status="active")


class TheFirmAdvScraper:
    """run_specialized entry: TheFirmAdvScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def _client(self):
        from curl_cffi import requests as curl_requests
        kw = {"impersonate": "chrome", "timeout": 60}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        return curl_requests, kw

    def fetch_all(self) -> str:
        rq, kw = self._client()
        r = rq.post(ALL_URL, data={"sortBy": "recent", "showAll": "true"}, **kw)
        r.raise_for_status()
        return r.text

    def fetch_posted_count(self) -> Optional[int]:
        try:
            rq, kw = self._client()
            r = rq.get(COUNT_URL, headers={"Accept": "application/json"}, **kw)
            return int(r.json().get("postedListingCount"))
        except Exception:
            return None

    def scrape(self, account: str = "thefirmadv", html: Optional[str] = None,
               posted: Optional[int] = None) -> List[Dict]:
        TheFirmAdvScraper.last_displayed = None
        if html is None:
            html = self.fetch_all()
            posted = self.fetch_posted_count()
        cards = parse_cards(html)
        if not cards:
            raise RuntimeError("thefirmadv: showAll returned no cards (endpoint or layout changed?)")
        kept, dropped = [], []
        for c in cards:
            why = out_of_scope(c["title"], c["summary"])
            (dropped if why else kept).append((c, why) if why else c)
        rows = [to_row(c, account) for c in kept]
        stated = posted if posted else len(cards)
        TheFirmAdvScraper.last_stats = {"cards": len(cards), "posted": posted, "kept": len(kept),
                                        "dropped": [(c["title"][:50], w) for c, w in dropped]}
        TheFirmAdvScraper.last_displayed = {
            "count": stated - len(dropped), "source": "stated" if posted else "counted",
            "note": f"postedListingCount {posted} / {len(cards)} showAll cards; "
                    f"{len(dropped)} out of scope (non-US / Amazon drop-ship / SaaS) not counted"}
        print(f"[thefirmadv] {len(rows)} rows from {len(cards)} cards (posted={posted}); "
              f"dropped {len(dropped)}")
        return rows
