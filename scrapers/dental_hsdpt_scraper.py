"""
dental_hsdpt_scraper.py — dentalpracticetransitions.henryschein.com (Henry Schein
Dental Practice Transitions, "DPT"; job D1a).

SITE SHAPE
  Index   /listings/ then /listings/page/N/ (24 cards per page, 453 cards on 19
          pages on 2026-12-11; page 20 is an empty shell). Header "Viewing X-Y of
          N Listings" counts EVERY card incl. Sold, so it is NOT the count.
  Card    div.archive-single-salesforce-listing: region title (h3), State,
          Practice Type, Gross Collections (8 cards lack it), Listing Code,
          one-line teaser, optional badge tags-single--sold / --under-contract.
          Untagged = For Sale ("New Listing" badge never seen; it would be a
          badge, not a status).
  JSON-LD ItemList on each index page repeats the cards and adds Functional
          Operatories and Square Feet (~97% of cards) and Status. Used to enrich.
  Detail  /listings/<code>/ repeats the card; ops / sq ft there are mostly "XXX"
          (gated behind Preferred Purchaser sign-up) so details are NOT fetched.

A crawl is ~19 requests (one per index page), 1.6 s apart. No detail fetches.

NO ASKING PRICE on this site. Gross Collections -> revenue (label verbatim).
Never price. No ranges seen; if one appears it goes to revenue_low/high.

COUNT = for-sale cards (untagged + Under Contract). Sold cards are emitted with
status "sold" (evidence) but never counted.
"""

import json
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

DOMAIN = "dentalpracticetransitions.henryschein.com"
BASE = "https://dentalpracticetransitions.henryschein.com"
INDEX_URL = BASE + "/listings/"
MAX_PAGES = 40
DELAY = 1.6

_MONEY = re.compile(r"\$\s*([\d,]+(?:\.\d+)?)")


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _canon(url: str) -> str:
    p = urlsplit(url)
    path = p.path if p.path.endswith("/") else p.path + "/"
    return urlunsplit(("https", p.netloc.lower(), path, "", ""))


def _revenue(text: str) -> Dict:
    """-> {revenue, revenue_low, revenue_high}; a range is never collapsed."""
    vals = [float(v.replace(",", "")) for v in _MONEY.findall(text or "")]
    if len(vals) >= 2 and re.search(r"[-–—]|\bto\b", text):
        return {"revenue": None, "revenue_low": min(vals), "revenue_high": max(vals)}
    if len(vals) == 1 and vals[0] > 0:
        return {"revenue": vals[0], "revenue_low": None, "revenue_high": None}
    return {"revenue": None, "revenue_low": None, "revenue_high": None}


def parse_jsonld(html: str) -> Dict[str, Dict]:
    """canonical url -> {operatories, sqft, status} from the index JSON-LD."""
    out: Dict[str, Dict] = {}
    for m in re.finditer(r'<script type="application/ld\+json">(.*?)</script>', html or "", re.S):
        try:
            d = json.loads(m.group(1))
        except Exception:
            continue
        for g in d.get("@graph", []) if isinstance(d, dict) else []:
            for it in g.get("itemListElement", []) or []:
                item = it.get("item", {})
                url = item.get("url")
                if not url:
                    continue
                props = {p.get("name"): p.get("value")
                         for p in item.get("itemOffered", {}).get("additionalProperty", [])}
                out[_canon(url)] = {"operatories": props.get("Functional Operatories"),
                                    "sqft": props.get("Square Feet"),
                                    "status": props.get("Status")}
    return out


def parse_cards(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    extra = parse_jsonld(html)
    cards = []
    for c in soup.select("div.archive-single-salesforce-listing"):
        a = c.select_one("a.title-wrap") or c.select_one("a.view-listing")
        if not a or not a.get("href"):
            continue
        url = _canon(a["href"])
        h3 = c.select_one("h3")
        fields = {}
        for p in c.select("p.md-listing-rundown-data"):
            lab = p.select_one(".data-label")
            val = p.select("span")[-1] if len(p.select("span")) > 1 else None
            if lab and val:
                fields[_clean(lab.get_text()).rstrip(":")] = _clean(val.get_text())
        tag = c.select_one(".tags-single")
        badge = _clean(tag.get_text()) if tag else None
        desc = c.select_one("p.description")
        cards.append({"url": url,
                      "title": _clean(h3.get_text()) if h3 else None,
                      "fields": fields, "badge": badge,
                      "teaser": _clean(desc.get_text()) if desc else None,
                      "extra": extra.get(url, {})})
    return cards


def total_stated(html: str) -> Optional[int]:
    m = re.search(r"Viewing\s+\d+\s*(?:&ndash;|–|-)\s*\d+\s+of\s+([\d,]+)", html or "")
    return int(m.group(1).replace(",", "")) if m else None


def to_row(card: Dict, account: str = "hsdpt") -> Dict:
    f = card["fields"]
    badge = card["badge"]
    status = "sold" if badge and badge.lower() == "sold" else "active"
    broker_status = badge if badge and badge.lower() != "new listing" else None
    rev_label = "Gross Collections" if "Gross Collections" in f else None
    rev = _revenue(f.get("Gross Collections", ""))
    ex = card["extra"]
    parts = []
    if f.get("Listing Code"):
        parts.append(f"Listing Code: {f['Listing Code']}")
    if f.get("Practice Type"):
        parts.append(f"Practice Type: {f['Practice Type']}")
    if rev_label:
        parts.append(f"Gross Collections: {f['Gross Collections']}")
    if ex.get("operatories"):
        parts.append(f"Operatories: {ex['operatories']}")
    if ex.get("sqft"):
        parts.append(f"Sq Ft: {ex['sqft']}")
    if card.get("teaser"):
        parts.append(f"Teaser: {card['teaser']}")
    parts.append("Office: Henry Schein Dental Practice Transitions")
    row = format_listing(
        card["url"], account, title=dental_title(card["title"], f.get("Practice Type"), f.get("State")),
        state=f.get("State"),
        location=card["title"], description=card.get("teaser"),
        business_type=f.get("Practice Type"), revenue=rev["revenue"], status=status)
    row.update({
        "revenue": rev["revenue"],
        "revenue_label": rev_label,
        "revenue_low": rev["revenue_low"],
        "revenue_high": rev["revenue_high"],
        "financials_text": " · ".join(parts),
        "broker_status_text": broker_status,
    })
    row["price"] = None
    return row



def dental_title(region: Optional[str], practice_type: Optional[str], state: Optional[str]) -> Optional[str]:
    """The card's title is only a region ("West Michigan"). A bare region is
    not a listing title (is_publishable rejects it) and names no business, so
    build it from the card's own fields: "General Dental Practice - West
    Michigan" (+ ", <State>" when the region doesn't already say it)."""
    region = _clean(region or "")
    kind = _clean(practice_type or "")
    head = f"{kind} Dental Practice" if kind and "dental" not in kind.lower() else (kind or "Dental Practice")
    if not region:
        return f"{head}, {state}" if state else head
    st = _clean(state or "")
    if st and st.lower() not in region.lower():
        region = f"{region}, {st}"
    return f"{head} - {region}"

class DentalHsdptScraper:
    """run_specialized entry: DentalHsdptScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None

    def fetch(self, url: str) -> str:
        import os
        from curl_cffi import requests as curl_requests
        px = os.environ.get("PROXY_URL")
        if not px and os.environ.get("PROXY_HOST"):      # local shell: ~/.dealledger.env has parts only
            px = f"http://{os.environ.get('PROXY_USER', '')}:{os.environ.get('PROXY_PASS', '')}@{os.environ['PROXY_HOST']}"
        kw = {"proxies": {"http": px, "https": px}} if px else {}
        for attempt in (1, 2):
            try:
                r = curl_requests.get(url, impersonate="chrome", timeout=45, **kw)
                if r.status_code == 200:
                    return r.text
                err = f"HTTP {r.status_code}"
            except Exception as e:                      # connection reset etc.
                err = type(e).__name__
            if attempt == 1:
                time.sleep(3)
        raise RuntimeError(f"{err} for {url}")

    def scrape(self, account: str = "hsdpt", include_sold: bool = True) -> List[Dict]:
        DentalHsdptScraper.last_displayed = None
        cards, stated = [], None
        for n in range(1, MAX_PAGES + 1):
            url = INDEX_URL if n == 1 else f"{INDEX_URL}page/{n}/"
            if n > 1:
                time.sleep(DELAY)
            try:
                html = self.fetch(url)
            except RuntimeError:
                if n == 1:
                    raise
                break
            if n == 1:
                stated = total_stated(html)
            page = parse_cards(html)
            if not page:
                break
            cards += page
        seen, rows = set(), []
        for c in cards:
            if c["url"] in seen:
                continue
            seen.add(c["url"])
            rows.append(to_row(c, account))
        active = [r for r in rows if r["status"] == "active"]
        DentalHsdptScraper.last_displayed = {
            "count": len(active), "source": "counted",
            "note": (f"for-sale + Under Contract cards across the main index; "
                     f"site header says 'Viewing 1-24 of {stated} Listings' which "
                     f"includes {len(rows) - len(active)} Sold cards (not the count)")}
        print(f"[hsdpt] {len(active)} active, {len(rows) - len(active)} sold, header total {stated}")
        return rows if include_sold else active
