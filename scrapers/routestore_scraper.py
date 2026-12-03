"""
routestore_scraper.py — theroutestore.com (The Route Store, Long Island NY; bread,
snack, beverage, FedEx and other routes, mostly NY / NJ / CT / PA).

WHY A SPECIALIZED SCRAPER
theroutestore.com/businesslistings/ holds only instructions; the listings live in a
separate app, https://app.theroutestore.com/ ("Routes View"): one HTML table, one
row per route, each with a detail page (detail.php?id=<n>). Not in broker_sources
before 2026-12-03.

TABLE (header names, as read 2026-12-03: 20 rows)
  Business ID | Business Type (title, links to detail.php?id=) | Price | Down Payment |
  Weekly Net | City | State | Business Description (truncated, "View Details")

WHAT THIS EMITS
  url          https://app.theroutestore.com/detail.php?id=<n>   (stable identity)
  title        "Business Type" text, e.g. "Toufayan Bread Route Net $150k ask $320k"
  price        Price column ("$320000"). Down Payment is not the price; it goes in
               price_text only when Price is empty.
  city / state / location   City and State columns (state names, typos tolerated:
               "Illinios", "Lowa")
  description  Weekly Net and down payment, plus the truncated description
  business_type  the broker's Business ID prefix is not a type; left to the title classifier

Columns are found by header name, so a reordered table still parses; a table without
"Business Type" and "Price" headers fails loudly.
"""

import re
from typing import Dict, List, Optional
from urllib.parse import urljoin, urlparse, parse_qs

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

try:
    from routebrokers_scraper import _state
except Exception:                                   # pragma: no cover
    def _state(loc):
        return None

DOMAIN = "theroutestore.com"
INDEX_URL = "https://app.theroutestore.com/"
ACCOUNT = "theroutestore"
_TYPOS = {"illinios": "Illinois", "lowa": "Iowa"}


def _clean(s) -> str:
    return re.sub(r"\s+", " ", str(s or "").replace("\xa0", " ")).strip()


def _money(s) -> Optional[float]:
    m = re.search(r"\$?\s*(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?", _clean(s))
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    return v if v > 0 else None


def _norm_header(s: str) -> str:
    return re.sub(r"[^a-z]+", " ", _clean(s).lower()).strip()


def parse_table(html: str, base: str = INDEX_URL) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    for table in soup.find_all("table"):
        heads = [_norm_header(th.get_text(" ", strip=True)) for th in table.find_all("th")]
        if "business type" not in heads or "price" not in heads:
            continue
        col = {h: i for i, h in enumerate(heads)}
        out = []
        for tr in table.find_all("tr"):
            tds = tr.find_all("td")
            if len(tds) < len(heads) - 1:
                continue
            cell = lambda name: tds[col[name]] if name in col and col[name] < len(tds) else None
            tcell = cell("business type")
            a = tcell.find("a", href=True) if tcell else None
            if a is None:                                 # fall back to "View Details"
                a = next((x for x in tr.find_all("a", href=True) if "detail" in x["href"]), None)
            if a is None:
                continue
            href = urljoin(base, a["href"])
            q = parse_qs(urlparse(href).query)
            rid = (q.get("id") or [None])[0]
            if not rid:
                continue
            title = _clean(tcell.get_text(" ", strip=True)) if tcell else ""
            if not title:
                continue
            state_raw = _clean(cell("state").get_text(" ", strip=True)) if cell("state") else ""
            state_name = _TYPOS.get(state_raw.lower(), state_raw)
            city = _clean(cell("city").get_text(" ", strip=True)) if cell("city") else ""
            desc = _clean(cell("business description").get_text(" ", strip=True)) if cell("business description") else ""
            desc = re.sub(r"\s*View Details\s*$", "", desc, flags=re.I)
            out.append({
                "id": rid, "url": f"https://app.theroutestore.com/detail.php?id={rid}",
                "ref": _clean(cell("business id").get_text(" ", strip=True)) if cell("business id") else None,
                "title": title,
                "price": _money(cell("price").get_text(" ", strip=True)) if cell("price") else None,
                "down": _clean(cell("down payment").get_text(" ", strip=True)) if cell("down payment") else "",
                "net": _clean(cell("weekly net").get_text(" ", strip=True)) if cell("weekly net") else "",
                "city": city or None, "state": _state(state_name) if state_name else None,
                "location": ", ".join(x for x in (city, state_name) if x) or None,
                "description": desc or None,
            })
        return out
    raise RuntimeError("theroutestore: no listings table with 'Business Type' and 'Price' headers")


def to_rows(items: List[Dict], account: str = ACCOUNT) -> List[Dict]:
    rows, seen = [], set()
    for it in items:
        if it["url"] in seen:
            continue
        seen.add(it["url"])
        extra = []
        if it["net"]:
            extra.append(f"Weekly net: {it['net']}.")
        if it["down"]:
            extra.append(f"Down payment: {it['down']}.")
        if it["ref"]:
            extra.append(f"Business ID {it['ref']}.")
        desc = " ".join(extra + ([it["description"]] if it["description"] else [])) or None
        rec = format_listing(
            it["url"], account, title=it["title"], price=it["price"],
            price_text=None if it["price"] else (f"Down payment {it['down']}" if it["down"] else None),
            city=it["city"], state=it["state"], location=it["location"],
            description=desc, status="active")
        rows.append(rec)
    return rows


class RouteStoreScraper:
    """run_specialized entry: RouteStoreScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None

    def fetch(self) -> str:
        from curl_cffi import requests as curl_requests
        r = curl_requests.get(INDEX_URL, impersonate="chrome", timeout=45)
        r.raise_for_status()
        return r.text

    def scrape(self, account: str = ACCOUNT) -> List[Dict]:
        RouteStoreScraper.last_displayed = None
        items = parse_table(self.fetch())
        if not items:
            raise RuntimeError("theroutestore: listings table has no rows")
        rows = to_rows(items, account)
        RouteStoreScraper.last_displayed = {
            "count": len(items), "source": "counted", "note": f"table rows on {INDEX_URL}"}
        print(f"[routestore] {len(rows)} listings, {sum(1 for r in rows if r.get('price'))} priced, "
              f"{sum(1 for r in rows if r.get('state'))} with state")
        for r in rows:
            print(f"  {r.get('title')} | {r.get('price')} | {r.get('location')}")
        return rows
