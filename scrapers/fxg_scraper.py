"""
fxg_scraper.py — fxgcorp.com (FXG Management, Inc., San Francisco CA).

WHY A SPECIALIZED SCRAPER
/buyers renders its "Our Listings" table in the browser from one public
spreadsheet, https://fxgcorp.com/assets/sheets/routes.xlsx. The HTML holds no
listings, so the V6 crawl finds nothing. The spreadsheet is the broker's own
source of truth: it is downloaded fresh on every run (never a stored copy).

SHEET LAYOUT (Sheet1, header row, checked 2026-12-03: 361 rows)
  Send Message   https://fxgcorp.com/r/G1   the route's own page; code = G<n> (Ground
                                            / P&D) or L<n> (Linehaul)
  Title          "11 FedEx Ground Routes - Burbank, CA (2)"
  Asking Price   "$225,000"
  Cash Flow      "$98,783"
  Revenue        "$942,540"
  Description    prose; may restate the price with vehicle/seller financing
  Latitude, Longitude   not used

WHAT THIS EMITS
  url          the /r/<code> link (stable identity)
  title        Title, with "Routes- " spacing fixed
  price        Asking Price as the broker lists it in that column. Some rows say in
               the Description that the total purchase price (with financing) is
               higher; the description is kept verbatim, the price is not changed.
  cash_flow, revenue   their columns
  city / state / location   from the text after " - " ("Burbank, CA"); a trailing
               "(2)" that tells two same-city listings apart is kept in the title only
  business_type  "FedEx Ground Routes" / "FedEx Linehaul Routes"
"""

import io
import re
from typing import Dict, List, Optional

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

DOMAIN = "fxgcorp.com"
SHEET_URL = "https://fxgcorp.com/assets/sheets/routes.xlsx"
ACCOUNT = "38691"
_CODE = re.compile(r"/r/([A-Za-z]+\d+)\s*$")
_HEADERS = ("send message", "title", "asking price", "cash flow", "revenue", "description")


def _clean(s) -> str:
    return re.sub(r"\s+", " ", str(s or "").replace("\xa0", " ")).strip()


def _money(v) -> Optional[float]:
    if isinstance(v, (int, float)):
        return float(v) if v > 0 else None
    m = re.search(r"\$?\s*(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?", str(v or ""))
    if not m:
        return None
    x = float(m.group(1).replace(",", ""))
    return x if x > 0 else None


def parse_sheet(data: bytes) -> List[Dict]:
    """Rows of the routes workbook. Raises if the layout is not the one documented
    above, so a changed sheet fails loudly instead of emitting junk."""
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    ws = wb.worksheets[0]
    it = ws.iter_rows(values_only=True)
    header = [(_clean(h)).lower() for h in next(it, ())]
    col = {}
    for name in _HEADERS:
        if name not in header:
            raise RuntimeError(f"fxgcorp.com routes.xlsx: column '{name}' missing (header {header})")
        col[name] = header.index(name)
    out = []
    for row in it:
        if not row or not any(row):
            continue
        get = lambda k: row[col[k]] if col[k] < len(row) else None
        link = _clean(get("send message"))
        m = _CODE.search(link)
        title = _clean(get("title"))
        if not m or not title:
            continue
        title = re.sub(r"(\S)-\s", r"\1 - ", title)          # "Routes- North Cincinnati"
        place = title.split(" - ", 1)[1] if " - " in title else ""
        place = re.sub(r"\s*\(\d+\)\s*$", "", place)          # "(2)" disambiguator
        pm = re.match(r"^(.*?),\s*([A-Z]{2})$", place)
        city, state = (pm.group(1).strip(), pm.group(2)) if pm else (None, None)
        kind = "FedEx Linehaul Routes" if re.search(r"linehaul", title, re.I) else "FedEx Ground Routes"
        out.append({
            "code": m.group(1).upper(), "url": f"https://fxgcorp.com/r/{m.group(1).upper()}",
            "title": title, "price": _money(get("asking price")),
            "cash_flow": _money(get("cash flow")), "revenue": _money(get("revenue")),
            "description": _clean(get("description")) or None,
            "city": city, "state": state, "location": place or None, "business_type": kind,
        })
    return out


def to_rows(items: List[Dict], account: str = ACCOUNT) -> List[Dict]:
    rows, seen = [], set()
    for it in items:
        if it["url"] in seen:
            continue
        seen.add(it["url"])
        rows.append(format_listing(
            it["url"], account,
            title=it["title"], price=it["price"], cash_flow=it["cash_flow"],
            revenue=it["revenue"], description=it["description"], city=it["city"],
            state=it["state"], location=it["location"], business_type=it["business_type"],
            status="active",
        ))
    return rows


class FxgScraper:
    """run_specialized entry: FxgScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None

    def fetch(self) -> bytes:
        from curl_cffi import requests as curl_requests
        r = curl_requests.get(SHEET_URL, impersonate="chrome", timeout=60)
        r.raise_for_status()
        if not r.content.startswith(b"PK"):                   # xlsx is a zip
            raise RuntimeError(f"fxgcorp.com: {SHEET_URL} did not return an .xlsx")
        return r.content

    def scrape(self, account: str = ACCOUNT) -> List[Dict]:
        FxgScraper.last_displayed = None
        items = parse_sheet(self.fetch())
        if not items:
            raise RuntimeError("fxgcorp.com: routes.xlsx has no route rows")
        rows = to_rows(items, account)
        FxgScraper.last_displayed = {
            "count": len(items), "source": "counted",
            "note": f"route rows in {SHEET_URL}"}
        print(f"[fxg] {len(rows)} listings, "
              f"{sum(1 for r in rows if r.get('price'))} priced, "
              f"{sum(1 for r in rows if r.get('state'))} with state")
        return rows
