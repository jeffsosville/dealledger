"""
groundconsult_scraper.py — groundconsult.com (GroundConsult Inc, FedEx route brokers).

WHY A SPECIALIZED SCRAPER
/available-routes is a GoDaddy Website Builder page. Each route is a card whose only
text link is "Learn More" to its own page; the cards show no prices, so the discovery
gate stopped it ("only 0 prices visible", 2026-10-20). A "Recently Sold" section
follows the available routes on the same page and is not collected.

Each route page is plain text:
    20 FedEx P&D Routes for Sale in Raleigh, North Carolina      (heading)
    Asking Price: $2,495,000
    Cash Flow: $667,747
    Gross Revenue: $2,561,059
    Equipment Value: $1,032,000
    Location: Durham County, NC

WHAT THIS EMITS
  url          the route page (stable identity)
  title        the page heading
  price / cash_flow / revenue   "Asking Price:", "Cash Flow:", "Gross Revenue:"
  location / state   "Location:" line, else the heading's ", <State>"
  business_type      FedEx Linehaul Routes if the heading says linehaul, else FedEx P&D Routes
  status             active; a "Sold" / "Under Contract" / "Pending" line is kept verbatim
"""

import re
from typing import Dict, List, Optional
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup, NavigableString

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

try:
    from routebrokers_scraper import _state
except Exception:                                   # pragma: no cover
    def _state(loc):
        m = re.search(r",\s*([A-Z]{2})\b", loc or "")
        return m.group(1) if m else None

DOMAIN = "groundconsult.com"
INDEX_URL = "https://groundconsult.com/available-routes"
ACCOUNT = "groundconsult"
_NAV = {"/available-routes", "/sell-fedex-routes", "/services", "/about", "/contact", "/"}
_STATUS = re.compile(r"^(sold|under contract|pending|sale pending|deposit taken)\b", re.I)


_CODES = {"AL","AK","AZ","AR","CA","CO","CT","DE","FL","GA","HI","ID","IL","IN","IA","KS","KY",
          "LA","ME","MD","MA","MI","MN","MS","MO","MT","NE","NV","NH","NJ","NM","NY","NC","ND",
          "OH","OK","OR","PA","RI","SC","SD","TN","TX","UT","VT","VA","WA","WV","WI","WY","DC"}
_SLUG_NOISE = {"fedex", "routes", "route", "in", "for", "sale", "pd", "p", "d", "m", "k"}


def _state_any(text: str) -> Optional[str]:
    st = _state(text)
    if st:
        return st
    for code in re.findall(r"\b([A-Z]{2})\b", text or ""):
        if code in _CODES:
            return code
    return None


def _city_from_slug(url: str) -> Optional[str]:
    words = [w for w in urlparse(url).path.strip("/").split("-")
             if w and not w.isdigit() and not re.fullmatch(r"\d+m?", w)
             and w not in _SLUG_NOISE and w.upper() not in _CODES]
    return " ".join(w.capitalize() for w in words) or None


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _money(s: str) -> Optional[float]:
    m = re.search(r"\$\s*(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\s*([kKmM])?\b", s or "")
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    suf = (m.group(2) or "").lower()
    v *= 1_000 if suf == "k" else 1_000_000 if suf == "m" else 1
    return v if v > 0 else None


def parse_index(html: str, base: str = INDEX_URL) -> List[str]:
    """Route page URLs from the "Learn More" links above "Recently Sold"."""
    soup = BeautifulSoup(html or "", "html.parser")
    urls, sold = [], False
    for node in soup.descendants:
        if isinstance(node, NavigableString):
            if re.fullmatch(r"\s*recently sold\s*", str(node), re.I):
                sold = True
            continue
        if sold or getattr(node, "name", None) != "a":
            continue
        if _clean(node.get_text(" ", strip=True)).lower() != "learn more":
            continue
        href = urljoin(base, node.get("href") or "")
        p = urlparse(href)
        if p.netloc.replace("www.", "") != DOMAIN or p.path.rstrip("/") in _NAV or not p.path.strip("/"):
            continue
        u = f"https://{DOMAIN}{p.path.rstrip('/')}"
        if u not in urls:
            urls.append(u)
    return urls


def _field(lines: List[str], label: str) -> Optional[str]:
    for ln in lines:
        m = re.match(rf"^{label}\s*:\s*(.+)$", ln, re.I)
        if m:
            return m.group(1).strip()
    return None


def parse_detail(html: str, url: str) -> Optional[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style", "noscript", "header", "footer", "nav"]):
        t.decompose()
    lines = [l for l in (_clean(x) for x in soup.get_text("\n").split("\n")) if l]
    # The route's own heading ("20 FedEx P&D Routes for Sale in Raleigh, ...") ranks
    # above generic ones such as "Learn more about routes for sale in Minnesota".
    head, best = None, 0
    for h in soup.find_all(("h1", "h2", "h3", "h4", "h5", "h6")):
        txt = _clean(h.get_text(" ", strip=True))
        if not re.search(r"\broutes?\b", txt, re.I) or re.match(r"^learn more\b", txt, re.I):
            continue
        score = (2 if re.match(r"^\d+\s", txt) else 0) + (1 if re.search(r"fed\s?ex", txt, re.I) else 0)
        if re.search(r"\bfor sale\b|fed\s?ex", txt, re.I) and score + 1 > best:
            head, best = txt, score + 1
    if head is None:                                   # only a generic heading on the page
        for h in soup.find_all(("h1", "h2", "h3", "h4", "h5", "h6")):
            txt = _clean(h.get_text(" ", strip=True))
            if re.match(r"^learn more about\s+routes?\b", txt, re.I):
                rest = re.sub(r"^learn more about\s+", "", txt, flags=re.I)
                head = rest[:1].upper() + rest[1:]
                break
    price = _money(_field(lines, "asking price") or "")
    if not head or price is None:
        return None
    loc = _field(lines, "location")
    if not loc:
        m = re.search(r"\bin\s+(.+)$", head)
        loc = m.group(1).strip() if m else None
    status = next((l for l in lines if _STATUS.match(l)), None)
    # A heading that names only the state ("Routes for sale in Oklahoma") gets the city
    # from the page's own URL slug (/tulsa-fedex-routes-2m -> Tulsa).
    gm = re.match(r"^routes?\s+for\s+sale\s+in\s+(.+)$", head, re.I)
    if gm:
        city = _city_from_slug(url)
        where = gm.group(1).strip()
        head = f"FedEx Routes for Sale in {city + ', ' if city else ''}{where}"
    return {
        "url": url, "title": head, "price": price,
        "cash_flow": _money(_field(lines, "cash flow") or ""),
        "revenue": _money(_field(lines, "gross revenue") or _field(lines, "revenue") or ""),
        "location": loc, "state": _state_any(loc or "") or _state_any(head),
        "business_type": "FedEx Linehaul Routes" if re.search(r"line\s?haul", head, re.I) else "FedEx P&D Routes",
        "status_text": status,
    }


def to_rows(items: List[Dict], account: str = ACCOUNT) -> List[Dict]:
    rows = []
    for it in items:
        rec = format_listing(
            it["url"], account, title=it["title"], price=it["price"],
            cash_flow=it["cash_flow"], revenue=it["revenue"], location=it["location"],
            state=it["state"], business_type=it["business_type"], status="active")
        rec["broker_status_text"] = it["status_text"]
        rows.append(rec)
    return rows


class GroundConsultScraper:
    """run_specialized entry: GroundConsultScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None

    def _get(self, url: str) -> str:
        from curl_cffi import requests as curl_requests
        r = curl_requests.get(url, impersonate="chrome", timeout=45)
        r.raise_for_status()
        return r.text

    def scrape(self, account: str = ACCOUNT) -> List[Dict]:
        GroundConsultScraper.last_displayed = None
        urls = parse_index(self._get(INDEX_URL))
        if not urls:
            raise RuntimeError("groundconsult.com: no 'Learn More' route links on /available-routes")
        items, misses = [], []
        for u in urls:
            it = parse_detail(self._get(u), u)
            (items if it else misses).append(it or u)
        if misses:
            print(f"[groundconsult] no heading/asking price on: {', '.join(misses)}")
        if not items:
            raise RuntimeError("groundconsult.com: no route page parsed")
        GroundConsultScraper.last_displayed = {
            "count": len(urls), "source": "counted",
            "note": f"'Learn More' route cards above 'Recently Sold' on {INDEX_URL}"}
        rows = to_rows(items, account)
        print(f"[groundconsult] {len(rows)} of {len(urls)} route pages parsed")
        for r in rows:
            print(f"  {r.get('title')} | {r.get('price')} | {r.get('location')}")
        return rows
