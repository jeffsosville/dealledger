"""
dental_ads_scraper.py — adstransitions.com (ADS Dental Transitions; a network of
~19 member dental-practice brokerage firms sharing one WordPress listing index).

WHY A SPECIALIZED SCRAPER
The index /dental-practices-for-sale/ is a JS-paginated page: the first 12 cards
are in the HTML and the remaining pages come from a public admin-ajax call the
page itself makes when a pager link is clicked
(POST /wp-admin/admin-ajax.php  action=custom_listing_search&page=N, no filters).
The generic crawl sees page 1 only (12 of ~345). Detail pages are
/dental-practices-for-sale/<state>/<id>/ and carry Practice Type, Revenue,
Sq Ft, Operatories and the description.

WHAT THIS EMITS (one row per card)
  url            https://www.adstransitions.com/dental-practices-for-sale/<state>/<id>/
  title          the card title, verbatim
  state          2-letter code from the card region's last token (URL slug fallback)
  location       the broker's region wording ("Central: Central Coastline, California")
  business_type  Practice Type
  revenue        a point collections figure (detail "Revenue:" field, else a
                 "$X Collections" statement in the title); ranges go to
                 revenue_low / revenue_high and revenue stays None
  revenue_label  the label as the broker wrote it ("Revenue", "Collections")
  financials_text  facts joined with " · ": Listing Code, Practice Type, Revenue,
                 Sq Ft, Transition Type, Operatories, Facility Owned by Seller, Office
  broker_status_text  "Under Contract" / "Pending" / "Sold" when the title says so
  status         active | sold ("SOLD - ..." titles; never counted)

NEVER SET: price. The sites show no asking-price field. Some descriptions and
titles do state "Asking Price: $775,000" / "Offered at $775K"; that text is kept
verbatim in `asking_price_text` for the conductor and is NOT written to price.

COUNT: no count is displayed. last_displayed = for-sale cards counted across all
pages (sold excluded); it is cross-checked against listings-sitemap.xml.

REQUESTS PER CRAWL: ~30 index pages + 1 sitemap + one detail page per card
(~345), at >= 1.6 s apart (~12-15 min). ADS_DETAIL=0 skips details (cards only).
"""

import hashlib
import json
import os
import re
import time
from typing import Dict, List, Optional, Tuple

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

try:
    from dental_hsdpt_scraper import dental_title
except Exception:                                   # pragma: no cover
    try:
        from scrapers.dental_hsdpt_scraper import dental_title
    except Exception:
        from importlib.machinery import SourceFileLoader as _L
        dental_title = _L("_dh", os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                              "dental_hsdpt_scraper.py")).load_module().dental_title

DOMAIN = "adstransitions.com"
BASE = "https://www.adstransitions.com"
INDEX_URL = BASE + "/dental-practices-for-sale/"
AJAX_URL = BASE + "/wp-admin/admin-ajax.php"
SITEMAP_URL = BASE + "/listings-sitemap.xml"
BROKER_SITEMAP_URL = BASE + "/broker-sitemap.xml"
MIN_GAP = 4.0    # s between requests; 1.6 s with ~345 detail pages drew sustained 403s on 2026-12-11

_STATES = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
    "colorado": "CO", "connecticut": "CT", "delaware": "DE", "district of columbia": "DC",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID", "illinois": "IL",
    "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
    "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI",
    "minnesota": "MN", "mississippi": "MS", "missouri": "MO", "montana": "MT",
    "nebraska": "NE", "nevada": "NV", "new hampshire": "NH", "new jersey": "NJ",
    "new mexico": "NM", "new york": "NY", "north carolina": "NC", "north dakota": "ND",
    "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
    "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN",
    "texas": "TX", "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA",
    "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
}
_CODES = set(_STATES.values())


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _state_code(name: str) -> Optional[str]:
    n = _clean(name).lower().replace("-", " ")
    if n.upper() in _CODES and len(n) == 2:
        return n.upper()
    return _STATES.get(n)


# ── money ────────────────────────────────────────────────────────────────────
_AMT = r"\$\s?([\d][\d,]*(?:\.\d+)?)\s*(million|mm|m|k|thousand)?\b"


def _amt(num: str, unit: Optional[str]) -> float:
    v = float(num.replace(",", ""))
    u = (unit or "").lower()
    if u in ("million", "mm", "m"):
        v *= 1_000_000
    elif u in ("k", "thousand"):
        v *= 1_000
    return v


def parse_money(text: str) -> Dict:
    """'$2.37M' / '$1,200,000' -> point; '$1M - $1.5M' or '$1.2M to $1.5M' -> range.
    Returns {"point":x} | {"low":a,"high":b} | {}."""
    t = _clean(text)
    m2 = re.search(_AMT + r"\s*(?:-|–|—|to)\s*" + _AMT, t, re.I)
    if m2:
        u1, u2 = m2.group(2), m2.group(4)
        lo = _amt(m2.group(1), u1 or u2)
        hi = _amt(m2.group(3), u2)
        if hi >= lo > 0:
            return {"low": lo, "high": hi}
    m3 = re.search(_AMT, t, re.I)
    if m3:
        v = _amt(m3.group(1), m3.group(2))
        if v > 0:
            return {"point": v}
    return {}


_TITLE_COLL = re.compile(
    r"(\$\s?[\d][\d,]*(?:\.\d+)?\s*(?:million|mm|m|k)?)\+?\s*(?:in\s+)?(?:annual\s+|gross\s+)?"
    r"(collections|revenue)\b", re.I)


def title_collections(title: str) -> Tuple[Optional[Dict], Optional[str]]:
    m = _TITLE_COLL.search(title or "")
    if not m or "+" in m.group(0):                  # "$1.3M+" is a floor, not a point
        return None, None
    d = parse_money(m.group(1))
    if "point" not in d:
        return None, None
    return d, m.group(2).capitalize()


_ASK = re.compile(r"(asking price|offered at|asking)\s*:?\s*(\$\s?[\d][\d,.]*\s*(?:million|mm|m|k)?)", re.I)


# ── status ───────────────────────────────────────────────────────────────────
def title_status(title: str) -> Tuple[str, Optional[str]]:
    """(status, broker_status_text). Only the title is read; descriptions are
    prose. 'Price Reduced', 'NEW Listing!' are not statuses."""
    t = _clean(title)
    if re.match(r"^\W*sold\b", t, re.I) or re.search(r"\bsold\s*[-–—:!]", t, re.I):
        return "sold", "Sold"
    if re.search(r"\bunder\s+contract\b", t, re.I):
        return "active", "Under Contract"
    if re.match(r"^\W*pending\b", t, re.I) or re.search(r"\b(sale\s+)?pending\b\s*[-–—:]", t, re.I):
        return "active", "Pending"
    return "active", None


def is_sale_card(title: str) -> bool:
    """Associateships and similar are not practices for sale (like ddsmatch rules)."""
    return not re.search(r"\bassociate(ship)?\b", title or "", re.I)


# ── parsing ──────────────────────────────────────────────────────────────────
def parse_cards(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    out = []
    for a in soup.select("a.listing-col"):
        href = (a.get("href") or "").split("?")[0].split("#")[0].strip()
        m = re.search(r"/dental-practices-for-sale/([a-z0-9-]+)/(\d+)/?$", href)
        if not m:
            continue
        g = lambda sel: _clean(a.select_one(sel).get_text(" ", strip=True)) if a.select_one(sel) else None
        pt = None
        pc = a.select_one(".practice-col .blue")
        if pc:
            pt = _clean(pc.get_text(" ", strip=True))
        out.append({
            "url": href if href.endswith("/") else href + "/",
            "slug": m.group(1), "id": m.group(2),
            "title": g("h3.list-name"),
            "region": g(".region-name"),
            "practice_type": pt,
            "broker_name": g(".broker-name"),
            "office": g(".company-name"),
        })
    return out


def parse_detail(html: str) -> Dict:
    soup = BeautifulSoup(html or "", "html.parser")
    d: Dict = {"fields": {}}
    h1 = soup.select_one(".listing-detail-rw h1.list-name")
    d["title"] = _clean(h1.get_text(" ", strip=True)) if h1 else None
    ra = soup.select_one(".listing-detail-rw p.region-area")
    if ra:
        lid = ra.select_one(".listing-id")
        d["listing_code"] = _clean(lid.get_text(" ", strip=True)).lstrip("#").strip() if lid else None
        if lid:
            lid.extract()
        d["region"] = _clean(ra.get_text(" ", strip=True))
    for li in soup.select(".listing-information li .contentBox"):
        k = li.select_one(".blck")
        v = li.select_one(".blue")
        if k and v:
            d["fields"][_clean(k.get_text()).rstrip(":").strip()] = _clean(v.get_text(" ", strip=True))
    desc = soup.select_one(".desc-lsiting p")
    d["description"] = desc.get_text("\n", strip=True) if desc else None
    co = soup.select_one(".listing-img-box .company-name")
    d["office"] = _clean(co.get_text(" ", strip=True)) if co else None
    bn = soup.select_one(".listing-img-box .broker-name")
    d["broker_name"] = _clean(bn.get_text(" ", strip=True)) if bn else None
    return d


def _is_info(v: Optional[str]) -> bool:
    return not v or bool(re.match(r"^(contact\b|n/?a\b|-+$|tbd|undisclosed)", v.strip(), re.I))


def build_row(card: Dict, det: Optional[Dict], account: str = "adstransitions") -> Dict:
    det = det or {"fields": {}}
    title = card.get("title") or det.get("title")
    status, status_text = title_status(title or "")
    f = det.get("fields", {})

    region = card.get("region") or det.get("region")
    state = None
    if region:
        state = _state_code(region.split(",")[-1])
    if not state:
        state = _state_code(card["slug"])

    # revenue: the detail field when it holds a figure; else a "$X Collections"
    # statement in the title. Labels are the broker's own words.
    revenue = low = high = None
    label = None
    rev_raw = f.get("Revenue")
    if not _is_info(rev_raw):
        m = parse_money(rev_raw)
        if "point" in m:
            revenue, label = m["point"], "Revenue"
        elif "low" in m:
            low, high, label = m["low"], m["high"], "Revenue"
    if revenue is None and low is None:
        d, lab = title_collections(title or "")
        if d:
            revenue, label = d["point"], lab

    parts = []
    code = det.get("listing_code")
    if code:
        parts.append(f"Listing Code: {code}")
    pt = f.get("Practice Type") or card.get("practice_type")
    if pt:
        parts.append(f"Practice Type: {pt}")
    for k in ("Revenue", "Office Space (Sq Ft)", "Transition Type", "Operatories",
              "Facility Owned by Seller"):
        if f.get(k):
            parts.append(f"{k}: {f[k]}")
    off = card.get("office") or det.get("office")
    if off:
        parts.append(f"Office: {off}")
    tm = _TITLE_COLL.search(title or "")
    if tm and "+" in tm.group(0):
        parts.append(f"Collections (title, lower bound): {_clean(tm.group(0))}")
    if det.get("broker_name") or card.get("broker_name"):
        parts.append(f"Broker: {det.get('broker_name') or card.get('broker_name')}")

    ask = None
    blob = (title or "") + "\n" + (det.get("description") or "")
    m = _ASK.search(blob)
    if m:
        ask = f"{m.group(1)}: {m.group(2)}".strip()

    # The broker's title is free text and often just a place ("Weiser, Idaho",
    # "El Cajon #5621"); the published title is built from the card's fields.
    # The broker's own wording stays verbatim in financials_text.
    region_has_state = bool(region) and any(
        n in region.lower() for n in _STATES) 
    pub_title = dental_title(region, pt, None if region_has_state else state)
    if title:
        parts.append(f"Broker title: {title}")
    row = format_listing(
        card["url"], account, title=pub_title, state=state, location=region,
        description=(det.get("description") or None), business_type=pt,
        revenue=revenue, status=status)
    row.update({
        "revenue_label": label,
        "revenue_low": low, "revenue_high": high,
        "financials_text": " · ".join(parts) or None,
        "broker_status_text": status_text,
        "broker_listing_code": code, "broker_title": title,
        "broker_office": off,
        "asking_price_text": ask,
    })
    return row


# ── scraper ──────────────────────────────────────────────────────────────────
class DentalADSScraper:
    """run_specialized entry: DentalADSScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    skipped_nonsale: List[str] = []

    def __init__(self):
        self._last = 0.0
        self._sess = None

    def _proxies(self):
        p = os.environ.get("PROXY_URL")
        return {"http": p, "https": p} if p else None

    def _wait(self):
        gap = time.time() - self._last
        if gap < MIN_GAP:
            time.sleep(MIN_GAP - gap)
        self._last = time.time()

    def _req(self, method: str, url: str, **kw):
        from curl_cffi import requests as cr
        last = None
        for attempt in (1, 2):
            self._wait()
            try:
                r = cr.request(method, url, impersonate="chrome", timeout=60,
                               proxies=self._proxies(), **kw)
            except Exception as e:             # timeout etc.: retry once
                last = e
                continue
            low = (r.text or "")[:2000].lower()
            if r.status_code == 403 or "just a moment" in low or "cf-chl" in low:
                if attempt == 2:
                    raise RuntimeError(f"HTTP_403/CHALLENGE {url}")
                time.sleep(20)
                continue
            if r.status_code >= 500 and attempt == 1:
                continue
            return r
        raise RuntimeError(f"fetch failed {url}: {last}")

    def fetch_index_page(self, n: int) -> List[Dict]:
        r = self._req("POST", AJAX_URL, data={
            "action": "custom_listing_search", "practice_type": "", "state": "",
            "broker": "", "page": str(n)}, headers={"X-Requested-With": "XMLHttpRequest"})
        d = json.loads(r.text)
        if not d.get("success"):
            return []
        return parse_cards(d["data"]["html"])

    def fetch_sitemap_urls(self) -> List[str]:
        r = self._req("GET", SITEMAP_URL)
        return re.findall(r"<loc>([^<]+/dental-practices-for-sale/[^<]+)</loc>", r.text)

    def fetch_detail(self, url: str) -> Optional[Dict]:
        cache = os.environ.get("ADS_DETAIL_CACHE")      # dev only
        if cache:
            f = os.path.join(cache, url.rstrip("/").split("/")[-1] + ".html")
            if os.path.exists(f):
                return parse_detail(open(f, encoding="utf-8", errors="replace").read())
        try:
            d = parse_detail(self._req("GET", url).text)
            self._consec = 0
            return d
        except RuntimeError as e:
            self._detail_fail = getattr(self, "_detail_fail", 0) + 1
            self._consec = getattr(self, "_consec", 0) + 1
            if self._consec >= 5:                  # sustained block: stop, report
                raise
            print(f"[ads] detail failed {url}: {e}")
            return None

    def scrape(self, account: str = "adstransitions") -> List[Dict]:
        DentalADSScraper.last_displayed = None
        cards, seen = [], set()
        for n in range(1, 60):
            page = self.fetch_index_page(n)
            if not page:
                break
            for c in page:
                if c["url"] not in seen:
                    seen.add(c["url"])
                    cards.append(c)
        if not cards:
            raise RuntimeError("NO_PATTERN: no cards from custom_listing_search")
        smap = set(u if u.endswith("/") else u + "/" for u in self.fetch_sitemap_urls())
        with_detail = os.environ.get("ADS_DETAIL", "1") != "0"
        rows, skipped = [], []
        for c in cards:
            if not is_sale_card(c["title"]):
                skipped.append(c["url"])
                continue
            det = self.fetch_detail(c["url"]) if with_detail else None
            rows.append(build_row(c, det, account))
        active = [r for r in rows if r["status"] == "active"]
        sold = len(rows) - len(active)
        only_idx = len(seen - smap)
        only_map = len(smap - seen)
        DentalADSScraper.skipped_nonsale = skipped
        DentalADSScraper.last_displayed = {
            "count": len(active), "source": "counted",
            "note": (f"for-sale cards across all pager pages ({len(cards)} cards, {sold} sold-titled "
                     f"excluded, {len(skipped)} associateship-type cards skipped); no count stated by the broker; sitemap lists {len(smap)} "
                     f"({only_idx} cards not in sitemap, {only_map} sitemap URLs not on index)")}
        print(f"[ads] {len(active)} for-sale + {sold} sold; sitemap {len(smap)}")
        return rows

    # ── member firms (discovery seeds) ──────────────────────────────────────
    def member_firms(self) -> List[Dict]:
        """Distinct office names from the index (the member firms with inventory)."""
        out: Dict[str, Dict] = {}
        for n in range(1, 60):
            page = self.fetch_index_page(n)
            if not page:
                break
            for c in page:
                if c["office"]:
                    out.setdefault(c["office"], {"name": c["office"], "source_url": c["url"]})
        return list(out.values())
