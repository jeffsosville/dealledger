"""
J8d2 (2026-12-12): two small broker-own-roster scrapers.

natbiz.com (National Business Brokers, Colorado Springs; Joomla). No master list: the
  listings are the articles in six category pages (/listings/<category>), one article per
  "Profile No. AD-0940, <name>"; each detail page prints labelled Asking Price / Gross Sales /
  Sellers Discretionary Earnings / Industry. "Investment Property" and "Buyer Wants & Needs"
  are not read (property / wanted ads). COUNT = articles across the six categories (7 on
  2026-12-12). Identity = the detail URL.

rlcbizbrokers.com (RLC Business Brokers, California; hand-built). /listings carries the whole
  roster as a JS array (const LISTINGS = [{id, title, industry, location, status:
  "available"|"contract"|"soon", price, sde, cimUrl ...}]). available -> active; contract ->
  active with broker_status_text "Under Contract"; soon -> not a listing (dropped). Identity =
  /listings#<id>. COUNT = available + contract entries. The home page says "11 active
  Engagements"; the roster holds 9 (flagged, not reconciled: the broker's own page lists 9).
"""
import json
import os
import re
import time
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _money(text: str) -> Optional[float]:
    m = re.search(r"\$\s*(\d[\d,]*(?:\.\d+)?)\s*(k|m|million)?\b", text or "", re.I)
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    mult = {"k": 1e3, "m": 1e6, "million": 1e6}.get((m.group(2) or "").lower(), 1)
    return v * mult


_PLAIN_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) "
             "Chrome/140.0.0.0 Safari/537.36")


def _fetch(url: str, plain_ua: bool = False) -> str:
    """natbiz.com answers 403 to the curl_cffi Chrome fingerprint but 200 to a plain browser UA
    (plain_ua=True); everything else uses the impersonated fetch."""
    from curl_cffi import requests as curl_requests
    kw = {"timeout": 60}
    if plain_ua:
        kw["headers"] = {"User-Agent": _PLAIN_UA}
    else:
        kw["impersonate"] = "chrome"
    if os.environ.get("PROXY_URL"):
        kw["proxy"] = os.environ["PROXY_URL"]
    r = curl_requests.get(url, **kw)
    r.raise_for_status()
    return r.text


# ----------------------------------------------------------------------------- natbiz
NATBIZ_BASE = "https://natbiz.com"
NATBIZ_CATEGORIES = ["distribution-businesses", "automotive", "manufacturing-related",
                     "service-businesses", "retail-businesses", "food-beverage-businesses"]


def natbiz_index_links(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    out = []
    for a in soup.find_all("a", href=True):
        t = _clean(a.get_text(" ", strip=True))
        if re.match(r"Profile No\.", t, re.I) and re.search(r"/listings/[^/]+/\d+-", a["href"]):
            out.append({"url": NATBIZ_BASE + a["href"] if a["href"].startswith("/") else a["href"], "label": t})
    return out


def _label(text: str, name: str) -> Optional[str]:
    m = re.search(name + r"\s*:\s*(.+?)(?=\s+(?:NAICS|Industry|Gross Sales|Sellers|Value of|Inventory|Asking|"
                                      r"National Business Brokers)\b|$)", text, re.I)
    return _clean(m.group(1)) if m else None


def natbiz_parse_detail(html: str, url: str, label: str = "") -> Optional[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    text = soup.get_text(" ", strip=True)
    m = re.search(r"Profile No\.?\s+([A-Z]{2}-?\d+)\s+(.+?)\s+NAICS", text)
    if not m:
        m = re.search(r"Profile No\.?\s*([A-Z]{2}-?\d+)\s*,?\s*(.+?)\s+Listings", text)
    code = m.group(1) if m else None
    name = _clean(m.group(2)) if m else _clean(re.sub(r"^Profile No\.?\s*[A-Z]{2}-?\d+\s*,?\s*", "", label))
    if not name:
        return None
    ask = _label(text, "Asking Price")
    return {"url": url, "code": code, "title": name, "industry": _label(text, "Industry"),
            "price": _money(ask or ""), "revenue": _money(_label(text, "Gross Sales") or ""),
            "cash_flow": _money(_label(text, "Sellers Discretionary Earnings") or ""),
            "sold": bool(re.search(r"\bSOLD\b", label)) }


class NatbizScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "natbiz", pages: Optional[Dict[str, str]] = None) -> List[Dict]:
        NatbizScraper.last_displayed = None
        links, rows = [], []
        for cat in NATBIZ_CATEGORIES:
            html = (pages or {}).get(cat) or _fetch(f"{NATBIZ_BASE}/listings/{cat}", plain_ua=True)
            links += natbiz_index_links(html)
            if not pages:
                time.sleep(2)
        seen = set()
        for l in links:
            if l["url"] in seen:
                continue
            seen.add(l["url"])
            html = (pages or {}).get(l["url"]) or _fetch(l["url"], plain_ua=True)
            if not pages:
                time.sleep(2)
            d = natbiz_parse_detail(html, l["url"], l["label"])
            if not d or d["sold"]:
                continue
            rows.append(format_listing(d["url"], account, title=d["title"], price=d["price"], state="CO",
                                       revenue=d["revenue"], cash_flow=d["cash_flow"],
                                       business_type=d["industry"], status="active"))
        NatbizScraper.last_displayed = {"count": len(seen), "source": "counted",
                                        "note": "articles across the 6 category pages (no master list, no printed count)"}
        print(f"[natbiz] {len(rows)} rows from {len(seen)} category articles")
        return rows


# ----------------------------------------------------------------------------- rlcbizbrokers
RLC_URL = "https://rlcbizbrokers.com/listings"


def rlc_parse_roster(html: str) -> List[Dict]:
    blocks = re.findall(r"<script[^>]*>(.*?)</script>", html or "", re.S)
    js = next((b for b in blocks if "const LISTINGS" in b), "")
    out = []
    for blk in re.split(r"\n  \{\n", js)[1:]:
        def g(k):
            m = re.search(r"\b" + k + r":\s*(\"(?:[^\"\\]|\\.)*\"|true|false)", blk)
            if not m:
                return None
            try:
                return json.loads(m.group(1))
            except ValueError:
                return m.group(1).strip('"')
        out.append({k: g(k) for k in ("id", "title", "industry", "location", "status", "price", "sde", "established")})
    return out


# Scope (Jeff Dec 12: ambiguous -> flag, don't index): a patented mining claim is land, a
# "trademarked brand" selling through online channels reads as an e-commerce brand.
RLC_SKIP_TITLES = [r"\bgold mine\b|\blode\b|\bacre", r"trademarked jewelry brand"]


class RlcBizBrokersScraper:
    last_displayed: Optional[Dict] = None
    skipped: List[str] = []

    def scrape(self, account: str = "rlcbizbrokers", html: Optional[str] = None) -> List[Dict]:
        RlcBizBrokersScraper.last_displayed = None
        RlcBizBrokersScraper.skipped = []
        html = html if html is not None else _fetch(RLC_URL)
        items = rlc_parse_roster(html)
        if not items:
            raise RuntimeError("rlcbizbrokers: no LISTINGS roster on /listings (layout changed?)")
        rows = []
        for it in items:
            st = (it.get("status") or "").lower()
            if st not in ("available", "contract") or not it.get("id") or not it.get("title"):
                continue
            if any(re.search(rx, it["title"], re.I) for rx in RLC_SKIP_TITLES):
                RlcBizBrokersScraper.skipped.append(it["title"])
                continue
            row = format_listing(f"{RLC_URL}#{it['id']}", account, title=_clean(it["title"]),
                                 price=_money(it.get("price") or ""), location=_clean(it.get("location")),
                                 state="CA", business_type=_clean(it.get("industry")),
                                 cash_flow=_money(it.get("sde") or ""), status="active")
            if st == "contract":
                row["broker_status_text"] = "Under Contract"
            rows.append(row)
        RlcBizBrokersScraper.last_displayed = {"count": len(rows), "source": "counted",
                                               "note": "available + contract entries of the page's LISTINGS roster, minus scope skips"}
        print(f"[rlcbizbrokers] {len(rows)} rows")
        return rows


# ----------------------------------------------------------------------------- searidgeadvisory
SEA_URL = "https://www.searidgeadvisory.com/listings/"
_US_STATES = {"alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA", "colorado": "CO",
              "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
              "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
              "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
              "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
              "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY", "north carolina": "NC",
              "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
              "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN", "texas": "TX",
              "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
              "wisconsin": "WI", "wyoming": "WY"}


def searidge_parse_cards(html: str) -> List[Dict]:
    """The cards sit inside a <template> (declarative shadow DOM of <sra-listing-index>), which
    BeautifulSoup's get_text() skips; read the raw strings. 4 cards on 2026-12-12."""
    soup = BeautifulSoup(html or "", "html.parser")
    out, seen = [], set()
    for c in soup.select("div.w-full.rounded-2xl:has(a[href^='?listingId=cm'])"):
        a = c.select_one("a[href^='?listingId=cm']")
        lid = a["href"].split("=", 1)[1]
        if lid in seen:
            continue
        seen.add(lid)
        strs = [_clean(x) for x in c.find_all(string=True) if _clean(x)]

        def after(label):
            return strs[strs.index(label) + 1] if label in strs and strs.index(label) + 1 < len(strs) else None
        title = strs[1] if len(strs) > 1 else ""      # strings: category, title, place, ...
        loc = next((s for s in strs if s.endswith(", United States")), "")
        parts = [p.strip() for p in loc.replace(", United States", "").split(",")]
        out.append({"id": lid, "title": title,
                    "industry": strs[0], "location": loc.replace(", United States", ""),
                    "state": _US_STATES.get(parts[-1].lower()) if parts else None,
                    "status": next((s for s in strs if s in ("Active", "Under Contract", "Pending", "Sold",
                                                              "Under LOI", "Coming Soon")), "Active"),
                    "price": _money(after("Asking Price") or ""), "revenue": _money(after("Revenue") or ""),
                    "cash_flow": _money(after("Cash Flow") or "")})
    return out


class SearidgeScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "searidgeadvisory", html: Optional[str] = None) -> List[Dict]:
        SearidgeScraper.last_displayed = None
        html = html if html is not None else _fetch(SEA_URL)
        cards = searidge_parse_cards(html)
        if not cards:
            raise RuntimeError("searidgeadvisory: no listing cards in the page template (layout changed?)")
        rows = []
        for c in cards:
            if c["status"] in ("Sold", "Coming Soon"):
                continue
            row = format_listing(f"{SEA_URL}?listingId={c['id']}", account, title=c["title"], price=c["price"],
                                 location=c["location"], state=c["state"], revenue=c["revenue"],
                                 cash_flow=c["cash_flow"], business_type=c["industry"], status="active")
            if c["status"] != "Active":
                row["broker_status_text"] = c["status"]
            rows.append(row)
        SearidgeScraper.last_displayed = {"count": len(rows), "source": "counted",
                                          "note": "Active / pending cards in the page's listing template (no printed count)"}
        print(f"[searidgeadvisory] {len(rows)} rows")
        return rows


# ----------------------------------------------------------------------------- taitassociates / naigllc
TAIT_BASE = "https://taitassociates.com"


def tait_available_links(html: str) -> List[Dict]:
    """The 'Available Businesses' submenu: one page per business (4 on 2026-12-12)."""
    soup = BeautifulSoup(html or "", "html.parser")
    out, seen = [], set()
    for a in soup.find_all("a", href=True):
        if re.fullmatch(r"/[A-Za-z0-9%\-\._]+-1", a["href"]) and a["href"] not in seen:
            seen.add(a["href"])
            out.append({"url": TAIT_BASE + a["href"], "label": _clean(a.get_text(" ", strip=True))})
    return out


def _well_formed(num: str) -> Optional[float]:
    return float(num.replace(",", "")) if re.fullmatch(r"\d{1,3}(?:,\d{3})+|\d+", num) else None


def tait_price(text: str) -> Optional[float]:
    """Asking price from the free text: 'Now Asking $280,000', 'Asking $ 3,400,000', 'Asking $ 300,000
    Just reduced from $ 599,000'; the 'Price reduced from $X to $Y' header is the fallback (one body line
    carries the typo '800,0000', rejected, never guessed)."""
    for rx in (r"Now\s+Asking\s*\$\s*([\d,]+)", r"Asking\s*(?:Price\s+Reduced\s+to\s*:?)?\s*\$\s*([\d,]+)",
               r"[Rr]educed\s+(?:from\s+\$\s*[\d,]+\s+)?to\s*:?\s*\$\s*([\d,]+)"):
        for m in re.finditer(rx, text):
            v = _well_formed(m.group(1))
            if v:
                return v
    return None


class TaitScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "taitassociates", pages: Optional[Dict[str, str]] = None) -> List[Dict]:
        TaitScraper.last_displayed = None
        home = (pages or {}).get("home") or _fetch(TAIT_BASE + "/", plain_ua=True)
        links = tait_available_links(home)
        if not links:
            raise RuntimeError("taitassociates: no Available Businesses links (layout changed?)")
        rows = []
        for l in links:
            html = (pages or {}).get(l["url"]) or _fetch(l["url"], plain_ua=True)
            if not pages:
                time.sleep(2)
            text = _clean(BeautifulSoup(html, "html.parser").get_text(" ", strip=True))
            rows.append(format_listing(l["url"], account, title=l["label"], price=tait_price(text),
                                       state="TX", status="active"))
        TaitScraper.last_displayed = {"count": len(links), "source": "counted",
                                      "note": "Available Businesses submenu entries (no printed count)"}
        print(f"[taitassociates] {len(rows)} rows")
        return rows


NAIG_BASE = "https://naigllc.com"


def naig_links(html: str) -> List[str]:
    soup = BeautifulSoup(html or "", "html.parser")
    out = []
    for a in soup.find_all("a", href=True):
        if re.match(r"https://naigllc\.com/midwest-[a-z0-9\-]+/?$", a["href"]) and a["href"] not in out:
            out.append(a["href"])
    return out


def naig_parse(html: str, url: str) -> Optional[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    h = soup.find("h1")
    title = _clean(h.get_text(" ", strip=True)) if h else ""
    text = _clean(soup.get_text(" ", strip=True))
    m = re.search(r"OFFERING\s*:\s*\$\s*([\d.,]+)\s*(mm|m|million)?", text, re.I)
    price = None
    if m:
        v = float(m.group(1).replace(",", ""))
        price = v * 1e6 if m.group(2) else v
    return {"url": url, "title": re.sub(r"\bRv\b", "RV", title.title()) if title.isupper() else title, "price": price} if title else None


class NaigScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "naigllc", pages: Optional[Dict[str, str]] = None) -> List[Dict]:
        NaigScraper.last_displayed = None
        home = (pages or {}).get("home") or _fetch(NAIG_BASE + "/")
        urls = naig_links(home)
        if not urls:
            raise RuntimeError("naigllc: no listing links on the home page (layout changed?)")
        rows = []
        for u in urls:
            html = (pages or {}).get(u) or _fetch(u)
            if not pages:
                time.sleep(2)
            d = naig_parse(html, u)
            if d:
                rows.append(format_listing(u, account, title=d["title"], price=d["price"], status="active"))
        NaigScraper.last_displayed = {"count": len(urls), "source": "counted",
                                      "note": "Listings menu entries (3 detail pages, no printed count)"}
        print(f"[naigllc] {len(rows)} rows")
        return rows


# ----------------------------------------------------------------------------- drebonline
DREB_API = ("https://script.google.com/macros/s/AKfycbws4888LyYSFdRsToxiTr_bs1PAP-2DY5hmjk49l8-Y1iGSnyGceedDVDA01acYg__9gQ"
            "/exec?api=listings")
DREB_CATS = {"liquor": "Liquor store", "gas": "Gas station", "hotel": "Hotel"}


def dreb_rows(data: Dict, account: str = "drebonline") -> List[Dict]:
    """The page (a hash-route SPA) hydrates itself from this Apps Script JSON feed ('masked public
    feed': title, area, price, status; no names or addresses). 6 'available' + 23 'sold' on 2026-12-12.
    The HTML also embeds a copy of the feed, stale (Nov 21)."""
    rows = []
    for x in data.get("listings") or []:
        st = (x.get("status") or "").lower()
        if st in ("sold", "hidden") or x.get("hidden") or not x.get("code") or not x.get("title"):
            continue
        row = format_listing(f"https://drebonline.com/#/detail/{x['code']}", account, title=_clean(x["title"]),
                             price=float(x["price"]) if x.get("price") else None, city=x.get("city"),
                             state="CO", business_type=DREB_CATS.get(x.get("cat"), x.get("cat")), status="active")
        if st not in ("available", "active"):
            row["broker_status_text"] = {"contract": "Under Contract"}.get(st, st.title())
        rows.append(row)
    return rows


class DrebScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "drebonline", data: Optional[Dict] = None) -> List[Dict]:
        DrebScraper.last_displayed = None
        data = data if data is not None else json.loads(_fetch(DREB_API))
        if not data.get("ok") or not data.get("listings"):
            raise RuntimeError("drebonline: JSON feed empty or not ok (endpoint changed?)")
        rows = dreb_rows(data, account)
        DrebScraper.last_displayed = {"count": len(rows), "source": "counted",
                                      "note": "non-sold, non-hidden entries of the page's own api=listings JSON feed"}
        print(f"[drebonline] {len(rows)} rows")
        return rows
