"""
sanbornandcompany.com (Sanborn & Company, Denver restaurant/bar broker; alias
restaurantsbarsforsale.com). J7, 2026-12-11.

SITE SHAPE (WordPress, server-rendered)
  https://www.sanbornandcompany.com/?s=&search-type=listings&paged=N  (23 pages, 10 cards each).
  Active cards come first, then Sold/Leased cards ("SOLD - ..." / "LEASED - ...", Status: Sold/Leased).
  Each card is <article class="type-listing"> with h3.entry-title a (the broker's own detail page) and
  div.listing-attributes li rows: Location, Reference Number, Property Type, Price, Status.

WHY A SCRAPER: V6 took prices from the teaser text (Iconic 2,600,000 = gross sales; Great Urban
120,000 = household income; LoHi 6,245.05) and its For Lease filter dropped priced turnkey
businesses typed "Restaurant, Bar, For Lease" (20152, 20140). The card's own "Price:" is the price.

SCOPE (Jeff rule 1/2, chat J7)
  IN   Status Active, a business for sale; "For Lease" in the type is IN when the card has a price
       (the price is for the business: Naz rule).
  OUT  "Real Estate for Sale" in the type (building, e.g. 20151 Uptown $2,095,000);
       "For Lease" with no price (lease-only space, e.g. 20155 3570 E Colfax).
  Sold/Leased cards: status 'sold' with the label verbatim; the runner registers this broker with
  sold_updates_only, so they only update rows we already hold (no backfill of old sold inventory).

RESTAURANT SPACES (Jeff rule, 2026-12-12 17:14: "no spaces")
  Second-generation / conversion / turnkey restaurant SPACES sold for FF&E + lease are not businesses
  for sale. Each priced Active card's own detail page is read (one fetch per Active card):
    IN    operating evidence: "Annual Gross Sales: $..." or "Seller's Discretionary Earnings" in the
          financials, or operating copy ("current menu", "serving the community", "years in business").
    FLAG  no operating evidence, but the copy calls it a known/popular/successful restaurant: not
          indexed, listed in last_stats['flagged'] for Jeff (when ambiguous, flag, don't index).
    OUT   everything else (copy sells the space: "any concept", "build-out", "turnkey" etc.).
  2026-12-12: IN 10140, 20148, 20153 (gross sales stated), 20140 (current menu); FLAG 20157; OUT 20154, 20156,
  20152, 20149.

COUNT = in-scope Active cards across the pages read (4 on 2026-12-12; 9 on 2026-12-11 before the spaces rule). Pages are read until a page
has no Active card (active cards are listed first).
Identity = the card's detail URL (same URLs the V6 rows use, so ids are reused).
"""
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

DOMAIN = "www.sanbornandcompany.com"
PAGE_URL = "https://www.sanbornandcompany.com/?s=&search-type=listings&paged={page}"
MAX_PAGES = 30
PAUSE = 3.0


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def money(text: Optional[str]) -> Optional[float]:
    m = re.search(r"(\d[\d,]*(?:\.\d+)?)", text or "")
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    return v or None


def parse_page(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    cards = []
    for a in soup.select("article.type-listing"):
        link = a.select_one("h3.entry-title a, h2.entry-title a")
        if not link or not link.get("href"):
            continue
        attrs = {}
        for li in a.select(".listing-attributes li"):
            k = li.find("strong")
            if not k:
                continue
            key = _clean(k.get_text()).rstrip(":").strip().lower()
            attrs[key] = _clean(li.get_text(" ", strip=True)[len(_clean(k.get_text())):])
        cards.append({
            "url": link["href"].strip(),
            "title": _clean(link.get_text(" ", strip=True)),
            "ref": attrs.get("reference number"),
            "type": attrs.get("property type") or "",
            "status": attrs.get("status") or "",
            "price": money(attrs.get("price")),
            "location": attrs.get("location"),
            "teaser": _clean((a.select_one(".entry") or a).get_text(" ", strip=True))[:600],
        })
    return cards


def classify(card: Dict) -> Dict:
    """-> {'kind': 'active'|'sold'|'out', 'reason': str|None}"""
    st = card["status"].lower()
    typ = card["type"].lower()
    if st != "active":
        return {"kind": "sold", "reason": None}
    if "real estate for sale" in typ:
        return {"kind": "out", "reason": "real estate for sale (building)"}
    if "for lease" in typ and not card["price"]:
        return {"kind": "out", "reason": "for lease, no price (lease-only space)"}
    return {"kind": "active", "reason": None}


_OPERATING = re.compile(
    r"annual gross sales\s*:?\s*\$?\s*\d|seller'?s discretionary earnings|\bSDE\b\s*\)?\s*:?\s*\$?\d"
    r"|current menu|serving the community|years in business|in business (?:for|since)", re.I)
_KNOWN_RESTAURANT = re.compile(
    r"\b(?:known|popular|successful|favorite)\s+(?:[\w&,'-]+\s+){0,3}?(?:restaurant|spot|pub|bar|cafe|eatery)\b", re.I)


def detail_text(html: str) -> str:
    soup = BeautifulSoup(html or "", "html.parser")
    main = soup.select_one(".entry-content") or soup.select_one("article") or soup
    return _clean(main.get_text(" ", strip=True))


def classify_detail(text: str) -> Dict:
    """Restaurant-space rule on the card's own detail page -> {'kind': 'active'|'flag'|'out', 'reason'}."""
    if not text:
        return {"kind": "flag", "reason": "detail page not read: no operating evidence"}
    if _OPERATING.search(text):
        return {"kind": "active", "reason": None}
    if _KNOWN_RESTAURANT.search(text):
        return {"kind": "flag", "reason": "no sales/operating figures; copy calls it a known restaurant (Jeff to decide)"}
    return {"kind": "out", "reason": "restaurant space, no operating business (Jeff Dec 12)"}


def _state(location: Optional[str]) -> str:
    return "WY" if location and "wyoming" in location.lower() else "CO"


def strip_label(title: str) -> str:
    return re.sub(r"^(SOLD|LEASED)\s*[–—-]\s*", "", title, flags=re.I).strip()


def to_row(card: Dict, kind: str, account: str = "sanborn") -> Dict:
    sold = kind == "sold"
    row = format_listing(
        card["url"], account, title=strip_label(card["title"]),
        price=None if sold else card["price"],
        state=_state(card["location"]), location=card["location"],
        business_type=card["type"] or None, description=card["teaser"] or None,
        status="sold" if sold else "active")
    row["broker_status_text"] = card["status"] or None
    row["location_raw"] = card["location"]
    row["financials_text"] = " · ".join(x for x in [
        f"Reference Number: {card['ref']}" if card["ref"] else None,
        f"Property Type: {card['type']}" if card["type"] else None,
        f"Price: ${card['price']:,.0f}" if card["price"] else None] if x)
    return row


class SanbornScraper:
    """run_specialized entry: SanbornScraper().scrape(account)."""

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

    def scrape(self, account: str = "sanborn", pages: Optional[List[str]] = None,
               details: Optional[Dict[str, str]] = None) -> List[Dict]:
        """pages / details (url -> html) are for tests; None = fetch live."""
        SanbornScraper.last_displayed = None
        rows, seen, out, flagged, n_active, n_sold, read = [], set(), [], [], 0, 0, 0
        for p in range(1, MAX_PAGES + 1):
            if pages is not None:
                if p > len(pages):
                    break
                html = pages[p - 1]
            else:
                if p > 1:
                    time.sleep(PAUSE)
                html = self.fetch(PAGE_URL.format(page=p))
            cards = parse_page(html)
            read += 1
            if not cards:
                if p == 1:
                    raise RuntimeError("sanborn: no listing cards on page 1 (layout changed?)")
                break
            any_active = False
            for c in cards:
                if c["url"] in seen:
                    continue
                seen.add(c["url"])
                k = classify(c)
                if c["status"].lower() == "active":
                    any_active = True
                if k["kind"] == "out":
                    out.append((c["ref"], c["title"][:60], k["reason"]))
                    continue
                if k["kind"] == "active":
                    if details is not None:
                        html_d = details.get(c["url"], "")
                    else:
                        time.sleep(PAUSE)
                        try:
                            html_d = self.fetch(c["url"])
                        except Exception as e:          # no evidence -> flag, never index
                            print(f"[sanborn] detail {c['ref']} failed: {e}")
                            html_d = ""
                    d = classify_detail(detail_text(html_d))
                    if d["kind"] == "out":
                        out.append((c["ref"], c["title"][:60], d["reason"]))
                        continue
                    if d["kind"] == "flag":
                        flagged.append((c["ref"], c["title"][:60], d["reason"]))
                        continue
                if k["kind"] == "active":
                    n_active += 1
                else:
                    n_sold += 1
                rows.append(to_row(c, k["kind"], account))
            if not any_active:
                break
        SanbornScraper.last_stats = {"pages_read": read, "active": n_active, "sold_cards": n_sold,
                                     "out_of_scope": out, "flagged": flagged}
        SanbornScraper.last_displayed = {
            "count": n_active, "source": "counted",
            "note": (f"in-scope Active cards over {read} page(s) (no printed total); "
                     f"{len(out)} Active out of scope (real estate / lease-only / restaurant space), "
                     f"{len(flagged)} flagged (no operating evidence); sold/leased cards not counted")}
        print(f"[sanborn] {len(rows)} rows; {SanbornScraper.last_stats}")
        return rows
