"""
therestaurantbrokers.com (The Restaurant Brokers, Phoenix AZ). J12, 2026-12-12.

SITE SHAPE (static, hand-edited HTML, one page, no detail links)
  https://www.therestaurantbrokers.com/listings.html
  <h2> section headings (Featured Listings, then one per city; <a name="City"> anchors) followed by <p> paragraphs
  that end "$<price>. #<id>". The same listing repeats under Featured and each city it is offered in -> dedupe by #id.
  A section with no stock says "nothing available at this time".
  Identity: url = listings.html#<id>; city = the city section(s) the id appears under ("Featured Listings" is not
  a city); an id offered under 2+ city sections (multi-location) -> city None. State AZ.

SCOPE (Jeff, Dec 12 17:14: restaurant spaces do NOT count)
  IN   operating businesses with a price.
  OUT  liquor-license-only cards (licenses rule), no-price cards (unfinished space), restaurant SPACES and
       ambiguous space cards (restaurant_space.classify_space: conversion only, convert the space, build-out cost,
       replacement cost, FF&E in place, second generation, turnkey space). Ambiguous = flagged, not indexed.
PRICE = the "$<price>" immediately before "#<id>" only; revenue / EBITDA figures in the text are never read.
COUNT = in-scope unique ids.

TLS: the site's certificate expired 2026-12-05. Fetch tries https first (verification stays ON); only on a
certificate error does it fall back to plain http://therestaurantbrokers.com/listings.html (public page, no
credentials). Nothing is disabled or bypassed.
"""
import html as _html
import os
import re
import time
from typing import Dict, List, Optional

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}
try:
    from restaurant_space import classify_space
except Exception:                                   # package-style import
    from scrapers.restaurant_space import classify_space

DOMAIN = "www.therestaurantbrokers.com"
PAGE_URL = "https://www.therestaurantbrokers.com/listings.html"
HTTP_FALLBACK = "http://therestaurantbrokers.com/listings.html"

_ANCHOR = re.compile(r'<a\s+name="([^"]+)"', re.I)
_PARA_END = re.compile(r"</p\s*>", re.I)
_ID_END = re.compile(r"#(\d{3,6})\s*$")
_PRICE = re.compile(r"\$\s*([\d,]+(?:\.\d+)?)\s*\.?\s*#\d{3,6}\s*$")
_LICENSE_ONLY = re.compile(r"\bliquor\s+licen[cs]e\b", re.I)
_OPERATING_WORDS = re.compile(r"\b(?:restaurant|bar|grill|diner|pizz\w+|cafe|brewery|gastropub)\b", re.I)

# (regex, label) in priority order, used to build a title from the paragraph.
_TYPES = [
    (r"gastropub and craft brewery|gastropub", "Gastropub and Craft Brewery"),
    (r"sports bar", "Sports Bar and Restaurant"),
    (r"bar and grill|bar & grill", "Bar and Grill"),
    (r"smokehouse", "Smokehouse Restaurant and Bar"),
    (r"sushi", "Asian and Sushi Restaurant"),
    (r"thai", "Thai Restaurant and Bar"),
    (r"italian", "Italian Restaurant"),
    (r"mediterranean", "Mediterranean Restaurant"),
    (r"mexican", "Mexican Restaurant"),
    (r"pizz", "Pizza Restaurant"),
    (r"burger", "Burger Restaurant"),
    (r"\bdeli\b", "Deli"),
    (r"diner|breakfast and lunch", "Diner / Breakfast and Lunch Restaurant"),
    (r"fast casual", "Fast Casual Restaurant"),
    (r"bar\b", "Restaurant and Bar"),
]


def _clean(s) -> str:
    return re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", s or "")).replace("\xa0", " ")).strip()


def _section_name(raw: str) -> str:
    n = _html.unescape(raw).replace("_", " ").strip()
    n = re.sub(r"\d+$", "", n).strip()
    return n


def parse_page(html: str) -> Dict:
    """-> {'cards': {id: card}, 'sections': [names]}  (cards deduped by id, first full text kept)."""
    html = html or ""
    cards: Dict[str, Dict] = {}
    pos = 0
    for m in _PARA_END.finditer(html):
        chunk = html[pos:m.end()]
        pos = m.end()
        start = chunk.lower().rfind("<p")
        para = chunk[start:] if start >= 0 else chunk
        text = _clean(para)
        im = _ID_END.search(text)
        if not im:
            continue
        cid = im.group(1)
        anchors = _ANCHOR.findall(html[:m.end()])
        sec = _section_name(anchors[-1]) if anchors else "Featured Listings"
        c = cards.setdefault(cid, {"id": cid, "text": text, "sections": []})
        if sec not in c["sections"]:
            c["sections"].append(sec)
        if len(text) > len(c["text"]):
            c["text"] = text
    sections = [_section_name(a) for a in _ANCHOR.findall(html)]
    return {"cards": cards, "sections": sections}


def price_of(text: str) -> Optional[float]:
    m = _PRICE.search(text or "")
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    return v or None


def city_of(card: Dict) -> Optional[str]:
    secs = [s for s in card["sections"] if not s.lower().startswith("featured")]
    if len(secs) != 1:
        return None                                   # multi-location (or only under Featured)
    sec = secs[0]
    if "&" in sec:                                    # "Goodyear & Litchfield": use the part the text names
        parts = [p.strip() for p in sec.split("&")]
        named = [p for p in parts if re.search(r"\b" + re.escape(p) + r"\b", card["text"], re.I)]
        if len(named) == 1:
            return named[0]
    return sec


def classify(card: Dict) -> Dict:
    """-> {'kind': 'active'|'out'|'flag', 'reason': str|None}"""
    text, price = card["text"], price_of(card["text"])
    if _LICENSE_ONLY.search(text[:120]) and not _OPERATING_WORDS.search(text.split(".")[0].replace("Liquor License", "")):
        return {"kind": "out", "reason": "liquor license only (licenses rule)"}
    verdict, reason = classify_space(text)
    if verdict == "space":
        return {"kind": "out", "reason": reason + " (restaurant space, Jeff rule Dec 12)"}
    if verdict == "ambiguous":
        return {"kind": "flag", "reason": reason}
    if price is None:
        return {"kind": "out", "reason": "no price (unfinished space / not an operating business)"}
    return {"kind": "active", "reason": None}


def title_of(card: Dict, city: Optional[str]) -> str:
    text = card["text"]
    first = re.split(r"(?<=[.!?])\s", text, maxsplit=1)[0]
    lead = re.match(r"^([^.]{8,70}?)\s+[-–—]\s+\S", text)         # "Freestanding Diner - An exceptional ..."
    if lead and not re.search(r"\d", lead.group(1)[:3]):
        label = lead.group(1).strip()
    else:
        label = next((lab for rx, lab in _TYPES if re.search(rx, text[:700], re.I)), "Restaurant")
    if re.search(r"established multi-unit [\w ]{0,40}business|restaurant chain|multi-location business", text, re.I):
        label = f"Multi-Unit {label}" if "Multi" not in label else label
    where = f" in {city}, AZ" if city else " in Arizona"
    return f"{label} for Sale{where}"


def to_row(card: Dict, title: str, account: str = "therestaurantbrokers") -> Dict:
    city = city_of(card)
    price = price_of(card["text"])
    row = format_listing(
        f"{PAGE_URL}#{card['id']}", account, title=title, price=price,
        city=city, state="AZ", location=f"{city}, AZ" if city else "Arizona",
        business_type="Restaurant / bar", description=card["text"][:500], status="active")
    row["financials_text"] = f"Listing #{card['id']} · Price: ${price:,.0f}" if price else f"Listing #{card['id']}"
    return row


class TheRestaurantBrokersScraper:
    """run_specialized entry: TheRestaurantBrokersScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def fetch(self) -> str:
        from curl_cffi import requests as curl_requests
        kw = {"impersonate": "chrome", "timeout": 60}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        try:
            r = curl_requests.get(PAGE_URL, **kw)
        except Exception as e:
            if "certificate" not in str(e).lower() and "ssl" not in str(e).lower():
                raise
            time.sleep(2.0)
            print(f"[therestaurantbrokers] https certificate error ({str(e)[:60]}); using plain http fallback")
            r = curl_requests.get(HTTP_FALLBACK, **kw)
        r.raise_for_status()
        return r.text

    def scrape(self, account: str = "therestaurantbrokers", html: Optional[str] = None) -> List[Dict]:
        TheRestaurantBrokersScraper.last_displayed = None
        html = html if html is not None else self.fetch()
        parsed = parse_page(html)
        cards = parsed["cards"]
        if not cards:
            raise RuntimeError("therestaurantbrokers: no '#id' paragraphs on listings.html (layout changed?)")
        rows, out, flagged, titles = [], [], [], set()
        for cid in sorted(cards):
            c = cards[cid]
            k = classify(c)
            if k["kind"] == "out":
                out.append((cid, k["reason"]))
                continue
            if k["kind"] == "flag":
                flagged.append((cid, k["reason"]))
                continue
            title = title_of(c, city_of(c))
            if title in titles:
                title = f"{title} (#{cid})"
            titles.add(title)
            rows.append(to_row(c, title, account))
        TheRestaurantBrokersScraper.last_stats = {
            "unique_ids": len(cards), "in_scope": len(rows), "out_of_scope": out, "flagged_ambiguous": flagged}
        TheRestaurantBrokersScraper.last_displayed = {
            "count": len(rows), "source": "counted",
            "note": (f"unique '#id' paragraphs on listings.html (no printed total): {len(cards)} ids, "
                     f"{len(out)} out (license / space / no price), {len(flagged)} ambiguous flagged")}
        print(f"[therestaurantbrokers] {len(rows)} rows; {TheRestaurantBrokersScraper.last_stats}")
        return rows
