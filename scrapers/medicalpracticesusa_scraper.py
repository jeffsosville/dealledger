"""
medicalpracticesusa.com (Medical Practices USA / Medical Practice Brokers LLC), Q1-A4.

SITE SHAPE (one hand-edited Elementor-style page, no per-listing links)
  https://medicalpracticesusa.com/practice-listings/index.html
  "Current Listings" -> h2 "ACQUISITION OPPORTUNITIES" -> the for-sale cards: an h3 title,
  an h3 location, then text widgets (price lines, prose). Then a bare "SOLD LISTINGS" text
  widget; EVERYTHING after it is sold, whether or not the card carries its own "SOLD!"
  label (17 of 23 sold cards carry none). Cards are NOT one-container-each (the first two
  for-sale cards share a container), so a CSS card selector cannot split them: V6 read the
  sold archive as 20 active listings and missed the 3 real ones.

COUNT = cards between the "Acquisition Opportunities" heading and the "SOLD LISTINGS" divider
(3 on 2026-12-11). Identity = <index_url>#dl-<slug(title)>-<slug(state)> (no link, no ref).
Price: "Asking Price: $x" / "Listed at $x" only; a card with no figure keeps price None.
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

DOMAIN = "medicalpracticesusa.com"
INDEX_URL = "https://medicalpracticesusa.com/practice-listings/index.html"

_STATES = {"alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
           "colorado": "CO", "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA",
           "hawaii": "HI", "idaho": "ID", "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS",
           "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD", "massachusetts": "MA",
           "michigan": "MI", "minnesota": "MN", "mississippi": "MS", "missouri": "MO", "montana": "MT",
           "nebraska": "NE", "nevada": "NV", "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM",
           "new york": "NY", "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK",
           "oregon": "OR", "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
           "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT",
           "virginia": "VA", "washington": "WA", "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY"}

_SOLD_DIVIDER = re.compile(r"^\s*SOLD\s+LISTINGS\s*$", re.I)
_START = re.compile(r"^\s*ACQUISITION\s+OPPORTUNITIES\s*$", re.I)
_MONEY = r"\$\s*([\d,]+(?:\.\d+)?)"


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _num(m) -> Optional[float]:
    return float(m.group(1).replace(",", "")) if m else None


def state_of(location: str) -> Optional[str]:
    loc = _clean(location)
    m = re.search(r",\s*([A-Z]{2})\b\s*$", loc)
    if m:
        return m.group(1)
    for name, ab in _STATES.items():
        if re.search(r"\b" + name + r"\b", loc, re.I):
            return ab
    return None


def slug(*parts) -> str:
    return re.sub(r"[^a-z0-9]+", "-", "-".join(p for p in parts if p).lower()).strip("-")[:100].strip("-")


def parse_page(html: str) -> Dict:
    """-> {"for_sale": [card...], "sold_blocks": int, "saw_divider": bool}. A card = a title
    heading + a location heading + the text widgets up to the next title heading, all between
    the ACQUISITION OPPORTUNITIES heading and the bare SOLD LISTINGS divider."""
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style"]):
        t.decompose()
    order = {id(e): n for n, e in enumerate(soup.find_all(True))}
    start = soup.find(["h1", "h2", "h3"], string=_START)
    div_node = soup.find(string=_SOLD_DIVIDER)
    div_pos = order[id(div_node.parent)] if div_node is not None else None
    start_pos = order[id(start)] if start is not None else None
    cards, cur, sold_blocks = [], None, 0
    if start_pos is None:
        return {"for_sale": [], "sold_blocks": 0, "saw_divider": div_pos is not None}
    for el in soup.select("h2.mpx-heading-title, h3.mpx-heading-title, .mpx-widget-text-editor"):
        pos = order[id(el)]
        if pos <= start_pos:
            continue
        text = _clean(el.get_text(" ", strip=True))
        if div_pos is not None and pos > div_pos:
            if "mpx-widget-text-editor" in (el.get("class") or []):
                sold_blocks += 1
            continue
        if el.name in ("h2", "h3"):
            if cur is not None and cur["location"] is None:
                cur["location"] = text            # the h3 right after the title
            else:
                cur = {"title": text, "location": None, "text": []}
                cards.append(cur)
        elif cur is not None:
            cur["text"].append(text)
    return {"for_sale": cards, "sold_blocks": sold_blocks, "saw_divider": div_pos is not None}


def build_card(c: Dict) -> Dict:
    body = " ".join(c["text"])
    price = (_num(re.search(r"(?:asking\s+price|listed\s+(?:at|for)|offered\s+at(?:\s+only)?)\s*:?\s*" + _MONEY,
                            body, re.I)))
    cash_flow = _num(re.search(r"cash\s*flow\s*:?\s*" + _MONEY, body, re.I))
    revenue = _num(re.search(r"gross\s+revenue\s*:?\s*" + _MONEY, body, re.I))
    ref = re.search(r"LISTING\s*#\s*(\d{5,9})", body, re.I)
    return {"title": c["title"], "location": c["location"], "state": state_of(c["location"] or ""),
            "price": price, "cash_flow": cash_flow, "revenue": revenue,
            "ref": ref.group(1) if ref else None, "description": body}


def to_row(card: Dict, account: str = "medicalpracticesusa") -> Dict:
    ident = card["ref"] or slug(card["title"], card["state"])
    url = f"{INDEX_URL}#dl-{ident}"
    row = format_listing(
        url, account, title=card["title"], price=card["price"], location=card["location"],
        state=card["state"], description=card["description"], business_type="Medical practice",
        revenue=card["revenue"], cash_flow=card["cash_flow"], status="active")
    return row


class MedicalPracticesUsaScraper:
    """run_specialized entry: MedicalPracticesUsaScraper().scrape(account)."""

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

    def scrape(self, account: str = "medicalpracticesusa", html: Optional[str] = None) -> List[Dict]:
        MedicalPracticesUsaScraper.last_displayed = None
        html = html if html is not None else self.fetch(INDEX_URL)
        page = parse_page(html)
        rows = [to_row(build_card(c), account) for c in page["for_sale"]]
        # a page that shows no for-sale cards AND no sold divider is a layout change, not "0 for sale"
        if not rows and not page["saw_divider"]:
            raise RuntimeError("medicalpracticesusa: no for-sale cards and no SOLD LISTINGS divider (layout changed?)")
        MedicalPracticesUsaScraper.last_stats = {"for_sale": len(rows), "sold_blocks": page["sold_blocks"]}
        MedicalPracticesUsaScraper.last_displayed = {
            "count": len(rows), "source": "counted",
            "note": "cards between the ACQUISITION OPPORTUNITIES heading and the SOLD LISTINGS divider; "
                    f"{page['sold_blocks']} sold-section text blocks not counted"}
        print(f"[medicalpracticesusa] {len(rows)} for-sale rows; {MedicalPracticesUsaScraper.last_stats}")
        return rows
