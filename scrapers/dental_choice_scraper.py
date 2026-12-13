"""
dental_choice_scraper.py — choicetransitions.com (Choice Transitions / National
Practice Transitions, dental practices; job Q1-A2 2026-12-11).

SITE SHAPE
  Index   /dental-practices-for-sale?page=N, 15 cards per page; footer reads
          "15 of 58 results" (includes Off-Market cards). The generic V6
          reader took "115" from "1" + "15 of ..." text; this scraper reads
          "of N results" only.
  Card    Practice ID (NY2038), state badge, type badge (Traditional / DSO /
          Hybrid), Status, Gross Revenue ("Confidential" = withheld), Operatories,
          County, Practice Type, /dental-practices-for-sale/<number> link.
  Detail  /dental-practices-for-sale/<number>: the ASKING PRICE is the big
          price under the Practice ID (span.text-3xl). The description often
          quotes other figures ("Generating $356k") and is never a price
          source. Detail also has "Listing Status" and the description.

PRICE: asking_price = the detail page's headline price only. Card Gross Revenue
-> revenue + revenue_label (a range stays revenue_low/high; "Confidential" ->
nothing). No price_policy: this broker does publish prices.
STATUS: stored verbatim in broker_status_text (Available, Price Reduced,
Practice Updated, Re-Listed, Sale Pending, Under Contract = active; Sold ->
sold; Off-Market -> inactive = leaves observation). COUNT = for-sale cards; the footer "of N results" includes Off-Market cards
(58 = 57 for sale + 1 Off-Market on 2026-12-11).
A crawl is 4 index pages + one detail page per card at 4 s.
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

DOMAIN = "choicetransitions.com"
BASE = "https://choicetransitions.com"
INDEX_URL = BASE + "/dental-practices-for-sale"
MAX_PAGES = 12
MIN_GAP = 4.0

_MONEY = re.compile(r"\$\s*([\d,]+(?:\.\d+)?)\s*([KkMm])?\b")
_STATES = {"Alabama": "AL", "Alaska": "AK", "Arizona": "AZ", "Arkansas": "AR", "California": "CA",
           "Colorado": "CO", "Connecticut": "CT", "Delaware": "DE", "Florida": "FL", "Georgia": "GA",
           "Hawaii": "HI", "Idaho": "ID", "Illinois": "IL", "Indiana": "IN", "Iowa": "IA", "Kansas": "KS",
           "Kentucky": "KY", "Louisiana": "LA", "Maine": "ME", "Maryland": "MD", "Massachusetts": "MA",
           "Michigan": "MI", "Minnesota": "MN", "Mississippi": "MS", "Missouri": "MO", "Montana": "MT",
           "Nebraska": "NE", "Nevada": "NV", "New Hampshire": "NH", "New Jersey": "NJ", "New Mexico": "NM",
           "New York": "NY", "North Carolina": "NC", "North Dakota": "ND", "Ohio": "OH", "Oklahoma": "OK",
           "Oregon": "OR", "Pennsylvania": "PA", "Rhode Island": "RI", "South Carolina": "SC",
           "South Dakota": "SD", "Tennessee": "TN", "Texas": "TX", "Utah": "UT", "Vermont": "VT",
           "Virginia": "VA", "Washington": "WA", "West Virginia": "WV", "Wisconsin": "WI",
           "Wyoming": "WY", "District of Columbia": "DC"}

_STATES_LC = {k.lower(): k for k in _STATES}

# Listing Status values that are NOT an active for-sale listing.
_SOLD = re.compile(r"\bsold\b", re.I)
_OFF = re.compile(r"off[\s-]*market", re.I)


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def parse_money(text: str) -> Dict:
    """'$280,000' / '$1.2M' -> {point}; 'a - b' -> {low, high}; else {}."""
    vals = []
    for num, unit in _MONEY.findall(text or ""):
        v = float(num.replace(",", ""))
        if unit:
            v *= 1e6 if unit.lower() == "m" else 1e3
        vals.append(v)
    if len(vals) >= 2 and re.search(r"[-–—]|\bto\b", text):
        return {"low": min(vals), "high": max(vals)}
    if len(vals) == 1 and vals[0] > 0:
        return {"point": vals[0]}
    return {}


def total_stated(html: str) -> Optional[int]:
    m = re.search(r"of\s+([\d,]+)\s+results", re.sub(r"<[^>]+>", " ", html or ""), re.I)
    return int(m.group(1).replace(",", "")) if m else None


def parse_cards(html: str) -> List[Dict]:
    """One dict per Practice ID card on an index page."""
    soup = BeautifulSoup(html or "", "html.parser")
    cards = []
    for a in soup.select('a[href*="/dental-practices-for-sale/"]'):
        m = re.search(r"/dental-practices-for-sale/(\d+)/?$", a.get("href", ""))
        if not m:
            continue
        # the card is the nearest ancestor holding the Practice ID label
        node = a
        for _ in range(8):
            node = node.parent
            if node is None or "Practice ID" in node.get_text(" "):
                break
        if node is None:
            continue
        num = m.group(1)
        if any(c["number"] == num for c in cards):
            continue
        idspan = None
        for sp in node.select("span"):
            t = _clean(sp.get_text())
            if re.fullmatch(r"[A-Z]{2}\d+", t):
                idspan = t
                break
        fields = {}
        for dt in node.select("dt"):
            dd = dt.find_next_sibling("dd")
            if dd:
                fields[_clean(dt.get_text())] = _clean(dd.get_text())
        badges = [_clean(x.get_text()) for x in node.select("div.rounded-full, span.rounded-full")]
        state_name = next((_STATES_LC[b.lower()] for b in badges if b.lower() in _STATES_LC), None)
        kind = next((b for b in badges if b and b.lower() not in _STATES_LC), None)
        cards.append({"number": num, "practice_id": idspan, "state_name": state_name,
                      "type_badge": kind, "fields": fields,
                      "url": f"{BASE}/dental-practices-for-sale/{num}"})
    return cards


def parse_detail(html: str) -> Dict:
    """price (the headline figure only), listing status, description, state."""
    soup = BeautifulSoup(html or "", "html.parser")
    price_text = None
    for sp in soup.select("span.text-3xl"):
        t = _clean(sp.get_text())
        if t.startswith("$"):
            price_text = t
            break
    desc = None
    h = soup.find(lambda t: t.name in ("h2", "h3") and "Property Description" in t.get_text())
    if h and h.find_next("div"):
        desc = _clean(h.find_next("div").get_text(" "))
    status = None
    for node in soup.find_all(string=re.compile(r"^\s*Listing Status\s*$")):
        nxt = node.find_next(string=re.compile(r"\S"))
        if nxt:
            status = _clean(nxt)
            break
    # Agent (Jeff 2026-12-11: agent -> contact_name): the first name after "Contact Listing Representative".
    contact = None
    for node in soup.find_all(string=re.compile(r"^\s*Contact Listing Representative\s*$")):
        nxt = node.find_next(string=re.compile(r"\S"))
        if nxt and 2 < len(_clean(nxt)) <= 80 and not re.search(r"\d|@", nxt):
            contact = _clean(nxt)
        break
    h1 = soup.find("h1")
    return {"contact_name": contact, "price_text": price_text,
            "price": parse_money(price_text or "").get("point"),
            "status_text": status, "description": desc,
            "heading": _clean(h1.get_text()) if h1 else None}


def classify_status(text: Optional[str]) -> str:
    t = text or ""
    if _SOLD.search(t):
        return "sold"
    if _OFF.search(t):
        return "inactive"
    return "active"


def build_title(card: Dict) -> str:
    """'General Dental Practice - Bronx County, NY (NY2038)' built from fields."""
    f = card["fields"]
    kind = f.get("Practice Type") or ""
    head = f"{kind} Dental Practice" if kind and "dental" not in kind.lower() else (kind or "Dental Practice")
    place = []
    if f.get("County") and f["County"].lower() != "n/a":
        place.append(f"{f['County']} County")
    st = _STATES.get(card.get("state_name") or "")
    if st:
        place.append(st)
    title = f"{head} - {', '.join(place)}" if place else head
    if card.get("practice_id"):
        title += f" ({card['practice_id']})"
    return title


def to_row(card: Dict, det: Optional[Dict], account: str = "choicetransitions") -> Dict:
    f = card["fields"]
    det = det or {}
    status_text = det.get("status_text") or f.get("Status")
    status = classify_status(status_text)
    rev_text = f.get("Gross Revenue", "")
    money = parse_money(rev_text)
    rev_label = "Gross Revenue" if money else None
    st = _STATES.get(card.get("state_name") or "")
    parts = []
    if card.get("practice_id"):
        parts.append(f"Practice ID: {card['practice_id']}")
    if card.get("type_badge"):
        parts.append(f"Type: {card['type_badge']}")
    if f.get("Practice Type"):
        parts.append(f"Practice Type: {f['Practice Type']}")
    if money:
        parts.append(f"Gross Revenue: {rev_text}")
    if f.get("Operatories"):
        parts.append(f"Operatories: {f['Operatories']}")
    if det.get("price_text"):
        parts.append(f"Asking price: {det['price_text']}")
    row = format_listing(
        card["url"], account, title=build_title(card), price=det.get("price"),
        price_text=det.get("price_text"), state=st,
        location=", ".join(x for x in [f.get("County"), card.get("state_name")] if x) or None,
        description=det.get("description"), business_type=f.get("Practice Type"),
        revenue=money.get("point"), status=status)
    row.update({
        "revenue": money.get("point"),
        "revenue_label": rev_label,
        "revenue_low": money.get("low"),
        "revenue_high": money.get("high"),
        "financials_text": " · ".join(parts),
        "broker_status_text": _clean(status_text) if status_text else None,
        "contact_name": det.get("contact_name"),
    })
    return row


class DentalChoiceScraper:
    """run_specialized entry: DentalChoiceScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None

    def __init__(self):
        self._last = 0.0

    def _proxies(self):
        p = os.environ.get("PROXY_URL")
        if not p and os.environ.get("PROXY_HOST"):
            p = f"http://{os.environ.get('PROXY_USER', '')}:{os.environ.get('PROXY_PASS', '')}@{os.environ['PROXY_HOST']}"
        return {"http": p, "https": p} if p else None

    def fetch(self, url: str) -> str:
        from curl_cffi import requests as cr
        err = None
        for attempt in (1, 2):
            gap = time.time() - self._last
            if gap < MIN_GAP:
                time.sleep(MIN_GAP - gap)
            self._last = time.time()
            try:
                r = cr.get(url, impersonate="chrome", timeout=45, proxies=self._proxies())
                if r.status_code == 200:
                    return r.text
                err = f"HTTP {r.status_code}"
            except Exception as e:
                err = type(e).__name__
            time.sleep(3)
        raise RuntimeError(f"{err} for {url}")

    def scrape(self, account: str = "choicetransitions") -> List[Dict]:
        DentalChoiceScraper.last_displayed = None
        cards, stated = [], None
        for n in range(1, MAX_PAGES + 1):
            url = INDEX_URL if n == 1 else f"{INDEX_URL}?page={n}"
            try:
                html = self.fetch(url)
            except RuntimeError:
                if n == 1:
                    raise
                break
            if n == 1:
                stated = total_stated(html)
            page = [c for c in parse_cards(html) if all(c["number"] != x["number"] for x in cards)]
            if not page:
                break
            cards += page
        rows = []
        for c in cards:
            det = None
            try:
                det = parse_detail(self.fetch(c["url"]))
            except RuntimeError as e:
                print(f"[choicetransitions] detail failed {c['url']}: {e}")
            rows.append(to_row(c, det, account))
        active = [r for r in rows if r["status"] == "active"]
        off = len(rows) - len(active)
        DentalChoiceScraper.last_displayed = {
            "count": len(active), "source": "counted",
            "note": (f"for-sale cards (Available / Price Reduced / Sale Pending / ...); index footer says "
                     f"'of {stated} results', which includes {off} Off-Market/Sold card(s) (not the count)")}
        print(f"[choicetransitions] {len(active)} active of {len(rows)} cards, stated {stated}")
        return rows
