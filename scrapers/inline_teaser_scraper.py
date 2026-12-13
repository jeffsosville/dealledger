"""
Inline-teaser brokers (J3, 2026-12-12): sites that print every listing as a priced teaser on ONE page,
with no per-listing detail page. V6's generic path found the cards but every URL equalled the bare
homepage, so the SITE-PAGE gate (is_site_page: bare homepage) dropped all of them -> SITE_PAGE_GATE_REJECT.

  abileneacquisitions.com  Elementor sections after <section id="bizlisting">: <h4> title, then
      "ASKING PRICE - $x  Location - y". 3 listings (a 4th "Business Listings" block repeats them as a
      summary list; ignored). Count = 3.
  nextstep-capital.com     Webflow homepage "Routes for Sale": cards "<type> / Available / <city, ST> /
      [n Routes] / Total|Gross Revenue / Listing Price / Cashflow". Cards under "Routes Sold" are
      skipped; "Coming Soon!" is a placeholder (no card). Count = 6 Available cards.

  isellrestaurantsandbars.com  Wix /listings: blocks separated by "____" lines; a block is title lines + a
      description + [SOLD] or [NON-DISCLOSURE AGREEMENT][CONFIDENTIAL BUSINESS REVIEW -> /<slug>]. The
      detail pages are empty NDA shells, so the block text (read in DOM order, ending at its own button) is
      the data. SOLD blocks (no link) are not emitted. Count = blocks with a review button (8).

Identity = <page>?listing=<slug>: a query string, because the SQL is_site_page gate rejects a bare homepage
URL even with a #fragment (checked live via rpc is_site_page). Stable; no marketplace URL stored.
"""
import os
import re
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def money(text: str) -> Optional[float]:
    m = re.search(r"\$?\s*(\d[\d,]*(?:\.\d+)?)", text or "")
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return None


def _fetch(url: str) -> str:
    from curl_cffi import requests as curl_requests
    kw = {"impersonate": "chrome", "timeout": 60}
    if os.environ.get("PROXY_URL"):
        kw["proxy"] = os.environ["PROXY_URL"]
    r = curl_requests.get(url, **kw)
    r.raise_for_status()
    return r.text


# ---------------------------------------------------------------- abilene
ABILENE_URL = "https://abileneacquisitions.com/"


def parse_abilene(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    head = soup.find(id="bizlisting")
    cards = []
    if not head:
        return cards
    for sec in head.find_next_siblings("section"):
        h = sec.find(["h4", "h3", "h2"])
        if not h:
            continue
        text = _clean(sec.get_text(" ", strip=True))
        if len(re.findall(r"asking\s+price", text, re.I)) != 1:
            continue          # the repeated summary list holds several
        m = re.search(r"ASKING\s+PRICE\s*[-:]*\s*(\$?\s*[\d,]+)", text, re.I)
        if not m:
            # the summary block ("Business Listings Explore ...") has no heading+price pair
            continue
        title = _clean(h.get_text(" ", strip=True))
        loc = re.search(r"Location\s*[-:]*\s*(.+?)(?:\s{2,}|\s(?=[A-Z][a-z]+ [a-z]+ [a-z]+ )|$)", text)
        desc = next((_clean(p.get_text(" ", strip=True)) for p in sec.find_all("p")
                     if len(_clean(p.get_text())) > 40 and "contact" not in p.get_text().lower()[:30]), "")
        cards.append({"title": title, "price": money(m.group(1)),
                      "location": _clean(loc.group(1)) if loc else "", "desc": desc})
    return cards


def rows_abilene(cards: List[Dict], account: str) -> List[Dict]:
    rows, seen = [], set()
    for c in cards:
        sl = _slug(c["title"])
        if not sl or sl in seen:
            continue
        seen.add(sl)
        rows.append(format_listing(f"{ABILENE_URL}?listing={sl}", account, title=c["title"], price=c["price"],
                                   state="TX", description=c["desc"] or None, status="active"))
    return rows


# ---------------------------------------------------------------- nextstep
NEXTSTEP_URL = "https://nextstep-capital.com/"


def parse_nextstep(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style"]):
        t.decompose()
    lines = [_clean(x) for x in soup.get_text("\n", strip=True).split("\n") if _clean(x)]
    try:
        start = lines.index("Routes for Sale")
    except ValueError:
        return []
    end = next((i for i in range(start, len(lines)) if re.match(r"routes sold", lines[i], re.I)), len(lines))
    seg = lines[start + 1:end]
    # card = from a status line ("Available") back one title line, until "Learn More"
    cards, i = [], 0
    while i < len(seg):
        if seg[i].lower() == "available" and i > 0:
            title = seg[i - 1]
            j = i + 1
            body = []
            while j < len(seg) and not re.match(r"learn more|find more", seg[j], re.I):
                body.append(seg[j])
                j += 1
            blob = " | ".join(body)
            loc = body[0] if body else ""
            price = None
            m = re.search(r"Listing Price:\s*(\$?[\d,]+)", blob)
            if m:
                price = money(m.group(1))
            rev = re.search(r"(?:Total|Gross) Revenue:\s*(\$?[\d,]+)", blob)
            cf = re.search(r"Cash ?flow:\s*\|?\s*(\$?[\d,]+)", blob, re.I)
            nroutes = re.search(r"(\d+)\s+(?:FedEx P/D )?Routes", blob)
            cards.append({"title": title, "location": loc, "price": price,
                          "revenue": money(rev.group(1)) if rev else None,
                          "cash_flow": money(cf.group(1)) if cf else None,
                          "routes": int(nroutes.group(1)) if nroutes else None})
            i = j
        i += 1
    return cards


def rows_nextstep(cards: List[Dict], account: str) -> List[Dict]:
    rows, seen = [], set()
    for c in cards:
        sl = _slug(f"{c['title']} {c['location']}")
        if sl in seen:
            continue
        seen.add(sl)
        st = re.search(r"[,\s]\s*([A-Z]{2})\s*$", c["location"])
        title = f"{c['title']} - {c['location']}" + (f" ({c['routes']} routes)" if c["routes"] else "")
        rows.append(format_listing(f"{NEXTSTEP_URL}?listing={sl}", account, title=title, price=c["price"],
                                   revenue=c["revenue"], cash_flow=c["cash_flow"],
                                   state=st.group(1) if st else None, status="active"))
    return rows


# ---------------------------------------------------------------- isell
ISELL_URL = "https://www.isellrestaurantsandbars.com/listings"
_ISELL_STATES = {"alabama": "AL", "mississippi": "MS", "louisiana": "LA", "florida": "FL"}


def parse_isell(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style"]):
        t.decompose()
    from bs4 import NavigableString, Comment
    cards, block = [], []
    for node in soup.descendants:
        if isinstance(node, NavigableString) and not isinstance(node, Comment):
            t = _clean(str(node)).strip("\u200b ")
            if not t or len(t) < 2:
                continue
            if re.fullmatch(r"_{5,}", t):
                block = []
                continue
            if t.upper() in ("NON-DISCLOSURE AGREEMENT", "SOLD"):
                continue
            if t.upper() == "CONFIDENTIAL BUSINESS REVIEW":
                a = node.find_parent("a", href=True)
                if a:
                    href = a["href"]
                    if re.search(r"/(copy-of-|contact|about)", href):
                        block = []
                        continue
                    title_lines = [x for x in block if len(x) <= 70 and not x.endswith(".")]
                    desc = " ".join(x for x in block if len(x) > 70)
                    cards.append({"url": href, "title": _clean(" ".join(title_lines)) or None,
                                  "desc": desc})
                block = []
                continue
            if t.upper() in ("JOIN OUR MAILING LIST",):
                break
            block.append(t)
    return cards


def rows_isell(cards: List[Dict], account: str) -> List[Dict]:
    rows, seen = [], set()
    for c in cards:
        if c["url"] in seen:
            continue
        seen.add(c["url"])
        slug = c["url"].rstrip("/").rsplit("/", 1)[-1].replace("-", " ").title()
        title = c["title"] or slug
        st = next((v for k, v in _ISELL_STATES.items() if k in (c["title"] or "").lower()), None)
        rows.append(format_listing(c["url"], account, title=title, price=None, state=st,
                                   description=c["desc"] or None, business_type="Restaurant / bar",
                                   status="active"))
    return rows


class InlineTeaserScraper:
    """run_specialized entries: InlineTeaserScraper().scrape("abilene"|"nextstep", account)."""
    last_displayed: Dict[str, Dict] = {}

    def scrape(self, which: str, account: str, html: Optional[str] = None) -> List[Dict]:
        url, parse, mk = {"abilene": (ABILENE_URL, parse_abilene, rows_abilene),
                          "nextstep": (NEXTSTEP_URL, parse_nextstep, rows_nextstep),
                          "isell": (ISELL_URL, parse_isell, rows_isell)}[which]
        html = html if html is not None else _fetch(url)
        cards = parse(html)
        if not cards:
            raise RuntimeError(f"{which}: no teaser cards found (layout changed?)")
        rows = mk(cards, account)
        InlineTeaserScraper.last_displayed[which] = {
            "count": len(cards), "source": "counted", "note": "priced for-sale teasers on the page"}
        print(f"[{which}] {len(rows)} rows")
        return rows
