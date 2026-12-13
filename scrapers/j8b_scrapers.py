"""
J8-B scrapers (2026-12-12): known brokers whose V6 crawl returned 0 rows (NO_PATTERN) because the listings are
text blocks, JSON-in-attribute cards, a JS app or category pages. One small class per broker; each returns
run_specialized rows and sets `last_displayed` (the broker's own for-sale count, counted from the page).

corbettbusinessgroup.com  Next.js grid (JS-rendered): a[href^=/listings/] cards with h3 + status badge; price on
                          the detail page ("Listing Price"). Scope: licenses, condos/real estate, For Lease type,
                          closed businesses, restaurant SPACES (restaurant_space tagger + "convert a ... space")
                          and asset-only fragments are not indexed (reasons kept in last_stats['out']).
practiceop.com            One page, state headings + city paragraphs ("N. Minocqua. ... Asking $X").
libertyexchange.com       22 category pages repeat 9 cards (h5.busDet + <b>labels</b>); /listings/<slug>/ detail.
sellmyroutes.com          One page, ACTIVE / UNDER CONTRACT route cards (no detail pages; inquiry link not stored).
macorassociates.com       listings.php table, row onclick view_listing&id=N; a liquor license alone is out.
ajvconsultinggroup.com    Wix list "City, ST - SOLD / NEW / bare" (Rita's resales); no prices.
exitconsultinggroup.com   WordPress/Vue: cards JSON in the :acf="..." attribute (status For Sale / Sold).
alexandercovington.com    Squarespace text blocks: <strong> title, description, "Asking Price:" list; digital out.
acuityma.com              "For Sale" teasers (title + Asking Price); "Buy Side Client" requests are not listings.
mwbusinessadvisors.com    Wix cards: FOR SALE / SOLD, title, price, region; "COMING SOON" placeholder is not a listing.
orlovcompany.com          ASP.NET DataList cards: title, Asking Price (or "Sold"), Type, City, County.
mibusinessadvisors.com    div.listings-block / h2 (3 teasers, titled "For Sale by Owner" - flagged for Jeff).
Identity: the broker's own detail URL when it has one; otherwise <page>#dl-<slug of title/place> (never a price).
"""
import html as _html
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

try:
    from restaurant_space import classify_space
except Exception:
    from scrapers.restaurant_space import classify_space

PAUSE = 2.0
_STATES = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA", "colorado": "CO",
    "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
    "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
    "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
    "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY", "north carolina": "NC",
    "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
    "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN", "texas": "TX",
    "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY",
}
_ABBR = set(_STATES.values())


def _clean(s) -> str:
    return re.sub(r"\s+", " ", _html.unescape(s or "").replace("\xa0", " ")).strip()


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")[:90]


def money(text: Optional[str]) -> Optional[float]:
    """First dollar figure: $2.9 million, $1.69M, $995,000, $250K. None if none (>= 1,000)."""
    m = re.search(r"\$\s*(\d[\d,]*(?:\.\d+)?)\s*(million|mm|m|k|thousand)?\b", text or "", re.I)
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    unit = (m.group(2) or "").lower()
    v *= {"million": 1e6, "mm": 1e6, "m": 1e6, "k": 1e3, "thousand": 1e3}.get(unit, 1)
    return v if v >= 1000 else None


def state_of(text: str) -> Optional[str]:
    t = _clean(text)
    m = re.search(r",\s*([A-Z]{2})\b", t)
    if m and m.group(1) in _ABBR:
        return m.group(1)
    for name, ab in _STATES.items():
        if re.search(r"\b" + name + r"\b", t, re.I):
            return ab
    return None


def fetch(url: str, retries: int = 1) -> str:
    from curl_cffi import requests as curl_requests
    kw = {"impersonate": "chrome", "timeout": 60}
    if os.environ.get("PROXY_URL"):
        kw["proxy"] = os.environ["PROXY_URL"]
    r = curl_requests.get(url, **kw)
    r.raise_for_status()
    t = r.text
    if re.search(r"just a moment\.\.\.|cf-chl-|g-recaptcha-response.*challenge|attention required", t[:3000], re.I):
        raise RuntimeError(f"challenge page at {url} - flag for manual check, not retried")
    return t


def _soup(html: str) -> BeautifulSoup:
    s = BeautifulSoup(html or "", "html.parser")
    for t in s(["script", "style", "noscript"]):
        t.decompose()
    return s


def _lines(html: str) -> List[str]:
    s = _soup(html)
    return [x for x in (_clean(l) for l in s.get_text("\n").split("\n")) if x]


class _Base:
    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None
    account = ""

    @classmethod
    def _finish(cls, rows: List[Dict], note: str, out: Optional[list] = None, **stats):
        n = sum(1 for r in rows if r["status"] == "active")
        cls.last_displayed = {"count": n, "source": "counted", "note": note}
        cls.last_stats = {"for_sale": n, "rows": len(rows), "out": out or [], **stats}
        print(f"[{cls.account}] {len(rows)} rows, {n} for sale; out={len(out or [])}")
        return rows

    @staticmethod
    def _row(url, account, title, status="active", label=None, **kw):
        row = format_listing(url, account, title=title, status=status, **kw)
        row["broker_status_text"] = label
        return row


# --------------------------------------------------------------------------- corbett
CORBETT = "https://corbettbusinessgroup.com"


def _astro(v):
    """Unwrap Astro island serialization: [0, scalar|object] / [1, [items]]."""
    if isinstance(v, list) and len(v) == 2 and v[0] == 0:
        return _astro(v[1])
    if isinstance(v, list) and len(v) == 2 and v[0] == 1:
        return [_astro(z) for z in v[1]]
    if isinstance(v, dict):
        return {k: _astro(z) for k, z in v.items()}
    return v


def parse_corbett_index(html: str) -> List[Dict]:
    """allListings prop of the ListingsContainer astro-island in the static HTML (no browser needed)."""
    for m in re.finditer(r'<astro-island[^>]*\sprops="([^"]*allListings[^"]*)"', html or ""):
        try:
            d = _astro(json.loads(_html.unescape(m.group(1))))
        except Exception:
            continue
        if isinstance(d.get("allListings"), list):
            return [x for x in d["allListings"] if isinstance(x, dict) and x.get("slug")]
    return []


_CORBETT_STATUS = {"sold": "Sold", "off_market": "Off Market", "new_listing": "New Listing",
                   "price_reduced": "Price Reduced", "active": "Available"}


def corbett_view(x: Dict) -> Dict:
    """Prop record -> the fields corbett_scope / the row builder read."""
    teaser = _clean(BeautifulSoup(x.get("content") or "", "html.parser").get_text(" "))
    extras = " ".join(_clean(str(x.get(k) or "")) for k in ("listing_price_extra", "sales_extra", "cash_flow_extra"))
    typ = (x.get("type") or "").replace("_", " ")
    body = f"{teaser} {extras} Type {typ}"
    return {"body": body, "price": x.get("listing_price") or None, "sales": x.get("sales") or None,
            "cash_flow": x.get("cash_flow") or None, "type": typ,
            "state": x.get("state") or "", "location": x.get("location") or x.get("city") or None,
            "teaser": teaser}


def corbett_scope(title: str, badge: Optional[str], d: Dict) -> Optional[str]:
    """None = in scope, else the reason it is not indexed."""
    body, typ = d["body"], (d.get("type") or "")
    if re.search(r"\blicenses?\b", title, re.I) or re.search(r"\blicense\b", typ, re.I):
        return "license only (licenses rule)"
    if re.search(r"\bcondo\b|\bbuilding only\b", title, re.I):
        return "commercial condo / real estate, not a business"
    if re.search(r"\bfor lease\b", typ, re.I):
        return "Type = For Lease (lease space)"
    if re.search(r"currently closed", body, re.I):
        return "business currently closed (space)"
    if re.search(r"brand is not included", body, re.I) and re.search(r"assets of the business", body, re.I):
        return "asset-only sale, brand not included (space)"
    if re.search(r"\bconvert\s+a\b.{0,60}\bspace\b", body, re.I):
        return "ambiguous: 'convert a ... restaurant space' wording - flagged, not indexed"
    verdict, why = classify_space(body)
    if verdict != "operating":
        return f"restaurant space ({verdict}): {why}"
    return None


class CorbettScraper(_Base):
    account = "corbettbusinessgroup"

    def scrape(self, account="corbettbusinessgroup", index_html=None) -> List[Dict]:
        items = parse_corbett_index(index_html if index_html is not None else fetch(CORBETT + "/listings"))
        if not items:
            raise RuntimeError("corbett: no allListings astro-island prop (layout changed?)")
        rows, out, seen = [], [], set()
        for x in items:
            url = f"{CORBETT}/listings/{x['slug']}"
            if url in seen:
                continue
            seen.add(url)
            title = _clean(x.get("title"))
            status = (x.get("status") or "").lower()
            label = _CORBETT_STATUS.get(status, status.title() or None)
            if status == "sold":
                rows.append(self._row(url, account, title, status="sold", label="Sold"))
                continue
            if status == "off_market":
                out.append((title, "Off Market label (leaves observation)"))
                continue
            d = corbett_view(x)
            why = corbett_scope(title, label, d)
            if why:
                out.append((title, why))
                continue
            raw = d["state"].strip()
            st = raw.upper() if raw.upper() in _ABBR else (_STATES.get(raw.lower()) or state_of(d["body"][:600]))
            rows.append(self._row(url, account, title, label=label, price=d["price"], revenue=d["sales"],
                                  cash_flow=d["cash_flow"], state=st, location=d["location"],
                                  description=d["teaser"], business_type=d["type"]))
        return self._finish(rows, "for-sale listings in the page's allListings prop after dropping Sold / Off Market "
                                  "and out-of-scope (licenses, condo, lease, closed, restaurant spaces)", out)


# --------------------------------------------------------------------------- practiceop
PRACTICEOP = "https://www.practiceop.com/practicesforsale.html"
_HEAD = re.compile(r"^(" + "|".join(n.title() for n in _STATES) + r")(?:\s*\((\d+)\s+opportunit(?:y|ies)\))?$")


def parse_practiceop(html: str) -> List[Dict]:
    lines = _lines(html)
    start = next((i for i, l in enumerate(lines) if _HEAD.match(l)), None)
    if start is None:
        return []
    end = next((i for i in range(start, len(lines)) if lines[i].startswith(("Reduce To", "Files"))), len(lines))
    deals, state, cur = [], None, None
    for l in lines[start:end]:
        m = _HEAD.match(l)
        if m:
            state, cur = m.group(1), None
            continue
        nm = re.match(r"^(\d+)\.\s+(.*)$", l)
        if nm:
            cur = {"state_name": state, "text": nm.group(2)}
            deals.append(cur)
        elif cur is None:
            cur = {"state_name": state, "text": l}
            deals.append(cur)
        else:
            cur["text"] += " " + l
    for d in deals:
        city = re.match(r"^([A-Z][A-Za-z/ .'-]+?)\.\s", d["text"] + " ")
        d["city"] = _clean(city.group(1)) if city else None
        ask = re.search(r"Asking\s+(\$[\d,]+)", d["text"])
        d["price"] = money(ask.group(1)) if ask else None
        rev = re.search(r"(\$[\d,]+)\s+revenues?\b", d["text"], re.I) or re.search(r"Gross\s+(\$[\d,]+)", d["text"])
        d["revenue"] = money(rev.group(1)) if rev else None
    return deals


class PracticeOpScraper(_Base):
    account = "practiceop"

    def scrape(self, account="practiceop", html=None) -> List[Dict]:
        deals = parse_practiceop(html if html is not None else fetch(PRACTICEOP))
        if not deals:
            raise RuntimeError("practiceop: no state-headed practices (layout changed?)")
        rows = []
        for d in deals:
            title = f"Chiropractic practice for sale - {d['city'] or 'n/a'}, {d['state_name']}"
            url = f"{PRACTICEOP}#dl-{_slug(d['state_name'] + ' ' + (d['city'] or ''))}"
            rows.append(self._row(url, account, title, price=d["price"], revenue=d["revenue"],
                                  state=_STATES[d["state_name"].lower()], city=d["city"],
                                  location=f"{d['city'] or ''}, {d['state_name']}".strip(", "),
                                  description=d["text"], business_type="Chiropractic practice"))
        return self._finish(rows, "state-headed practice paragraphs on Practices for Sale (no sold/pending badges)")


# --------------------------------------------------------------------------- libertyexchange
LIBERTY = "https://libertyexchange.com"


def parse_liberty_category(html: str) -> List[Dict]:
    s = _soup(html)
    out = []
    for h in s.select("h5.busDet"):
        card = {"title": _clean(h.get_text()), "link": None}
        for sib in h.find_next_siblings():
            if sib.name == "hr":
                break
            if sib.name == "h5":
                break
            a = sib if sib.name == "a" else sib.find("a", href=re.compile(r"^/listings/"))
            if a and a.get("href", "").startswith("/listings/"):
                card["link"] = a["href"]
                continue
            for b in sib.find_all("b"):
                lab = _clean(b.get_text()).rstrip(":").strip()
                val = b.next_sibling
                v = _clean(val if isinstance(val, str) else "")
                v = v.lstrip(": ").strip()
                if lab and lab not in card:
                    card[lab] = v
            if sib.name == "p" and "desc" not in card:
                card["desc"] = _clean(sib.get_text())
        if card["link"]:
            out.append(card)
    return out


def liberty_agent(v: Optional[str]) -> Optional[str]:
    """Card's 'Business Listing Broker' -> agent name: phone dropped; inverted caps ('tOM gIVEN') fixed. Spelling kept as printed."""
    if not v:
        return None
    name = re.split(r"[,\s]*\(?\d{3}\)?[\s.-]*\d", v, maxsplit=1)[0].strip(" ,")
    if name and not name.isupper() and name[0].islower():
        name = name.swapcase()
    return name or None


class LibertyScraper(_Base):
    account = "libertyexchange"

    def scrape(self, account="libertyexchange", pages: Optional[Dict[str, str]] = None) -> List[Dict]:
        if pages is None:
            idx = _soup(fetch(LIBERTY + "/businesses-for-sale/"))
            cats = sorted({a["href"] for a in idx.select('a[href^="/businesses-for-sale/"]')
                           if a["href"].rstrip("/") != "/businesses-for-sale"})
            cats = sorted({c.rstrip("/") + "/" for c in cats})
            pages = {}
            for c in cats:
                time.sleep(PAUSE)
                pages[c] = fetch(LIBERTY + c)
        cards = {}
        for c, h in pages.items():
            for card in parse_liberty_category(h):
                cur = cards.setdefault(card["link"], card)
                cur.setdefault("cats", []).append(c)
        if not cards:
            raise RuntimeError("libertyexchange: no cards on any category page")
        rows, out = [], []
        for link, c in cards.items():
            title = c["title"]
            if re.search(r"real estate for sale|commercial real estate", title, re.I) and not c.get("Gross Sales Most Recent Year Available"):
                out.append((title, "real estate listing"))
                continue
            price = money(c.get("Listed Price"))
            gross = money(c.get("Gross Sales Most Recent Year Available"))
            de = money(c.get("Discretionary Earnings (DE) Most Recent Year"))
            st = _STATES.get((c.get("State") or "").lower())
            rows.append(self._row(LIBERTY + link, account, title, price=price, revenue=gross, cash_flow=de,
                                  state=st, city=c.get("City") or None,
                                  location=f"{c.get('City') or ''}, {c.get('State') or ''}".strip(", "),
                                  description=c.get("desc")))
            rows[-1]["bbs_listing_id"] = None
            rows[-1]["broker_ref"] = c.get("CODE")
            rows[-1]["contact_name"] = liberty_agent(c.get("Business Listing Broker"))
        return self._finish(rows, "distinct /listings/ cards across the category pages (the same card repeats "
                                  "under several categories; counted once)", out, categories=len(pages))


# --------------------------------------------------------------------------- sellmyroutes
SMR = "https://sellmyroutes.com/active-listings/"


def parse_sellmyroutes(html: str) -> List[Dict]:
    lines = _lines(html)
    out, i = [], 0
    while i < len(lines):
        l = lines[i]
        if l in ("ACTIVE", "UNDER CONTRACT"):
            card = {"status": l, "lines": []}
            j = i + 1
            while j < len(lines) and lines[j] not in ("ACTIVE", "UNDER CONTRACT") and not lines[j].startswith(
                    ("Under Contract", "Looking for a Specific", "Request CIM")):
                card["lines"].append(lines[j])
                j += 1
            out.append(card)
            i = j
        else:
            i += 1
    for c in out:
        ls = c["lines"]

        def after(label):
            for k, x in enumerate(ls):
                if x == label and k + 1 < len(ls):
                    return ls[k + 1]
        c["revenue"], c["sde"] = money(after("Revenue")), money(after("SDE"))
        c["price"] = money(after("Asking Price") or after("Price"))
        c["title"] = ls[0] if ls else ""
        c["location"] = next((x for x in ls[1:4] if re.search(r",\s*[A-Z]{2}$", x)), None)
        c["state_name"] = after("Location")
        c["blurb"] = next((x for x in ls if len(x) > 80), "")
    return out


class SellMyRoutesScraper(_Base):
    account = "sellmyroutes"

    def scrape(self, account="sellmyroutes", html=None) -> List[Dict]:
        cards = parse_sellmyroutes(html if html is not None else fetch(SMR))
        if not cards:
            raise RuntimeError("sellmyroutes: no ACTIVE / UNDER CONTRACT cards")
        rows = []
        for c in cards:
            ls = c["lines"]
            place = c["location"] or c["state_name"] or ""
            if not c["location"] and len(ls) > 1 and re.search(r"[A-Z][a-z]+,\s*[A-Z]{2}\b", ls[1]):
                place = ls[1]
            # under-contract cards print the town on the title line ("FedEx P&D Routes Harrisburg, PA")
            ttl = c["title"]
            m = re.search(r"\s+([A-Z][A-Za-z .]+,\s*[A-Z]{2})$", ttl)
            if m:
                place, ttl = place or m.group(1), ttl[:m.start()]
            if not place and len(ls) > 1 and ls[1].lower() in _STATES:
                place = ls[1]
            title = f"{ttl} - {place}".strip(" -")
            label = "Under Contract" if c["status"] == "UNDER CONTRACT" else "Active"
            url = f"{SMR}#dl-{_slug(ttl + ' ' + (place or ''))}"
            st = state_of(place) or _STATES.get((c["state_name"] or "").lower())
            rows.append(self._row(url, account, title, label=label, price=c["price"], revenue=c["revenue"],
                                  cash_flow=c["sde"], state=st, location=place or None, description=c["blurb"]))
        return self._finish(rows, "ACTIVE + UNDER CONTRACT cards on Active Listings (under contract stays active)")


# --------------------------------------------------------------------------- macor
MACOR = "https://macorassociates.com/listings.php"


def parse_macor(html: str) -> List[Dict]:
    s = BeautifulSoup(html or "", "html.parser")
    out = []
    for tr in s.select("tr"):
        tds = tr.select("td.listings_line_1, td.listings_line_2, td[id^=row_]")
        if len(tds) < 3:
            continue
        m = re.search(r"id=(\d+)", tds[0].get("onclick", ""))
        if not m:
            continue
        if any(o["id"] == m.group(1) for o in out):
            continue
        out.append({"id": m.group(1), "title": _clean(tds[0].get_text()), "location": _clean(tds[1].get_text()),
                    "price": money(_clean(tds[2].get_text()).replace(" ", ""))})
    return out


class MacorScraper(_Base):
    account = "macorassociates"

    def scrape(self, account="macorassociates", html=None) -> List[Dict]:
        items = parse_macor(html if html is not None else fetch(MACOR))
        if not items:
            raise RuntimeError("macor: no listing rows")
        rows, out = [], []
        for d in items:
            if re.search(r"liquor license", d["title"], re.I) and not re.search(r"bar|restaurant|store", d["title"].replace("liquor license", ""), re.I):
                out.append((d["title"], "license only (licenses rule)"))
                continue
            url = f"{MACOR}?action=view_listing&id={d['id']}"
            rows.append(self._row(url, account, d["title"], price=d["price"], state="AZ" if "AZ" in d["location"] or not d["location"] else state_of(d["location"]),
                                  location=d["location"] or "Arizona"))
        return self._finish(rows, "rows of the broker's 'Page 1 of 1' table, license-only rows out", out)


# --------------------------------------------------------------------------- ajv
AJV = "https://www.ajvconsultinggroup.com/for-sale"


def parse_ajv(html: str) -> List[Dict]:
    lines = _lines(html)
    try:
        a = next(i for i, l in enumerate(lines) if l.startswith("Stores for Sale"))
    except StopIteration:
        return []
    out, state = [], None
    for l in lines[a + 1:]:
        if l.endswith(":") and l[:-1].title() in {n.title() for n in _STATES}:
            state = l[:-1]
            continue
        m = re.match(r"^([A-Z][A-Za-z .'-]+?),\s*([A-Z]{2})(?:\s*-\s*(SOLD|NEW))?\s*$", l)
        if m and state:
            if not any(o["city"] == m.group(1).strip() and o["st"] == m.group(2) for o in out):
                out.append({"city": m.group(1).strip(), "st": m.group(2), "label": m.group(3), "state_name": state})
        elif not m and out and len(l) > 40:
            break
    return out


class AjvScraper(_Base):
    account = "ajvconsultinggroup"

    def scrape(self, account="ajvconsultinggroup", html=None) -> List[Dict]:
        items = parse_ajv(html if html is not None else fetch(AJV))
        if not items:
            raise RuntimeError("ajv: no 'City, ST' store lines")
        rows = []
        for d in items:
            title = f"Rita's Italian Ice resale - {d['city']}, {d['st']}"
            url = f"{AJV}#dl-{_slug(d['city'] + ' ' + d['st'])}"
            sold = d["label"] == "SOLD"
            rows.append(self._row(url, account, title, status="sold" if sold else "active", label=d["label"],
                                  state=d["st"], city=d["city"], location=f"{d['city']}, {d['st']}",
                                  business_type="Rita's Italian Ice franchise resale"))
        return self._finish(rows, "store lines on the For Sale page without a SOLD tag (NEW counts)")


# --------------------------------------------------------------------------- exit consulting
EXIT = "https://exitconsultinggroup.com/listings/"


def parse_exit_cards(html: str) -> List[Dict]:
    cards = []
    for m in re.finditer(r':acf="([^"]*)"', html or ""):
        try:
            d = json.loads(_html.unescape(m.group(1)))
        except Exception:
            continue
        if isinstance(d, dict) and isinstance(d.get("cards"), list):
            cards += [c for c in d["cards"] if isinstance(c, dict) and c.get("permalink")]
    seen, out = set(), []
    for c in cards:
        if c["permalink"] not in seen:
            seen.add(c["permalink"])
            out.append(c)
    return out


class ExitConsultingScraper(_Base):
    account = "exitconsultinggroup"

    def scrape(self, account="exitconsultinggroup", html=None) -> List[Dict]:
        cards = parse_exit_cards(html if html is not None else fetch(EXIT))
        if not cards:
            raise RuntimeError("exitconsulting: no :acf cards payload (layout changed?)")
        rows = []
        for c in cards:
            title = _clean(c.get("headline"))
            status = (c.get("status") or "").strip()
            sold = status.lower() == "sold" or title.upper().startswith("SOLD")
            title = re.sub(r"^SOLD:\s*", "", title)
            cats = c.get("category") or []
            rows.append(self._row(c["permalink"], account, title, status="sold" if sold else "active",
                                  label=status or None, description=_clean(BeautifulSoup(c.get("content") or "", "html.parser").get_text()),
                                  business_type=", ".join(cats) or None))
        return self._finish(rows, "cards with status 'For Sale' in the archive payload (all four archive pages carry "
                                  "the same payload; Sold cards not counted)")


# --------------------------------------------------------------------------- alexander covington
ALEX = "https://www.alexandercovington.com/active-listings"
_DIGITAL = re.compile(r"internet technology|website and app|\bsaas\b|\bapp\b.*\bwebsite\b", re.I)


def parse_alex(html: str) -> List[Dict]:
    s = _soup(html)
    out = []
    for st in s.select("p > strong"):
        p = st.parent
        if _clean(p.get_text()) != _clean(st.get_text()):
            continue
        desc = p.find_next_sibling("p")
        ul = (desc or p).find_next_sibling("ul")
        if not ul:
            continue
        items = [_clean(li.get_text()) for li in ul.find_all("li")]
        ask = next((i for i in items if i.lower().startswith("asking price")), None)
        if not ask:
            continue
        out.append({"title": _clean(st.get_text()), "desc": _clean(desc.get_text()) if desc else "",
                    "price": money(ask), "items": items})
    return out


class AlexanderCovingtonScraper(_Base):
    account = "alexandercovington"

    def scrape(self, account="alexandercovington", html=None) -> List[Dict]:
        items = parse_alex(html if html is not None else fetch(ALEX))
        if not items:
            raise RuntimeError("alexandercovington: no title + Asking Price blocks")
        rows, out = [], []
        for d in items:
            if _DIGITAL.search(d["title"] + " " + d["desc"][:200]):
                out.append((d["title"], "digital-only (website/app) - out of scope"))
                continue
            rev = next((money(i) for i in d["items"] if i.lower().startswith("revenue")), None)
            eb = next((money(i) for i in d["items"] if i.lower().startswith("ebitda")), None)
            st = state_of(d["title"]) or (state_of(d["desc"]) if d["desc"] else None)
            st = {"AL": "AL"}.get(st, st)
            if not st and re.search(r"gulf coast", d["title"] + d["desc"], re.I):
                st = None
            url = f"{ALEX}#dl-{_slug(d['title'])}"
            rows.append(self._row(url, account, d["title"], price=d["price"], revenue=rev, cash_flow=eb,
                                  state=st, description=d["desc"]))
        return self._finish(rows, "priced teasers on Active Listings, digital-only teaser out", out)


# --------------------------------------------------------------------------- acuity
ACUITY = "https://acuityma.com/business-for-sale/"


def parse_acuity(html: str) -> List[Dict]:
    lines = _lines(html)
    out = []
    for i, l in enumerate(lines):
        if l == "For Sale" and i + 2 < len(lines) and lines[i + 2].lower().startswith("asking price"):
            blk = []
            for x in lines[i + 3:i + 8]:
                if x == "For Sale" or x.startswith(("Contact us", "Buy Side")):
                    break
                blk.append(x)
            out.append({"title": lines[i + 1], "price": money(lines[i + 2]),
                        "revenue": next((money(x) for x in blk if "revenue" in x.lower()), None),
                        "sde": next((money(x) for x in blk if "sde" in x.lower()), None),
                        "desc": next((x for x in blk if len(x) > 80), "")})
    return out


class AcuityScraper(_Base):
    account = "acuityma"

    def scrape(self, account="acuityma", html=None) -> List[Dict]:
        items = parse_acuity(html if html is not None else fetch(ACUITY))
        if not items:
            raise RuntimeError("acuity: no 'For Sale' teasers")
        rows = []
        for d in items:
            url = f"{ACUITY}#dl-{_slug(d['title'])}"
            rows.append(self._row(url, account, d["title"], price=d["price"], revenue=d["revenue"],
                                  cash_flow=d["sde"], state="IN" if re.search(r"indiana", d["desc"], re.I) else None,
                                  description=d["desc"]))
        return self._finish(rows, "'For Sale' teasers under Businesses for Sale; Buy Side Client requests are not listings")


# --------------------------------------------------------------------------- mw business advisors
MW = "https://www.mwbusinessadvisors.com/businesses-for-sale-1"


def parse_mw(html: str) -> List[Dict]:
    lines = _lines(html)
    out = []
    i = 0
    while i < len(lines):
        if lines[i] in ("FOR SALE", "SOLD"):
            status, j, title = lines[i], i + 1, []
            while j < len(lines) and not lines[j].startswith("$") and len(title) < 4:
                title.append(lines[j])
                j += 1
            if j < len(lines) and lines[j].startswith("$") and title:
                loc = lines[j + 1] if j + 1 < len(lines) else ""
                out.append({"status": status, "title": _clean(" ".join(title)), "price": money(lines[j]),
                            "price_text": lines[j], "location": loc})
                i = j + 2
                continue
        i += 1
    return out


class MwScraper(_Base):
    account = "mwbusinessadvisors"

    def scrape(self, account="mwbusinessadvisors", html=None) -> List[Dict]:
        items = parse_mw(html if html is not None else fetch(MW))
        if not items:
            raise RuntimeError("mwbusinessadvisors: no FOR SALE / SOLD cards")
        rows = []
        for d in items:
            sold = d["status"] == "SOLD"
            url = f"{MW}#dl-{_slug(d['title'])}"
            rows.append(self._row(url, account, d["title"], status="sold" if sold else "active",
                                  label=d["status"].title(), price=None if sold else d["price"], state="MI",
                                  location=d["location"] + ", Michigan", price_text=d["price_text"]))
        return self._finish(rows, "FOR SALE cards (SOLD cards and the COMING SOON placeholder not counted)")


# --------------------------------------------------------------------------- orlov
ORLOV = "https://www.orlovcompany.com/Business-Listings.aspx"


def parse_orlov(html: str) -> List[Dict]:
    lines = _lines(html)
    out = []
    for i, l in enumerate(lines):
        if l.startswith("Asking Price") and i >= 1:
            val = lines[i + 1] if not l.replace("Asking Price:", "").strip() else l.replace("Asking Price:", "").strip()
            blk = lines[i + 1:i + 9]

            def after(lab):
                for k, x in enumerate(blk):
                    if x.startswith(lab):
                        rest = x[len(lab):].strip()
                        return rest or (blk[k + 1] if k + 1 < len(blk) else None)
            out.append({"title": lines[i - 1], "ask": val, "type": after("Type:"), "city": after("City:"),
                        "county": after("County:")})
    return out


class OrlovScraper(_Base):
    account = "orlovcompany"

    def scrape(self, account="orlovcompany", html=None) -> List[Dict]:
        items = parse_orlov(html if html is not None else fetch(ORLOV))
        if not items:
            raise RuntimeError("orlov: no 'Asking Price' cards")
        rows = []
        for d in items:
            sold = bool(re.match(r"sold", d["ask"], re.I))
            title = f"{d['title']} - {d['city']}, MA" if d["city"] else d["title"]
            url = f"{ORLOV}#dl-{_slug((d['city'] or '') + ' ' + d['title'])}"
            rows.append(self._row(url, account, title, status="sold" if sold else "active",
                                  label=d["ask"] if sold else None, price=None if sold else money(d["ask"]),
                                  state="MA", city=d["city"], location=f"{d['city']}, {d['county']} County, MA",
                                  business_type=d["type"]))
        return self._finish(rows, "cards whose Asking Price is a figure (cards printing Sold not counted)")


# --------------------------------------------------------------------------- mibusinessadvisors
MIBA = "https://mibusinessadvisors.com/current-listings/"


def parse_miba(html: str) -> List[Dict]:
    s = _soup(html)
    out = []
    for blk in s.select("div.listings-block"):
        h = blk.find("h2")
        if not h:
            continue
        txt = _clean(blk.get_text(" "))
        out.append({"title": _clean(h.get_text()), "text": txt})
    return out


class MibaScraper(_Base):
    account = "mibusinessadvisors"

    def scrape(self, account="mibusinessadvisors", html=None) -> List[Dict]:
        items = parse_miba(html if html is not None else fetch(MIBA))
        if not items:
            raise RuntimeError("mibusinessadvisors: no div.listings-block cards")
        rows = []
        for d in items:
            title = re.sub(r"\s*-\s*For Sale by Owner\s*$", "", d["title"], flags=re.I)
            rev = re.search(r"revenue[^.$]{0,60}?(\$[\d,.]+\s*(?:million)?|just under (\d+) million)", d["text"], re.I)
            rows.append(self._row(f"{MIBA}#dl-{_slug(title)}", account, title, state="MI", label="For Sale by Owner",
                                  description=d["text"][:500]))
        return self._finish(rows, "div.listings-block teasers on Current Listings (broker prints no price; titled "
                                  "'For Sale by Owner' - open question for Jeff)")
