"""
J8d4 (2026-12-12): five small broker-own-roster readers (Dot pass 3 part D, larger firms).

thearchcorporation.com  Single-page "Listings & Solds" grid (div.listing-card): ACTIVE / PENDING / SOLD pill,
  price in .listing-price when printed, NDA teasers with no detail pages. Identity = <page>#<title slug>.
  The Pending "Indoor Playroom & Learning Center" (turnkey FF&E + buildout, operating status unclear) is a
  possible space and is held out (flag, not indexed). SOLD cards (incl. a mixed-use building) are dropped.
pageolson.com  /business-listings/ "Featured Business Listings": one text block, two paragraphs (teasers,
  no price, no links). Identity = <page>#<slug of the teaser's first clause>.
thriveacquisition.com  Homepage cards are JS-rendered; every deal is a public page under /seller-questions/
  in page-sitemap.xml with a "List Price $X" line. Sitemap-seeded; only pages that print "List Price".
bluestonebusinessgroup.com  The firm's own site carries no listings; its roster is the Blue Stone-branded
  table at buyabusinesstoday.com/businesses-for-sale/ (same Boise address). Rows: Industry / State / City /
  Price; "***SOLD***" cells are dropped; "Learn More" goes to NDA profile pages and is never fetched.
  Identity = <roster>#<zoho image id>.
calbridgerealty.com  (broker_sources key calbrigerg.com) California Bridge Realty: /commercial/business/
  a.v2p-bc cards, the "For sale" tab = 14. Lease-only cards (warehouse, Seoul Street) and the Costa Mesa
  sushi (fully built-out space for a new operator or concept) are out; sold cards dropped.
"""
import re
import time
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

from own_roster_scrapers import _clean, _fetch, _money, format_listing

_STATE = {"alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA", "colorado": "CO",
          "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
          "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
          "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
          "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
          "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY", "north carolina": "NC",
          "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
          "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN", "texas": "TX",
          "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
          "wisconsin": "WI", "wyoming": "WY"}


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")[:70]


# ----------------------------------------------------------------------------- thearchcorporation
ARCH_URL = "https://thearchcorporation.com/"
ARCH_SKIP = [r"indoor playroom"]


def arch_parse(html: str):
    """Returns (rows_in_scope, skipped_titles, active_and_pending_total)."""
    soup = BeautifulSoup(html or "", "html.parser")
    out, skipped, total = [], [], 0
    for c in soup.select(".listing-card"):
        name = c.select_one(".listing-name")
        pill = c.select_one(".listing-status")
        if not name or not pill:
            continue
        title, st = _clean(name.get_text(" ", strip=True)), _clean(pill.get_text(" ", strip=True)).lower()
        if st not in ("active", "pending"):
            continue
        total += 1
        if any(re.search(rx, title, re.I) for rx in ARCH_SKIP):
            skipped.append(title)
            continue
        price = c.select_one(".listing-price")
        loc = c.select_one(".listing-loc")
        cat = c.select_one(".listing-cat")
        stats = {}
        for s in c.select(".listing-stat"):
            v = s.find("strong")
            lab = _clean(s.get_text(" ", strip=True).replace(v.get_text(" ", strip=True), "", 1)) if v else ""
            if v and re.search(r"revenue", lab, re.I):
                stats["revenue"] = _money(v.get_text())
            if v and re.search(r"\bSDE\b", lab):
                stats["cash_flow"] = _money(v.get_text())
        out.append({"title": title, "status": st, "price": _money(price.get_text()) if price else None,
                    "location": _clean(loc.get_text(" ", strip=True)) if loc else None,
                    "category": _clean(cat.get_text(" ", strip=True)) if cat else None,
                    "desc": _clean((c.select_one(".listing-desc") or c).get_text(" ", strip=True)), **stats})
    return out, skipped, total


class ArchScraper:
    last_displayed: Optional[Dict] = None
    skipped: List[str] = []

    def scrape(self, account: str = "thearchcorporation", html: Optional[str] = None) -> List[Dict]:
        ArchScraper.last_displayed, ArchScraper.skipped = None, []
        html = html if html is not None else _fetch(ARCH_URL)
        items, skipped, total = arch_parse(html)
        if not total:
            raise RuntimeError("thearchcorporation: no .listing-card ACTIVE/PENDING cards (layout changed?)")
        rows = []
        for it in items:
            loc = it["location"] or ""
            st = next((v for k, v in _STATE.items() if k in loc.lower()), None)
            row = format_listing(f"{ARCH_URL}#{_slug(it['title'])}", account, title=it["title"], price=it["price"],
                                 location=loc, state=st, business_type=it["category"], revenue=it.get("revenue"),
                                 cash_flow=it.get("cash_flow"), description=it["desc"], status="active")
            if it["status"] == "pending":
                row["broker_status_text"] = "Pending"
            rows.append(row)
        ArchScraper.skipped = skipped
        ArchScraper.last_displayed = {"count": len(rows), "source": "counted",
                                      "note": f"ACTIVE + PENDING cards of the Listings & Solds grid ({total}) minus scope holds {skipped}"}
        print(f"[thearchcorporation] {len(rows)} rows ({total} active+pending cards, held out: {skipped})")
        return rows


# ----------------------------------------------------------------------------- pageolson
PAGEOLSON_URL = "https://pageolson.com/business-listings/"


def pageolson_parse(html: str) -> List[str]:
    soup = BeautifulSoup(html or "", "html.parser")
    heading = next((h for h in soup.find_all(["h1", "h2"]) if "Featured Business Listings" in h.get_text()), None)
    if not heading:
        return []
    out = []
    for sec in heading.find_all_next("span", attrs={"data-text": "true"}, limit=3):
        for para in re.split(r"\n\s*\n", sec.get_text("\n")):
            para = _clean(para)
            if len(para) > 40:
                out.append(para)
    return out


def pageolson_title(para: str) -> str:
    first = re.split(r"(?<=[.!?])\s", para, maxsplit=1)[0]
    first = re.split(r"\.\s|\s+Contact our office", first)[0].rstrip(". ")
    return first[:110]


class PageOlsonScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "pageolson", html: Optional[str] = None) -> List[Dict]:
        PageOlsonScraper.last_displayed = None
        html = html if html is not None else _fetch(PAGEOLSON_URL)
        paras = pageolson_parse(html)
        if not paras:
            raise RuntimeError("pageolson: no Featured Business Listings text (layout changed?)")
        rows = []
        for p in paras:
            title = pageolson_title(p)
            rev = re.search(r"\$\s*([\d.,]+)\s*million\s+revenue", p, re.I)
            profit = re.search(r"over\s+\$\s*([\d,]+)\s+in\s+profit", p, re.I)
            rows.append(format_listing(f"{PAGEOLSON_URL}#{_slug(title)}", account, title=title, state="CA",
                                       revenue=float(rev.group(1).replace(",", "")) * 1e6 if rev else None,
                                       cash_flow=float(profit.group(1).replace(",", "")) if profit else None,
                                       description=p, status="active"))
        PageOlsonScraper.last_displayed = {"count": len(rows), "source": "counted",
                                           "note": "paragraphs of the Featured Business Listings text block (no printed total)"}
        print(f"[pageolson] {len(rows)} rows")
        return rows


# ----------------------------------------------------------------------------- thriveacquisition
THRIVE_SITEMAP = "https://thriveacquisition.com/page-sitemap.xml"
THRIVE_DEAL_RE = re.compile(r"https://thriveacquisition\.com/seller-questions/([a-z0-9][a-z0-9-]*)/")


def thriveacq_sitemap_urls(xml: str) -> List[str]:
    return list(dict.fromkeys(m.group(0) for m in THRIVE_DEAL_RE.finditer(xml or "")))


def thriveacq_parse(html: str, url: str) -> Optional[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    h = soup.find("h1")
    text = _clean(soup.get_text(" ", strip=True))
    m = re.search(r"List Price\s*\$\s*([\d,]+)", text)
    if not (h and m):
        return None                                  # a Q&A page, not a deal
    cf = re.search(r"(?:Cash Flow|SDE)\s*:?\s*\$\s*([\d,]+)", text)
    rev = re.search(r"Revenue\s*:?\s*\$\s*([\d,]+)", text)
    loc = re.search(r"\|\s*([A-Z][A-Za-z .]+),\s*([A-Z]{2})\s*\|", h.get_text(" ", strip=True) + " |")
    st = re.search(r"\b(Under Contract|Sale Pending|Pending|Sold)\b", h.get_text(" ", strip=True), re.I)
    return {"url": url, "title": _clean(h.get_text(" ", strip=True)), "price": float(m.group(1).replace(",", "")),
            "cash_flow": float(cf.group(1).replace(",", "")) if cf else None,
            "revenue": float(rev.group(1).replace(",", "")) if rev else None,
            "city": loc.group(1) if loc else None, "state": loc.group(2) if loc else None,
            "label": st.group(1) if st else None}


class ThriveAcquisitionScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "thriveacquisition", pages: Optional[Dict[str, str]] = None) -> List[Dict]:
        ThriveAcquisitionScraper.last_displayed = None
        xml = (pages or {}).get("sitemap") or _fetch(THRIVE_SITEMAP)
        urls = thriveacq_sitemap_urls(xml)
        rows, deals = [], 0
        for u in urls:
            if pages is None:
                time.sleep(2)
            d = thriveacq_parse((pages or {}).get(u) or _fetch(u), u)
            if not d:
                continue
            deals += 1
            if d["label"] and d["label"].lower() == "sold":
                continue
            row = format_listing(u, account, title=d["title"], price=d["price"], city=d["city"], state=d["state"],
                                 revenue=d["revenue"], cash_flow=d["cash_flow"], status="active")
            if d["label"]:
                row["broker_status_text"] = d["label"].title()
            rows.append(row)
        ThriveAcquisitionScraper.last_displayed = {"count": len(rows), "source": "counted",
                                                   "note": "sitemap pages under /seller-questions/ that print a List Price (Q&A pages skipped)"}
        print(f"[thriveacquisition] {len(rows)} rows from {len(urls)} sitemap pages ({deals} deal pages)")
        return rows


# ----------------------------------------------------------------------------- bluestone (buyabusinesstoday.com)
BLUESTONE_URL = "https://buyabusinesstoday.com/businesses-for-sale/"


def bluestone_parse(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    tb = soup.find("table")
    out = []
    for tr in (tb.find_all("tr") if tb else []):
        tds = tr.find_all("td")
        if len(tds) < 5:
            continue
        a = tds[0].find("a", href=True)
        m = re.search(r"/(\d{12,})_", a["href"]) if a else None
        rid = m.group(1) if m else None
        if not rid:                                   # no photo (no-image-available): the NDA profile token
            link = tds[-1].find("a", href=True)
            tok = re.search(r"[?&]i=([^&]+)", link["href"]) if link else None
            if not tok:
                continue
            rid = "p" + re.sub(r"[^A-Za-z0-9]", "", tok.group(1))
        ind, state, city, price = (_clean(tds[1].get_text()), _clean(tds[2].get_text()), _clean(tds[3].get_text()),
                                   _money(tds[4].get_text()))
        out.append({"id": rid, "industry": ind, "state": state, "city": city, "price": price,
                    "sold": bool(re.search(r"sold", city, re.I))})
    return out


class BluestoneScraper:
    last_displayed: Optional[Dict] = None

    def scrape(self, account: str = "bluestonebusinessgroup", html: Optional[str] = None) -> List[Dict]:
        BluestoneScraper.last_displayed = None
        html = html if html is not None else _fetch(BLUESTONE_URL)
        items = bluestone_parse(html)
        if not items:
            raise RuntimeError("bluestone: no roster table on buyabusinesstoday.com (layout changed?)")
        rows = []
        for it in items:
            if it["sold"]:
                continue
            ab = _STATE.get(it["state"].lower())
            place = ", ".join(x for x in (it["city"], it["state"]) if x)
            rows.append(format_listing(f"{BLUESTONE_URL}#{it['id']}", account,
                                       title=f"{it['industry']} business for sale in {place}", price=it["price"],
                                       city=it["city"], state=ab, business_type=it["industry"], status="active"))
        BluestoneScraper.last_displayed = {"count": len(rows), "source": "counted",
                                           "note": f"non-SOLD rows of the roster table ({len(items)} rows, sold rows marked ***SOLD***)"}
        print(f"[bluestone] {len(rows)} rows from {len(items)} table rows")
        return rows


# ----------------------------------------------------------------------------- calbridgerealty
CALB_URL = "https://calbridgerealty.com/commercial/business/"
# Out of scope (Jeff Dec 12: lease space and restaurant spaces do not count):
CALB_SKIP = [r"\[for lease\]|\bfor lease\b|direct lease", r"^costa mesa\b.*sushi"]


def calb_parse(html: str):
    soup = BeautifulSoup(html or "", "html.parser")
    out, skipped, tab = [], [], 0
    for a in soup.select("a.v2p-bc"):
        if a.get("data-st") != "sale":
            continue
        tab += 1
        h3 = a.find("h3")
        title = _clean(h3.get_text(" ", strip=True)) if h3 else ""
        dd = [_clean(d.get_text(" ", strip=True)) for d in a.select("dd")]
        if any(re.search(rx, title, re.I) for rx in CALB_SKIP):
            skipped.append(title)
            continue
        loc = dd[2] if len(dd) > 2 and dd[2] != "—" else None
        out.append({"url": a["href"], "title": title, "price": _money(dd[0]) if dd else None,
                    "location": loc, "industry": _clean((a.select_one(".v2p-ind") or a).get_text(" ", strip=True))
                    if a.select_one(".v2p-ind") else None})
    return out, skipped, tab


class CalbridgeScraper:
    last_displayed: Optional[Dict] = None
    skipped: List[str] = []

    def scrape(self, account: str = "calbrigerg", html: Optional[str] = None) -> List[Dict]:
        CalbridgeScraper.last_displayed, CalbridgeScraper.skipped = None, []
        html = html if html is not None else _fetch(CALB_URL)
        items, skipped, tab = calb_parse(html)
        if not tab:
            raise RuntimeError("calbridgerealty: no For-sale cards on /commercial/business/ (layout changed?)")
        rows = []
        for it in items:
            loc = it["location"] or ""
            st = "CA"
            m = re.search(r"/\s*([A-Z]{2})\s*$|,\s*([A-Z]{2})\b", loc)
            if m:
                st = m.group(1) or m.group(2)
            rows.append(format_listing(it["url"], account, title=it["title"], price=it["price"], location=loc or None,
                                       state=st, business_type=it["industry"], status="active"))
        CalbridgeScraper.skipped = skipped
        CalbridgeScraper.last_displayed = {"count": len(rows), "source": "counted",
                                           "note": f"For-sale tab ({tab}) minus out-of-scope cards {skipped}"}
        print(f"[calbridgerealty] {len(rows)} rows ({tab} for-sale cards; out of scope: {skipped})")
        return rows
