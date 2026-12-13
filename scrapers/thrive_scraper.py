"""
thrivefinancialgrp.com (Thrive Financial Group, accounting / CPA / tax practice broker). J10, 2026-12-12.

SITE SHAPE (WordPress). The /listing/ index is behind Gold/Silver/Bronze membership, but every
/listing/<slug>/ detail page is public (200, no login); only the NDA package is gated.
https://thrivefinancialgrp.com/listing-sitemap.xml lists the detail URLs (plus the /listing/ index, skipped).

FIELDS: only the labelled lines between "PRINT LISTING" and "LISTING BROKER" (the page also carries
related-listing widgets with their own "Price:" labels further down, so the block is scoped):
  Price: -> asking_price   Total Sales: -> revenue   Cash Flow: -> cash_flow
  Location: -> city/state ("Virtual" -> state null)   Listing Status: verbatim (New / Under Contract /
  Sold ...; missing -> active, label null).
Where the description text states a different price ("Asking Price $805,000") the labelled Price wins
and the conflict is written to financials_text and the run stats.
Marketplace links (BizBuySell etc.) are never followed, fetched or stored.

SCOPE: these are accounting / tax / advisory practices (professional services), not digital.
COUNT = sitemap detail pages not marked Sold. Identity = slug (the URL).
"""
import os
import re
import time
import urllib.robotparser
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

HOST = "thrivefinancialgrp.com"
SITEMAP_URL = f"https://{HOST}/listing-sitemap.xml"
PAUSE = 3.0
UA = "Mozilla/5.0 (compatible; DealLedgerBot/1.0; +https://dealledger.org)"
LABELS = ("Price:", "Location:", "Industry:", "Listing Status:", "Total Sales:", "Cash Flow:")
MARKETPLACE = re.compile(r"bizbuysell|bizquest|loopnet|businessesforsale", re.I)
STATES = {"alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA", "colorado": "CO",
          "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
          "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
          "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
          "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
          "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY", "north carolina": "NC",
          "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
          "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN", "texas": "TX",
          "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
          "wisconsin": "WI", "wyoming": "WY", "district of columbia": "DC"}
ABBRS = set(STATES.values())


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def money(text: Optional[str]) -> Optional[float]:
    m = re.search(r"\$\s*(\d[\d,]*(?:\.\d+)?)\s*(million|mm|m|k)?\b", text or "", re.I)
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    suf = (m.group(2) or "").lower()
    v *= 1_000_000 if suf in ("million", "mm", "m") else 1_000 if suf == "k" else 1
    return v or None


def sitemap_urls(xml: str) -> List[str]:
    """Same-host /listing/<slug>/ URLs (the bare /listing/ index excluded), order kept, deduped."""
    out, seen = [], set()
    for loc in re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", xml or ""):
        m = re.match(rf"^https?://(?:www\.)?{re.escape(HOST)}/listing/([^/?#]+)/?$", loc.strip(), re.I)
        if not m or MARKETPLACE.search(loc):
            continue
        url = f"https://{HOST}/listing/{m.group(1)}/"
        if url not in seen:
            seen.add(url)
            out.append(url)
    return out


def split_location(loc: Optional[str]):
    """-> (city, state). 'Virtual' -> (None, None); 'Westlake Village, CA' -> ('Westlake Village','CA');
    'Gloucester County, New Jersey' -> ('Gloucester County','NJ'); 'Manhattan' -> ('Manhattan', None)."""
    loc = _clean(loc)
    if not loc or loc.lower().startswith("virtual"):
        return None, None
    parts = [p.strip() for p in re.split(r"[,.]", loc) if p.strip()]
    state = None
    if len(parts) > 1:
        last = parts[-1]
        if last.upper() in ABBRS:
            state = last.upper()
        elif last.lower() in STATES:
            state = STATES[last.lower()]
        if state:
            parts = parts[:-1]
    elif parts and parts[0].lower() in STATES:
        return None, STATES[parts[0].lower()]
    return (", ".join(parts) or None), state


def _stated_prices(lines: List[str]) -> List[float]:
    """Asking prices written in the description: 'Asking Price - $805,000', '$1,350,000 asking price',
    'Asking price - 1,150,000' (no $), 'Asking Price: $1.90M'."""
    num = r"(\$?\s*\d[\d,]*(?:\.\d+)?\s*(?:million|mm|m|k)?\b)"
    out = []
    for pat, ln in [(p, x) for x in lines for p in (r"asking price\s*[:\-–]?\s*" + num, r"^\W*" + num + r"\s*asking price")]:
        for m in re.finditer(pat, ln, re.I):
            tok = m.group(1)
            v = money(tok if "$" in tok else "$" + tok)
            if v and v >= 10000:
                out.append(v)
    return out


def parse_detail(html: str, url: str) -> Dict:
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style", "noscript", "svg", "nav", "header", "footer"]):
        t.decompose()
    lines = [_clean(x) for x in soup.get_text("\n", strip=True).split("\n") if _clean(x)]
    title = _clean((soup.find("h1") or soup.find("title") or soup).get_text(" ", strip=True))
    title = re.sub(r"\s*-\s*Thrive Financial Group\s*$", "", title)
    start = next((i for i, x in enumerate(lines) if x.upper().startswith("PRINT LISTING")), None)
    end = next((i for i, x in enumerate(lines) if x.upper() == "LISTING BROKER"), len(lines))
    if start is None:
        return {"url": url, "title": title, "ok": False}
    block = lines[start + 1:end]
    f: Dict[str, str] = {}
    for i, x in enumerate(block):
        if x in LABELS and x not in f and i + 1 < len(block) and block[i + 1] not in LABELS:
            f[x] = block[i + 1]
    # unlabelled-price statements in the description ("Asking Price - $805,000", "Asking Price: $675,000")
    stated = sorted(set(_stated_prices(block)))
    price = money(f.get("Price:"))
    price_from_text = False
    if price is None and len(stated) == 1:             # no Price label on the page (cfo-advisory): the stated Asking Price
        price, price_from_text = stated[0], True
    conflicts = [v for v in stated if price and abs(v - price) > 0.5]
    return {
        "url": url, "slug": url.rstrip("/").rsplit("/", 1)[-1], "title": title, "ok": price is not None or "Total Sales:" in f,
        "price": price, "price_text": f.get("Price:"), "price_from_text": price_from_text, "revenue": money(f.get("Total Sales:")),
        "cash_flow": money(f.get("Cash Flow:")), "location": f.get("Location:"),
        "industry": f.get("Industry:"), "status_label": f.get("Listing Status:"),
        "conflicts": conflicts, "has_marketplace_link": bool(MARKETPLACE.search(html or "")),
    }


def to_row(d: Dict, account: str = "thrive") -> Dict:
    city, state = split_location(d["location"])
    if state is None and city and not (d["location"] or "").lower().startswith("virtual"):
        m = re.search(r",\s*([A-Z]{2})\s*$", d.get("title") or "")      # "...Sale in Bucks County, PA"
        state = m.group(1) if m and m.group(1) in ABBRS else None
    sold = bool(d["status_label"]) and d["status_label"].strip().lower().startswith("sold")
    row = format_listing(
        d["url"], account, title=d["title"], price=None if sold else d["price"],
        revenue=d["revenue"], cash_flow=d["cash_flow"], city=city, state=state, location=d["location"],
        business_type=d["industry"], status="sold" if sold else "active")
    row["broker_status_text"] = d["status_label"] or None
    row["location_raw"] = d["location"]
    parts = [f"Price: {d['price_text']}" if d["price_text"] else
             (f"Price: ${d['price']:,.0f} (from description 'Asking Price'; page has no Price label)" if d["price"] else None),
             f"Total Sales: ${d['revenue']:,.0f}" if d["revenue"] else None,
             f"Cash Flow: ${d['cash_flow']:,.0f}" if d["cash_flow"] else None]
    if d["conflicts"]:
        parts.append("PRICE CONFLICT: description states Asking Price "
                     + ", ".join(f"${v:,.0f}" for v in d["conflicts"]) + "; labelled Price used")
    row["financials_text"] = " · ".join(x for x in parts if x)
    return row


class ThriveScraper:
    """run_specialized entry: ThriveScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def __init__(self):
        self._robots = None

    def fetch(self, url: str) -> str:
        from curl_cffi import requests as curl_requests
        kw = {"impersonate": "chrome", "timeout": 60}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        if self._robots is None:
            rp = urllib.robotparser.RobotFileParser()
            try:
                rp.parse(curl_requests.get(f"https://{HOST}/robots.txt", **kw).text.splitlines())
            except Exception:
                rp.parse([])
            self._robots = rp
            time.sleep(PAUSE)
        if not self._robots.can_fetch("*", url):
            raise RuntimeError(f"thrive: robots.txt disallows {url}")
        r = curl_requests.get(url, **kw)
        if r.status_code in (403, 429):
            raise RuntimeError(f"thrive: HTTP {r.status_code} on {url} (stop, flag)")
        r.raise_for_status()
        return r.text

    def scrape(self, account: str = "thrive", sitemap: Optional[str] = None,
               pages: Optional[Dict[str, str]] = None) -> List[Dict]:
        ThriveScraper.last_displayed = None
        sitemap = sitemap if sitemap is not None else self.fetch(SITEMAP_URL)
        urls = sitemap_urls(sitemap)
        if not urls:
            raise RuntimeError("thrive: no /listing/<slug>/ URLs in listing-sitemap.xml (layout changed?)")
        rows, per, n_active, n_sold, conflicts, bad = [], [], 0, 0, [], []
        for i, u in enumerate(urls):
            if pages is not None:
                html = pages.get(u.rstrip("/").rsplit("/", 1)[-1])
                if html is None:
                    bad.append(u)
                    continue
            else:
                if i:
                    time.sleep(PAUSE)
                try:
                    html = self.fetch(u)
                except Exception as e:                  # one bad page must not look like a removal
                    bad.append(f"{u} ({e})")
                    continue
            d = parse_detail(html, u)
            if not d["ok"]:
                bad.append(f"{u} (no fields)")
                continue
            row = to_row(d, account)
            rows.append(row)
            if row["status"] == "sold":
                n_sold += 1
            else:
                n_active += 1
            if d["conflicts"]:
                conflicts.append((d["slug"], d["price"], d["conflicts"]))
            per.append(d)
        ThriveScraper.last_stats = {"sitemap_urls": len(urls), "active": n_active, "sold": n_sold,
                                    "unreadable": bad, "price_conflicts": conflicts}
        if bad:
            # incomplete read: do not claim a count (runner prints no COMPLETE; nothing is removed on this run)
            ThriveScraper.last_displayed = None
        else:
            ThriveScraper.last_displayed = {
                "count": n_active, "source": "counted",
                "note": f"sitemap detail pages not marked Sold ({len(urls)} sitemap URLs, {n_sold} Sold)"}
        print(f"[thrive] {len(rows)} rows; {ThriveScraper.last_stats}")
        return rows
