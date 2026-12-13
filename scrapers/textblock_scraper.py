"""
Text-block brokers (J5, 2026-12-12): sites whose listings are headings + paragraphs on ONE
page, with no card element, no detail link and no price field. The generic detector finds no
pattern (NO_PATTERN every week), so each is parsed here from its own heading convention.
Identity = <index_url>#dl-<slug of the broker's own heading, price excluded> so a price edit
never changes the id (principle 4); never a link, never a marketplace URL.

unitedmedcarecapital.com  /home-health-agencies-for-sale/
  One <strong> heading per deal: "<State>: $7.5M <type> (UNDER LOI)" / "(SOLD)" / bare
  (available). The price is the heading's own "$X M" (asking, as the broker headlines it);
  a heading with no $ (South Carolina pediatric therapy, North Carolina) is unpriced - the
  body quotes revenue / SDE only, never an ask. 10 headings on 2026-12-12: 3 available +
  4 UNDER LOI (for sale / pending -> active, label kept) + 3 SOLD (sold, label kept).

dakinbusinessgroup.com  /listings-deals-done/
  The page is valuations, deals done and ONE live teaser under "Professional Practice for
  Sale:" (a pain medicine practice, no price, no location beyond the firm's New Mexico
  market). "Under Contract : Landscaping" sits in the firm's "in the works" list with no
  description - it is not a listing page; reported, not emitted (Jeff's call).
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

UMC_URL = "https://unitedmedcarecapital.com/home-health-agencies-for-sale/"
DAKIN_URL = "https://dakinbusinessgroup.com/listings-deals-done/"

_STATES = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
    "colorado": "CO", "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA",
    "hawaii": "HI", "idaho": "ID", "illinois": "IL", "indiana": "IN", "iowa": "IA",
    "kansas": "KS", "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN", "mississippi": "MS",
    "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV", "new hampshire": "NH",
    "new jersey": "NJ", "new mexico": "NM", "new york": "NY", "north carolina": "NC",
    "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
    "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN",
    "texas": "TX", "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA",
    "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
}
_HEAD_RE = re.compile(r"^\s*([A-Z][A-Za-z]+(?:\s[A-Z][A-Za-z]+)?)\s*:\s*(.+?)\s*$")
_PRICE_RE = re.compile(r"\$\s*(\d[\d,]*(?:\.\d+)?)\s*(M|MM|K)?\b", re.I)
_STATUS_RE = re.compile(r"\(\s*(SOLD|UNDER\s+LOI|UNDER\s+CONTRACT|PENDING)\s*\)\s*$", re.I)


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")


def parse_price(text: str) -> Optional[float]:
    m = _PRICE_RE.search(text or "")
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    unit = (m.group(2) or "").upper()
    v *= {"M": 1_000_000, "MM": 1_000_000, "K": 1_000}.get(unit, 1)
    return v if v >= 1_000 else None


def parse_umc(html: str) -> List[Dict]:
    """One dict per State-headed deal, page order."""
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style", "noscript"]):
        t.decompose()
    deals, cur = [], None
    for blk in soup.select("p, div:not(:has(p, div))"):
        st = blk.find("strong")
        txt = _clean(blk.get_text(" ", strip=True))
        head = _clean(st.get_text(" ", strip=True)) if st else ""
        m = _HEAD_RE.match(head) if head else None
        is_head = bool(m and m.group(1).lower() in _STATES and txt.startswith(head[:20]) and len(txt) < 200)
        if is_head:
            state_name, rest = m.group(1), m.group(2)
            sm = _STATUS_RE.search(rest)
            label = _clean(sm.group(1)).upper() if sm else None
            rest_nolabel = _STATUS_RE.sub("", rest).strip()
            price = parse_price(rest_nolabel)
            typ = _clean(_PRICE_RE.sub("", rest_nolabel, count=1)).strip(" -:")
            typ = re.sub(r"^M\s+", "", typ)           # "$5.4 M Medicare..." (the broker spaces the M)
            cur = {"state_name": state_name, "state": _STATES[state_name.lower()], "type": typ,
                   "price": price, "label": label, "body": []}
            if price is None and re.match(r"^\s*\$\s*\d[\d.,]*\s+M\b", rest_nolabel, re.I):
                price = parse_price(re.sub(r"\s+M\b", "M", rest_nolabel, count=1))
                cur["price"] = price
                cur["type"] = _clean(re.sub(r"^\$\s*\d[\d.,]*\s+M\s*", "", rest_nolabel))
            deals.append(cur)
        elif cur is not None and txt:
            cur["body"].append(txt)
    for d in deals:
        d["description"] = _clean(" ".join(d.pop("body")))[:500]
    return deals


def umc_row(d: Dict, account: str = "unitedmedcare") -> Dict:
    sold = (d["label"] or "") == "SOLD"
    url = f"{UMC_URL}#dl-{_slug(d['state_name'] + ' ' + d['type'])}"
    row = format_listing(
        url, account, title=f"{d['type']} - {d['state_name']}",
        price=None if sold else d["price"], state=d["state"], location=d["state_name"],
        description=d["description"] or None, business_type=d["type"], status="sold" if sold else "active")
    row["broker_status_text"] = d["label"]
    row["location_raw"] = d["state_name"]
    return row


class UnitedMedcareScraper:
    """run_specialized entry: UnitedMedcareScraper().scrape(account)."""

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

    def scrape(self, account: str = "unitedmedcare", html: Optional[str] = None) -> List[Dict]:
        UnitedMedcareScraper.last_displayed = None
        deals = parse_umc(html if html is not None else self.fetch(UMC_URL))
        if not deals:
            raise RuntimeError("unitedmedcare: no State-headed deals (layout changed?)")
        rows, seen = [], set()
        for d in deals:
            r = umc_row(d, account)
            if r["listing_url"] in seen:
                continue
            seen.add(r["listing_url"])
            rows.append(r)
        n_for_sale = sum(1 for r in rows if r["status"] == "active")
        UnitedMedcareScraper.last_stats = {"headings": len(deals), "for_sale": n_for_sale,
                                           "sold": len(rows) - n_for_sale}
        UnitedMedcareScraper.last_displayed = {
            "count": n_for_sale, "source": "counted",
            "note": "for-sale + UNDER LOI headings on the page (no printed total); SOLD headings not counted"}
        print(f"[unitedmedcare] {len(rows)} rows; {UnitedMedcareScraper.last_stats}")
        return rows


# --------------------------------------------------------------------------- dakin

def parse_dakin(html: str) -> Dict:
    """-> {"teasers": [{heading, body}], "under_contract_mentions": [str]}"""
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style", "noscript"]):
        t.decompose()
    text = _clean(soup.get_text(" ", strip=True))
    teasers = []
    m = re.search(r"(Professional\s+Practice\s+for\s+Sale)\s*:\s*(.+?)(?=\s+If you would benefit|\s+Valued by industry|$)",
                  text, re.I)
    if m:
        teasers.append({"heading": _clean(m.group(1)), "body": _clean(m.group(2))[:500]})
    uc = [_clean(x) for x in re.findall(r"Under\s+Contract\s*:\s*([A-Za-z][A-Za-z &/-]{2,40}?)(?=\s+Professional|\s*$|\s+[A-Z][a-z]+\s+for\s+Sale)", text, re.I)]
    return {"teasers": teasers, "under_contract_mentions": uc}


def dakin_row(t: Dict, account: str = "dakin") -> Dict:
    kind = "Pain Medicine Practice" if re.search(r"pain medicine", t["body"], re.I) else "Professional Practice"
    url = f"{DAKIN_URL}#dl-{_slug(kind)}"
    row = format_listing(url, account, title=f"{kind} for Sale - New Mexico", price=None, state="NM",
                         description=t["body"], business_type=kind, status="active")
    row["broker_status_text"] = None
    return row


class DakinScraper:
    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def fetch(self, url: str) -> str:
        return UnitedMedcareScraper().fetch(url)

    def scrape(self, account: str = "dakin", html: Optional[str] = None) -> List[Dict]:
        DakinScraper.last_displayed = None
        info = parse_dakin(html if html is not None else self.fetch(DAKIN_URL))
        rows = [dakin_row(t, account) for t in info["teasers"]]
        DakinScraper.last_stats = {"teasers": len(rows), "under_contract_mentions": info["under_contract_mentions"]}
        DakinScraper.last_displayed = {
            "count": len(rows), "source": "counted",
            "note": "'Professional Practice for Sale' teasers on the Listings & Deals Done page (no printed total); "
                    "deals-done / valuation lines and 'Under Contract: <type>' mentions are not listings"}
        print(f"[dakin] {len(rows)} rows; {DakinScraper.last_stats}")
        return rows
