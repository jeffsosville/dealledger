"""
gatewayschools_scraper.py — gatewayschoolsales.com (Gateway School Sales, Texas;
child-care centers, preschools and private schools).

WHY A SPECIALIZED SCRAPER
Discovery stopped at "homepage: HTTP 403" (2026-11-25, proxy required). The listing
pages are plain WordPress output of a listings plugin ([listing post_type=business]):
one card per listing, an <h4> whose link goes to /business/<slug>-<id> and whose text
ends with "#<id>", a short description, then labelled figures:

    Asking Price: $3,500,000
    Revenue: $1,177,308
    Seller's Discretionary Earnings (SDE): $520,254

Two pages are read (2026-12-03: 7 + 4):
  /available-schools/available-schools        -> active
  /available-schools/under-contract-listings  -> active, broker_status_text "Under Contract"
/available-schools/sold is not read.

WHAT THIS EMITS
  url          the /business/<slug>-<id> page (stable identity)
  title        heading text without the trailing "#<id>"
  price, revenue, cash_flow (SDE)
  description  the card text; figures the broker marks "(annualized)" are kept with
               that word, and a group listing (e.g. #2168 "Group of 3 Schools") gets a
               note when single-school listings #2168A/#2168B are advertised alongside it,
               so nobody adds them up as separate deals
  state        TX when the card names a Texas place (DFW, Dallas, Fort Worth, ...)
"""

import re
from typing import Dict, List, Optional
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup, Tag

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

DOMAIN = "gatewayschoolsales.com"
BASE = "https://www.gatewayschoolsales.com"
PAGES = [
    (f"{BASE}/available-schools/available-schools", None),
    (f"{BASE}/available-schools/under-contract-listings", "Under Contract"),
]
ACCOUNT = "gatewayschoolsales"
_TX = re.compile(r"\b(texas|tx|dfw|dallas|fort worth|houston|austin|san antonio|"
                 r"north texas|el paso|plano|frisco|mckinney|arlington)\b", re.I)


def _clean(s) -> str:
    return re.sub(r"\s+", " ", str(s or "").replace("\xa0", " ")).strip()


def _money(s: str) -> Optional[float]:
    m = re.search(r"\$\s*(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?", s or "")
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    return v if v > 0 else None


def _label(text: str, label: str) -> Optional[str]:
    m = re.search(label + r"\s*:\s*(\$\s*[\d,]+(?:\.\d+)?(?:\s*\((?:annuali[sz]ed)\))?)", text, re.I)
    return _clean(m.group(1)) if m else None


def _is_card_heading(el) -> bool:
    return (isinstance(el, Tag) and el.name in ("h2", "h3", "h4", "h5")
            and el.find("a", href=re.compile(r"/business/")) is not None)


def parse_page(html: str, status_text: Optional[str] = None, base: str = BASE) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    for t in soup(["script", "style", "noscript"]):
        t.decompose()
    heads = [h for h in soup.find_all(("h2", "h3", "h4", "h5")) if _is_card_heading(h)]
    out = []
    for h in heads:
        a = h.find("a", href=re.compile(r"/business/"))
        url = urljoin(base, a["href"]).split("#")[0].split("?")[0].rstrip("/")
        p = urlparse(url)
        url = f"{BASE}{p.path}"
        heading = _clean(h.get_text(" ", strip=True))
        m = re.search(r"#\s*([0-9]+[A-Za-z]?)\s*$", heading)
        ref = m.group(1).upper() if m else None
        title = _clean(re.sub(r"#\s*[0-9]+[A-Za-z]?\s*$", "", heading)) or heading
        # Card text: everything after the heading up to the next card heading.
        parts = []
        for el in h.next_elements:
            if el is not h and _is_card_heading(el):
                break
            if isinstance(el, str) and not isinstance(el, Tag):
                if el.parent is not None and el.parent.name in ("script", "style"):
                    continue
                parts.append(str(el))
        text = _clean(" ".join(parts))
        price_s = _label(text, r"asking\s+price")
        rev_s = _label(text, r"revenue")
        sde_s = _label(text, r"seller.?s\s+discretionary\s+earnings(?:\s*\(sde\))?")
        desc = text
        cut = re.search(r"\basking\s+price\s*:", desc, re.I)
        blurb = _clean(desc[:cut.start()]) if cut else desc
        blurb = _clean(re.sub(r"https?://\S+", "", blurb))
        out.append({
            "url": url, "ref": ref, "title": title, "blurb": blurb or None,
            "price": _money(price_s or ""), "revenue": _money(rev_s or ""), "cash_flow": _money(sde_s or ""),
            "revenue_text": rev_s, "sde_text": sde_s,
            "annualized": bool(re.search(r"annuali[sz]ed", (rev_s or "") + (sde_s or ""), re.I)),
            "state": "TX" if _TX.search(title + " " + (blurb or "")) else None,
            "status_text": status_text,
        })
    return out


def _group_notes(items: List[Dict]) -> Dict[str, str]:
    """#2168 + #2168A/#2168B: the lettered ones are single schools from the numbered group."""
    refs = {i["ref"] for i in items if i["ref"]}
    notes = {}
    for r in refs:
        if r.isdigit():
            kids = sorted(x for x in refs if x != r and re.fullmatch(re.escape(r) + r"[A-Z]", x))
            if kids:
                notes[r] = ("Group listing. The broker also advertises "
                            + ", ".join("#" + k for k in kids)
                            + " separately, which may be schools from this group.")
    return notes


def to_rows(items: List[Dict], account: str = ACCOUNT) -> List[Dict]:
    notes = _group_notes(items)
    rows, seen = [], set()
    for it in items:
        if it["url"] in seen:
            continue
        seen.add(it["url"])
        bits = [it["blurb"]] if it["blurb"] else []
        if it["revenue_text"]:
            bits.append(f"Revenue: {it['revenue_text']}.")
        if it["sde_text"]:
            bits.append(f"SDE: {it['sde_text']}.")
        if it["ref"] in notes:
            bits.append(notes[it["ref"]])
        if it["ref"]:
            bits.append(f"Listing #{it['ref']}.")
        rec = format_listing(
            it["url"], account, title=it["title"], price=it["price"],
            revenue=it["revenue"], cash_flow=it["cash_flow"], state=it["state"],
            description=" ".join(bits) or None, business_type="Child care / preschool",
            status="active")
        rec["broker_status_text"] = it["status_text"]
        rows.append(rec)
    return rows


class GatewaySchoolsScraper:
    """run_specialized entry: GatewaySchoolsScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None

    @staticmethod
    def _proxies():
        """DataImpulse US session (discovery got HTTP 403 without a proxy, 2026-11-25)."""
        try:
            import random
            from specialized_scrapers import _proxy_creds
            user, pw, host = _proxy_creds()
        except Exception:
            return None
        if not (user and pw):
            return None
        u = f"http://{user}__cr.us;sessid.gs{random.randint(100000, 999999)}:{pw}@{host}"
        return {"http": u, "https": u}

    def fetch(self, url: str) -> str:
        from curl_cffi import requests as curl_requests
        px = self._proxies()
        r = curl_requests.get(url, impersonate="chrome", timeout=45, **({"proxies": px} if px else {}))
        r.raise_for_status()
        return r.text

    def scrape(self, account: str = ACCOUNT) -> List[Dict]:
        GatewaySchoolsScraper.last_displayed = None
        items, per_page = [], []
        for url, status in PAGES:
            got = parse_page(self.fetch(url), status)
            per_page.append(f"{url.rsplit('/', 1)[-1]}={len(got)}")
            items += got
        if not items:
            raise RuntimeError("gatewayschoolsales.com: no /business/ cards on the listing pages")
        rows = to_rows(items, account)
        GatewaySchoolsScraper.last_displayed = {
            "count": len(rows), "source": "counted",
            "note": "cards on " + ", ".join(per_page)}
        print(f"[gatewayschools] {len(rows)} listings ({', '.join(per_page)}), "
              f"{sum(1 for r in rows if r.get('price'))} priced")
        for r in rows:
            print(f"  {r.get('title')} | {r.get('price')} | {r.get('broker_status_text') or 'available'}")
        return rows
