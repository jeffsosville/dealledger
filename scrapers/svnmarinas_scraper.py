"""
svnmarinas.com (SVN | Marinas), Q1-A round 2, 2026-12-11.

SITE SHAPE (script-rendered Buildout widget; V6 saw 0 real rows, 53 'Advisory Services' nav links)
  https://svnmarinas.com/marina-listings/ embeds <script>buildoutConfig={token:"3f32...", plugin:"inventory"}
  and api.js. The widget reads a plain JSON endpoint (no browser needed):
    https://buildout.com/plugins/<token>/inventory.json?page=<0..>&pluginId=0   (30 per page, meta.total=53)
  The widget is the broker's own listing inventory (Buildout is the broker's CRM, not a marketplace); each
  record's show_link is the broker's own detail page https://svnmarinas.com/marina-listings/?propertyId=<id>-sale.
  Per record: display_name, city_state, state, index_attributes (Price / Building Size / Property Type),
  closed (True = closed deal; 36 of 53 on 2026-12-11), under_contract, deal_status_label_override,
  index_banner_text ("For Sale: ...", "UNDER CONTRACT").

COUNT (CLAUDE.md rule 2/3): for-sale + under-contract cards only; closed deals never count. 53 shown =
  36 closed + 17 for sale/under contract (12 + 5). Of the 17, rule 1 (qualify the deal) keeps the
  operating marinas / boatyards / dealers / storage and drops development sites, land and slip
  portfolios: 10 IN, 7 OUT on 2026-12-11. The count to match = the in-scope cards.

Identity = the broker's own show_link (propertyId slug). Price = the printed "$x" only; a non-number
("Confidential", "Price Not Disclosed", "Subject To Offer", "Register to Access Secure Documents")
is carried verbatim as price_text. Under Contract stays active with broker_status_text.
"""
import os
import re
import time
from typing import Dict, List, Optional

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

DOMAIN = "svnmarinas.com"
PAGE_URL = "https://svnmarinas.com/marina-listings/"
BUILDOUT_TOKEN = "3f326ba172078e1df453a2565a26f298eb77889c"
ENDPOINT = f"https://buildout.com/plugins/{BUILDOUT_TOKEN}/inventory.json"
MAX_PAGES = 8                                        # 30 per page; 2 pages today

# Reviewed 2026-12-11 against each detail page (rule 1). value = (in_scope, deal_type)
REVIEWED = {
    "1626825-sale": (True, "operating marina + RV park"),          # Pungo Cove (hybrid; operating revenue today)
    "1626904-sale": (False, "development site / land with docks"),   # 55-acre Engelhard
    "1284167-sale": (False, "development land (permit for 103 slips)"),  # Brunswick County
    "Bos-at-Indian-River-Marina-Jacksboro-TN-sale": (True, "operating marina"),
    "Two-Rivers-Marina-sale": (True, "operating marina + campground"),
    "Georgetown-Dry-Stack-Marina-Development-sale": (False, "development site"),
    "osprey-point-rock-hall-md-sale": (True, "operating marina"),
    "gratitude-marina-rock-hall-md-sale": (True, "operating marina"),
    "miami-deeded-boat-slip-portfolio-for-sale": (False, "deeded boat slips (investment real estate)"),
    "1560089-sale": (True, "operating marina + boatyard (confidential, published card)"),
    "hammock-harbour-marina-palm-coast-fl-sale": (False, "development site"),
    "1435258-sale": (False, "vacant former dealership + marina basin (not operating)"),  # Sundance Melbourne
    "myrtle-grove-marina-port-sulphur-la-for-sale": (True, "operating marina"),
    "lighthouse-point-marina-baltimore-md-sale": (True, "operating marina"),
    "riverwood-park-oak-hill-florida-sale-sale": (False, "land / development (campground on 13 of 33 acres)"),
    "cedar-creek-marina-milford-de-sale": (True, "operating marina + dry stack + boat sales"),
    "sanford-boat-works-marina-for-sale": (True, "operating marina + boatyard"),
}
_OUT_WORDS = re.compile(r"development|dev\.|\bsite\b|\bland\b|shovel|slip portfolio|deeded|parcel|acres? (?:tract|lot)", re.I)


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def prop_id(rec: Dict) -> str:
    m = re.search(r"propertyId=([\w-]+)", rec.get("show_link") or "")
    return m.group(1) if m else str(rec.get("id"))


def attr(rec: Dict, name: str) -> Optional[str]:
    for k, v in rec.get("index_attributes") or []:
        if k.lower() == name.lower():
            return _clean(v)
    return None


def parse_price(text: Optional[str]) -> Optional[float]:
    m = re.match(r"\s*\$\s*([\d,]+(?:\.\d+)?)", text or "")
    return float(m.group(1).replace(",", "")) if m else None


def card_status(rec: Dict) -> str:
    """'closed' | 'under_contract' | 'for_sale' | 'other' (a lease-only record)."""
    if rec.get("closed"):
        return "closed"
    if rec.get("under_contract"):
        return "under_contract"
    if rec.get("sale") is False:
        return "other"
    return "for_sale"


def qualify(rec: Dict):
    """-> (in_scope, deal_type, reviewed). Unreviewed new cards fall back on title words and are
    reported as unreviewed so a human looks at them."""
    pid = prop_id(rec)
    if pid in REVIEWED:
        return REVIEWED[pid][0], REVIEWED[pid][1], True
    name = " ".join([rec.get("display_name") or "", rec.get("index_banner_text") or ""])
    if _OUT_WORDS.search(name):
        return False, "unreviewed: title reads as development/land/portfolio", False
    return True, "unreviewed: marina business", False


def to_row(rec: Dict, deal_type: str, account: str = "svnmarinas") -> Dict:
    st = card_status(rec)
    price_txt = attr(rec, "Price")
    title = _clean(rec.get("display_name"))
    row = format_listing(
        rec["show_link"], account, title=title, price=parse_price(price_txt),
        price_text=None if parse_price(price_txt) else price_txt,
        location=rec.get("city_state"), city=rec.get("city"), state=rec.get("state"),
        description=_clean(rec.get("index_banner_text")) or None,
        business_type=deal_type, status="active")
    if st == "under_contract":
        row["broker_status_text"] = "Under Contract"
    return row


class SvnMarinasScraper:
    """run_specialized entry: SvnMarinasScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def fetch_page(self, page: int) -> Dict:
        from curl_cffi import requests as curl_requests
        kw = {"impersonate": "chrome", "timeout": 60,
              "headers": {"Accept": "application/json",
                          "Referer": f"https://buildout.com/plugins/{BUILDOUT_TOKEN}/svnmarinas.com/inventory/"}}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        r = curl_requests.get(f"{ENDPOINT}?page={page}&pluginId=0", **kw)
        r.raise_for_status()
        return r.json()

    def fetch_all(self) -> List[Dict]:
        recs, total = [], None
        for page in range(MAX_PAGES):
            d = self.fetch_page(page)
            total = (d.get("meta") or {}).get("total", total)
            batch = d.get("inventory") or []
            recs.extend(batch)
            if not batch or (total is not None and len(recs) >= total):
                break
            time.sleep(2)
        return recs

    def scrape(self, account: str = "svnmarinas", records: Optional[List[Dict]] = None) -> List[Dict]:
        SvnMarinasScraper.last_displayed = None
        recs = records if records is not None else self.fetch_all()
        if not recs:
            raise RuntimeError("svnmarinas: Buildout inventory.json returned no records (endpoint changed?)")
        seen, rows, stats = set(), [], {"shown": len(recs), "closed": 0, "for_sale_or_pending": 0,
                                        "in_scope": 0, "out_of_scope": [], "unreviewed": []}
        for rec in recs:
            pid = prop_id(rec)
            if pid in seen:
                continue
            seen.add(pid)
            st = card_status(rec)
            if st == "closed":
                stats["closed"] += 1
                continue
            if st == "other":
                continue
            stats["for_sale_or_pending"] += 1
            ok, deal, reviewed = qualify(rec)
            if not reviewed:
                stats["unreviewed"].append(pid)
            if not ok:
                stats["out_of_scope"].append((pid, deal))
                continue
            stats["in_scope"] += 1
            rows.append(to_row(rec, deal, account))
        SvnMarinasScraper.last_stats = stats
        SvnMarinasScraper.last_displayed = {
            "count": len(rows), "source": "counted",
            "note": f"in-scope for-sale + under-contract cards; {stats['shown']} shown = {stats['closed']} closed + "
                    f"{stats['for_sale_or_pending']} for sale/pending ({len(stats['out_of_scope'])} out of scope: "
                    "development land / slip portfolios)"}
        print(f"[svnmarinas] {len(rows)} in-scope rows; {stats}")
        return rows
