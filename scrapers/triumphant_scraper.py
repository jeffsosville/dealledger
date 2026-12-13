"""
triumphant_scraper.py - triumphanttransitionpartners.com (Triumphant Partners:
dental / medical / med spa practice transitions, Austin TX).

The /map/ page is a JS "practice finder" (custom element <ttp-practice-finder>)
that loads one public JSON feed:
    https://triumphanttransitionpartners.com/wp-json/ttp-practice-finder/v1/listings
Each item: id, title, location, states[], groups[], specialties[], status,
link (https://<domain>/listing/<slug>/), excerpt, modifiedAt.
status is Active / Sold / Not specified. The finder's DEFAULT filter is
"Active" and its header reads "N opportunities marked Active": that N is the
broker's own count, so only Active items are emitted. "Not specified" items
(no status set by the broker) are counted in last_stats, not emitted.
Sold items are emitted as status 'sold' only so a row we hold can be updated
(sold_updates_only in run_specialized).

No asking price anywhere in the feed or on the detail pages ("Patients",
"No. of Operatories" only): price is never set. Revenue appears only in the
prose excerpt and is not parsed.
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

DOMAIN = "triumphanttransitionpartners.com"
FEED_URL = "https://triumphanttransitionpartners.com/wp-json/ttp-practice-finder/v1/listings"

_STATES = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
    "colorado": "CO", "connecticut": "CT", "delaware": "DE", "district of columbia": "DC",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID", "illinois": "IL",
    "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
    "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
    "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR",
    "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC", "south dakota": "SD",
    "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT", "virginia": "VA",
    "washington": "WA", "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
}


def _state(item: Dict) -> Optional[str]:
    sts = item.get("states") or []
    if len(sts) == 1:
        return _STATES.get(str(sts[0]).strip().lower())
    return None          # none or several (multi-state platform): no single state


def to_row(item: Dict, account: str = "triumphant") -> Optional[Dict]:
    url = (item.get("link") or "").strip()
    if not url.startswith("http"):
        return None
    status = (item.get("status") or "").strip()
    sold = status.lower() == "sold"
    spec = ", ".join(item.get("specialties") or [])
    groups = " / ".join(item.get("groups") or [])
    row = format_listing(
        url, account, title=(item.get("title") or "").strip() or None,
        location=item.get("location"), state=_state(item),
        description=re.sub(r"\s+", " ", item.get("excerpt") or "").strip() or None,
        business_type=groups or None, status="sold" if sold else "active")
    row["financials_text"] = " · ".join(
        x for x in (f"Listing ID: {item.get('id')}" if item.get("id") else None,
                    f"Specialties: {spec}" if spec else None) if x) or None
    row["broker_status_text"] = status if sold else None
    return row


class TriumphantScraper:
    """run_specialized entry: TriumphantScraper().scrape(account)."""
    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def fetch_feed(self) -> Dict:
        from curl_cffi import requests as curl_requests
        kw = {"impersonate": "chrome", "timeout": 60}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        r = curl_requests.get(FEED_URL, **kw)
        if r.status_code in (403, 429):
            raise RuntimeError(f"HTTP {r.status_code} at {FEED_URL}: stop and flag")
        r.raise_for_status()
        time.sleep(2)
        return r.json()

    def scrape(self, account: str = "triumphant") -> List[Dict]:
        return self.build(self.fetch_feed(), account)

    def build(self, feed: Dict, account: str = "triumphant") -> List[Dict]:
        items = feed.get("listings") or []
        counts: Dict[str, int] = {}
        rows, sold, seen = [], [], set()
        for it in items:
            st = (it.get("status") or "Not specified").strip()
            counts[st] = counts.get(st, 0) + 1
            row = to_row(it, account)
            if not row or row["listing_url"] in seen:
                continue
            if st.lower() == "active":
                seen.add(row["listing_url"])
                rows.append(row)
            elif st.lower() == "sold":
                seen.add(row["listing_url"])
                sold.append(row)
        n = len(rows)
        TriumphantScraper.last_stats = {"items": len(items), **counts}
        TriumphantScraper.last_displayed = {
            "count": n, "source": "counted",
            "note": f"JSON feed items with status Active (the finder's default filter, "
                    f"'N opportunities marked Active'); {len(items)} items: {counts}"}
        print(f"[triumphant] {n} Active rows (+{len(sold)} sold); {TriumphantScraper.last_stats}")
        return rows + sold
