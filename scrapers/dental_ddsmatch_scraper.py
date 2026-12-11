"""
dental_ddsmatch_scraper.py — ddsmatch.com (DDSmatch dental practice transitions).

INDEX   https://ddsmatch.com/dental-practice-listings/?_sf_ppp=100&sf_paged=N
        (Search & Filter Pro, 100 cards a page, ~32 pages, back to 2003).
        Each card is a <tr> in table.dds_profile_archive:
          td.row1  ribbon span ("New Listing" / "Pending Sale") or the MATCHED placeholder image
          td.row2  h3.title p = title; h3.title a = listing code; .revenue; Operatories; Patient Count
          td.row3  VIEW PROFILE link (absent when closed), "General Location:", "State:", "Type:",
                   .opportunity (one or many of the opportunity types), .realestate
DETAIL  https://ddsmatch.com/practices/<id>/  — adds "Agent:" and prose. Opt-in (details=True),
        one request per for-sale listing.

RULES (job D1c)
  * Emit only cards whose Opportunity includes "Sale of Practice".
    Associateship / Temporary Placement / New practice Start-Up / Dental Office for Lease alone: not emitted.
    Partnership / Merger without Sale of Practice: not emitted, counted in last_stats (Jeff decides).
  * "MATCHED!" = the broker's closed label. Matched cards carry no link, so there is no URL to emit:
    counted in last_stats only, never in the displayed count.
  * Pending Sale -> status active, broker_status_text kept verbatim ("Pending Sale"). "New Listing" is a badge.
  * NO asking price on this site. Revenue -> revenue / revenue_label ("Revenue"); ranges -> revenue_low/high.
    price is never set.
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

try:
    from dental_hsdpt_scraper import dental_title
except Exception:                                   # pragma: no cover
    def dental_title(region, practice_type, state):
        head = f"{practice_type} Dental Practice" if practice_type else "Dental Practice"
        return f"{head} - {region}" if region else head

DOMAIN = "ddsmatch.com"
INDEX_URL = "https://ddsmatch.com/dental-practice-listings/"
PAGE_URL = INDEX_URL + "?_sf_ppp=100&sf_paged={n}"
MAX_PAGES = 60
PAUSE = 4.0          # s between requests; the host shows a "One moment, please..." bot check when paced at 1.6 s

OPP_TOKENS = ["Sale of Practice", "Partnership", "Merger", "Associateship", "Temporary Placement",
              "New practice Start-Up", "Dental Office for Lease"]


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _money(s: str):
    return float(s.replace(",", "")) if s else None


def parse_revenue(text: str) -> Dict:
    """'$575,000' -> point; '$500,000 - $600,000' -> low/high (revenue stays None); 'N/A' -> nothing."""
    t = _clean(text)
    nums = re.findall(r"\$\s?([\d,]+(?:\.\d+)?)", t)
    if len(nums) >= 2 and re.search(r"\d\s*(?:-|–|to)\s*\$", t):
        a, b = _money(nums[0]), _money(nums[1])
        return {"revenue": None, "revenue_low": min(a, b), "revenue_high": max(a, b)}
    if len(nums) == 1 and _money(nums[0]):
        return {"revenue": _money(nums[0]), "revenue_low": None, "revenue_high": None}
    return {"revenue": None, "revenue_low": None, "revenue_high": None}


def _field(row, label: str) -> Optional[str]:
    for p in row.find_all(["p", "div"]):
        t = _clean(p.get_text(" ", strip=True))
        if t.lower().startswith(label.lower() + ":") and len(t) < 200:
            return _clean(t.split(":", 1)[1])
    return None


def is_challenge(html: str) -> bool:
    return "One moment, please" in (html or "")[:3000] and "dds_profile_archive" not in (html or "")


def parse_cards(html: str) -> List[Dict]:
    soup = BeautifulSoup(html or "", "html.parser")
    cards = []
    for tr in soup.select("table.dds_profile_archive tr"):
        if not tr.select_one("td.row2"):
            continue
        row2, row3 = tr.select_one("td.row2"), tr.select_one("td.row3")
        text = _clean(tr.get_text(" ", strip=True))
        matched = "MATCHED!" in text
        a = tr.find("a", href=re.compile(r"/practices/[^/]+/?"))
        url = None
        code = None
        if a:
            m = re.search(r"(https?://[^/]+)?/practices/([^/?#]+)/?", a["href"])
            code = m.group(2)
            url = f"https://{DOMAIN}/practices/{code}/"
        h3s = row2.select("h3.title")
        title = _clean(h3s[0].get_text(" ", strip=True)) if h3s else None
        if h3s and len(h3s) > 1 and not code:
            code = _clean(h3s[1].get_text(" ", strip=True)) or None
        ribbon = tr.select_one(".ribbon span")
        badge = _clean(ribbon.get_text(" ", strip=True)) if ribbon else None
        opp_el = tr.select_one(".opportunity")
        opp_text = _clean(opp_el.get_text(" ", strip=True)) if opp_el else ""
        agent = None
        am = re.search(r"Agent:\s*(.*)$", opp_text)
        if am:
            agent = _clean(am.group(1)) or None
            opp_text = opp_text[:am.start()]
        opps = [t for t in OPP_TOKENS if t.lower() in opp_text.lower()]
        rev_el = tr.select_one(".revenue")
        rev_text = _clean(rev_el.get_text(" ", strip=True)) if rev_el else ""
        rev_raw = re.sub(r"^Revenue:\s*", "", rev_text, flags=re.I)
        ops = _field(row2, "Operatories")
        patients = _field(row2, "Patient Count")
        cards.append({
            "url": url, "code": code, "title": title, "badge": badge, "matched": matched,
            "opps": opps, "agent": agent, "revenue_raw": rev_raw,
            "location": _field(row3, "General Location") if row3 else None,
            "state": _field(row3, "State") if row3 else None,
            "ptype": _field(row3, "Type") if row3 else None,
            "operatories": ops, "patients": patients,
            "real_estate": bool(tr.select_one(".realestate strong")),
        })
    return cards


def parse_detail(html: str) -> Dict:
    soup = BeautifulSoup(html or "", "html.parser")
    for s in soup(["script", "style"]):
        s.decompose()
    t = _clean(soup.get_text(" ", strip=True))
    out = {"agent": None, "description": None}
    m = re.search(r"Agent:\s*(.+?)\s+Add to Matches", t)
    if m:
        out["agent"] = _clean(m.group(1))
    m = re.search(r"Community Details\s+(.+?)\s+To get more information", t)
    if m:
        out["description"] = _clean(m.group(1))[:2000]
    return out


def classify(card: Dict) -> str:
    """-> 'for_sale' | 'pending' | 'matched' | 'coming_soon' | 'partnership_only' (Partnership/Merger alone) |
    'partnership_plus_other' (no Sale of Practice; e.g. Partnership + Associateship) | 'other'"""
    if card["matched"]:
        return "matched"
    if (card["badge"] or "").lower().startswith("coming soon"):
        return "coming_soon"            # not a listing yet (rule: Coming Soon is dropped)
    if "Sale of Practice" in card["opps"]:
        return "pending" if (card["badge"] or "").lower().startswith("pending") else "for_sale"
    pm = set(card["opps"]) & {"Partnership", "Merger"}
    if pm:
        return "partnership_only" if set(card["opps"]) == pm else "partnership_plus_other"
    return "other"


def to_row(card: Dict, account: str = "ddsmatch", detail: Optional[Dict] = None) -> Dict:
    rev = parse_revenue(card["revenue_raw"])
    agent = (detail or {}).get("agent") or card.get("agent")
    facts = [f"Listing Code: {card['code']}"]
    if card["title"]:
        facts.append(f"Card Title: {card['title']}")
    if card["ptype"]:
        facts.append(f"Practice Type: {card['ptype']}")
    if card["revenue_raw"]:
        facts.append(f"Revenue: {card['revenue_raw']}")
    if card["operatories"]:
        facts.append(f"Operatories: {card['operatories']}")
    if card["patients"]:
        facts.append(f"Patient Count: {card['patients']}")
    facts.append("Opportunity: " + ", ".join(card["opps"]))
    if card["real_estate"]:
        facts.append("Real Estate For Sale")
    if agent:
        facts.append(f"Agent: {agent}")
    badge = card["badge"] or ""
    row = format_listing(
        card["url"], account, title=dental_title(card["location"] or card["title"], card["ptype"], card["state"]),
        state=card["state"], location=card["location"],
        description=(detail or {}).get("description"), business_type=card["ptype"],
        revenue=rev["revenue"], status="sold" if card["matched"] else "active")
    row.update({
        "revenue": rev["revenue"], "revenue_label": "Revenue" if card["revenue_raw"] else None,
        "revenue_low": rev["revenue_low"], "revenue_high": rev["revenue_high"],
        "financials_text": " · ".join(facts),
        "broker_status_text": "MATCHED!" if card["matched"] else (
            badge if badge.lower().startswith("pending") else None),
        "status": "sold" if card["matched"] else "active",
    })
    return row


class DentalDdsmatchScraper:
    """run_specialized entry: DentalDdsmatchScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None

    def __init__(self, details: bool = False, cache_dir: Optional[str] = None, max_details: int = 0):
        self.details = details or os.environ.get("DDSMATCH_DETAILS") == "1"
        self.max_details = max_details
        self.cache_dir = cache_dir
        self._last = 0.0

    def fetch(self, url: str) -> str:
        from curl_cffi import requests as curl_requests
        wait = PAUSE - (time.time() - self._last)
        if wait > 0:
            time.sleep(wait)
        kw = {"impersonate": "chrome", "timeout": 60}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        r = curl_requests.get(url, **kw)
        # 403/429 or the host's "One moment, please..." bot check: we don't work around a
        # challenge (CLAUDE.md). One slow-down wait and a single retry (it is rate-based and
        # cleared after ~20 s in testing); if it is still there, stop and flag.
        for delay in (30, None):
            if r.status_code not in (403, 429) and not is_challenge(r.text):
                break
            if delay is None:
                raise RuntimeError(f"CHALLENGE/HTTP {r.status_code} persists at {url}: stop and flag")
            time.sleep(delay)
            r = curl_requests.get(url, **kw)
        self._last = time.time()
        r.raise_for_status()
        return r.text

    def crawl_index(self) -> List[Dict]:
        cards, seen_codes = [], set()
        for n in range(1, MAX_PAGES + 1):
            html = self.fetch(PAGE_URL.format(n=n))
            if self.cache_dir:
                os.makedirs(self.cache_dir, exist_ok=True)
                with open(os.path.join(self.cache_dir, f"page{n}.html"), "w") as f:
                    f.write(html)
            page = parse_cards(html)
            if not page:
                break
            # MATCHED cards have no link, so only linked cards can be de-duplicated (by URL)
            new = [c for c in page if not c["url"] or c["url"] not in seen_codes]
            if not new:
                break
            seen_codes.update(c["url"] for c in new if c["url"])
            cards.extend(new)
        return cards

    def scrape(self, account: str = "ddsmatch") -> List[Dict]:
        DentalDdsmatchScraper.last_displayed = None
        cards = self.crawl_index()
        return self.build(cards, account)

    def build(self, cards: List[Dict], account: str = "ddsmatch") -> List[Dict]:
        counts: Dict[str, int] = {}
        rows, seen, ndet, sold = [], set(), 0, []
        for c in cards:
            k = classify(c)
            counts[k] = counts.get(k, 0) + 1
            if not c["url"] or c["url"] in seen:
                continue
            if k == "matched":
                # closed label; the runner writes sold rows only for URLs we already hold.
                # (On the live index MATCHED cards carry no link, so this emits nothing today.)
                if "Sale of Practice" in c["opps"]:
                    seen.add(c["url"])
                    sold.append(to_row(c, account))
                continue
            if k not in ("for_sale", "pending"):
                continue
            seen.add(c["url"])
            det = None
            if self.details and (not self.max_details or ndet < self.max_details):
                try:
                    det = parse_detail(self.fetch(c["url"]))
                    ndet += 1
                except Exception as e:  # detail is optional
                    print(f"[ddsmatch] detail failed {c['url']}: {e}")
            rows.append(to_row(c, account, det))
        n_active = len(rows)
        rows = rows + sold
        DentalDdsmatchScraper.last_stats = {"cards": len(cards), **counts, "detail_requests": ndet}
        DentalDdsmatchScraper.last_displayed = {
            "count": n_active, "source": "counted",
            "note": f"index cards (Search&Filter 100/page) with Opportunity incl. Sale of Practice, not MATCHED; "
                    f"{len(cards)} cards read, {counts.get('matched', 0)} MATCHED, "
                    f"{counts.get('partnership_only', 0)} partnership/merger-only, {counts.get('other', 0)} other"}
        print(f"[ddsmatch] {n_active} for-sale rows (+{len(sold)} sold); {DentalDdsmatchScraper.last_stats}")
        return rows
