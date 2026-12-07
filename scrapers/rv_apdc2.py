"""apd-c2 (2026-12-06): readers for approved Class C brokers whose listings are
not in the page's own cards.

usapoolroutesales.com (WordPress/Elementor): every state page
(/listings/<state>/) embeds 4-5 PUBLISHED GOOGLE SHEETS as iframes (regions + a
Sold sheet). The static HTML holds no listing text, so V6 saw NO_PATTERN. Each
sheet's `.../pub?output=csv` is a plain-200 CSV with the broker's own columns
(Listing #, Status, Location, Price, Accounts, ... Monthly Billing).
  * identity  = the broker's Listing # (FL1914): url = <state page>#<Listing #>;
    price/status are never part of it (principle 4);
  * status    = the Status column through listing_status ("For Sale"/"Pending"
    -> active; "SOLD!" is positive evidence -> sold rows are NOT emitted: the
    Sold sheets are archives of hundreds of rows, they count nowhere);
  * states    = the seven /listings/<state>/ pages linked from the nav, read
    from whichever state page the registry row points at;
  * count     = for-sale + pending rows over every sheet (stated through
    cr_w3_platforms.note_displayed).
Domain-gated; any other domain returns None.
"""
from __future__ import annotations

import csv
import io
import re
import time
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup
from urllib.parse import urljoin

import cr_w3_platforms as _w3

USAPOOL = "usapoolroutesales.com"
_STATE_RE = re.compile(r'https?://(?:www\.)?usapoolroutesales\.com/listings/([a-z-]+)/', re.I)
_SHEET_RE = re.compile(r'<iframe[^>]+src="(https://docs\.google\.com/spreadsheets/d/e/[^"/]+)/pubhtml', re.I)


def _get(url):
    ua = (_w3._H.get("user_agents") or ["Mozilla/5.0"])[0]
    try:
        r = requests.get(url, headers={"User-Agent": ua}, timeout=30)
        return r.status_code, r.text
    except Exception as e:
        return 0, str(e)


def sheet_ids(html: str):
    return list(dict.fromkeys(_SHEET_RE.findall((html or "").replace("&amp;", "&"))))


def state_slugs(html: str):
    return list(dict.fromkeys(s.lower() for s in _STATE_RE.findall(html or "")))


def parse_sheet_csv(text: str):
    """CSV text -> list of dicts keyed by header; drops the 'string,string,...' type row
    and rows without a Listing #."""
    rows = list(csv.reader(io.StringIO(text or "")))
    if not rows:
        return []
    head = [h.strip().lower() for h in rows[0]]
    if not head or not head[0].startswith("listing"):
        return []
    out = []
    for r in rows[1:]:
        d = {head[i]: (r[i].strip() if i < len(r) else "") for i in range(len(head))}
        num = d.get(head[0], "")
        if not re.match(r"^[A-Za-z]{1,3}\d{2,6}$", num):
            continue
        d["_num"] = num.upper()
        out.append(d)
    return out


def handler_usapool(url, html, broker_name, fetcher):
    domain = _w3._bare(urlparse(url).netloc)
    if domain != USAPOOL:
        return None
    here = _STATE_RE.search(url)
    pages = {}                                   # state slug -> html
    if here:
        pages[here.group(1).lower()] = html
    for slug in state_slugs(html):
        if slug in pages:
            continue
        status, text = _get(f"https://{USAPOOL}/listings/{slug}/")
        time.sleep(0.5)
        if status == 200:
            pages[slug] = text
    seen, out, sold_dropped, sheets, bad = set(), [], 0, 0, []
    for slug, page in sorted(pages.items()):
        for sid in sheet_ids(page):
            status, text = _get(f"{sid}/pub?output=csv")
            time.sleep(0.5)
            sheets += 1
            if status != 200:
                bad.append(f"{slug}:{status}")
                continue
            for d in parse_sheet_csv(text):
                num = d["_num"]
                if num in seen:
                    continue
                seen.add(num)
                st, label = _w3._status(d.get("status", ""), domain)
                if st != "active":               # SOLD / DROP: archive rows are not emitted
                    sold_dropped += 1
                    continue
                loc = d.get("location", "")
                accts = d.get("accounts", "")
                title = f"Pool Route {num} - {loc}"[:200] if loc else f"Pool Route {num}"
                row = _w3._mk(url, broker_name, title=title,
                              detail_url=f"https://{USAPOOL}/listings/{slug}/#{num}",
                              asking_price=_w3.money(d.get("price")),
                              state=_w3.state_code(slug.replace("-", " ")),
                              city=loc.split(",")[0].strip() or None,
                              description=" | ".join(x for x in (
                                  f"Accounts: {accts}" if accts else "",
                                  f"Income: {d['income']}" if d.get("income") else "",
                                  f"Monthly billing: {d['monthly billing']}" if d.get("monthly billing") else "") if x)
                              or title)
                row["source_listing_id"] = num
                row["status"] = "active"
                if label:
                    row["broker_status_text"] = label
                out.append(row)
    if bad:                                      # a sheet that did not load makes the count unknowable
        print(f"   usapool: {len(bad)} sheet(s) failed ({', '.join(bad)}) - not emitting a partial list")
        _w3.SCOPE_LOG.setdefault(domain, []).append(("sheets", f"failed: {bad}"))
        return None
    _w3.note_displayed(domain, len(out), f"{len(out)} For Sale/Pending rows over {sheets} sheet(s), "
                       f"{len(pages)} state page(s); {sold_dropped} sold rows not emitted", "published Google Sheets")
    print(f"   usapool: {len(out)} for sale/pending over {sheets} sheets / {len(pages)} states "
          f"({sold_dropped} sold not emitted)")
    return out or None


# ---------------------------------------------------------------------------
# landscapedepotinvestments.com (custom PHP). One results page (no pager; V6's
# guessed ?page=N returned the same 12 rows, 41+ "pages", then TITLE_REPETITION).
# Row = <a href="business-summary.php?id=N"> wrapping .search-result-list-row-wrap:
# Listing ID | County/State | Type | Price | Net Profit | Assets | Gross Sales, with
# the headline in an <h3> and a teaser. Sold listings sit on a separate page.
# Identity = the business-summary.php?id=N url (the broker's own id, no price).
# ---------------------------------------------------------------------------
LDI = "landscapedepotinvestments.com"


def parse_ldi(html: str):
    soup = BeautifulSoup(html or "", "html.parser")
    out = []
    for a in soup.find_all("a", href=re.compile(r"business-summary\.php\?id=\d+")):
        wrap = a.select_one(".search-result-list-row-wrap")
        if not wrap:
            continue
        cell = lambda cls: (wrap.select_one(f".search-list-item-{cls}-item") or wrap.select_one("._none"))
        txt = lambda cls: (cell(cls).get_text(" ", strip=True) if cell(cls) else "")
        h3 = wrap.select_one(".search-result-business-info h3")
        tz = wrap.select_one(".search-result-business-info-bottom")
        out.append({"href": a["href"], "listing_id": txt("id"), "county_state": txt("county"),
                    "type": txt("type"), "price": txt("price"), "profit": txt("profit"),
                    "sales": txt("sales"), "title": h3.get_text(" ", strip=True) if h3 else "",
                    "teaser": tz.get_text(" ", strip=True) if tz else ""})
    return out


def handler_ldi(url, html, broker_name, fetcher):
    domain = _w3._bare(urlparse(url).netloc)
    if domain != LDI:
        return None
    cards = parse_ldi(html)
    if not cards:
        return None
    out, seen = [], set()
    for c in cards:
        full = urljoin(url, c["href"])
        if full in seen or not c["title"]:
            continue
        seen.add(full)
        parts = [x.strip() for x in c["county_state"].split(",")]
        row = _w3._mk(url, broker_name, title=c["title"], detail_url=full,
                      asking_price=_w3.money(c["price"]), cash_flow=_w3.money(c["profit"]),
                      revenue=_w3.money(c["sales"]),
                      state=_w3.state_code(parts[-1]) if parts else None,
                      city=parts[0] if len(parts) > 1 else None,
                      description=c["teaser"] or c["title"])
        row["source_listing_id"] = c["listing_id"] or None
        row["status"] = "active"
        out.append(row)
    _w3.note_displayed(domain, len(out), f"{len(out)} rows on the single results page", "results page rows")
    print(f"   landscapedepot: {len(out)} rows (single page, no pager)")
    return out or None


HANDLERS = [("docs.google.com/spreadsheets", handler_usapool),
            ("search-result-list-row-wrap", handler_ldi)]


def install(api_handlers: list) -> None:
    have = {id(h) for _s, h in api_handlers}
    for sig, fn in HANDLERS:
        if id(fn) not in have:
            api_handlers.append((sig, fn))
