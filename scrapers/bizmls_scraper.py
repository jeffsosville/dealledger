"""
bizmls_scraper.py — BizMLS (bizmls.com), the Florida business-broker MLS.

DECISION (Jeff, 2026-12-01; claude/bizmls-decision-2026-12-01.md)
BizMLS changes from "discovery seed only" to a Florida listing source. It is
broker-only (BizMLS Services, Inc.: "Businesses for Sale are exclusively
offered through professional Business Brokers"), public (the search member
brokers embed needs no login; no robots.txt, no terms page), and every detail
listing number carries the listing office. Each row is credited to that
OFFICE (Jeff, Dec 1: office-level credit, no agent).

ATTRIBUTION (corrected Dec 1 2026)
The agent block on a detail page is NOT the listing broker: it shows the member
whose widget (folder=) is being viewed (through Suncoast's folder every listing
showed Suncoast), and through the public BIZMLS folder it is empty. The middle
segment of the listing number is the listing office (BBF-400-04448 -> office
400 = Crowne Atlantic; 4130 = Gutier Brokers; 439 = TransWorld Orlando). The
office name and home page come from that office's own member page
(a-bus2.asp?folder=bbf-<office>&src=bus-all: <title> and outbound links);
offices whose page gives no usable name are credited "BizMLS member office N".

HOW THE SITE WORKS
  search   POST /cgi-bin/a-bus2.asp?forsale=go   (one-line view, 100/page,
           PageIndex="Page N"; "Displaying Listings(s) a to b of N Total")
  detail   GET  /cgi-bin/a-bus-d.asp?folder=..&disp=ah&LIST_NUMBER=BBF-xxx-xxxxx
           &gen_hp=&list=listings&coop=&osplist=go&returnpos=1&PageIndex=1
           (GET without folder= returns a VBScript 500)
  folder=  only changes the page branding; any member folder returns the
           whole state. FOLDER below is the one used while building this.

WHAT THIS EMITS (format_listing shape + broker attribution)
  url            the detail URL above (identity = LIST_NUMBER)
  title          "<Detail> - <County> County, FL" (Detail = the broker's
                 business type, e.g. "Tax Practice")
  price / revenue (Sales) / cash_flow (Disc Earn)
  business_type  Category (e.g. "Accounting")
  broker_name    ALWAYS "BizMLS member office <N>" (Jeff, Dec 2 2026): office
                 page titles are unreliable ("Listings Report", SEO strings).
                 The page title, parsed name and home page go to the
                 bizmls_office table instead, for the office-to-firm mapping.
  description    "Listed on BizMLS by BizMLS member office <N>. Down payment
                 $X. <broker's description>"
  broker_status_text  verbatim label ("Contract Pending"); status stays active

NOT EMITTED (counted)
  * new franchises / start-ups — searched with disp_cat=est (established only)
  * categories REAL PROPERTY / REAL ESTATE RELATED (land, buildings)
  * listings whose office is a broker we already crawl directly (office home
    page on a 4_producing domain, or a franchise we crawl ourselves, e.g.
    TransWorld): the direct row wins (dedupe)
  * non-US / non-Florida rows

displayed_count: the "of N Total Listing(s)" on the established-only search,
source 'stated'. Compared against active rows emitted + excluded rows is
logged in the note.
"""

import os
import re
import time
import random
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional, Set
from urllib.parse import urlparse

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing, _proxy_creds
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

    def _proxy_creds():
        return "", "", ""

log = logging.getLogger(__name__)

BASE = "https://bizmls.com/cgi-bin/"
# Search runs through a member folder (the search form needs one); detail pages
# and stored URLs use the public BIZMLS folder, which shows no member contact.
FOLDER = os.environ.get("BIZMLS_FOLDER", "bbf-1253001")
DETAIL_FOLDER = "BIZMLS"
OFFICE_URL = BASE + "a-bus2.asp?folder=bbf-{office}&src=bus-all"
# Franchises we crawl ourselves (specialized scrapers): their BizMLS offices
# are skipped even when the office page has no link to a producing domain.
DIRECT_NAMES = ("transworld", "sunbelt", "murphy business", "vr business",
                "first choice business", "fcbb", "hedgestone", "we sell restaurants",
                "vested business", "link business")
# Offices confirmed (by a matched listing) to be a franchise we crawl directly,
# for offices whose page gives no usable name. office id -> producing domain.
# 8940 = Transworld (Jeff 2026-12-07): BBF-8940-111712 is Transworld listing
# 3353-111712, Medical Practice Polk County, same price / sales / SDE.
DIRECT_OFFICE_IDS = {"8940": "tworld.com"}
GENERIC_TITLES = re.compile(r"^(bizmls\b|florida business(es)? for sale|business(es)? for sale|listings?$)", re.I)
SEARCH_URL = BASE + "a-bus2.asp?forsale=go"
DETAIL_URL = (BASE + "a-bus-d.asp?folder={folder}&disp=ah&LIST_NUMBER={ln}"
              "&gen_hp=&list=listings&coop=&osplist=go&returnpos=1&PageIndex=1")
ACCOUNT = "40100"
EXCLUDED_CATEGORIES = ("real property", "real estate related")
# BizMLS files some OPERATING businesses under the real-estate categories
# (property management, home inspection, appraisal, surveying, vacation-rental
# management, a business sold with its building / land). Dec 12 (J6): the whole
# category was dropped, 65 of 554 unlisted listings. A listing in those
# categories is kept when its BizMLS sub-type (Detail) names an operating
# business; land, buildings, leases, development sites, income-property and
# mobile-home-park listings stay out ("qualify the deal", Nov 11 land rule).
OPERATING_DETAIL = re.compile(
    r"property management|inspection|appraisal|surveyor|vacation|short.?term rental"
    r"|property with business|truck stop|restaurant lease", re.I)
# Property-management sub-type used for a portfolio of owned rental homes.
PORTFOLIO_TEXT = re.compile(r"investment propert|single[- ]family rental homes package", re.I)
WORKERS = int(os.environ.get("BIZMLS_WORKERS", "3"))
PAUSE = float(os.environ.get("BIZMLS_PAUSE", "1.0"))
MAX_DETAILS = int(os.environ.get("BIZMLS_MAX_DETAILS", "5000"))


def _clean(s: Optional[str]) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _num(s: Optional[str]) -> Optional[float]:
    m = re.search(r"-?\d[\d,]*(?:\.\d+)?", s or "")
    if not m:
        return None
    v = float(m.group(0).replace(",", ""))
    return v if v > 0 else None


def search_params(page: int) -> Dict[str, str]:
    """POST body for one page of the established-only Florida search."""
    return {
        "org": "bbf", "gen_hp": "", "disp": "ah", "adstr": "BBF", "folder": FOLDER,
        "org_only": "no", "dual_org": "no", "process": "search", "src": "bus-all",
        "forsale": "go", "openlist": "no", "howdisplay": "ol", "cutpaste": "no",
        "list": "listings", "sp": "", "block_tested": "true", "disp_cat": "est",
        "state1": "", "evisa_qualified": "", "relocate": "", "h_based": "",
        "franchise": "", "sba_pq": "", "re_nincl": "", "re_incl": "", "re_avail": "",
        "usealt": "", "category": "00.00", "pricemin": "-99999999",
        "pricemax": "999999999", "down": "999999999", "netmax": "999999999",
        "net_income": "-999999999", "salesmin": "-999999999",
        "salesmax": "999999999", "seller_fin": "", "keyword": "", "country": "USA",
        "state": "FLORIDA", "sic_code": "", "days_changed": "", "rpp": "100",
        "PageIndex": f"Page {page}",
    }


def parse_search_page(html: str) -> Dict:
    """{'total': int|None, 'rows': [{'list_number','location','label','detail',
    'price','down','disc_earn','sales'}]} from a one-line results page."""
    soup = BeautifulSoup(html or "", "html.parser")
    text = soup.get_text(" ")
    m = re.search(r"of\s+([\d,]+)\s+Total\s+Listing", text, re.I)
    total = int(m.group(1).replace(",", "")) if m else None
    rows, seen = [], set()
    for a in soup.select("a.srchpg2txt[onclick*=LIST_NUMBER]"):
        ln = _clean(a.get_text())
        if not re.match(r"^[A-Z]+-\d+-\d+$", ln) or ln in seen:
            continue
        tr = a.find_parent("tr")
        if tr is None:
            continue
        seen.add(ln)
        tds = tr.find_all("td", recursive=False)
        loc = _clean(tds[1].get_text(" ")) if len(tds) > 1 else ""
        label, detail = "", ""
        if len(tds) > 2:
            msg = tds[2].find(class_="srchmsgtxt")
            if msg:
                label = _clean(msg.get_text(" ")).strip("* ").strip()
                msg.extract()
            detail = _clean(tds[2].get_text(" "))
        nums = [_clean(td.get_text(" ")) for td in tds[3:7]]
        nums += [""] * (4 - len(nums))
        rows.append({"list_number": ln, "location": loc, "label": label,
                     "detail": detail, "price": _num(nums[0]), "down": _num(nums[1]),
                     "disc_earn": _num(nums[2]), "sales": _num(nums[3])})
    return {"total": total, "rows": rows}


def _label_value(soup: BeautifulSoup, label: str) -> Optional[str]:
    """Value cell for a 'Label : value' row in the detail grid."""
    for b in soup.find_all("b"):
        if _clean(b.get_text()).rstrip(":").strip().lower() == label.lower():
            td = b.find_parent("td")
            if not td:
                continue
            sib = td.find_next_sibling("td")              # the ':' cell
            val = sib.find_next_sibling("td") if sib else None
            if val is not None:
                return _clean(val.get_text(" ")) or None
    return None


def parse_detail(html: str) -> Dict:
    """Fields + broker attribution from one detail page."""
    soup = BeautifulSoup(html or "", "html.parser")
    out = {k: _label_value(soup, k) for k in
           ("Category", "Detail", "Price", "County", "Down", "State/Prov.",
            "Disc Earn", "Country", "Sales")}
    label = ""
    for m in soup.find_all(class_="srchmsgtxt"):      # "*Contract Pending*"; skip the
        t = _clean(m.get_text(" "))                   # "Pictures:" and agent banners
        if t.startswith("*"):
            label = t.strip("* ").strip()
            break
    out["label"] = label

    # Description: the first single-cell table after the grid that holds a <p>.
    desc = ""
    for td in soup.find_all("td", class_="display"):
        p = td.find("p")
        if p and len(_clean(p.get_text(" "))) > 20:
            desc = _clean(p.get_text(" "))
            break
    out["description"] = desc

    return out


def _titlecase(s: Optional[str]) -> Optional[str]:
    if not s:
        return s
    if s.isupper():
        small = {"of", "and", "the", "&"}
        words = s.lower().split()
        return " ".join(w if (i and w in small) else
                        (w.upper() if w in ("llc", "inc", "inc.", "pa", "llc.") else w.capitalize())
                        for i, w in enumerate(words))
    return s


def home_domain(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    u = url if "://" in url else "http://" + url
    d = (urlparse(u).netloc or "").lower().split(":")[0]
    return d[4:] if d.startswith("www.") else (d or None)


def office_id(list_number: str) -> Optional[str]:
    """BBF-400-04448 -> '400' (the listing office)."""
    m = re.match(r"^[A-Z]+-(\d+)-\d+$", list_number or "")
    return m.group(1) if m else None


def parse_office_page(html: str) -> Dict:
    """{'name', 'home_page'} from a member office's folder page. The <title> is
    'Florida Businesses - <Name> - Business Brokers - Listings', '<Name> -
    Listings' or just '<Name>'; blank or generic titles give no name."""
    soup = BeautifulSoup(html or "", "html.parser")
    t = _clean(soup.title.get_text() if soup.title else "")
    page_title = t or None
    m = re.match(r"(?i)^florida businesses\s*-\s*(.+?)\s*-\s*business brokers", t)
    name = m.group(1) if m else re.sub(r"(?i)\s*-\s*listings$", "", t)
    name = _clean(name)
    if not name or GENERIC_TITLES.match(name) or len(name) > 80:
        name = None
    home = None
    for a in soup.find_all("a", href=re.compile(r"^https?://", re.I)):
        h = a["href"].strip()
        if "bizmls" not in h.lower():
            home = h
            break
    return {"name": _titlecase(name) if name else None, "home_page": home,
            "page_title": page_title}


def office_label(oid: Optional[str]) -> Optional[str]:
    return f"BizMLS member office {oid}" if oid else None


def is_direct(office: Dict, producing: Set[str], oid: Optional[str] = None) -> bool:
    """True when this office is a broker we already crawl directly."""
    if oid and oid in DIRECT_OFFICE_IDS:
        return True
    d = home_domain(office.get("home_page"))
    if d and any(d == p or d.endswith("." + p) for p in producing):
        return True
    n = (office.get("name") or "").lower()
    return any(x in n for x in DIRECT_NAMES)


def is_excluded_category(s: Dict, d: Dict) -> bool:
    """True for land / buildings / leases / development / property portfolios.
    Operating businesses BizMLS files under REAL PROPERTY / REAL ESTATE RELATED
    stay in (see OPERATING_DETAIL)."""
    cat = (d.get("Category") or "").lower()
    if not any(x in cat for x in EXCLUDED_CATEGORIES):
        return False
    detail = d.get("Detail") or s.get("detail") or ""
    if not OPERATING_DETAIL.search(detail):
        return True
    if "lease" in detail.lower():                  # vacated / empty building vs a running restaurant
        if not ((_num(d.get("Sales")) or s.get("sales")) or (_num(d.get("Disc Earn")) or s.get("disc_earn"))):
            return True
    if PORTFOLIO_TEXT.search(d.get("description") or ""):
        return True
    return False


def to_row(s: Dict, d: Dict, office: Optional[Dict] = None) -> Optional[Dict]:
    """One format_listing row, or None when out of scope."""
    if is_excluded_category(s, d):
        return None
    if (d.get("Country") or "USA").upper() not in ("USA", "US"):
        return None
    if (d.get("State/Prov.") or "Florida").lower() not in ("florida", "fl"):
        return None
    county = d.get("County") or ""
    if county.lower() in ("all", "withheld", ""):
        county = ""
    kind = d.get("Detail") or s.get("detail") or d.get("Category") or "Business"
    place = f"{county} County, FL" if county else "Florida"
    title = f"{kind} - {place}"
    office = office or {}
    oid = office_id(s["list_number"])
    who = office_label(oid)
    lead = [f"Listed on BizMLS by {who or 'a BizMLS member broker'}."]
    down = _num(d.get("Down")) or s.get("down")
    if down:
        lead.append(f"Down payment ${int(down):,}.")
    desc = " ".join(lead + ([d["description"]] if d.get("description") else []))
    label = d.get("label") or s.get("label") or ""
    row = format_listing(
        DETAIL_URL.format(folder=DETAIL_FOLDER, ln=s["list_number"]),
        ACCOUNT,
        title=title,
        price=_num(d.get("Price")) or s.get("price"),
        revenue=_num(d.get("Sales")) or s.get("sales"),
        cash_flow=_num(d.get("Disc Earn")) or s.get("disc_earn"),
        location=place,
        state="FL",
        description=desc,
        business_type=d.get("Category") or None,
        status="active",
    )
    row["description"] = desc[:2000]          # format_listing cuts to 500
    row["broker_name"] = who                     # office label only, never the page title
    row["broker_home_page"] = office.get("home_page")
    row["list_number"] = s["list_number"]
    row["bizmls_office"] = oid
    if label and not re.match(r"(?i)^(new|active|for sale)$", label):
        row["broker_status_text"] = label
    return row


class BizMLSScraper:
    """run_specialized entry: BizMLSScraper().scrape(skip_domains)."""

    last_displayed: Optional[Dict] = None
    last_offices: Dict[str, Dict] = {}

    def _session(self):
        from curl_cffi import requests as curl_requests
        s = curl_requests.Session(impersonate="chrome")
        user, pw, host = _proxy_creds()
        if user and pw:
            sid = f"bm{random.randint(100000, 999999)}"
            p = f"http://{user}__cr.us;sessid.{sid}:{pw}@{host}"
            s.proxies = {"http": p, "https": p}
        return s

    def _get(self, s, method: str, url: str, **kw) -> str:
        last = None
        for attempt in range(3):
            try:
                r = s.request(method, url, timeout=45, **kw)
                if r.status_code == 200:
                    return r.text
                last = f"HTTP {r.status_code}"
            except Exception as e:                      # network / proxy hiccup
                last = f"{type(e).__name__}: {e}"
            time.sleep(2 + attempt * 3)
        raise RuntimeError(f"{method} {url[:90]}: {last}")

    def search_all(self, s) -> Dict:
        first = parse_search_page(self._get(s, "POST", SEARCH_URL, data=search_params(1)))
        total = first["total"] or len(first["rows"])
        rows = list(first["rows"])
        pages = (total + 99) // 100
        for p in range(2, pages + 1):
            time.sleep(PAUSE)
            rows += parse_search_page(
                self._get(s, "POST", SEARCH_URL, data=search_params(p)))["rows"]
        uniq = {r["list_number"]: r for r in rows}
        return {"total": total, "rows": list(uniq.values()), "pages": pages}

    def scrape(self, skip_domains: Optional[Set[str]] = None) -> List[Dict]:
        BizMLSScraper.last_displayed = None
        BizMLSScraper.last_offices = {}
        skip_domains = {d.lower() for d in (skip_domains or set())}
        s = self._session()
        found = self.search_all(s)
        summaries = found["rows"][:MAX_DETAILS]
        log.info(f"[bizmls] search: {len(found['rows'])} listings on {found['pages']} pages "
                 f"(stated {found['total']})")

        def one(summary):
            sess = self._session()
            time.sleep(PAUSE * random.uniform(0.5, 1.5))
            try:
                html = self._get(sess, "GET", DETAIL_URL.format(folder=DETAIL_FOLDER,
                                                                ln=summary["list_number"]))
                return summary, parse_detail(html), None
            except Exception as e:
                return summary, None, str(e)

        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            results = list(ex.map(one, summaries))

        offices: Dict[str, Dict] = {}
        for oid in sorted({office_id(x["list_number"]) for x in summaries} - {None}):
            time.sleep(PAUSE)
            try:
                offices[oid] = parse_office_page(self._get(s, "GET", OFFICE_URL.format(office=oid)))
            except Exception as e:
                log.warning(f"[bizmls] office {oid} page failed: {e}")
                offices[oid] = {"name": None, "home_page": None}
        counts: Dict[str, int] = {}
        for x in summaries:
            o = office_id(x["list_number"])
            if o:
                counts[o] = counts.get(o, 0) + 1
        for oid, o in offices.items():
            o["listings_seen"] = counts.get(oid, 0)
        BizMLSScraper.last_offices = offices
        named = sum(1 for o in offices.values() if o.get("name"))
        log.info(f"[bizmls] {len(offices)} listing offices, {named} with a usable name")

        rows, n_err, n_scope, n_dupe = [], 0, 0, 0
        for summary, d, err in results:
            if d is None:
                n_err += 1
                continue
            oid = office_id(summary["list_number"])
            office = offices.get(oid) or {}
            if is_direct(office, skip_domains, oid):
                n_dupe += 1
                continue
            r = to_row(summary, d, office)
            if r is None:
                n_scope += 1
                continue
            rows.append(r)
        if n_err > 0.2 * max(1, len(summaries)):
            raise RuntimeError(f"bizmls: {n_err} of {len(summaries)} detail pages failed")
        BizMLSScraper.last_displayed = {
            "count": found["total"] - n_scope - n_dupe, "source": "stated",
            "note": (f"BizMLS established-only FL search states {found['total']}; "
                     f"minus {n_scope} out of scope (real property / non-FL) and "
                     f"{n_dupe} from brokers crawled directly; {n_err} detail pages failed")}
        brokers = len({r.get("bizmls_office") for r in rows})
        print(f"[bizmls] {len(rows)} listings from {brokers} offices "
              f"(stated {found['total']}, {n_scope} out of scope, {n_dupe} direct-crawled "
              f"broker, {n_err} detail errors)")
        return rows

    @staticmethod
    def save_offices(supabase_url: str, service_key: str) -> int:
        """Upsert this run's offices into bizmls_office (page title, parsed
        name, home page, listings seen). Never touches firm_domain/mapped_by,
        which the office-to-firm mapping fills. Best effort: returns rows sent."""
        offices = BizMLSScraper.last_offices or {}
        if not offices or not service_key:
            return 0
        import requests
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc).isoformat()
        body = [{"office_id": oid, "page_title": o.get("page_title"),
                 "parsed_name": o.get("name"), "home_page": o.get("home_page"),
                 "listings_seen": o.get("listings_seen"), "last_seen": now}
                for oid, o in sorted(offices.items())]
        h = {"apikey": service_key, "Authorization": f"Bearer {service_key}",
             "Content-Type": "application/json",
             "Prefer": "resolution=merge-duplicates,return=minimal"}
        r = requests.post(f"{supabase_url}/rest/v1/bizmls_office?on_conflict=office_id",
                          headers=h, json=body, timeout=60)
        if r.status_code >= 300:
            log.warning(f"[bizmls] bizmls_office upsert failed: HTTP {r.status_code} {r.text[:200]}")
            return 0
        return len(body)
