"""
bizmls_scraper.py — BizMLS (bizmls.com), the Florida business-broker MLS.

DECISION (Jeff, 2026-12-01; claude/bizmls-decision-2026-12-01.md)
BizMLS changes from "discovery seed only" to a Florida listing source. It is
broker-only (BizMLS Services, Inc.: "Businesses for Sale are exclusively
offered through professional Business Brokers"), public (the search member
brokers embed needs no login; no robots.txt, no terms page), and every detail
page names the listing broker. Each row is written with the LISTING BROKER's
name, the agent, and the broker's own home page, never as a BizMLS listing.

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
  broker_name    listing brokerage (e.g. "Suncoast Business Consultants")
  contact_name / contact_phone  listing agent
  description    "Listed by <brokerage> (<agent>), <home page>. Down payment
                 $X. <broker's description>"
  broker_status_text  verbatim label ("Contract Pending"); status stays active

NOT EMITTED (counted)
  * new franchises / start-ups — searched with disp_cat=est (established only)
  * categories REAL PROPERTY / REAL ESTATE RELATED (land, buildings)
  * listings whose broker home page is a broker we already crawl directly
    (broker_sources 4_producing): the direct row wins (dedupe)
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
FOLDER = os.environ.get("BIZMLS_FOLDER", "bbf-1253001")
SEARCH_URL = BASE + "a-bus2.asp?forsale=go"
DETAIL_URL = (BASE + "a-bus-d.asp?folder={folder}&disp=ah&LIST_NUMBER={ln}"
              "&gen_hp=&list=listings&coop=&osplist=go&returnpos=1&PageIndex=1")
ACCOUNT = "40100"
EXCLUDED_CATEGORIES = ("real property", "real estate related")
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

    # Broker block: the table after "The listing agent is ..." banner.
    agent = brokerage = phone = home = None
    banner = soup.find(string=re.compile(r"listing agent is", re.I))
    tbl = banner.find_parent().find_next("table") if banner else None
    if tbl:
        left = [_clean(td.get_text(" ")) for td in tbl.find_all("td", attrs={"width": "48%"})]
        left = [x for x in left if x]
        if left:
            agent = re.sub(r",?\s*LIC\..*$", "", left[0], flags=re.I).strip(" ,") or None
        # brokerage = first left-column line after the agent that is not a role
        for x in left[1:]:
            if x.upper() in ("BROKER", "AGENT", "ASSOCIATE", "SALES ASSOCIATE", "OWNER",
                             "PRESIDENT", "BROKER ASSOCIATE", "BROKER/OWNER"):
                continue
            if re.match(r"^\d", x):
                break
            brokerage = x
            break
        for lbl in ("Agent Direct", "Office", "Cell"):
            v = _label_value(tbl, lbl)
            if v and re.search(r"\d{3}", v):
                phone = v
                break
        a = tbl.find("a", href=re.compile(r"^https?://", re.I))
        if a and "bizmls" not in a["href"].lower():
            home = a["href"].strip()
    out.update(agent=agent, brokerage=_titlecase(brokerage), phone=phone,
               home_page=home)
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


def to_row(s: Dict, d: Dict) -> Optional[Dict]:
    """One format_listing row, or None when out of scope."""
    cat = (d.get("Category") or "").lower()
    if any(x in cat for x in EXCLUDED_CATEGORIES):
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
    lead = []
    who = d.get("brokerage") or "a Florida business broker"
    if d.get("agent"):
        who += f" ({_titlecase(d['agent'])})"
    lead.append(f"Listed by {who}" + (f", {d['home_page']}." if d.get("home_page") else "."))
    down = _num(d.get("Down")) or s.get("down")
    if down:
        lead.append(f"Down payment ${int(down):,}.")
    desc = " ".join(lead + ([d["description"]] if d.get("description") else []))
    label = d.get("label") or s.get("label") or ""
    row = format_listing(
        DETAIL_URL.format(folder=FOLDER, ln=s["list_number"]),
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
    row["broker_name"] = d.get("brokerage") or None
    row["contact_name"] = _titlecase(d.get("agent"))
    row["contact_phone"] = d.get("phone")
    row["broker_home_page"] = d.get("home_page")
    row["list_number"] = s["list_number"]
    if label and not re.match(r"(?i)^(new|active|for sale)$", label):
        row["broker_status_text"] = label
    return row


class BizMLSScraper:
    """run_specialized entry: BizMLSScraper().scrape(skip_domains)."""

    last_displayed: Optional[Dict] = None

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
                html = self._get(sess, "GET", DETAIL_URL.format(folder=FOLDER,
                                                                ln=summary["list_number"]))
                return summary, parse_detail(html), None
            except Exception as e:
                return summary, None, str(e)

        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            results = list(ex.map(one, summaries))

        rows, n_err, n_scope, n_dupe = [], 0, 0, 0
        for summary, d, err in results:
            if d is None:
                n_err += 1
                continue
            if home_domain(d.get("home_page")) in skip_domains:
                n_dupe += 1
                continue
            r = to_row(summary, d)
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
        brokers = len({r.get("broker_name") for r in rows})
        print(f"[bizmls] {len(rows)} listings from {brokers} brokerages "
              f"(stated {found['total']}, {n_scope} out of scope, {n_dupe} direct-crawled "
              f"broker, {n_err} detail errors)")
        return rows
