"""apd-c3 (2026-12-06): readers for approved Class C brokers whose listings are not in
cards V6's generic path can use. Every handler is domain-gated (any other domain
returns None) and returns only rows the broker's own page shows as for sale or pending.

  cabizopps.com            Divi text tiles between "Active Listings" and "Sold Listings"
  chiroequity.com          one block per practice, split on <hr>; images/sold.png = sold
  graphicartsadvisors.com  Wix repeaters (server-rendered) under h6 section headings
  cpasales.com             Wix "Table Master" iframes: a csvString inside the iframe HTML,
                           fetched with the site's own access-token instance + Referer
  businessacquisition.com  Business Brokers CRM (verticacrm) search API, same call the
                           /search/ page makes

Identity rules (principle 4): never price / status / revenue in the url.
Status rules (principle 14): a row is written active only on positive evidence from the
page (it sits in a for-sale section, or its status text says available / pending /
under LOI); sold, on hold, coming soon are not emitted.
"""
from __future__ import annotations

import csv
import io
import json
import re
import time
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup

import cr_w3_platforms as _w3

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"


def _slug(text: str, n: int = 80) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (text or "").lower()).strip("-")[:n]


def _clean(t) -> str:
    return re.sub(r"\s+", " ", str(t or "").replace("\xa0", " ")).strip()


def _dom(url: str) -> str:
    return _w3._bare(urlparse(url).netloc)


# ---------------------------------------------------------------------------
# cabizopps.com (Manion & Associates, Divi). /active-listing/ lists 4 tiles as text:
#   <a>Title</a> / <h4>$price</h4> / <p>location</p>. Every tile links to /contact-us/,
# so the url cannot be the link: identity = the page url + #<slug of the title>.
# ---------------------------------------------------------------------------
CABIZOPPS = "cabizopps.com"


def parse_cabizopps(html: str):
    soup = BeautifulSoup(html or "", "html.parser")
    out, in_active = [], False
    for t in soup.select(".et_pb_text_inner"):
        txt = _clean(t.get_text(" "))
        if re.match(r"^Active Listings\b.*current list of active", txt, re.I):
            in_active = True
            continue
        if re.match(r"^Sold Listings\b", txt, re.I):
            break
        if not in_active:
            continue
        h4, a = t.find("h4"), t.find("a")
        if not h4 or not a or not _w3.money(h4.get_text()):
            continue
        extra = [_clean(p.get_text(" ")) for p in t.find_all("p") if p is not a.find_parent("p")]
        extra = [e for e in extra if e]
        out.append({"title": _clean(a.get_text(" ")), "price": h4.get_text(), "extra": extra})
    return out


def handler_cabizopps(url, html, broker_name, fetcher):
    if _dom(url) != CABIZOPPS:
        return None
    cards = parse_cabizopps(html)
    if not cards:
        return None
    base = f"https://{CABIZOPPS}/active-listing/"
    out, seen = [], set()
    for c in cards:
        key = _slug(c["title"])
        if not key or key in seen:
            continue
        seen.add(key)
        loc = c["extra"][-1] if c["extra"] else ""
        row = _w3._mk(url, broker_name, title=c["title"], detail_url=f"{base}#{key}",
                      asking_price=_w3.money(c["price"]), state="CA",
                      description=" | ".join([c["title"]] + c["extra"]))
        row["source_listing_id"] = key
        row["status"] = "active"
        if loc:
            row["city"] = loc
        out.append(row)
    _w3.note_displayed(CABIZOPPS, len(out), f"{len(out)} tiles under Active Listings", "text tiles")
    print(f"   cabizopps: {len(out)} active tiles")
    return out or None


# ---------------------------------------------------------------------------
# chiroequity.com: static HTML, one block per practice separated by <hr>. The block's
# <strong> carries "Practice for Sale: <place>"; a sold block has images/sold.png
# before it (later blocks have no heading at all and are all sold). No prices.
# ---------------------------------------------------------------------------
CHIRO = "chiroequity.com"


def parse_chiro(html: str):
    h = html or ""
    i = h.find("<h2>Practices for Sale</h2>")
    if i < 0:
        return []
    body = h[i:]
    j = body.find("<!-- InstanceEndEditable")
    body = body[:j] if j > 0 else body
    out = []
    for blk in re.split(r"<hr\s*/?>", body):
        m = re.search(r"<strong>\s*Practice for Sale:?\s*([^<]*?)\s*</strong>", blk, re.I)
        if not m or not m.group(1).strip():
            continue
        text = _clean(BeautifulSoup(blk, "html.parser").get_text(" "))
        text = re.sub(r"^.*?Practice for Sale:?\s*" + re.escape(m.group(1).strip()), "", text, count=1).strip()
        out.append({"place": _clean(m.group(1)), "sold": "sold.png" in blk.lower(), "text": text})
    return out


def handler_chiroequity(url, html, broker_name, fetcher):
    if _dom(url) != CHIRO:
        return None
    blocks = parse_chiro(html)
    if not blocks:
        return None
    out, seen, sold = [], set(), 0
    for b in blocks:
        if b["sold"]:
            sold += 1
            continue
        key = _slug(b["place"])
        if key in seen:
            continue
        seen.add(key)
        place = b["place"]
        parts = [p.strip() for p in re.sub(r"\(.*?\)", "", place).split(",")]
        row = _w3._mk(url, broker_name, title=f"Chiropractic Practice for Sale: {place}",
                      detail_url=f"https://{CHIRO}/practicesforsale.html#{key}",
                      state=_w3.state_code(parts[-1]) if len(parts) > 1 else None,
                      city=parts[0] if len(parts) > 1 else None,
                      description=b["text"][:1000] or place)
        row["source_listing_id"] = key
        row["status"] = "active"
        out.append(row)
    _w3.note_displayed(CHIRO, len(out), f"{len(out)} unsold practices ({sold} carry the sold badge)", "static blocks")
    print(f"   chiroequity: {len(out)} for sale, {sold} sold not emitted")
    return out or None


# ---------------------------------------------------------------------------
# graphicartsadvisors.com (Wix). The page is server-rendered: each section is a
# div.wixui-repeater whose items are an <h6> headline + <p> teaser, under an <h6>
# section heading. Sections: "Selected Companies for Sale" (for sale),
# "For Sale - Under Letter of Intent" (pending), "For Sale - Coming Soon" (not yet
# available: not emitted), "Recently Sold". The first repeater on the page repeats
# the first section (no heading before it); items dedupe on the headline.
# Identity = slug of the headline with the "UNDER LOI" tag removed, so a listing moving
# from for-sale to under-LOI keeps its id. The page has no per-listing urls.
# ---------------------------------------------------------------------------
GAA = "graphicartsadvisors.com"


def _gaa_section(heading: str):
    h = (heading or "").lower()
    if "sold" in h:
        return "sold"
    if "coming soon" in h:
        return "soon"
    if "letter of intent" in h or "loi" in h:
        return "loi"
    return "sale"


def parse_gaa(html: str):
    soup = BeautifulSoup(html or "", "html.parser")
    out, heading = [], ""
    for n in soup.find_all(["h6", "div"]):
        cls = n.get("class") or []
        if n.name == "h6" and not n.find_parent(class_="wixui-repeater__item"):
            heading = _clean(n.get_text(" "))
        elif n.name == "div" and "wixui-repeater" in cls and "wixui-repeater__item" not in cls:
            for it in n.select(".wixui-repeater__item"):
                h6, p = it.find("h6"), it.find("p")
                if h6:
                    out.append({"section": _gaa_section(heading), "heading": heading,
                                "title": _clean(h6.get_text(" ")), "desc": _clean(p.get_text(" ")) if p else ""})
    return out


def handler_gaa(url, html, broker_name, fetcher):
    if _dom(url) != GAA:
        return None
    items = parse_gaa(html)
    out, seen, skipped = [], set(), {}
    for it in items:
        if it["section"] in ("sold", "soon"):
            skipped[it["section"]] = skipped.get(it["section"], 0) + 1
            continue
        title = re.sub(r"\s*\bUNDER LOI\b\s*", " ", it["title"], flags=re.I)
        title = _clean(title)
        key = _slug(title, 100)
        if not key or key in seen:
            continue
        seen.add(key)
        m = re.search(r"\$\s*([\d.,]+\+?)\s*million revenue", it["title"], re.I)
        rev = float(re.sub(r"[^\d.]", "", m.group(1))) * 1_000_000 if m and re.sub(r"[^\d.]", "", m.group(1)) else None
        region = re.split(r"revenue,?", it["title"], flags=re.I)[-1].strip(" .,-") if "revenue" in it["title"].lower() else ""
        row = _w3._mk(url, broker_name, title=title[:200], detail_url=f"https://www.{GAA}/buyer-ops#{key}",
                      revenue=rev, description=it["desc"] or title)
        row["source_listing_id"] = key
        row["status"] = "active"
        if it["section"] == "loi":
            row["broker_status_text"] = "Under Letter of Intent"
        if region:
            row["city"] = region[:80]
        out.append(row)
    _w3.note_displayed(GAA, len(out), f"{len(out)} for sale / under LOI; skipped {skipped}", "Wix repeaters")
    print(f"   graphicartsadvisors: {len(out)} for sale/under LOI (not emitted: {skipped})")
    return out or None


# ---------------------------------------------------------------------------
# cpasales.com (Wix + "Table Master" app). Each regional page holds one iframe
# (wix-visual-data.appspot.com) whose HTML carries the whole table as a csvString:
#   Location | Status | Sales Price, location cells are JSON {"text","pageId"} (a link
#   to the practice's own Wix page, resolvable through the site's page map).
# The iframe needs the app's signed `instance`, which the site hands out at
# /_api/v1/access-tokens, and a Referer. Regions = the regional pages linked from
# /practices-for-sale. Any failure on a region makes the whole read partial: nothing
# is emitted (a partial list would retire the missing practices by absence).
# Status text -> Now Available / Just Listed / Recently Listed / Proposal Pending /
# Closing ... = active; Sold ("S O L D") not emitted; On Hold -> inactive, not
# emitted; "More Practices Available Soon" rows have no link and are not listings.
# ---------------------------------------------------------------------------
CPA = "cpasales.com"
CPA_BASE = "https://www.cpasales.com"
CPA_APP = "134139f3-f2a0-2c2c-693c-ed22165cfd84"          # Table Master
_CPA_NOT_LIST = {"buyer-registration", "contact-nationwide", "join-us", "locations", "practices-for-sale",
                 "professional-staff", "seller-info-pg", "sell-my-practice", "our-staff", "contact-us"}


def cpa_pages(home_html: str):
    """{pageId: (title, slug)} from the site's page map."""
    return {a: (b, c) for a, b, c in re.findall(
        r'"([a-z0-9]{5})":\{"pageId":"\1","title":"([^"]*)","pageUriSEO":"([^"]*)"', home_html or "")}


def cpa_regions(home_html: str):
    return [s for s in dict.fromkeys(re.findall(r'href="https://www\.cpasales\.com/([a-z0-9-]+)"', home_html or ""))
            if s not in _CPA_NOT_LIST]


def cpa_table_comp(page_html: str):
    m = re.search(r'<div id="(comp-[a-z0-9]+)"[^>]*><iframe[^>]*title="Table Master"', page_html or "")
    return m.group(1) if m else None


def cpa_csv_rows(iframe_html: str):
    m = re.search(r'"csvString":("(?:[^"\\]|\\.)*")', iframe_html or "")
    if not m:
        return None
    return list(csv.reader(io.StringIO(json.loads(m.group(1)))))


def cpa_status(text: str):
    t = re.sub(r"\s+", " ", (text or "").strip())
    if re.fullmatch(r"(?:[A-Za-z] ){2,}[A-Za-z]", t):          # "S O L D"
        t = t.replace(" ", "")
    low = t.lower()
    if not low:
        return None, None
    if "sold" in low:
        return "sold", t
    if "hold" in low:
        return "inactive", t
    st, label = _w3._status(t, CPA)
    if st == "DROP":
        return "inactive", t
    return "active", label or t


def cpa_rows(csv_rows, pages, slug):
    out = []
    for row in (csv_rows or [])[1:]:
        if len(row) < 3 or not row[0].strip():
            continue
        try:
            cell = json.loads(row[0])
        except ValueError:
            continue                                            # plain-text row ("More Practices ...")
        if not isinstance(cell, dict) or not cell.get("text"):
            continue
        pid = (cell.get("pageId") or "").lstrip("#")
        out.append({"region": slug, "text": _clean(cell["text"]), "pageId": pid,
                    "detail": pages.get(pid, ("", ""))[1], "status": row[1], "price": row[2]})
    return out


def handler_cpasales(url, html, broker_name, fetcher):
    if _dom(url) != CPA:
        return None
    s = requests.Session()
    s.headers["User-Agent"] = UA
    try:
        home = s.get(CPA_BASE + "/practices-for-sale", timeout=30).text
        pages = cpa_pages(home)
        slug2id = {v[1]: k for k, v in pages.items()}
        inst = s.get(CPA_BASE + "/_api/v1/access-tokens", timeout=30).json()["apps"][CPA_APP]["instance"]
    except Exception as e:
        print(f"   cpasales: site map / token failed ({type(e).__name__}) - nothing emitted")
        _w3.SCOPE_LOG.setdefault(CPA, []).append(("setup", str(e)[:80]))
        return None
    regions = cpa_regions(home)
    if not regions or not pages:
        return None
    found, bad = [], []
    for slug in regions:
        try:
            ph = s.get(f"{CPA_BASE}/{slug}", timeout=30).text
            comp, pid = cpa_table_comp(ph), slug2id.get(slug)
            if not comp or not pid:
                bad.append(f"{slug}:no table")
                continue
            iu = ("https://wix-visual-data.appspot.com/index?pageId=%s&compId=%s&viewerCompId=%s&viewMode=site"
                  "&deviceType=desktop&locale=en&width=980&height=1500&instance=%s&currentRoute=.%%2F%s"
                  % (pid, comp, comp, inst, slug))
            r = s.get(iu, headers={"Referer": CPA_BASE + "/"}, timeout=30)
            rows = cpa_csv_rows(r.text) if r.status_code == 200 else None
            if rows is None:
                bad.append(f"{slug}:{r.status_code}")
                continue
            found += cpa_rows(rows, pages, slug)
        except Exception as e:
            bad.append(f"{slug}:{type(e).__name__}")
        time.sleep(0.5)
    if bad:
        print(f"   cpasales: {len(bad)} region(s) failed ({', '.join(bad)}) - not emitting a partial list")
        _w3.SCOPE_LOG.setdefault(CPA, []).append(("regions", f"failed: {bad}"))
        return None
    out, seen, dropped = [], set(), {}
    for f in found:
        st, label = cpa_status(f["status"])
        if st != "active":
            dropped[st or "blank"] = dropped.get(st or "blank", 0) + 1
            continue
        if not f["detail"]:
            dropped["no-page"] = dropped.get("no-page", 0) + 1
            continue
        if f["detail"] in seen:                                # same practice on two regional pages
            continue
        seen.add(f["detail"])
        row = _w3._mk(url, broker_name, title=f"Accounting Practice for Sale: {f['text']}",
                      detail_url=f"{CPA_BASE}/{f['detail']}", asking_price=_w3.money(f["price"]),
                      description=f"{f['text']} ({f['region']})")
        row["source_listing_id"] = f["detail"]
        row["status"] = "active"
        if label:
            row["broker_status_text"] = label
        out.append(row)
    _w3.note_displayed(CPA, len(out), f"{len(out)} available/pending over {len(regions)} regional tables; "
                       f"not emitted {dropped}", "Table Master csv")
    print(f"   cpasales: {len(out)} for sale/pending over {len(regions)} regions (not emitted: {dropped})")
    return out or None


# ---------------------------------------------------------------------------
# businessacquisition.com (Business Brokers CRM). /search/ is an empty <bbcrm> tag; the
# browser POSTs api3.verticacrm.com/api/bbcrmapi/submitsearchtoolnew with the page's
# Origin and gets the result cards as HTML. Card = <a href='/listing?listing=<N>-<title>'>
# with location / price / title / teaser divs. Identity = the leading listing number N
# (the backend resolves on the number alone; the title carries mutable text).
# ---------------------------------------------------------------------------
BA = "businessacquisition.com"
BA_API = "https://api3.verticacrm.com/api/bbcrmapi/submitsearchtoolnew"
BA_PER_PAGE = 50


def parse_ba(fragment: str):
    soup = BeautifulSoup(fragment or "", "html.parser")
    cnt = soup.select_one(".listingcount")
    m = re.search(r"([\d,]+)\s+Listings?\s+Selected", cnt.get_text(" ") if cnt else "", re.I)
    total = int(m.group(1).replace(",", "")) if m else None
    out = []
    for a in soup.find_all("a", href=re.compile(r"[?&]listing=\d+")):
        main = a.select_one("div.main")
        if not main:
            continue
        num = re.search(r"[?&]listing=(\d+)", a["href"]).group(1)
        divs = main.find_all("div", recursive=True)
        loc = ""
        top = main.find("div", style=re.compile(r"background-image"))
        if top and top.find("div"):
            loc = _clean(top.find("div").get_text(" "))
        info = [d for d in main.find_all("div") if d.get("style") is not None and "height: 100px" in d["style"]]
        price = title = desc = ""
        if info:
            kids = [k for k in info[0].find_all("div", recursive=False)]
            if len(kids) >= 2:
                price, title = _clean(kids[0].get_text(" ")), _clean(kids[1].get_text(" "))
            if len(kids) >= 3:
                desc = _clean(kids[-1].get_text(" "))
        out.append({"num": num, "href": a["href"], "loc": loc, "price": price, "title": title, "desc": desc})
    return out, total


def handler_businessacquisition(url, html, broker_name, fetcher):
    if _dom(url) != BA:
        return None
    cards, total, seen = [], None, set()
    for page in range(1, 21):
        try:
            r = requests.post(BA_API, data={"search": f"pagenumber={page}&resultsperpage={BA_PER_PAGE}&sort=createDate%3Adesc",
                                            "sort": "createDate:desc", "lazyload": "1"},
                              headers={"User-Agent": UA, "Origin": f"https://{BA}", "Referer": f"https://{BA}/search/"},
                              timeout=30)
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code}")
            frag = (json.loads(r.text).get("body") or {}).get("html") or ""
        except Exception as e:
            print(f"   businessacquisition: page {page} failed ({type(e).__name__}: {str(e)[:60]})")
            if page == 1:
                return None
            _w3.SCOPE_LOG.setdefault(BA, []).append(("pages", f"page {page} failed"))
            break
        got, t = parse_ba(frag)
        total = total if total is not None else t
        got = [c for c in got if c["num"] not in seen]
        if not got:
            break
        seen.update(c["num"] for c in got)
        cards += got
        if total and len(cards) >= total:
            break
    out = []
    for c in cards:
        if not c["title"]:
            continue
        row = _w3._mk(url, broker_name, title=c["title"], detail_url=f"https://{BA}/listing?listing={c['num']}",
                      asking_price=_w3.money(c["price"]), description=(c["desc"] or c["title"])[:1000])
        row["source_listing_id"] = c["num"]
        row["status"] = "active"
        if c["loc"]:
            row["city"] = c["loc"]
        out.append(row)
    _w3.note_displayed(BA, total if total is not None else len(out), f"{total} Listings Selected", "CRM search API")
    print(f"   businessacquisition: {len(out)} listings (site says {total})")
    return out or None


HANDLERS = [("cabizopps.com", handler_cabizopps),
            ("chiroequity.com", handler_chiroequity),
            ("graphicartsadvisors.com", handler_gaa),
            ("cpasales.com", handler_cpasales),
            ("businessacquisition.com", handler_businessacquisition)]


def install(api_handlers: list) -> None:
    have = {id(h) for _s, h in api_handlers}
    for sig, fn in HANDLERS:
        if id(fn) not in have:
            api_handlers.append((sig, fn))
