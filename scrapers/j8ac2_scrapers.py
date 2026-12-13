"""
J8 pass 3, part A (worker j8ac2, 2026-12-12): held firms whose pages are text blocks / category pages / custom-post pages.
One small class per broker; each returns run_specialized rows and sets `last_displayed` (the broker's own
for-sale count as we count it from the page; see each docstring for what is counted).

bizbrothers.net            Wix-style grid, no card wrapper, "See more" links go to a third-party CRM (404). Title line,
                           then "Asking Price / Cash Flow / Location" lines. Identity <index>#dl-<title slug>.
                           The two "Under Review" truck-stop cards (no location, no price, no financials, same stock
                           image, not corroborated anywhere) are listed in last_stats['flagged'], not indexed.
kubyco.com                 /current-paths-available: two text blocks keyed by "Reference No. C326MJ04 / C326JD02" with
                           Annual Sales / Cash Flow / Asking Price lines. Identity <index>#<reference>.
optometrypracticesales.com /listings: "<PLACE> ... PRACTICE FOR SALE" headings, a SOLD line under the sold ones. No price
                           is printed. A repeated heading with no body of its own (second "Southeast Houston" block) is
                           flagged, not indexed.
oakcapitaladvisors.net     /for-sale/ index links to /documentation/<slug>/ detail pages (Asking Price / Annual Sales /
                           Annual Cash Flow labels). The generic path read Annual Sales as the price and emitted site
                           pages (case studies, archive, a phone number) as listings.
fortunebta.com             Seven category pages (header counts include sold items) linking /business-offering/<slug>/;
                           detail pages carry Annual Revenue / Discretionary Earnings / Asking Price / Ref ID / Location.
                           Out: sold, software/IP, mineral rights, non-US.
serafinre.com              CRE firm. /inventory/ lists ~23 property pages; only the business ones are read (operating
                           school / childcare businesses, with or without their real estate). Land, buildings, lease
                           space and ambiguous venue/campus cards are out or flagged.
Identity: the broker's own page URL, or <page>#dl-<slug>; never a price, never a marketplace/CRM URL.
"""
import re
import time
from typing import Dict, List, Optional

from j8b_scrapers import _Base, _clean, _lines, _soup, _STATES, fetch, PAUSE

_NUM = re.compile(r"\$\s*([\d,]+(?:\.\d+)?)")


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")


def _money(text: str) -> Optional[float]:
    m = _NUM.search(text or "")
    if not m:
        return None
    v = float(m.group(1).replace(",", ""))
    return v if v >= 1000 else None


def _state_from(text: str) -> Optional[str]:
    t = (text or "")
    m = re.search(r",\s*([A-Z]{2})\b", t)
    if m:
        return m.group(1)
    low = t.lower()
    for name, ab in _STATES.items():
        if re.search(r"\b" + name + r"\b", low):
            return ab
    return None


# --------------------------------------------------------------------------- bizbrothers
BB_URL = "https://bizbrothers.net/listings"
_BB_LABEL = re.compile(r"^(Asking Price|Cash ?flow|Inside Sales|Location)\s*:", re.I)


def parse_bizbrothers(html: str) -> List[Dict]:
    lines = _lines(html)
    try:
        a = next(i for i, l in enumerate(lines) if l.lower().startswith("explore our listings"))
        b = next(i for i, l in enumerate(lines) if i > a and l.lower().startswith("client feedback"))
    except StopIteration:
        return []
    lines = lines[a + 1:b]
    cards, title, cur = [], None, None
    for l in lines:
        if l.lower() == "see more":
            continue
        m = _BB_LABEL.match(l)
        if not m:
            title = l
            continue
        key = m.group(1).lower().replace(" ", "")
        val = _clean(l.split(":", 1)[1])
        if key == "askingprice":
            cur = {"title": title, "price_text": val, "cash_flow": None, "location": ""}
            cards.append(cur)
        elif cur is not None and key == "cashflow":
            cur["cash_flow_text"] = val
            cur["cash_flow"] = _money(val)
        elif cur is not None and key == "location":
            cur["location"] = val
    return cards


class BizBrothersScraper(_Base):
    account = "bizbrothers"

    def fetch(self, url="https://www.bizbrothers.net/listings"):
        # The Chrome-fingerprint fetcher is served a "Checking your browser" interstitial (403); a plain HTTP client
        # is served the page itself. Not a captcha, nothing solved or disguised; a challenge on the plain client -> stop.
        import requests
        r = requests.get(url, headers={"User-Agent": "DealLedgerBot/1.0 (+https://dealledger.org; open index of broker listings)"}, timeout=60)
        if r.status_code != 200 or re.search(r"just a moment|checking your browser", r.text[:3000], re.I):
            raise RuntimeError(f"bizbrothers: HTTP {r.status_code} / challenge page - flag for manual check")
        return r.text

    def scrape(self, account="bizbrothers", html=None) -> List[Dict]:
        cards = parse_bizbrothers(html if html is not None else self.fetch())
        if not cards:
            raise RuntimeError("bizbrothers: no cards (layout changed?)")
        rows, flagged = [], []
        for c in cards:
            price = _money(c["price_text"])
            if price is None and re.search(r"under review", c["price_text"], re.I) and not c["location"]:
                flagged.append(f"{c['title']} (Under Review, no location/price/financials)")
                continue
            city = c["location"].split(",")[0].strip() or None
            rows.append(self._row(f"{BB_URL}#dl-{_slug(c['title'])}", account, c["title"], price=price,
                                  cash_flow=c["cash_flow"], city=city, state=_state_from(c["location"]),
                                  location=c["location"] or None, business_type=c["title"]))
        return self._finish(rows, "priced listing cards on /listings (9 cards printed; the 2 'Under Review' truck-stop "
                                  "placeholders are not counted - Jeff to decide)", flagged=flagged, cards_on_page=len(cards))


# --------------------------------------------------------------------------- kubyco
KB_URL = "https://www.kubyco.com/current-paths-available/"
_KB_REF = re.compile(r"Reference\s+No\.?\s*([A-Z0-9]{6,12})")


def parse_kubyco(html: str) -> List[Dict]:
    lines = _lines(html)
    heads = []
    for i, l in enumerate(lines):
        m = _KB_REF.search(l)
        if m and (i + 1 < len(lines)):
            title = _clean(_KB_REF.sub("", l).strip(" -–"))
            if not title and i:
                title = lines[i - 1]
            heads.append((i, m.group(1), title))
    out = []
    for n, (i, ref, title) in enumerate(heads):
        end = heads[n + 1][0] if n + 1 < len(heads) else len(lines)
        # the next block's title may be on the line before its reference line
        block = lines[i + 1:end]
        d = {"ref": ref, "title": title, "desc": "", "sales": None, "cash_flow": None, "price": None}
        for l in block:
            if re.match(r"Annual Sales\s*:", l, re.I):
                d["sales"] = _money(l)
            elif re.match(r"Cash Flow\s*:", l, re.I):
                d["cash_flow"] = _money(l)
            elif re.match(r"Asking Price\s*:", l, re.I):
                d["price"] = _money(l)
            elif not d["desc"] and len(l) > 80:
                d["desc"] = l
        out.append(d)
    return out


class KubycoScraper(_Base):
    account = "kubyco"

    def fetch(self, url=KB_URL):
        return fetch(url)

    def scrape(self, account="kubyco", html=None) -> List[Dict]:
        deals = parse_kubyco(html if html is not None else self.fetch())
        if not deals:
            raise RuntimeError("kubyco: no Reference No. blocks (layout changed?)")
        rows = []
        for d in deals:
            rows.append(self._row(f"{KB_URL}#{d['ref']}", account, d["title"], price=d["price"], revenue=d["sales"],
                                  cash_flow=d["cash_flow"], state=_state_from(d["title"]), description=d["desc"],
                                  business_type=d["title"].split(" in ")[0][:80]))
        return self._finish(rows, "Reference No. blocks on /current-paths-available (no printed total; no sold banner)")


# --------------------------------------------------------------------------- optometry
OP_URL = "https://www.optometrypracticesales.com/listings"
_OP_HEAD = re.compile(r"\bfor sale\b\s*:?\s*$", re.I)


def _op_place(h: str) -> str:
    t = re.sub(r"\b(private|optometry|practice|clinic|family|for sale|new|texas|tx|in)\b", " ", h, flags=re.I)
    t = re.sub(r"[,:]", " ", t)
    return _clean(t).title()


def parse_optometry(html: str) -> List[Dict]:
    lines = _lines(html)
    try:
        s = next(i for i, l in enumerate(lines) if l == "Current Listings")
    except StopIteration:
        return []
    lines = lines[s + 1:]
    idx = [i for i, l in enumerate(lines) if len(l) < 100 and _OP_HEAD.search(l) and not re.search(r"by owner", l, re.I)]
    out = []
    for n, i in enumerate(idx):
        end = idx[n + 1] if n + 1 < len(idx) else len(lines)
        block = lines[i + 1:end]
        sold = any(b.upper() == "SOLD" for b in block[:3])
        body = " ".join(b for b in block if len(b) > 40)
        rev = re.search(r"(?:gross revenue|collections)[^$]{0,40}\$\s*([\d,]+(?:\.\d+)?)\s*(million)?", " ".join(block), re.I)
        revenue = None
        if rev:
            v = float(rev.group(1).replace(",", ""))
            revenue = v * 1_000_000 if rev.group(2) else v
        sub = next((b for b in block[:2] if re.search(r"area|Lake|Houston", b) and len(b) < 60), "")
        out.append({"heading": lines[i], "sold": sold, "body": body[:500], "revenue": revenue, "sub": sub,
                    "body_len": len(body)})
    return out


class OptometryScraper(_Base):
    account = "optometrypracticesales"

    def fetch(self, url=OP_URL):
        return fetch(url)

    def scrape(self, account="optometrypracticesales", html=None) -> List[Dict]:
        items = parse_optometry(html if html is not None else self.fetch())
        if not items:
            raise RuntimeError("optometrypracticesales: no 'for sale' headings (layout changed?)")
        rows, flagged, seen = [], [], set()
        for it in items:
            slug = _slug(it["heading"])
            place = _op_place(it["heading"])
            if slug in seen or (not it["sold"] and it["body_len"] < 150 and any(slug == _slug(x["heading"]) for x in items if x is not it)):
                flagged.append(f"{it['heading']} (repeated heading, no body of its own: no stable identity)")
                continue
            seen.add(slug)
            title = f"Optometry practice - {place}" + (f" ({it['sub'].strip(' .')})" if it["sub"] and not it["sold"] else "") + ", TX"
            r = self._row(f"{OP_URL}#dl-{slug}", account, title, status="sold" if it["sold"] else "active",
                          label="SOLD" if it["sold"] else None, price=None, revenue=None if it["sold"] else it["revenue"],
                          state="TX", description=it["body"], business_type="Optometry practice")
            rows.append(r)
        return self._finish(rows, "unsold 'for sale' practice blocks on /listings (no printed total; SOLD blocks not counted)",
                            flagged=flagged)


# --------------------------------------------------------------------------- oak capital
OAK_URL = "https://oakcapitaladvisors.net/for-sale/"


def parse_oak_index(html: str) -> List[str]:
    s = _soup(html)
    out = []
    for a in s.find_all("a", href=True):
        h = a["href"].split("#")[0]
        if re.match(r"https://oakcapitaladvisors\.net/documentation/[^/]+/?$", h) and h not in out:
            out.append(h)
    return out


def parse_oak_detail(html: str) -> Dict:
    s = _soup(html)
    h1 = s.find("h1") or s.find("title")
    title = re.sub(r"\s*[-|]\s*Oak Capital Advisors.*$", "", _clean(h1.get_text(" "))) if h1 else ""
    lines = [x for x in (_clean(l) for l in s.get_text("\n").split("\n")) if x]

    def after(label):
        for i, l in enumerate(lines):
            if re.match(label + r"\s*:?\s*$", l, re.I) and i + 1 < len(lines):
                return _money(lines[i + 1])
            m = re.match(label + r"\s*:\s*(\$.*)$", l, re.I)
            if m:
                return _money(m.group(1))
        return None
    desc = next((l for l in lines if len(l) > 120), "")
    return {"title": title, "price": after("Asking Price"), "revenue": after("Annual Sales"),
            "cash_flow": after("Annual Cash Flow"), "desc": desc}


class OakScraper(_Base):
    account = "oakcapitaladvisors"

    def fetch(self, url):
        return fetch(url)

    def scrape(self, account="oakcapitaladvisors", index_html=None, details: Optional[Dict[str, str]] = None) -> List[Dict]:
        links = parse_oak_index(index_html if index_html is not None else self.fetch(OAK_URL))
        rows = []
        for u in links:
            if details is None:
                time.sleep(PAUSE)
            d = parse_oak_detail(details[u] if details is not None else self.fetch(u))
            if not d["title"]:
                continue
            rows.append(self._row(u, account, re.sub(r"\s*-\s*Oak Capital Advisors.*$", "", d["title"]), price=d["price"],
                                  revenue=d["revenue"], cash_flow=d["cash_flow"], state=_state_from(d["desc"] + " " + d["title"]),
                                  description=d["desc"], business_type="Franchise resale"))
        if not rows:
            raise RuntimeError("oakcapitaladvisors: no /documentation/ listing links (layout changed?)")
        return self._finish(rows, "/documentation/ listing cards under 'Current Listings' on /for-sale/")


# --------------------------------------------------------------------------- fortunebta
FB = "https://www.fortunebta.com"
FB_CATS = ["b2b-products-services", "consumer-products-services", "distribution-wholesale-business",
           "health-medical-businesses", "industrial-businesses-for-sale", "manufacturing", "software"]
_FB_SOLD = re.compile(r"^\s*sold\b", re.I)
_FB_OUT = [("software / IP", r"\bsoftware\b|digital application|\bpatent\b"),
           ("mineral rights / land", r"mineral rights|oil reserves"),
           ("non-US company", r"southern europe|located (?:in|is) (?:southern )?europe")]


def parse_fb_category(html: str) -> List[Dict]:
    s = _soup(html)
    out = []
    for a in s.find_all("a", href=True):
        h = a["href"].strip()
        if "/business-offering/" in h and h.rstrip("/") not in [o["url"].rstrip("/") for o in out]:
            out.append({"url": h, "text": _clean(a.get_text(" "))})
    return out


def parse_fb_detail(html: str) -> Dict:
    lines = _lines(html)
    d = {}
    for i, l in enumerate(lines[:-1]):
        if l in ("Annual Revenue", "Discretionary Earnings", "Asking Price", "Ref ID#", "Location", "Business Type", "Year Established"):
            d[l] = lines[i + 1]
    desc = next((l for l in lines if l == "Description"), None)
    if desc:
        i = lines.index("Description")
        d["desc"] = lines[i + 1] if i + 1 < len(lines) else ""
    h = next((l for l in lines if re.match(r"^(An?|The)\s", l) and len(l) < 120), None)
    d["h"] = h
    d["text"] = " ".join(lines)
    return d


class FortuneBtaScraper(_Base):
    account = "fortunebta"

    def fetch(self, url):
        return fetch(url)

    def scrape(self, account="fortunebta", cats: Optional[Dict[str, str]] = None, details: Optional[Dict[str, str]] = None) -> List[Dict]:
        items: Dict[str, Dict] = {}
        for c in FB_CATS:
            if cats is None:
                time.sleep(PAUSE)
            for it in parse_fb_category(cats[c] if cats is not None else self.fetch(f"{FB}/business-offerings/{c}/")):
                key = it["url"].rstrip("/") + "/"
                if key not in items:
                    items[key] = {"url": key, "text": it["text"], "cats": [c]}
                else:
                    items[key]["cats"].append(c)
        rows, out = [], []
        for url, it in items.items():
            text = it["text"]
            if _FB_SOLD.match(text) or re.match(r"^sold\s+on\b", text, re.I) or text.strip().lower() == "sold":
                title = re.sub(r"^\s*sold(?:\s+on\s+[\d/]+)?\s*[–-]\s*", "", text, flags=re.I) or "Sold business"
                rows.append(self._row(url, account, title, status="sold", label="Sold"))
                continue
            if cats is None:
                time.sleep(PAUSE)
            d = parse_fb_detail(details[url] if details is not None else self.fetch(url))
            blob = " ".join([text, d.get("desc", ""), d.get("h") or ""])
            why = next((n for n, rx in _FB_OUT if re.search(rx, blob[:700], re.I) or re.search(rx, d.get("text", "")[:6000], re.I)), None)
            if why:
                out.append(f"{text[:70]} -> {why}")
                continue
            pend = re.match(r"^\s*pending contract\s*[–-]\s*", text, re.I)
            title = re.sub(r"^\s*pending contract\s*[–-]\s*", "", text, flags=re.I)
            loc = d.get("Location")
            rows.append(self._row(url, account, d.get("h") and re.sub(r"^(An?|The)\s+", "", d["h"]) or title,
                                  label="Pending Contract" if pend else None, price=_money(d.get("Asking Price", "")),
                                  revenue=_money(d.get("Annual Revenue", "")), cash_flow=_money(d.get("Discretionary Earnings", "")),
                                  location=loc, state=_state_from(loc or "") or _state_from(text), description=d.get("desc"),
                                  business_type=d.get("Business Type")))
        return self._finish(rows, "unsold in-scope offerings linked from the 7 category pages (header counts include sold)", out=out)


# --------------------------------------------------------------------------- serafinre
SF = "https://serafinre.com"
_SF_CRE = re.compile(r"-(?:for-)?(?:sale|lease)(?:-\d+)?/?$")
_SF_BIZ = re.compile(r"operating business|business sale|business\s*(?:&|and)\s*real estate|childcare (?:center|business)|school business|"
                     r"fully operating|is open, fully operating", re.I)
_SF_FLAG = re.compile(r"wedding|event center|sports|recreation|training facility|call for offers", re.I)


def parse_sf_index(html: str) -> List[str]:
    out = []
    for m in re.finditer(r"https://serafinre\.com/inventory/([a-z0-9-]+)/", html or ""):
        slug = m.group(1)
        if not _SF_CRE.search(slug + "/") and slug not in out:
            out.append(slug)
    return out


def parse_sf_detail(html: str) -> Dict:
    lines = _lines(html)
    text = " ".join(lines)
    title = _clean(lines[0].split(" | ")[0]) if lines else ""
    price = None
    for i, l in enumerate(lines):
        if l == "Price" and i + 1 < len(lines):
            price = _money(lines[i + 1])
            break
    status = next((l for l in lines[:40] if l in ("Available", "Under Contract", "Sold", "Pending", "Leased")), None)
    return {"title": title, "text": text, "price": price, "status": status}


class SerafinScraper(_Base):
    account = "serafinre"

    def fetch(self, url):
        return fetch(url)

    def scrape(self, account="serafinre", index_html=None, details: Optional[Dict[str, str]] = None) -> List[Dict]:
        slugs = parse_sf_index(index_html if index_html is not None else self.fetch(f"{SF}/inventory/"))
        rows, out, flagged = [], [], []
        for slug in slugs:
            if details is None:
                time.sleep(PAUSE)
            url = f"{SF}/inventory/{slug}/"
            d = parse_sf_detail(details[slug] if details is not None else self.fetch(url))
            head = d["text"][:900]
            if _SF_FLAG.search(head) and not re.search(r"operating business", head, re.I):
                flagged.append(f"{d['title']} (venue/campus/property: scope unclear)")
                continue
            if not _SF_BIZ.search(d["text"][:2500]):
                out.append(f"{d['title']} (no operating business)")
                continue
            st = (d["status"] or "").lower()
            if st in ("sold", "leased"):
                out.append(f"{d['title']} ({d['status']})")
                continue
            confidential = bool(re.search(r"confidential offering", d["text"], re.I))
            title = d["title"] or slug.replace("-", " ").title()
            rows.append(self._row(url, account, title, label=d["status"], price=d["price"], state="VA",
                                  description=re.sub(r"\s+", " ", d["text"][len(d["title"]):])[:400],
                                  business_type="Childcare / school business"))
            rows[-1]["price_text"] = "Confidential offering: financial details not publicly disclosed" if (confidential and d["price"] is None) else None
        return self._finish(rows, "business listings under /inventory/ (operating school/childcare businesses, with or without "
                                  "real estate); CRE sale/lease pages are out", out=out, flagged=flagged)
