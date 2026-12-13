"""
northeastbusinessbrokers.com (Zengen Real Estate / Hudson Valley Business Brokers; same inventory as
hudsonvalleybusinessbrokers.com, which stays blocked). J9, 2026-12-12.

SITE SHAPE (WordPress, ONE long page, https://northeastbusinessbrokers.com/ , no detail pages)
  .entry-content holds a flat run of <p>/<figure> blocks. A card is an ALL-CAPS heading line ending in
  its price ("LONG ESTABLISHED RESTAURANT/BAR    $279,000"), optional status lines (SOLD / LEASED /
  PENDING / PRICE CHANGE), an ALL-CAPS location line, a mixed-case description, and (usually) an ID
  token such as ID404TAVERNRESTAURANT. The heading, location and description can sit in different
  <p>s (images in between), so the page is flattened to text lines and cut at heading lines.
  Some price notes ("PRICE CHANGE $369,000", "NOW $59,000 PRICE CHANGE!") stand alone above images.

IDENTITY  id = the ID token; url = homepage + '#' + token. Cards without a token (plaza deli, Hopewell
  cafe ...) use '#dl-<slug of the heading text without price>' (flagged in the report).
PRICE     the heading's $ figure only. A 'NOW $x' line directly under a heading that has no body yet
  replaces it (newest price); a stand-alone NOW / PRICE CHANGE note is an orphan and attaches to nothing.
STATUS    SOLD / LEASED in the heading block -> status 'sold' (label verbatim; the runner registers this
  broker sold_updates_only, so they only update rows we hold). PENDING -> active with the label.
SCOPE (Jeff, Dec 12): operating businesses (property included is fine). Every card gets exactly one
  verdict with a reason in classify(): sold | active | out:<reason>. Out reasons: orphan heading (no
  description), for lease / rental, MLS# property listing, land, multi-unit investment, asset-only
  ("no business included"), restaurant space (conversion-only / FF&E-only phrases).
COUNT     in-scope for-sale + pending cards (sold / leased never count).
"""
import os
import re
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

try:
    from specialized_scrapers import format_listing
except Exception:                                   # tests import this file standalone
    def format_listing(url, broker_account, **kw):
        return {"listing_url": url, "broker_account": broker_account, **kw}

DOMAIN = "northeastbusinessbrokers.com"
INDEX_URL = "https://northeastbusinessbrokers.com/"

PRICE_TAIL = r"(?:\s*(?:/?\s*mo\b|NNN|SOLD!?|LEASED|PENDING|PRICE CHANGE!?))*"
HEADING_RE = re.compile(r"^(?P<t>.*?)\s*\$\s*(?P<p>\d[\d,]*)(?P<tail>" + PRICE_TAIL + r")\s*$", re.I)
STATUS_RE = re.compile(r"^(SOLD!?(?:\s+UNDER NEW OWNERSHIP!?)?|LEASED|PENDING|PRICE CHANGE!?|SOME OWNER FINANCE|NEW!?)$", re.I)
ID_RE = re.compile(r"\b(ID\d{1,4}[A-Z][A-Z0-9]*)\b")
SPACE_PHRASES = ("conversion only", "convert the space", "build-out cost", "build out cost", "replacement cost",
                 "ff&e in place", "second generation", "second-generation", "turnkey space")


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


def _upper_ratio(s: str) -> float:
    letters = [c for c in s if c.isalpha()]
    return (sum(c.isupper() for c in letters) / len(letters)) if letters else 0.0


def _is_caps(s: str, thr: float = 0.85) -> bool:
    return _upper_ratio(re.sub(r"\bw/", "", s)) >= thr


def flatten(html: str) -> List[str]:
    soup = BeautifulSoup(html or "", "html.parser")
    root = soup.select_one(".entry-content")
    if root is None:
        return []
    lines: List[str] = []
    for blk in root.find_all(["p", "div"], recursive=False):
        for ln in blk.get_text("\n").split("\n"):
            ln = _clean(ln)
            if ln and ln not in (",", "."):
                lines.append(ln)
    # stop at the footer boilerplate
    for i, ln in enumerate(lines):
        if re.match(r"(Looking to buy or sell|Equal Housing)", ln):
            lines = lines[:i]
            break
    # glue: a lone 'mo', a short ALL-CAPS prefix line directly before a heading line
    out: List[str] = []
    for ln in lines:
        if ln.lower() in ("mo", "/mo") and out:
            out[-1] += " mo"
            continue
        if HEADING_RE.match(ln) and out and not re.search(r"\d", out[-1]) and _is_caps(out[-1]) \
                and len(out[-1].split()) <= 2 and not STATUS_RE.match(out[-1]) and len(out[-1]) < 20:
            glue = "" if len(out[-1]) == 1 else " "
            out[-1] = out[-1] + glue + ln
            continue
        out.append(ln)
    return out


def _heading(line: str) -> Optional[Dict]:
    if len(line) > 150:
        return None
    m = HEADING_RE.match(line)
    if not m or not _is_caps(m.group("t"), 0.65) or not m.group("t").strip():
        return None
    title = _clean(m.group("t"))
    tail = _clean(m.group("tail"))
    return {"title": title, "price": float(m.group("p").replace(",", "")), "tail": tail,
            "note": bool(re.match(r"^(NOW|PRICE CHANGE)\b", title, re.I))}


def parse_page(html: str) -> List[Dict]:
    lines = flatten(html)
    cards: List[Dict] = []
    cur: Optional[Dict] = None
    for ln in lines:
        h = _heading(ln)
        if h:
            if h["note"]:
                if re.match(r"^NOW\b", h["title"], re.I) and cur and not cur["body"] and not cur["note_only"]:
                    cur["price"] = h["price"]               # newest price directly under its heading
                    cur["now_price"] = True
                    continue
                cur = {"title": h["title"], "price": h["price"], "tail": h["tail"], "body": [],
                       "status_lines": [], "note_only": True, "now_price": False}
                cards.append(cur)
                continue
            cur = {"title": h["title"], "price": h["price"], "tail": h["tail"], "body": [],
                   "status_lines": [], "note_only": False, "now_price": False}
            cards.append(cur)
            continue
        if cur is not None:
            cur["body"].append(ln)
    for c in cards:
        _finish(c)
    return cards


def _finish(c: Dict) -> None:
    body = list(c["body"])
    labels = [t for t in re.findall(r"SOLD!?|LEASED|PENDING|PRICE CHANGE!?", c["tail"], re.I)]
    i = 0
    while i < len(body) and STATUS_RE.match(body[i]):
        labels.append(body[i])
        i += 1
    # a SOLD label may be followed by an ALL-CAPS tail of its own ("UNDER NEW OWNERSHIP!") - handled by STATUS_RE
    loc: List[str] = []
    while i < len(body) and _is_caps(body[i]) and not ID_RE.search(body[i]) and len(body[i]) < 90 \
            and not STATUS_RE.match(body[i]):
        loc.append(body[i].strip(" ,"))
        i += 1
    rest = body[i:]
    tok = None
    for ln in body:
        m = ID_RE.search(ln)
        if m:
            tok = m.group(1)
            break
    desc = " ".join(ln for ln in rest if not re.match(r"^(\.\s*)?ID\d", ln) and not re.match(r"^(call|email)\b", ln, re.I)
                    and "845-" not in ln and "HudsonValleyBusinessBrokers" not in ln)
    c.update({"labels": labels, "location_raw": ", ".join(loc) or None, "desc": desc, "token": tok,
              "full_text": " ".join([c["title"], c["tail"], *body])})
    slug = re.sub(r"[^a-z0-9]+", "-", c["title"].lower()).strip("-")[:70]
    c["id"] = tok or f"dl-{slug}"
    c["url"] = f"{INDEX_URL}#{c['id']}"


def classify(c: Dict) -> Dict:
    """-> {'kind': 'active'|'sold'|'out', 'reason': str}. One verdict, one reason, per card."""
    t, full, low = c["title"], c["full_text"], c["full_text"].lower()
    labs = " ".join(c["labels"]).upper()
    if c["note_only"]:
        return {"kind": "out", "reason": "orphan price note (no heading, description or ID)"}
    if "SOLD" in labs or "LEASED" in labs:
        return {"kind": "sold", "reason": "broker label " + ("SOLD" if "SOLD" in labs else "LEASED")}
    if len(c["desc"]) < 60:
        return {"kind": "out", "reason": "orphan heading: price but no description / location / ID (image only)"}
    if re.search(r"\bfor lease\b|\brental\b|/\s*mo\b|\bmo\b|\bNNN\b", c["title"] + " " + c["tail"], re.I):
        return {"kind": "out", "reason": "for lease / rental ($/mo, NNN)"}
    if "mls#" in low:
        return {"kind": "out", "reason": "MLS# property listing (residential / real estate)"}
    if re.search(r"\bacres?\b|\bland\b|\bsolar\b|\bboha\b|sub-?division", t, re.I):
        return {"kind": "out", "reason": "land / acreage / solar (no operating business)"}
    if re.search(r"multi[- ]unit|investment opportun", t, re.I):
        return {"kind": "out", "reason": "multi-unit investment property"}
    if "no business included" in low or re.search(r"start-?up package|equipment assets sale", low):
        return {"kind": "out", "reason": "asset-only sale (no business included)"}
    hit = [p for p in SPACE_PHRASES if p in low]
    if hit:
        return {"kind": "out", "reason": f"restaurant space, no operating business (phrase: {hit[0]})"}
    return {"kind": "active", "reason": "operating business" + (" (PENDING)" if "PENDING" in labs else "")}


_NY = r"dutchess|westchester|putnam|ulster|greene|rensselaer|orange|columbia|albany|finger lakes|poughkeepsie|\bpok\b|poughquag|new paltz|kingston|hopewell|hudson valley|upstate ny"


def state_of(c: Dict) -> Optional[str]:
    loc = (c.get("location_raw") or "")
    m = re.search(r",\s*(NY|CT|NJ|MA|PA|VT)\b", loc, re.I) or re.search(r"\b(NY|CT)\s*$", loc)
    if m:
        return m.group(1).upper()
    if re.search(r"litchfield", loc, re.I):
        return "CT"
    if re.search(_NY, loc, re.I):
        return "NY"
    return None


def city_of(c: Dict) -> Optional[str]:
    loc = (c.get("location_raw") or "")
    first = loc.split(",")[0].strip()
    if not first or "/" in first or re.search(r"county|region|area|central|southern|northern|eastern|western|upstate|corner|city|"
                                              r"northwest|southwest|lake", first, re.I):
        return None
    return first.title() if len(first.split()) <= 3 else None


_SMALL = {"with": "with", "w/": "w/", "sf": "SF", "bbq": "BBQ", "ny": "NY", "ct": "CT", "pok": "POK"}


def _tc(s: str) -> str:
    def w(tok: str) -> str:
        parts = re.split(r"([/&-])", tok)
        return "".join(p if p in "/&-" else (_SMALL.get(p.lower()) or (p if re.search(r"\d", p) else p.capitalize())) for p in parts)
    words = [w(t) for t in s.split()]
    return " ".join(x if (i == 0 or x not in ("with", "on", "of")) else x for i, x in enumerate(words))


def build_title(c: Dict) -> str:
    base = _tc(re.sub(r"\s+w/\s+", " with ", re.sub(r"\s*\$.*$", "", c["title"]), flags=re.I))
    loc = c.get("location_raw")
    if loc:
        loc_t = _tc(loc)
        st = state_of(c)
        if st and not re.search(r"\b%s\b" % st, loc_t, re.I):
            loc_t += f", {st}"
        return f"{base} - {loc_t}"
    return base


def to_row(c: Dict, kind: str, account: str = "northeastbusinessbrokers") -> Dict:
    sold = kind == "sold"
    row = format_listing(
        c["url"], account, title=build_title(c), price=None if sold else c["price"],
        state=state_of(c), city=city_of(c), location=c.get("location_raw"),
        description=c["desc"] or None, status="sold" if sold else "active")
    labs = [l for l in c["labels"] if re.match(r"(SOLD|LEASED|PENDING)", l, re.I)]
    row["broker_status_text"] = labs[0].strip("! ").title() if labs else None
    row["location_raw"] = c.get("location_raw")
    row["financials_text"] = f"Heading price: ${c['price']:,.0f}" + (" (NOW price)" if c.get("now_price") else "")
    return row


class NortheastBBScraper:
    """run_specialized entry: NortheastBBScraper().scrape(account)."""

    last_displayed: Optional[Dict] = None
    last_stats: Optional[Dict] = None
    last_verdicts: Optional[List[Dict]] = None

    def fetch(self, url: str) -> str:
        from curl_cffi import requests as curl_requests
        kw = {"impersonate": "chrome", "timeout": 60}
        if os.environ.get("PROXY_URL"):
            kw["proxy"] = os.environ["PROXY_URL"]
        r = curl_requests.get(url, **kw)
        r.raise_for_status()
        return r.text

    def scrape(self, account: str = "northeastbusinessbrokers", html: Optional[str] = None) -> List[Dict]:
        NortheastBBScraper.last_displayed = None
        html = html if html is not None else self.fetch(INDEX_URL)
        cards = parse_page(html)
        if not cards:
            raise RuntimeError("northeastbb: no ALL-CAPS price headings on the homepage (layout changed?)")
        rows, seen, verdicts, n_active, n_sold = [], set(), [], 0, 0
        for c in cards:
            k = classify(c)
            verdicts.append({"id": c["id"], "title": c["title"], "price": c["price"], **k})
            if k["kind"] == "out":
                continue
            if c["id"] in seen:
                continue
            seen.add(c["id"])
            if k["kind"] == "active":
                n_active += 1
            else:
                n_sold += 1
            rows.append(to_row(c, k["kind"], account))
        out = [(v["id"], v["title"][:50], v["reason"]) for v in verdicts if v["kind"] == "out"]
        NortheastBBScraper.last_verdicts = verdicts
        NortheastBBScraper.last_stats = {"cards": len(cards), "active": n_active, "sold_cards": n_sold, "out_of_scope": out}
        NortheastBBScraper.last_displayed = {
            "count": n_active, "source": "counted",
            "note": (f"in-scope for-sale + pending cards on the homepage (no printed count); {len(cards)} cards read, "
                     f"{n_sold} sold/leased not counted, {len(out)} out of scope (land / lease / homes / assets / orphans)")}
        print(f"[northeastbb] {len(rows)} rows; {NortheastBBScraper.last_stats}")
        return rows
