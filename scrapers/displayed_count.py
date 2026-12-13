"""
displayed_count — the broker's own count of what it has for sale.

Why this exists (2026-11-11)
----------------------------
A crawl closed 'ok' whenever the page loaded and something parsed.
Nothing compared what we saw to what the broker says it has:

    commercialroutesforsale.com   30 seen of 61 on the page    -> 'ok'
    vikingmergers.com            411 seen of 62 ("Showing 62") -> 'ok'
    peakbusinessbrokersllc.com     1 seen of 33 on the page    -> 'ok'

An 'ok' crawl is read downstream as "the broker's whole index was seen"
(v_dom_direct, the absence rule). A short crawl then retires real listings;
an inflated one keeps dead ones live. Both are silent (principles 1, 7, 11).

This module is pure (no network, no DB). It answers two questions:

  displayed count  — what the broker says it lists, from the index HTML.
      'stated'  : the page says it ("Showing 62 items", "1-12 of 85",
                  "For Sale (56)", "33 listings").
      'counted' : no stated count; count per-card labels ("Asking Price:",
                  "More Info") on the index pages we fetched. Weaker: it
                  only sees the pages the crawler reached, so it cannot
                  detect a pagination stop. Advisory only — see
                  COUNTED_MARKS_PARTIAL.
  verdict          — is listings_seen within tolerance of the displayed count.

Sectioned pages (For Sale N / Under Contract N / Sold N): the displayed count
is FOR SALE + UNDER CONTRACT (Jeff's decision 6, 2026-11-11: under-contract
listings are still listed and are emitted active with broker_status_text, so
they belong in the count we compare against — eatz "For Sale (56)" +
"Under Contract (16)" = 72). Sold / Coming Soon / For Lease go in the note
only (Coming Soon is not emitted, decision 5). The under-contract phrase set
is scrapers/listing_status.py when importable.

Guards (2026-11-12, ported from the job-3 count-sweep harness, where 1,574
broker index pages showed each failure):

  * phone-number tail   — "(925) 932-2450 | Listings" is lbaweb.com's phone
                          number beside its nav, not 2,450 listings.
  * year                — "© 2026 Routes" (routesforsale.net), "since 1985":
                          a bare-number hit in 1990–2035 is not a count.
  * track record        — "sold 500 businesses", "helped 45 businesses": a
                          count right after sold/closed/helped/... is history.
  * implausible         — a weak (label / noun / "Found N") count more than
                          10x every independent signal (per-card labels,
                          distinct detail links, and — when the caller knows
                          it — the listings seen) is a zip code, an MLS id or
                          a founding year (aspectbrokers 7610, shumacher 1985).
                          With no signal at all (JS page, nothing seen) the
                          count is kept: no evidence either way.
  * new forms           — "Found 1085 Business Listings" (execbb.com),
                          "N Business Listings", "N Listings Selected".
"""
from __future__ import annotations

import html as _html
import re
from urllib.parse import urlparse, parse_qs

# Completeness tolerance (owner spec 2026-11-11: ~90% / ~110%).
LOW_RATIO = 0.90
HIGH_RATIO = 1.10
# A 'counted' figure is our own heuristic, not the broker's statement. It is
# recorded and reported, and the absence rule should ignore a crawl it flags
# (count_complete = false), but it does not by itself close a crawl 'partial'.
COUNTED_MARKS_PARTIAL = False
# V6 stop reasons that end the crawl before the list does (not "single_page",
# "no_next", "repeat_*": those are the list's own end).
EARLY_STOPS = ("sold_only", "max_pages", "time_budget", "card_ceiling", "fetch_error")
# Counts outside this range are not believable as an index size.
MIN_COUNT, MAX_COUNT = 1, 20000

_NUM = r"(\d{1,3}(?:,\d{3})+|\d{1,5})"
_NOUN = (r"(?:items?|results?|(?:business\s+)?listings?(?:\s+selected)?|businesses(?:\s+for\s+sale)?|"
         r"properties|opportunities|routes?|practices|matches)")
# "2 Listing ID: 001070": the noun is a field label of the next card, not a
# count (cbb-tristate.com GeoDirectory cards, 2026-12-06).
_FIELD_LABEL_AFTER = re.compile(r"^\s*(?:ids?\b|no\.|number\b|#)", re.I)
# Words after a count that make it a track-record claim, not an inventory.
_NOT_INVENTORY = re.compile(
    r"^\s*(?:\w+\s+){0,2}?(?:sold|closed|completed|transactions?|since|years?|"
    r"successfully|brokered|valued|in\s+sales)\b", re.I)
_BEFORE_NOT_INVENTORY = re.compile(
    r"(?:over|more\s+than|nearly|almost|about|approximately|top|\+|"
    r"\bsince|\best\.?|\bestablished|\bfounded|©|\(c\)|\bcopyright)\s*$", re.I)
# "We have sold 500 businesses", "helped over 45 businesses": a count right
# after a track-record verb (only filler words between) is history, not
# inventory. Filler only: a status-filter nav "Active Sold Under Contract
# Wanted 108 listings" (unbroker.com) must still count.
_TRACK_RECORD_BEFORE = re.compile(
    r"\b(?:sold|closed|helped|brokered|sell|served|represented)"
    r"(?:\s+(?:over|more|than|nearly|almost|about|approximately|a|total|of|the|"
    r"our|we|have|successfully|since|to|and))*\s*$", re.I)
# Number glued to something that makes it not a count (2026-11-21):
#   "Page 10 Listings"       pager's last page beside a heading (dellingco)
#   "E-2 opportunities"      a visa class (lobobusinesssales)
#   "Revenue(2 Businesses)"  part of one listing's title (loyaltybusinessbrokers)
# The paren case needs a word touching it: "Florida (45 listings)" still counts.
_NOT_A_COUNT_BEFORE = re.compile(r"(?:\bpage\s+|[A-Za-z]-|\w\()$", re.I)
# The end of a phone number just before the count: "(925) 932-" / "925-932-" /
# "925.932." + "2450 Listings" (lbaweb.com nav).
_PHONE_TAIL = re.compile(r"(?:\(\d{3}\)\s*|\b\d{3}[\s.-])\d{3}[\s.-]$")
# A bare number in this range beside a noun is a year ("© 2026 Routes").
YEAR_MIN, YEAR_MAX = 1990, 2035
# A weak count more than this many times every independent signal is dropped.
IMPLAUSIBLE_RATIO = 10
# Levels whose count is a bare number next to a word: guarded by plausibility.
# section / range_of / showing are pagination statements and are not.
_WEAK_LEVELS = frozenset({"found", "label", "noun"})

# Section labels for "Label (N)" counts, matched as a whole label (a tag or
# line boundary before it) so "Business For Sale (774)" — a sale-type facet on
# eatz-associates.com — is not read as the "For Sale" status section.
_FOR_SALE_LABELS = (r"for\s+sale|available(?:\s+(?:listings|businesses))?|"
                    r"active(?:\s+listings)?|current\s+listings|"
                    r"(?:all\s+)?listings|businesses(?:\s+for\s+sale)?|properties")
try:
    from listing_status import UNDER_CONTRACT_PHRASES as _LS_UC
except Exception:                    # module not present (job 3 not applied)
    _LS_UC = None
# Longest first so "contract pending" is tried before "pending".
_UNDER_CONTRACT_SECTION = (
    "|".join(re.escape(p).replace(r"\ ", r"[\s\-]+")
             for p in sorted(_LS_UC, key=len, reverse=True))
    if _LS_UC else
    r"under\s+contract|contract\s+pending|sale\s+pending|pending|under\s+loi|"
    r"under\s+offer|(?:has\s+)?accepted\s+offer|off[\s\-]+market")
_OTHER_SECTIONS = {
    "under_contract": _UNDER_CONTRACT_SECTION,
    "sold": r"(?:recently\s+)?sold|closed(?:\s+deals)?",
    "coming_soon": r"coming\s+soon",
    "for_lease": r"for\s+lease",
    "new_listing": r"new\s+listings?",
}

# "Sold Price: $10,600,000" is a sold card's label, not a for-sale card
# (abausa.com: 67 of its 73 "Price:" labels are on its Businesses Sold shelf).
_PRICE_LABEL = re.compile(
    r"(?<!sold )(?<!sold\xa0)\b(?:asking\s+|list(?:ing)?\s+|sale\s+|purchase\s+)?price\s*(?::|(?=\$\s?\d))", re.I)
_CTA_LABEL = re.compile(
    r"\b(?:more\s+info|view\s+listing|view\s+details|view\s+business|"
    r"listing\s+details|see\s+details)\b", re.I)
_MIN_CARDS = 3


def _texts(page_html: str) -> tuple[str, str]:
    """(flat, bounded): visible text with tags as spaces, and with tags as
    ' | ' so a label can be anchored to its own element."""
    raw = page_html or ""
    # FacetWP renders its facets (with the "For Sale (56)" status counts)
    # into a JSON string inside a <script>; pull those fragments out before
    # scripts are dropped.
    unesc = raw.replace('\\"', '"').replace("\\/", "/")
    facets = re.findall(r'(?s)<div class="facetwp-(?:checkbox|radio)\b.*?</div>', unesc)
    t = re.sub(r"(?is)<(script|style|noscript|template)\b[^>]*>.*?</\1>", " ", raw)
    t = re.sub(r"(?s)<!--.*?-->", " ", t)
    if facets:
        t += " " + " ".join(f"<p>{f}</p>" for f in facets)
    bounded = _html.unescape(re.sub(r"<[^>]+>", " | ", t))
    bounded = re.sub(r"\s+", " ", bounded)
    flat = re.sub(r"\s*\|\s*", " ", bounded)
    flat = re.sub(r"\s+", " ", flat)
    return flat, bounded


def _int(s: str) -> int | None:
    try:
        n = int(s.replace(",", ""))
    except (TypeError, ValueError):
        return None
    return n if MIN_COUNT <= n <= MAX_COUNT else None


def _phone_tail(flat: str, num_start: int) -> bool:
    """True when the digits at num_start finish a phone number."""
    return bool(_PHONE_TAIL.search(flat[max(0, num_start - 16):num_start]))


def _is_year(n: int | None) -> bool:
    return n is not None and YEAR_MIN <= n <= YEAR_MAX


def link_signal(page_html: str) -> int:
    """Distinct detail-like links on a page: the largest group of hrefs that
    share a parent path (or a path + id-like query keys, ?listingid=...).
    Groups under '/' and groups smaller than 3 do not count. Host is ignored,
    so relative and absolute links to one listing path group together."""
    groups: dict[str, set] = {}
    for h in re.findall(r"""(?is)<a\b[^>]*?\bhref\s*=\s*["']([^"'#][^"']*)["']""", page_html or ""):
        h = _html.unescape(h.strip())
        if h.lower().startswith(("javascript", "mailto:", "tel:")):
            continue
        try:
            u = urlparse(h)
        except ValueError:
            continue
        path = u.path.rstrip("/")
        q = parse_qs(u.query)
        idq = sorted(k for k in q if re.search(r"id|listing|bus|ref|num", k, re.I))
        if idq:
            key = (path or "/") + "?" + ",".join(idq)
            groups.setdefault(key, set()).add(path + "?" + "&".join(f"{k}={q[k][0]}" for k in idq))
            continue
        segs = [x for x in path.split("/") if x]
        if not segs:
            continue
        parent = "/" + "/".join(segs[:-1])
        if parent == "/":
            continue
        groups.setdefault(parent, set()).add(path)
    best = max((len(v) for v in groups.values()), default=0)
    return best if best >= 3 else 0


def page_signal(page_html: str) -> int:
    """The larger of the page's per-card label count and its link signal."""
    c = count_cards(page_html)
    return max(c["count"] if c else 0, link_signal(page_html))


def _plausible(n: int, signal: int | None) -> bool:
    """A weak count is implausible only against positive evidence."""
    return not signal or n <= IMPLAUSIBLE_RATIO * signal


def _sections(bounded: str) -> tuple[list[tuple[int, str]], dict[str, int]]:
    """'For Sale (56)'-style counts: (for-sale hits, other sections)."""
    lab = r"(?:^|\|)\s*(%s)\s*(?:\|\s*)*[\(\[]\s*" + _NUM + r"\s*[\)\]]"
    fs = []
    for m in re.finditer(lab % _FOR_SALE_LABELS, bounded, re.I):
        n = _int(m.group(2))
        if n is not None:
            fs.append((n, re.sub(r"\s+", " ", m.group(1)).strip() + f" ({m.group(2)})", ""))
    other: dict[str, int] = {}
    for key, pat in _OTHER_SECTIONS.items():
        for m in re.finditer(lab % pat, bounded, re.I):
            n = _int(m.group(2))
            if n is not None:
                other[key] = max(other.get(key, 0), n)
    return fs, other


def _candidates(page_html: str) -> tuple[list[tuple[str, list]], str, dict]:
    """Every stated-count hit on a page, by level in priority order:
    ([(level, [(n, text, context), ...]), ...], sections note, sections). The phone,
    year and track-record guards are applied here; plausibility is not
    (it needs signals from outside the page — see _choose)."""
    flat, bounded = _texts(page_html)
    fs, other = _sections(bounded)
    other_note = ", ".join(f"{k}={v}" for k, v in sorted(other.items()))
    levels: list[tuple[str, list]] = []

    def ctx(m):
        return flat[max(0, m.start() - 50):m.end() + 30]

    # 0. status tabs "All 573 Live 63 Exploring 510" (iconic.co): the Live tab
    #    is the for-sale count; "Exploring" owners have not gone to market and
    #    the paged "Showing 1-16 of 573" is the All tab (2026-12-11, q1a).
    m = re.search(r"\bAll\s+" + _NUM + r"\s+(?:Live|For\s+Sale|Active|Available)\s+" + _NUM
                  + r"\s+(?:Exploring|Off[\s-]*Market|Coming\s+Soon|Sold|Pending)\b", flat, re.I)
    if m:
        n = _int(m.group(2))
        if n is not None:
            levels.append(("live_tab", [(n, m.group(0), ctx(m))]))

    # 1. sectioned: for sale + under contract (decision 6)
    if fs and other:
        levels.append(("section", fs))

    # 2. "x-y of N"
    hits = []
    for m in re.finditer(r"(?:showing\s+|displaying\s+|viewing\s+)?\d{1,5}\s*(?:-|–|—|to)\s*\d{1,5}\s+of\s+"
                         + _NUM + r"(?:\s+" + _NOUN + r")?", flat, re.I):
        n = _int(m.group(1))
        if n is not None:
            hits.append((n, m.group(0), ctx(m)))
    # "Showing 12 of 221 properties": a page size and its total, no range. Needs
    # the verb, so "page 1 of 19" and "1 of 3 photos" stay out (count readings,
    # 2026-11-21: the "showing" level below read this as 12).
    for m in re.finditer(r"\b(?:showing|displaying|viewing)\s+\d{1,5}\s+of\s+"
                         + _NUM + r"(?:\s+" + _NOUN + r")?", flat, re.I):
        n = _int(m.group(1))
        if n is not None:
            hits.append((n, m.group(0), ctx(m)))
    if hits:
        levels.append(("range_of", hits))

    # 3. "Showing N [items]" (not "Showing 1-12", handled above)
    hits = []
    for m in re.finditer(r"\bshowing\s+(?:all\s+)?" + _NUM + r"(?!\s*(?:-|–|—|to|of)\s*\d)"
                         r"(?:\s+" + _NOUN + r")?", flat, re.I):
        n = _int(m.group(1))
        if n is not None:
            hits.append((n, m.group(0), ctx(m)))
    if hits:
        levels.append(("showing", hits))

    # 3b. "Found 1085 Business Listings" (execbb.com), "Found 12 results"
    hits = []
    for m in re.finditer(r"\bfound\s+" + _NUM + r"\s+(?:business(?:es)?\s+)?"
                         r"(?:listings?|businesses|results?|opportunities|matches)\b", flat, re.I):
        n = _int(m.group(1))
        if n is not None and not _phone_tail(flat, m.start(1)):
            hits.append((n, m.group(0), ctx(m)))
    if hits:
        levels.append(("found", hits))

    # 4. a lone "Listings (N)" / "For Sale (N)" label
    if fs and not other:
        levels.append(("label", fs))

    # 5. "N results" / "N listings found" / "N Business Listings" /
    #    "N Businesses" / "N opportunities" / "N Listings Selected"
    hits = []
    for m in re.finditer(r"(?<![\d$.,])" + _NUM + r"\s+(?:" + _NOUN + r")\b", flat, re.I):
        before = flat[max(0, m.start() - 30):m.start()]
        after = flat[m.end():m.end() + 30]
        if _BEFORE_NOT_INVENTORY.search(before) or _NOT_INVENTORY.match(after):
            continue
        if _FIELD_LABEL_AFTER.match(after):
            continue
        if re.search(r"\$\s*$|#\s*$", before) or _TRACK_RECORD_BEFORE.search(before):
            continue
        if _NOT_A_COUNT_BEFORE.search(before):
            continue
        n = _int(m.group(1))
        if n is None or _is_year(n) or _phone_tail(flat, m.start(1)):
            continue
        hits.append((n, m.group(0), ctx(m)))
    if hits:
        levels.append(("noun", hits))
    return levels, other_note, other


def _choose(levels, other_note, other, signal=None) -> tuple[dict | None, str | None]:
    """(result, dropped): the first level with a hit, its largest hit.

    At a weak level, if that largest hit is implausible the answer is None
    and `dropped` says why. Neither a smaller hit at the same level
    (matthews.com: "2,467 Results" -> "5 Properties") nor a lower level
    (reputedbrokerage: "For Sale (379)" -> "103 properties") is promoted in
    its place: both are weaker evidence than the count just rejected."""
    for level, hits in levels:
        if not hits:
            continue
        n, text, ctx = max(hits, key=lambda h: h[0])
        if level in _WEAK_LEVELS and not _plausible(n, signal):
            return None, (f"stated '{text.strip()[:80]}' ({level}) dropped: "
                          f">{IMPLAUSIBLE_RATIO}x signal {signal}")
        alts = sorted({h[0] for h in hits if h[0] != n})
        note = "; ".join(x for x in (
            f"level={level}",
            ctx and f"context: ...{ctx.strip()}...",
            other_note and f"sections: {other_note}",
            alts and "other counts: " + ",".join(map(str, alts))) if x)
        r = {"count": n, "source": "stated", "text": text[:200], "note": note,
             "level": level}
        if level == "section":
            uc = other.get("under_contract")
            # Only beside a status section ("For Sale", "Available", "Active"):
            # an "All Listings (N)" total may already include under contract.
            if uc and re.match(r"(?:for\s+sale|available|active)\b", r["text"], re.I):
                r["count"] += uc
                r["text"] = f"{r['text']} + under contract ({uc})"[:200]
                r["note"] += "; count = for sale + under contract (decision 6)"
        return r, None
    return None, None


def parse_stated_count(page_html: str, seen: int | None = None) -> dict | None:
    """The count the page states, or None.

    Returns {"count", "source": "stated", "text", "note"}. Priority:
      1. a For Sale section count beside other status sections
         ("For Sale (56)" + "Under Contract (16)")
      2. "1-12 of 85" / "Showing 1 to 12 of 85 results"
      3. "Showing 62 items" / "Showing 62"
      3b. "Found 1085 Business Listings"
      4. "Properties (N)" / "Listings (N)" / "For Sale (N)" alone
      5. "N results" / "N listings" / "N businesses for sale" /
         "N Business Listings" / "N opportunities" / "N Listings Selected"
    Several hits at one level -> the largest (a "Featured: Showing 7 items"
    widget beside the real "Showing 62 items"); the rest go in the note.
    Levels 3b-5 drop a count more than IMPLAUSIBLE_RATIO x the page's own
    card/link signal and `seen` (the caller's listings seen, when known).
    """
    if not page_html:
        return None
    levels, other_note, other = _candidates(page_html)
    if not levels:
        return None
    return _choose(levels, other_note, other, max(page_signal(page_html), seen or 0))[0]


def count_cards(page_html: str) -> dict | None:
    """Per-card label count on one index page, or None if fewer than 3.

    Counts the most frequent per-card label family: price labels
    ("Asking Price:", "Price:") or calls to action ("More Info",
    "View Listing"). Independent of the pattern the crawler chose, so a
    crawler that matched 1 card on a page with 33 "Asking Price:" labels
    shows up.
    """
    if not page_html:
        return None
    flat, _ = _texts(page_html)
    fams = {"price_label": len(_PRICE_LABEL.findall(flat)),
            "cta_label": len(_CTA_LABEL.findall(flat)),
            "table_rows": _priced_table_rows(page_html)}
    fam, n = max(fams.items(), key=lambda kv: kv[1])
    if n < _MIN_CARDS:
        return None
    return {"count": n, "family": fam}


_ROW_STATUS = (r"(?is)<t[dh]\b[^>]*>\s*(?:<[^>]+>\s*)*(?:Active|New|Under\s+LOI|Under\s+Contract|"
               r"In\s+Escrow|Pending|Sold|Available|For\s+Sale)\b")


def _priced_table_rows(page_html: str) -> int:
    """Rows carrying a $ amount in the largest such table (route brokers
    list one listing per <tr>: commercialroutesforsale.com RouteList.aspx)."""
    best = 0
    body = re.sub(r"(?is)<(script|style)\b[^>]*>.*?</\1>", " ", page_html)
    for tbl in re.findall(r"(?is)<table\b.*?</table>", body):
        rows = re.findall(r"(?is)<tr\b.*?(?=<tr\b|</table>)", tbl)
        priced = sum(1 for r in rows if re.search(r"\$\s?\d", r))
        # A listing table with a Status + Title header (DealRelations feeds:
        # loyaltybusinessbrokers.com, roibusinessbrokers.com) has rows with no
        # price shown; count the rows that carry a status cell too, or a page
        # of mostly unpriced rows is under-counted (loyalty page 3: 3 of 8).
        if rows and re.search(r"(?is)\bStatus\b.*\b(?:Title|Name|Business)\b", rows[0]):
            statused = sum(1 for r in rows[1:] if re.search(_ROW_STATUS, r))
            priced = max(priced, statused)
        best = max(best, priced)
    return best


_PAGER_MARKUP = re.compile(
    r"""rel\s*=\s*["']?next\b|[?&;](?:page|paged|pg|dl_page|pagenum)=\d|/page/\d|"""
    r"""\b(?:load|show|view)\s+more\b|class\s*=\s*["'][^"']*\bpagination\b|"""
    r"""aria-label\s*=\s*["']?(?:next|pagination)""", re.I)


def has_pager(page_html: str) -> bool:
    """True if the page's markup (not its CSS/JS) has a pager or load-more."""
    body = re.sub(r"(?is)<(script|style)\b[^>]*>.*?</\1>|<head\b.*?</head>", " ",
                  page_html or "")
    return bool(_PAGER_MARKUP.search(body))


# ── status-facet totals (round 2, 2026-12-06) ───────────────────────────────
# A search page with a Status filter (lbaweb.com `status=available`,
# greenlifebusiness.com `status[]=for-sale`) shows its own "Showing 5 Results
# Out Of 193" / "100 Results Found" when filtered. Summing the for-sale and
# pending/escrow filters gives the broker's for-sale count even when the
# unfiltered total ("Out Of 601") is mostly sold.
_FACET_FORSALE = re.compile(
    r"^(?:for[\s_-]*sale|available|active|current|pending|in[\s_-]*escrow|"
    r"under[\s_-]*(?:contract|loi|offer)|sale[\s_-]*pending)$", re.I)
_FACET_SOLD = re.compile(r"^(?:sold|closed)$", re.I)
_FACET_TOTAL = (
    re.compile(r"\bOut\s+Of\s+" + _NUM + r"\b", re.I),
    re.compile(r"\b" + _NUM + r"\s+(?:Results?|Listings?|Businesses)\s+Found\b", re.I),
    re.compile(r"\bShowing\s+\d[\d,]*\s*(?:-|\u2013|to)\s*\d[\d,]*\s+of\s+" + _NUM + r"\b", re.I),
)


def status_facet(page_html: str, base_url: str = "") -> list[tuple[str, str]]:
    """[(label, url)] for the for-sale options of a GET search form's Status
    <select>, or [] when the page has none or has no sold option (the sold
    option is the evidence that the select is a listing-status filter)."""
    from urllib.parse import urljoin, quote
    try:
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(page_html or "", "html.parser")
        for sel in soup.find_all("select"):
            name = (sel.get("name") or "").strip()
            if not re.fullmatch(r"status(?:es)?(?:\[\])?", name, re.I):
                continue
            form = sel.find_parent("form")
            if form is not None and (form.get("method") or "get").lower() != "get":
                continue
            opts = [((o.get("value") or "").strip(), o.get_text(" ", strip=True))
                    for o in sel.find_all("option")]
            opts = [(v, t) for v, t in opts if v]
            if not any(_FACET_SOLD.match(v) or _FACET_SOLD.match(t) for v, t in opts):
                continue
            action = urljoin(base_url, (form.get("action") if form is not None else "") or base_url)
            out = []
            for v, t in opts:
                if _FACET_FORSALE.match(v) or _FACET_FORSALE.match(t):
                    out.append((t or v, f"{action}{'&' if '?' in action else '?'}"
                                        f"{quote(name, safe='')}={quote(v, safe='')}"))
            if out:
                return out
    except Exception:
        pass
    return []


def filtered_total(page_html: str) -> int | None:
    """The total a filtered results page states ("Out Of 193", "33 Results
    Found"). 0 only from an explicit "0 Results Found". None = not stated."""
    try:
        flat, _ = _texts(page_html)
        for rx in _FACET_TOTAL:
            m = rx.search(flat)
            if m:
                n = _int(m.group(1))
                return 0 if n is None and m.group(1) in ("0", "00") else n
        # An empty filter ("Not Found" / "No results" and not one card).
        if re.search(r"\b(?:Not\s+Found|No\s+(?:results?|listings?|businesses)\b)", flat, re.I) \
                and not count_cards(page_html) and not link_signal(page_html):
            return 0
    except Exception:
        pass
    return None



class DisplayedCountTracker:
    """Feed it every index page the crawler fetched; ask for the result.

    The first page with a stated count wins. Otherwise per-page card counts
    are summed ('counted'). The same HTML fed twice counts once.

    Plausibility (weak levels only) is judged at result() time against the
    signals summed over every page fed (cards, detail links) and the
    caller's listings seen — so page 1 of a 20-page index stating "245
    listings" beside 12 cards is not dropped once the crawl has walked on.
    """

    def __init__(self):
        self.stated: dict | None = None
        self.counted = 0
        self.counted_pages = 0
        self.families: set[str] = set()
        self._seen: set[int] = set()
        self._cands = None           # (levels, other_note, other) of the stating page
        self.link_total = 0          # distinct-page sum of link_signal()
        self.card_total = 0          # distinct-page sum of count_cards()
        self.dropped: str | None = None  # why a weak stated count was rejected
        self.paged = False           # any fed page had a pager / load-more
        # Sold cards the crawler saw on the pages fed (for-sale-only rule,
        # 2026-12-06): a total that may include them is not the broker's
        # for-sale count, and our own card count must leave them out.
        self.sold_total = 0
        self.counted_forsale = 0     # per-card label count minus sold cards
        self.dropped_total: str | None = None   # why a stated total was not used
        self.facet: dict | None = None  # for-sale total from the Status filter
        self.early_stop: str | None = None  # crawl ended before the list did
        self.guard_note: str | None = None  # why a counted figure was withheld
        self.card_active = 0         # active cards, from per-card statuses
        self.card_active_pages = 0
        self.sold_section = False    # page has its own "Sold ..." heading beside a for-sale one
        # Set by the caller when its card layout skips card kinds (property,
        # lease) and reads each card's status: a weak stated total (noun /
        # label / found) then covers the skipped kinds too, and the active
        # card count is the broker's for-sale count (rjcforbusiness.com
        # "17 Opportunities" = 13 businesses + 3 property + 1 lease, 2026-12-09).
        self.cards_over_weak_stated = False
        # A handler-made for-sale count (feed_forsale): stated total minus the
        # sold cards, or active cards tallied. Beats every page-level figure.
        self.handler_forsale: dict | None = None
        self.cards_read = 0          # distinct cards the crawler read on the pages fed (kept or not)
        self._total_incl_sold: dict | None = None  # stated total set aside because sold cards were read

    def feed_forsale(self, count: int, source: str = "counted",
                     text: str | None = None, note: str | None = None) -> None:
        """An API / feed handler's own for-sale count (sold cards excluded).
        The crawl must compare it against active rows only (see
        compare_excludes_sold)."""
        self.handler_forsale = {"count": int(count), "source": source or "counted",
                                "text": text, "note": note}

    def add_page(self, page_html: str, count: bool = True, sold: int = 0,
                 active: int | None = None, cards: int | None = None) -> None:
        """count=False: look for a stated count only (a page that will be
        fed again, e.g. V6's first fetch before a Playwright re-render).
        sold: cards on this page the crawler classified sold/closed. The
        displayed count is for-sale (Available + Pending / Under Contract /
        In Escrow) only, so these come out of the counted figure."""
        try:
            if not page_html:
                return
            if self._cands is None:
                levels, other_note, other = _candidates(page_html)
                if levels:
                    self._cands = (levels, other_note, other)
                    # provisional (page-level signal); result() re-judges
                    self.stated = _choose(levels, other_note, other, page_signal(page_html))[0]
            if not count:
                return
            h = hash(page_html)
            if h in self._seen:
                return
            self._seen.add(h)
            self.link_total += link_signal(page_html)
            self.paged = self.paged or has_pager(page_html)
            c = count_cards(page_html)
            self.sold_total += max(int(sold or 0), 0)
            self.cards_read += max(int(cards or 0), 0)
            if active is not None and count:
                # the caller read each card's status (a layout flagged
                # count_from_cards): the active cards ARE the for-sale count
                self.card_active += max(int(active), 0)
                self.card_active_pages += 1
            if not self.sold_section:
                hs = [re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", x))).strip()
                      for x in re.findall(r"(?is)<h[1-4][^>]*>(.*?)</h[1-4]>", page_html)]
                self.sold_section = (
                    any(re.match(r"(?:sold|closed)\b", x, re.I) for x in hs)
                    and any(re.match(r"(?:available|for\s+sale|pending|active)\b", x, re.I)
                            for x in hs))
            if c:
                self.card_total += c["count"]
                self.counted += c["count"]
                self.counted_forsale += max(c["count"] - max(int(sold or 0), 0), 0)
                self.counted_pages += 1
                self.families.add(c["family"])
        except Exception:            # never break a crawl over a count
            pass

    def _overstated_single_page(self, seen: int | None) -> bool:
        """A stated total above the cards of ONE page that has no pager, where
        we saw those cards (zoombusinessbrokers.com: "returned 54 listings",
        43 cards, no pagination). The number overcounts; the page is complete.
        Narrow on purpose: a page-size phrase ("Showing 12 of 221") or any
        pager/load-more markup keeps the stated count, so truncation still
        shows. Cards must be >= 75% of stated and agree with `seen`."""
        try:
            s = self.stated
            if (s.get("source") != "stated" or self.counted_pages != 1 or self.paged
                    or re.search(r"\bof\b|\d\s*(?:-|–|—|to)\s*\d", s.get("text") or "", re.I)):
                return False
            n = self.card_total
            if not (_MIN_CARDS <= n < s["count"] and n >= 0.75 * s["count"]):
                return False
            return seen is None or LOW_RATIO * n <= seen <= HIGH_RATIO * n
        except Exception:
            return False

    def set_facet(self, count: int, note: str) -> None:
        """The broker's own for-sale total, read from its Status-filtered
        result pages (see status_facet / filtered_total)."""
        self.facet = {"count": int(count), "source": "stated", "text": None,
                      "note": note, "level": "facet"}

    def note_stop(self, reason: str | None) -> None:
        """Record why the page loop ended. Only stops that cut the list short
        matter: see EARLY_STOPS."""
        if reason and reason.startswith(EARLY_STOPS):
            if reason.startswith("sold_only") and self.sold_section:
                # the page has separate Available / Pending / Sold sections and
                # the pager belongs to the Sold one (therouteexchange.com): the
                # for-sale cards were all on page 1, nothing was cut off.
                return
            self.early_stop = reason

    def compare_excludes_sold(self) -> bool:
        """True when result() is a for-sale-only figure read from the index
        pages (sold cards were seen): the caller must compare it against its
        active listings, not all emitted rows. A handler-fed count
        (feed_displayed) is not touched: it counts what it emitted."""
        return bool(self.handler_forsale or self.facet or self.card_active_pages or (self.sold_total and (self._cands is not None or self.counted_pages)))

    def result(self, seen: int | None = None) -> dict | None:
        """seen: listings the crawl emitted, as one more plausibility signal."""
        if self._cands is not None:
            try:
                signal = max(self.card_total, self.link_total, seen or 0)
                self.stated, self.dropped = _choose(*self._cands, signal)
            except Exception:        # never break a crawl over a count
                pass
        self.dropped_total = None
        self._total_incl_sold = None
        if self.handler_forsale:
            return dict(self.handler_forsale)
        if self.stated and self.sold_total and self._cands is not None:
            # The page lists sold cards. Only a sectioned "For Sale (N)" count
            # is for-sale-only; "N Results" / "Showing N" / "1-12 of N" may
            # include them (lbaweb.com: "Out Of 601" is mostly sold). Do not
            # compare against it: count the for-sale cards instead.
            if self.stated.get("level") != "section":
                self.dropped_total = (f"stated {self.stated['count']} "
                                      f"('{self.stated.get('text')}') not used: page lists "
                                      f"{self.sold_total} sold/off-market card(s), total may include them")
                self._total_incl_sold = self.stated
                self.stated = None
        if self.facet:
            return dict(self.facet)
        if (self.stated and self.cards_over_weak_stated and self.card_active_pages
                and not self.early_stop and self.stated.get("level") in _WEAK_LEVELS):
            return {"count": self.card_active, "source": "counted", "text": None,
                    "note": f"stated {self.stated['count']} ('{self.stated.get('text')}') "
                            f"covers card kinds the layout skips (property / lease); "
                            f"active cards by per-card status over {self.card_active_pages} page(s)"}
        if self.stated and self._overstated_single_page(seen):
            n = self.card_total
            return {"count": n, "source": "counted", "text": None,
                    "note": f"stated {self.stated['count']} ('{self.stated.get('text')}') "
                            f"but {n} cards on one unpaginated page; counted"}
        if self.stated:
            return dict(self.stated)
        self.guard_note = None
        if self.card_active_pages and not self.early_stop:
            return {"count": self.card_active, "source": "counted", "text": None,
                    "note": f"active cards by per-card status over {self.card_active_pages} page(s); "
                            f"{self.sold_total} sold/non-active card(s) excluded"}
        t = self._total_incl_sold
        covered = max(seen or 0, self.cards_read)   # cards the crawl read, kept or not
        if (t and not self.counted_pages and not self.early_stop and covered and self.sold_total
                and t["count"] >= self.sold_total
                and LOW_RATIO * t["count"] <= covered <= HIGH_RATIO * t["count"]):
            # The stated total counts the sold cards (clandbiz "153 Results
            # Found" = 116 for sale + 37 sold; indianabusinessadvisors "124
            # item(s) found" = 29 + sold). The crawl ended on its own and the
            # rows we hold match that total, so the total covers every card we
            # read: the for-sale count is the total minus the sold cards read
            # on the same pages (2026-12-11).
            n = t["count"] - self.sold_total
            return {"count": n, "source": "counted", "text": t.get("text"),
                    "note": f"stated total {t['count']} ('{t.get('text')}') includes "
                            f"{self.sold_total} sold/non-active card(s) read on the same "
                            f"full crawl ({covered} cards read); for-sale count = total - sold"}
        if self.counted_pages and self.early_stop:
            # A figure we counted from the pages we crawled can only ever
            # equal what we crawled: after an early stop (sold-archive stop,
            # page cap, budget, fetch error) it would read COMPLETE and hide
            # the truncation (principle 17). Withhold it: UNKNOWN, with a note.
            self.guard_note = (f"counted figure withheld: crawl stopped early "
                               f"({self.early_stop}), a count of the cards we "
                               f"crawled cannot show completeness")
            return None
        if self.counted_pages:
            n = self.counted_forsale if self.sold_total else self.counted
            return {"count": n, "source": "counted", "text": None,
                    "note": "; ".join(x for x in (
                        self.dropped_total,
                        self.dropped,
                        self.sold_total and f"{self.sold_total} sold/non-active card(s) excluded",
                        f"{'+'.join(sorted(self.families))} over "
                        f"{self.counted_pages} page(s)") if x)}
        return None


def count_verdict(seen: int | None, displayed: int | None,
                  low: float = LOW_RATIO, high: float = HIGH_RATIO) -> bool | None:
    """True = complete, False = incomplete, None = no displayed count."""
    if displayed is None or seen is None or displayed < 0:
        return None
    if displayed == 0:
        # 0 only arrives from "every card we read was sold": complete iff we
        # kept no for-sale row either.
        return seen == 0
    if displayed < MIN_COUNT:
        return None
    return low * displayed <= seen <= high * displayed


def verdict_label(seen, displayed) -> str:
    v = count_verdict(seen, displayed)
    if v is None:
        return "UNKNOWN (no displayed count)"
    if v:
        return "COMPLETE"
    return "INCOMPLETE_LOW" if seen < displayed else "INCOMPLETE_HIGH"
