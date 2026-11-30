"""
page_status — what a listing's own page says about its status, from the
broker's own label only (audit 2026-11-30).

Pure: HTML in, verdict out. No network, no DB. Used by agents/stale_check.py
(and through it agents/held_audit.py).

Verdicts:
    sold_label      broker's SOLD label on this listing       -> sold, label kept verbatim
    label_inactive  Off Market / Expired / Withdrawn / ...     -> inactive (left observation, not sold)
    label_active    Under Contract / Pending / ...             -> stays active, label kept
    text_hint       "sold" / "under contract" / "no longer available" appears on the
                    page but not as this listing's label       -> no status change
    live            nothing of the above                       -> no status change

Rules (Jeff, 2026-11-30):
  * Generic page text containing "sold" is not evidence of a sale. Site names
    ("Businesses Sold"), menus ("Sold Listings"), and related-listing cards on
    the same page never count.
  * A live page is not evidence the listing is still on the broker's list
    (callers keep 'live' as stale_result only).
  * Labels go through scrapers/listing_status.py, the vocabulary every writer
    shares, so "Under Contract" means the same thing here as in the scrapers.

Evidence, strongest first; the first that names a status wins:
  1. a per-broker phrase verified against live controls (domain_rules), in the
     listing's own block;
  2. a status badge in the listing's own block: an element whose class is a
     status term (status-sold, listing_status-under-contract, ...) or a short
     badge element of that kind whose text is a status phrase. Classes on the
     listing's own <article>/<body> ancestors count; badges inside other
     <article> cards (related listings) do not;
  3. the listing's own heading (first h1, og:title) that is, or begins with, a
     status phrase ("SOLD", "Sold! Pizza Shop", "UNDER CONTRACT – Subway").
     The <title> tag is not used: it carries the site name.
"""
from __future__ import annotations

import re
from typing import Optional, Tuple

from bs4 import BeautifulSoup

from listing_status import classify_class_term, lookup_status

# Kept for callers that only want a hint (agents/price_review_check.py).
SOLD_HEAD = re.compile(r"\b(sold|under contract|sale pending|pending sale|off the market)\b", re.I)
SOLD_BODY = re.compile(r"(this (business|listing) (has been|is) (sold|no longer available|removed|under contract)"
                       r"|listing (is )?no longer available|no longer (for sale|on the market))", re.I)

STATUS_CLASS = re.compile(r"^(?:listing[-_]|property[-_])?status[-_]", re.I)
# A label then a separator. A hyphen/dash only separates with a space before it
# ("SOLD - Pizza", "SOLD – Pizza"); "Sold-Out Bakery" / "Closed-Loop" are words.
_HEAD_LABEL = re.compile(r"^\W*([A-Za-z][A-Za-z &]{1,30}?)\s*(?:\s[-\u2013\u2014]|[\u2013\u2014]\s|[:|!(]|$)")
BADGE_TEXT_MAX = 40
LABEL_VERDICT = {"sold": "sold_label", "inactive": "label_inactive", "active": "label_active"}


def label_from(text, domain=None) -> Optional[Tuple[str, str]]:
    """(status, label) when `text` is a status phrase, or begins with one followed
    by a separator. Unknown phrases and plain 'active' words never count."""
    t = re.sub(r"\s+", " ", (text or "").replace("\xa0", " ")).strip()
    if not t:
        return None
    hit = lookup_status(t, domain)
    label = t
    if hit is None:
        m = _HEAD_LABEL.match(t)
        if m and m.group(1).strip() != t:
            label = m.group(1).strip()
            hit = lookup_status(label, domain)
    if hit is None or hit[0] not in LABEL_VERDICT or hit[1] is None:
        return None
    return hit[0], label


def _own_block(main):
    """The listing's own block: the <article> holding the first h1, else main.
    Returns (block, ancestors_of_h1, h1)."""
    h1 = main.find("h1")
    if h1 is None:
        return main, [], None
    art = h1.find_parent("article")
    return (art or main), list(h1.parents), h1


def _foreign(el, block):
    """True when el sits inside an <article> other than the listing's own block
    (a related-listing card). An article that encloses the block is not foreign."""
    art = el if el.name == "article" else el.find_parent("article")
    if art is None or art is block:
        return False
    return not any(p is art for p in block.parents)


def _badge(el, domain):
    for cls in el.get("class") or []:
        if STATUS_CLASS.match(cls):
            hit = classify_class_term(cls, domain)
            if hit and hit[0] in LABEL_VERDICT and hit[1] is not None:
                return LABEL_VERDICT[hit[0]], hit[1], f"badge class {cls}"
    txt = el.get_text(" ", strip=True)
    if txt and len(txt) <= BADGE_TEXT_MAX:
        hit = label_from(txt, domain)
        if hit:
            return LABEL_VERDICT[hit[0]], hit[1], f"badge text {txt!r}"
    return None


def classify_page(html, domain=None, domain_rules=None):
    """(verdict, label, detail) for a listing page that loaded (2xx, not redirected)."""
    soup = BeautifulSoup(html or "", "html.parser")
    main = soup.find("main") or soup.find(attrs={"role": "main"}) or soup.body or soup
    block, ancestors, h1 = _own_block(main)

    rule = (domain_rules or {}).get(re.sub(r"^www\.", "", (domain or "").lower()))
    if rule is not None:
        m = rule.search(block.get_text(" ", strip=True))
        if m:
            return "sold_label", m.group(0), f"broker rule: {m.group(0)}"

    # classes on the listing's own containers (WordPress puts listing_status-sold on <article>/<body>)
    for anc in ancestors:
        if getattr(anc, "name", None) in ("article", "body", "main") or anc is block:
            for cls in anc.get("class") or []:
                if STATUS_CLASS.match(cls):
                    hit = classify_class_term(cls, domain)
                    if hit and hit[0] in LABEL_VERDICT and hit[1] is not None:
                        return LABEL_VERDICT[hit[0]], hit[1], f"container class {cls}"
    for el in block.find_all(class_=STATUS_CLASS):
        if _foreign(el, block):
            continue
        hit = _badge(el, domain)
        if hit:
            return hit

    heads = [h1.get_text(" ", strip=True)] if h1 is not None else []
    og = soup.find("meta", property="og:title")
    if og and og.get("content"):
        heads.append(og["content"])
    for h in heads:
        hit = label_from(h, domain)
        if hit:
            return LABEL_VERDICT[hit[0]], hit[1], f"heading {h[:60]!r}"

    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    if SOLD_HEAD.search(" ".join([title] + heads)) or SOLD_BODY.search(soup.get_text(" ", strip=True)[:4000]):
        return "text_hint", None, (title or " ".join(heads))[:80]
    return "live", None, ""
