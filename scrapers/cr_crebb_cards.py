"""
cr_crebb_cards - crebbgroup.com per-card attribution (owner decision H, 2026-11-28).

crebbgroup.com/business-brokerage-listings/ lists eXp Commercial's network
inventory (expb-<id>) next to a few of CREBB Group's own deals. Each card says
whose it is in <p class="crebb-bl-brokerage">:

    "CREBB Group · eXp Commercial"  -> broker_name "CREBB Group"
    "eXp Commercial listing"        -> broker_name "eXp Commercial"

The source page and broker_domain stay crebbgroup.com (expcommercial.com is on
broker_block and is not crawled). The value goes in the existing
listings_direct.broker_name column; no schema change. broker_directory,
public_stats and v_dom_direct all group on the URL / broker_domain, never on
broker_name, so splitting the name does not change any broker count.

Also here:
  * property_only(title): cards that are a building / house / estate and not an
    operating business are not emitted. The card carries no type field
    (data-industry is the same set for both), so this is title-only and
    deliberately narrow: a business that merely includes its real estate
    ("Gas Station and Mini Mart with Real Estate") is always kept.
  * the detail page <h1> on this site is the page banner "Business Brokerage
    Listings", which enrich_from_detail() took as a longer title. Cards of this
    domain keep their own title (CARD_TITLE_KEY marks them).

Pure functions; nothing here touches the network or the database.
"""
from __future__ import annotations

import re

CREBB_DOMAINS = frozenset({"crebbgroup.com"})
CARD_TITLE_KEY = "_crebb_card"          # internal marker, stripped before output

TAG_TO_BROKER = {
    "crebb group · exp commercial": "CREBB Group",
    "exp commercial listing": "eXp Commercial",
}

# (title, tag, reason) of cards not emitted, per run. The broker loop prints and resets it.
drops: list = []


def is_crebb(domain: str) -> bool:
    d = (domain or "").lower().split(":")[0]
    return (d[4:] if d.startswith("www.") else d) in CREBB_DOMAINS


def card_tag(element) -> str | None:
    el = element.select_one(".crebb-bl-brokerage") if element is not None else None
    if el is None:
        return None
    return re.sub(r"\s+", " ", el.get_text(" ", strip=True)) or None


def broker_for_tag(tag: str | None) -> str | None:
    """Mapped broker name, or None for a missing / unrecognised tag (the caller
    then keeps the registry name rather than guessing)."""
    if not tag:
        return None
    return TAG_TO_BROKER.get(re.sub(r"\s+", " ", tag).strip().lower())


# ── property-only ────────────────────────────────────────────────────────────
_STREET = (r"(?:ave|avenue|st|street|rd|road|blvd|boulevard|dr|drive|ln|lane|way|"
           r"ct|court|hwy|highway|pkwy|parkway|pl|place|cir|circle|trl|trail)")
# "106 E Dakota AVE": the whole title is a street address
_ADDRESS = re.compile(
    rf"^\s*\d{{1,6}}\s+(?:[NSEW]{{1,2}}\.?\s+)?(?:[A-Za-z0-9'.-]+\s+){{0,3}}{_STREET}\.?\s*$",
    re.I)
# property vocabulary. "real estate" is NOT here: a business that includes its
# building is still a business.
_PROPERTY = re.compile(
    r"\b(?:estate|retreat|residence|mansion|acreage|vacant\s+land|multi-?family|"
    r"apartments?|duplex|triplex|fourplex|single[- ]family|"
    r"(?:rental|income|investment)\s+propert(?:y|ies))\b", re.I)
# any of these says an operating business is being sold: veto the drop
_BUSINESS = re.compile(
    r"\b(?:business(?:es)?|operat\w*|franchise\w*|store|shop|restaurant|bar|grill|cafe|"
    r"pizza\w*|salon|spa|pharmacy|wash|daycare|day\s*care|clinic|gym|studio|market|hotel|"
    r"motel|inn|resort|campground|marina|station|laundromat\w*|company|services?|center|"
    r"brewery|winery|dealership|school|practice|repair|cleaning|manufactur\w*|distribut\w*|"
    r"agency|route|vending|fitness|pub|saloon|theat(?:er|re)|garage)\b", re.I)


def property_only(title: str | None) -> str | None:
    """Reason string when the card title reads as a property with no operating
    business, else None. Conservative: when in doubt, keep."""
    t = (title or "").strip()
    if not t:
        return None
    if _ADDRESS.match(t):
        return "street-address title"
    # "Estate" in "Real Estate" is not a property marker
    probe = re.sub(r"\breal\s+estate\b", " ", t, flags=re.I)
    m = _PROPERTY.search(probe)
    if m and not _BUSINESS.search(probe):
        return f"property term '{m.group(0).lower()}', no operating-business word"
    return None
