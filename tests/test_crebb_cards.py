"""crebbgroup.com per-card attribution and property-only cards (decision H,
2026-11-28). Every drop rule is also tested against input that must pass
(CLAUDE.md principle 8)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import pytest  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402

import cr_crebb_cards as cb  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402

BASE = "https://www.crebbgroup.com/business-brokerage-listings/"
OPP = "https://www.crebbgroup.com/opportunities/business-brokerage-listings/"


def card(title, tag, ref, industry="Other", loc="Austin, TX", price="$250,000"):
    return BeautifulSoup(f"""
<article class="crebb-bl-card" data-industry="{industry}">
 <a class="crebb-bl-card-media" href="{OPP}{ref}/"><img alt="" src="https://x/y.jpg"/></a>
 <div class="crebb-bl-card-body">
  <p class="crebb-bl-meta">{industry} &middot; {loc}</p>
  <h3><a href="{OPP}{ref}/">{title}</a></h3>
  <p class="crebb-bl-brokerage">{tag}</p>
  <dl class="crebb-bl-kpis"><div><dt>Asking</dt><dd>{price}</dd></div></dl>
  <p class="crebb-bl-summary">A well established operating company with loyal customers and growth.</p>
  <a class="crebb-bl-link" href="{OPP}{ref}/">View opportunity</a>
 </div>
</article>""", "html.parser").article


def run(title, tag, ref="expb-1"):
    cb.drops.clear()
    return v6.ListingExtractor.from_card(card(title, tag, ref), BASE, "russell kitzberger")


# ── tag -> broker ────────────────────────────────────────────────────────────
@pytest.mark.parametrize("tag,broker", [
    ("CREBB Group · eXp Commercial", "CREBB Group"),
    ("eXp Commercial listing", "eXp Commercial"),
    ("  eXp   Commercial listing ", "eXp Commercial"),
])
def test_tag_maps_to_broker(tag, broker):
    row = run("Turnkey Nail Salon", tag)
    assert row["broker_name"] == broker
    assert row["broker_domain"] == "www.crebbgroup.com"      # source stays crebbgroup.com
    assert "crebbgroup.com" in row["url"]


def test_unknown_or_missing_tag_keeps_registry_name_and_is_logged():
    for tag in ("Some Other Brokerage", ""):
        row = run("Turnkey Nail Salon", tag)
        assert row["broker_name"] == "russell kitzberger"
        assert any("UNRECOGNISED" in why for _, _, why in cb.drops)


def test_internal_marker_present_for_cleanup_and_other_domains_untouched():
    assert run("Turnkey Nail Salon", "eXp Commercial listing").get("_crebb_card") is True
    other = v6.ListingExtractor.from_card(
        card("Turnkey Nail Salon", "eXp Commercial listing", "x1"),
        "https://www.example-broker.com/listings/", "Example Broker")
    assert other is None or (other["broker_name"] == "Example Broker" and "_crebb_card" not in other)


def test_domain_scope():
    assert cb.is_crebb("www.crebbgroup.com") and cb.is_crebb("crebbgroup.com")
    assert not cb.is_crebb("expcommercial.com") and not cb.is_crebb("notcrebbgroup.com")


# ── property-only: must drop ─────────────────────────────────────────────────
@pytest.mark.parametrize("title", [
    "106 E Dakota AVE",
    "Hill Country Retreat Estate For Sale!",
    "Multifamily Apartment Building - 12 Units",
    "Duplex Income Property",
])
def test_property_only_cards_dropped(title):
    assert cb.property_only(title)
    assert run(title, "eXp Commercial listing") is None
    assert [t for t, _, why in cb.drops if "property" in why or "address" in why]


# ── property-only: must pass (principle 8) ───────────────────────────────────
KEEP = [
    "Retail Opportunity - Gas Station and Mini Mart with Real Estate",
    "Business For Sale | Retail Pharmacy and Real Estate with 2 Medical Clinics",
    "Turnkey Car Wash & Real Estate – Fully Operational",
    "Daycare Buisness with Real Estate",
    "Established Daycare Business & Real Estate Opportunity",
    "Auto Repair Business w/ Real Estate",
    "26 Bed | Behavioral Health ALF | Business + Real Estate",
    "2 Laundromats + Real Estate | Multiple Income Streams",
    "Cave City Pizza and Income Producing Rentals",
    "Established Cardlock Fuel Center & Residential Home",
    "Loxahatchee Small Engineer Repair Business - Home + Garage",
    "Real Estate Transaction Coordination Remote Established Team & Systems",
    "Lubbock Sports & Events Complex For Sale",
    "Business for Sale in Austin, TX",
    "The Lucky Spur Saloon",
    "2319",
    "Medical Practices | Orthopedic & MRI | RE Included",
    "6 Burger King Franchise incl. 2 RE Properties",
]


# V6's generic looks_residential() gate (not this rule) rejects this card on
# the live page (2 of 118 cards, both false rejects, outside decision H):
# reported, not fixed here. The property-only rule must still pass it.
GENERIC_GATE_FALSE_REJECT = {"26 Bed | Behavioral Health ALF | Business + Real Estate"}


@pytest.mark.parametrize("title", KEEP)
def test_operating_businesses_kept(title):
    assert cb.property_only(title) is None
    row = run(title, "eXp Commercial listing")
    if title in GENERIC_GATE_FALSE_REJECT:
        assert not [d for d in cb.drops if "property" in d[2] or "address" in d[2]]
        return
    assert row is not None and row["broker_name"] == "eXp Commercial"
    assert not [d for d in cb.drops if "property" in d[2] or "address" in d[2]]


# ── title must survive detail enrichment ─────────────────────────────────────
def test_detail_banner_h1_does_not_replace_card_title():
    row = run("Rubymay Cafe", "eXp Commercial listing")
    detail = ("<html><body><h1>Business Brokerage Listings</h1>"
              "<p>Rubymay Cafe, Summit Lake, WI. A cafe.</p></body></html>")
    out = v6.ListingExtractor.enrich_from_detail(row, detail)
    assert out["title"] == "Rubymay Cafe"


def test_detail_title_still_replaces_on_other_domains():
    # the guard is scoped: a normal listing still takes a longer detail <h1>
    row = {"title": "Cafe", "url": "https://other.example/x", "description": ""}
    out = v6.ListingExtractor.enrich_from_detail(
        row, "<html><body><h1>Rubymay Cafe and Catering</h1></body></html>")
    assert out["title"] == "Rubymay Cafe and Catering"
