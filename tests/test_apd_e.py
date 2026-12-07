"""apd-e (2026-12-06): frontierba.com card layout, cbb-tristate "N Listing ID"
label, stlbroker.net dual For Lease / For Sale badge."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scrapers"))
sys.path.insert(0, str(ROOT))

from bs4 import BeautifulSoup  # noqa: E402
from displayed_count import DisplayedCountTracker  # noqa: E402
import dealledger_scraper_v6 as v  # noqa: E402


def test_listing_id_label_is_not_a_count():
    t = DisplayedCountTracker()
    t.add_page("<p>pumps 80,000 gallons per month with 2 Listing ID: 001070 "
               "Asking Price (USD): $315,000</p>", count=False)
    assert t.result(seen=21) is None or t.result(seen=21).get("count") != 2


def test_real_listing_noun_still_counts():
    t = DisplayedCountTracker()
    t.add_page("<h2>27 Properties</h2>", count=False)
    assert t.result(seen=27)["count"] == 27


FRONTIER = """<section class="pad"><div class="inner"><h2>A business for sale, in confidence.</h2>
<div class="lgrid"><a class="lcard rise" href="listing?id=10040"><div class="lc-img">
<span class="lc-badge act">Available</span></div><div class="lc-body"><h3>Turnkey Independent Auto Dealership</h3>
<div class="lc-meta">Industry <b>Automotive</b><br>Location <b>Dallas-Fort Worth, TX</b></div>
<div class="lc-price">$49,000</div></div></a></div></div></section>
<section class="statement"><div class="inner"><p>Let's talk in confidence. Register as a buyer today.</p></div></section>"""


def test_frontierba_layout_selects_only_the_card():
    lay = v.card_layout("frontierba.com")
    els = BeautifulSoup(FRONTIER, "html.parser").select(lay["card"])
    assert len(els) == 1
    r = v.ListingExtractor.from_card(els[0], "https://frontierba.com/listings.html", "x")
    assert r and r["title"] == "Turnkey Independent Auto Dealership"
    assert r["url"].endswith("/listing?id=10040")


def _stl(extra):
    return BeautifulSoup(
        '<div class="item-listing-wrap hz-item-gallery-js"><div class="item-header">'
        '<a href="/status/for-rent/">For Lease</a><a href="/status/for-sale/">For Sale</a>'
        '<span>%s</span></div><div class="item-body"><h2 class="item-title">'
        '<a href="https://www.stlbroker.net/property/x-store/">X Store Name</a></h2>'
        '<span>All Other Businesses, Convenience stores, Gas stations</span></div></div>' % extra,
        "html.parser").select_one(v.card_layout("stlbroker.net")["card"])


def test_stlbroker_dual_badge_sale_card_kept_rent_card_dropped():
    u = "https://www.stlbroker.net/status/for-sale/"
    assert v.ListingExtractor.from_card(_stl("$1,350,000"), u, "x") is not None
    assert v.ListingExtractor.from_card(_stl("$6,500.00 Rent Per Month"), u, "x") is None
    assert v.ListingExtractor.from_card(_stl("$3.75 Plus the NNN @ $1.25"), u, "x") is None
