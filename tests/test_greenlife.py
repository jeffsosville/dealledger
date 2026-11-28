"""greenlifebusiness.com (Jeff 2026-11-28): licence-only cards are not emitted;
the Houzez "In Escrow" tag is active + the broker's words.

Titles are real greenlifebusiness.com titles (data/public/listings.csv and the
live /status/for-sale/ and /status/pending/ pages, 28 Nov 2026). The KEEP list
is the principle-8 half: a rule that drops licence-only cards must not drop the
operating businesses that merely mention a licence."""
import sys
from pathlib import Path

import pytest
from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
import dealledger_scraper_v6 as v6  # noqa: E402
from dealledger_scraper_v6 import ListingExtractor, license_only_title  # noqa: E402

GL = "greenlifebusiness.com"
BASE = "https://greenlifebusiness.com/status/for-sale/"
FIX = Path(__file__).parent / "fixtures" / "greenlife_cards.html"

DROP_TITLES = [
    "Portable Cannabis Consumption Lounge License For Sale (West Hollywood, California) #2000",
    "Limited License Market Portable Cannabis License For Sale (City of West Hollywood, California) #2135",
    "1 of 9 Licenses in the Entire State Cannabis Medical Processing License For Sale (Arkansas, USA) #2063",
    "Minnesota Cannabis Microbusiness Opportunity | Paper Only (Minnesota, USA) #2114",
    "Minnesota Cannabis Retail License Opportunity | Paper Only | Portable (Minnesota, USA) #2115",
    "Minnesota Cannabis Microbusiness Social Equity License For Sale Paper Only (Minnesota, USA) #2146",
    "Portable Cannabis Cultivation & Production Licenses For Sale (Las Vegas, Nevada) #2002",
    "Nevada Cultivation Licenses For Sale By Court Receivership (Clark County, NV) #1693",
    "Tier 2 Processing Cannabis License For Sale General License Not SEE (New York) #2127",
    "Rare Indoor Cultivation Micro Business License For Sale (New York) #2154",
    "Rare Opportunity: New York Adult-Use Cannabis MicroBusiness License For Sale (New York, USA) #2065",
    "Cannabis Retail License Only (Ohio, USA)",
    "Cannabis cultivation LICENSE ONLY - portable",
]
KEEP_TITLES = [
    "Fully Licensed Operational Indoor Cannabis Cultivation 5k SqFt Canopy Business For Sale (Oakland, California) #2058",
    "Fully Licensed & Turnkey Cannabis Delivery Business For Sale (Oakland, California) #2138",
    "Fully Licensed & Turnkey Cannabis Non-Equity Distribution Business For Sale (Oakland, California) #2078",
    "Fully Operational Turnkey Retail Annual Licensed Dispensary Business For Sale (San Francisco, California) #1752",
    "Operational Cannabis Dispensary with Established Sales & Retail License | Leased Location (San Jose, California) #2125",
    "Turnkey Cannabis Dispensary & Cultivation Facility | Approx. 25,000 SF | License + Real Estate Opportunity (Moreno Valley, California) #2103",
    "Nevada Cannabis Cultivation & Extraction Campus w/ Real Estate, Water Rights & Licenses For Sale Call For Offers August 28th (Lincoln County, Nevada) #2022",
    "Nevada Cannabis Retail License with Real Estate Opportunity Turnkey Dispensary Facility (Sun Valley, Nevada) #2041",
    "Newly Issued Berkeley Cannabis Retail License with Fully Built-Out Turnkey Store | One of California's Most Desirable Cannabis Markets (Berkeley, California) #2037",
    "Fully Operational Oxnard Dispensary, $3M+ Revenue, Prime Location For Sale (Oxnard, California) #2070",
    "Established Dispensary With License For Sale, $2M Annual Revenue",
    "Cannabis Cultivation Facility and License For Sale",
    "Fully Built Out Cannabis Cultivation & Manufacturing Facility Opportunity Being Sold at Real Estate Value Only! | Licenses Included (Fort Collins, Colorado) #2013",
    "1.6M Annual EBITDA Dispensary (Stockton, California) #2055",
]


@pytest.mark.parametrize("title", DROP_TITLES)
def test_license_only_titles_are_dropped_at_greenlife(title):
    assert license_only_title(title, GL)
    assert license_only_title(title, "www." + GL)


@pytest.mark.parametrize("title", KEEP_TITLES)
def test_operating_businesses_with_license_in_title_are_kept(title):
    assert not license_only_title(title, GL)


@pytest.mark.parametrize("title", DROP_TITLES[:6])
def test_rule_is_scoped_to_greenlife(title):
    assert not license_only_title(title, "example-broker.com")
    assert not license_only_title(title, None)


def _cards():
    soup = BeautifulSoup(FIX.read_text(), "html.parser")
    return {c.select_one("h2").get_text(" ", strip=True): c
            for c in soup.select(".item-listing-wrap")}


def test_from_card_drops_license_only_and_logs_it():
    ListingExtractor.license_drops = []
    ListingExtractor.status_drops = []
    cards = _cards()
    assert len(cards) == 10
    kept, dropped = [], []
    for title, el in cards.items():
        r = ListingExtractor.from_card(el, BASE, "GLB Group Inc.")
        (kept if r else dropped).append(title)
    prefixes = ["Limited License Market", "Minnesota Cannabis Retail License",
                "Portable Cannabis Cultivation", "Rare Indoor Cultivation Micro"]
    assert len(dropped) == 4
    assert all(any(t.startswith(p) for t in dropped) for p in prefixes)
    assert len(ListingExtractor.license_drops) == 4
    assert len(kept) == 6
    assert any(t.startswith("Fully Licensed Operational") for t in kept)
    assert not ListingExtractor.status_drops


def test_from_card_rule_does_not_apply_at_other_hosts():
    el = _cards()["Limited License Market Portable Cannabis License For Sale (City of West Hollywood, California) #2135"]
    ListingExtractor.license_drops = []
    assert ListingExtractor.from_card(el, BASE, "x") is None
    assert len(ListingExtractor.license_drops) == 1
    html = str(el).replace("https://greenlifebusiness.com", "https://other-broker.com")
    el2 = BeautifulSoup(html, "html.parser").select_one(".item-listing-wrap")
    ListingExtractor.license_drops = []
    assert ListingExtractor.from_card(el2, "https://other-broker.com/for-sale/", "x") is not None
    assert ListingExtractor.license_drops == []


# -- In Escrow -----------------------------------------------------------------
def test_in_escrow_is_active_with_label_in_listing_status():
    ls = pytest.importorskip("listing_status")
    assert ls.lookup_status("In Escrow") == ("active", "In Escrow")
    assert ls.lookup_status("IN ESCROW!") == ("active", "IN ESCROW!")
    assert ls.classify_status("In Escrow", GL) == ("active", "In Escrow")
    # a whole phrase only: ordinary words stay unknown
    assert ls.lookup_status("Escrow Services Company") is None
    assert ls.lookup_status("For Sale") == ("active", None)


def test_in_escrow_badge_card_is_active_with_verbatim_label():
    ListingExtractor.license_drops = []
    r = ListingExtractor.from_card(
        _cards()["Fully Operational Oxnard Dispensary, $3M+ Revenue, Prime Location For Sale (Oxnard, California) #2070"],
        "https://greenlifebusiness.com/status/pending/", "GLB Group Inc.")
    assert r["status"] == "active"
    assert r["broker_status_text"] == "In Escrow"


def test_for_sale_badge_card_has_no_label():
    for title, el in _cards().items():
        if title.startswith("Fully Licensed & Turnkey Cannabis Delivery"):
            r = ListingExtractor.from_card(el, BASE, "GLB Group Inc.")
            assert r["status"] == "active" and not r.get("broker_status_text")
            return
    pytest.fail("fixture card missing")


def test_in_escrow_badge_text_is_not_read_at_other_brokers():
    el = BeautifulSoup('<div class="card"><span class="label-status label">In Escrow</span>'
                       '<a href="/x">Pizza Shop</a></div>', "html.parser").div
    assert v6.badge_status(el, GL) == ("active", "In Escrow")
    assert v6.badge_status(el, "example-broker.com") is None
