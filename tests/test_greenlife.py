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


# --- price from the card's own price element (2026-12-06) -------------------
def _gl_card(price_html, title, labelled=""):
    return BeautifulSoup(
        '<div class="item-listing-wrap item-wrap-v2"><div class="item-body">'
        '<a class="label-status label" href="/status/for-sale/">For Sale</a>'
        f'<h2 class="item-title"><a href="https://greenlifebusiness.com/property/x-{abs(hash(title)) % 9999}/">{title}</a></h2>'
        f'<ul class="item-price-wrap">{price_html}</ul>'
        '<ul class="item-amenities"><li class="h-type"><span>Dispensary Retail</span></li>'
        f'{labelled}</ul></div></div>', "html.parser").div


def _gl(card):
    ListingExtractor.status_drops = []
    return ListingExtractor.from_card(card, BASE, "GLB Group Inc.")


def test_price_is_the_unlabelled_price_not_gross_revenue():
    r = _gl(_gl_card('<li class="item-price"><span class="price">$600,000</span></li>',
                     "2 Store Portfolio Fully Operational Cannabis Dispensaries (New Mexico) #2082",
                     '<li class="h-gross-revenue"><span>$3,170,000.00</span> Gross Revenue</li>'
                     '<li class="h-capital-invested-thus-far"><span>$10,000,000.00</span> Capital Invested</li>'
                     '<li class="h-down-payment-required"><span>$250,000.00</span> Down Payment Required</li>'))
    assert r["asking_price"] == 600000
    assert r["revenue"] == 3170000
    assert r["cash_flow"] is None


@pytest.mark.parametrize("words", ["Call For Offers Jan 22nd", "Call for Offers Due Dec 16th",
                                   "Seller Open To Offers", "SUBMIT YOUR BEST OFFER",
                                   "October 13th, 2026 Pending Court Approval"])
def test_price_words_are_not_disclosed_never_a_labelled_figure(words):
    from price_disclosure import disclosure_fields
    r = _gl(_gl_card(f'<li class="item-price item-price-text">{words}</li>',
                     "1 of 4 Retail Dispensaries Fully Built out #2155",
                     '<li class="h-down-payment-required"><span>$250,000.00</span> Down Payment Required</li>'))
    assert r["asking_price"] is None
    assert disclosure_fields(r)["price_not_disclosed"] is True


@pytest.mark.parametrize("words", ["For Lease", "For LEASE - $2/SqFt + NNN"])
def test_for_lease_price_is_not_a_listing(words):
    assert _gl(_gl_card(f'<li class="item-price item-price-text">{words}</li>',
                        "Cannabis Cultivation Facility Fully Operational #2140")) is None


def test_price_layout_is_scoped_to_greenlife():
    from dealledger_scraper_v6 import card_layout
    assert card_layout("greenlifebusiness.com") and card_layout("www.greenlifebusiness.com")
    assert not card_layout("example-broker.com")


# --- land / domain names / non-US are out (Jeff 2026-12-06) ------------------
from dealledger_scraper_v6 import greenlife_out_of_scope  # noqa: E402

SCOPE_DROP = [
    ("Property For Sale 8 Parcels of Land, Suitable for Cultivation Or Any Cannabis Use (Moriarty, New Mexico) #1864", "Cultivation", "New Mexico", "land only"),
    ("1 Acre Cannabis Property For Sale Suitable For Cultivation & Cannabis Use (Truth Or Consequences, New Mexico) #1863", "Cultivation", "New Mexico", "land only"),
    ("2.3 Acre Cannabis Green Zone Real Estate Cultivation, Manufacturing & Distribution with Approved Site Plans For Sale (California City, California) #2080", "Real Estate Property", "California", "land only"),
    ("Marijuana Cannabis Domain Name 420this.com For Sale (Nationwide) #1847", "Domain", "California", "domain name"),
    ("Nationwide Cannabis Opportunity: Premium Domains OrderMarijuana.com and 420Forever.com For Sale! (Nationwide, USA) #2057", "Seller Financing Available", "California", "domain name"),
    ("Profitable 11-Store Cannabis Retail Portfolio (Ontario, Canada) #2098", "Dispensary Retail", "Canada", "outside US"),
    ("One of Three Licenses in the Country of Mexico | Established and Fully Operational! (Mexico) #2008", "Distribution", "Mexico", "outside US"),
]
SCOPE_KEEP = [
    ("Newly Issued Berkeley Cannabis Retail License with Fully Built-Out Turnkey Store | One of California's Most Desirable Cannabis Markets (Berkeley, California) #2037", "Dispensary Retail", "California"),
    ("Pre-ICO Previously Operational Cannabis Retail Store (Oakland, California) #2104", "Dispensary Retail", "California"),
    ("Fully Built Out Cannabis Cultivation & Manufacturing Facility Opportunity Being Sold at Real Estate Value Only! | Licenses Included (Fort Collins, Colorado) #2013", "Real Estate Property", "Colorado"),
    ("10-Acre Northern California Cultivation Farm 15,000 SqFt Canopy Water Rights & Real Estate Included For Sale (Hayfork Area, Northern California) #2036", "Real Estate Property", "California"),
    ("Fully Operating Retail Dispensary For Sale | (Bernalillo County, New Mexico) #2158", "Dispensary Retail", "New Mexico"),
]


def _scope_card(cat, loc):
    return BeautifulSoup(f'<div><ul><li class="h-type"><span>{cat}</span></li>'
                         f'<li class="h-location-1"><span>{loc}</span> Location</li></ul></div>', "html.parser").div


@pytest.mark.parametrize("title,cat,loc,why", SCOPE_DROP)
def test_greenlife_out_of_scope_dropped(title, cat, loc, why):
    assert greenlife_out_of_scope(title, _scope_card(cat, loc), GL).startswith(why)
    assert greenlife_out_of_scope(title, _scope_card(cat, loc), "otherbroker.com") is None


@pytest.mark.parametrize("title,cat,loc", SCOPE_KEEP)
def test_greenlife_operating_businesses_kept(title, cat, loc):
    assert greenlife_out_of_scope(title, _scope_card(cat, loc), GL) is None
