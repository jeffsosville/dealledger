"""J8d3 (2026-12-12): small counted firms from Dot pass 3 part D (fixtures = card HTML saved Dec 12)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def rows(fixture, base, domain):
    soup = BeautifulSoup(open(os.path.join(FIX, fixture), encoding="utf-8").read(), "html.parser")
    sel = v6.card_layout(domain)["card"]
    return [x for x in (v6.ListingExtractor.from_card(c, base, "x") for c in soup.select(sel)) if x]


def test_valhalla_two_cards_under_contract_stays_active_no_price():
    r = rows("j8d3_valhalla.html", "https://valhallabrokers.com/listings/", "valhallabrokers.com")
    assert len(r) == 2 and all(x["status"] == "active" for x in r)
    assert all(x["asking_price"] is None for x in r)
    assert sorted(x["revenue"] for x in r) == [160862, 3960000]


def test_alliance_two_cards_distinct_urls():
    r = rows("j8d3_alliance.html", "https://alliancebusinessbroker.com/listings/", "alliancebusinessbroker.com")
    assert len(r) == 2 and len({x["url"] for x in r}) == 2


def test_fbbatlanta_only_hospice_active_sold_priced_from_status_pill_card():
    r = rows("j8d3_fbbatlanta.html", "https://www.fbbatlanta.com/businesses", "fbbatlanta.com")
    assert [x["status"] for x in r].count("active") == 1 and [x["status"] for x in r].count("sold") == 3
    assert [x for x in r if x["status"] == "active"][0]["url"].endswith("licensehospiceforsale")


def test_inix_pending_cards_active_sold_and_coming_soon_not_active():
    r = rows("j8d3_inix.html", "https://listings.inixbiz.com/listings", "listings.inixbiz.com")
    act = [x for x in r if x["status"] == "active"]
    assert len(act) == 2 and {x["asking_price"] for x in act} == {1419000, 495000}


def test_cpoint_two_mandates_revenue_only():
    r = rows("j8d3_cpoint.html", "https://www.cpointadvisors.com/business-sale-listings", "cpointadvisors.com")
    assert len(r) == 2 and all(x["asking_price"] is None for x in r)
    assert sorted(x["revenue"] for x in r) == [3000000, 11250000]


def test_drake_single_nda_card_keeps_name_identity():
    r = rows("j8d3_drake.html", "https://drakebusinessbrokers.com/business-opportunities/", "drakebusinessbrokers.com")
    assert len(r) == 1 and "Foodservice" in r[0]["title"]


def test_kingnewton_only_the_operating_business_not_sold_or_lease():
    r = rows("j8d3_kingnewton.html", "https://kingnewton.com/properties/", "kingnewton.com")
    assert len(r) == 1 and "Plumbing" in r[0]["title"]
