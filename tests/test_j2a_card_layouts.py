"""J2a (2026-12-12): card layouts for meridianbusinessbrokers, chicagodentalbroker,
cpbusinesssales, ctrestaurantbrokers (fixtures cut from the live pages, Dec 11)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def rows(fixture, base, domain):
    soup = BeautifulSoup(open(os.path.join(FIX, fixture), encoding="utf-8").read(), "html.parser")
    sel = v6.card_layout(domain)["card"]
    return [v6.ListingExtractor.from_card(c, base, "x") for c in soup.select(sel)]


def test_meridian_three_cards_slug_titles_prices():
    r = rows("j2a_meridian_cards.html", "https://meridianbusinessbrokers.com/properties/sale",
             "meridianbusinessbrokers.com")
    assert all(r) and len(r) == 3
    assert [x["asking_price"] for x in r] == [7250000, 4850000, 4250000]
    assert all("/properties/" in x["url"] for x in r)


def test_chicagodental_one_practice_revenue_not_price():
    r = rows("j2a_chicagodental_accordion.html", "https://www.chicagodentalbroker.net/listings",
             "chicagodentalbroker.net")
    assert len([x for x in r if x]) == 1
    x = [x for x in r if x][0]
    assert x["title"].startswith("307:")
    assert x["asking_price"] is None and x["revenue"] == 550000


def test_cpbusinesssales_status_price_from_card_property_only_skipped():
    r = [x for x in rows("j2a_cpbusinesssales_cards.html", "https://www.cpbusinesssales.com/listings/",
                         "cpbusinesssales.com") if x]
    active = [x for x in r if x["status"] == "active"]
    assert sorted(x["asking_price"] for x in active) == [250000, 1300000]
    assert not any("Real Estate" in x["title"] or "Apartment" in x["title"] for x in r)
    assert all(x["status"] == "sold" for x in r if x not in active)


def test_ctrestaurantbrokers_five_cards_building_lease_text_is_not_a_lease():
    r = [x for x in rows("j2a_ctrestaurantbrokers_cards.html", "https://ctrestaurantbrokers.com/listings/",
                         "ctrestaurantbrokers.com") if x]
    assert len(r) == 5
    assert sorted(x["asking_price"] for x in r) == [110000, 299000, 450000, 950000, 1550000]
    assert len({x["id"] for x in r}) == 5
