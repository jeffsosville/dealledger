"""J12 2026-12-12: therestaurantbrokers.com (one page, '#id' paragraphs) + restaurant_space tagger."""
import os, sys
HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
import therestaurantbrokers_scraper as T
from restaurant_space import classify_space, is_restaurant_space

HTML = open(os.path.join(HERE, "fixtures", "therestaurantbrokers_listings_20261212.html"), encoding="utf-8", errors="replace").read()
OPERATING = {"3354", "3347", "3349", "3346", "3345", "3343", "3342", "3336", "3350", "3217", "3333", "3318",
             "3302", "3305", "3310", "3332", "3352", "3283", "3311", "3353"}
SPACES = {"3341", "3313", "3338", "3263", "3348", "3344"}


def test_count_dedupe_scope():
    rows = T.TheRestaurantBrokersScraper().scrape(html=HTML)
    ids = {r["listing_url"].rsplit("#", 1)[1] for r in rows}
    assert ids == OPERATING and len(rows) == 20
    assert T.TheRestaurantBrokersScraper.last_displayed["count"] == 20
    st = T.TheRestaurantBrokersScraper.last_stats
    assert st["unique_ids"] == 28
    out = {i for i, _ in st["out_of_scope"]}
    assert out == SPACES | {"3324", "3306"} and not st["flagged_ambiguous"]
    assert len({r["title"] for r in rows}) == 20


def test_price_city_state():
    rows = {r["listing_url"].rsplit("#", 1)[1]: r for r in T.TheRestaurantBrokersScraper().scrape(html=HTML)}
    assert rows["3354"]["price"] == 450000 and rows["3354"]["city"] == "Phoenix"   # $800K buildout / $1.3M sales never the price
    assert rows["3346"]["price"] == 1950000                                         # $6M sales / $600K EBITDA ignored
    assert rows["3343"]["city"] is None and rows["3343"]["price"] == 1395000        # multi-location
    assert rows["3342"]["city"] == "Goodyear" and rows["3283"]["city"] == "Mesa"
    assert rows["3345"]["city"] == "Scottsdale"                                      # Featured + Scottsdale
    assert all(r["state"] == "AZ" and r["status"] == "active" for r in rows.values())
    assert rows["3347"]["listing_url"] == T.PAGE_URL + "#3347"


def test_empty_sections_ignored():
    assert "Gilbert" in T.parse_page(HTML)["sections"]
    assert "Gilbert" not in {s for c in T.parse_page(HTML)["cards"].values() for s in c["sections"]}


def test_space_tagger():
    assert classify_space("Offered as a conversion only. $440,000.")[0] == "space"
    assert classify_space("All FF&amp;E is in place and ready. $45,000.")[0] == "space"
    assert classify_space("Second generation restaurant space, FF&E in place.")[0] == "space"
    v, why = classify_space("Second generation space, 12 years in business, EBITDA $200K.")
    assert v == "ambiguous" and "second generation" in why
    assert classify_space("Profitable pizzeria, gross sales $900K.") == ("operating", None)
    assert is_restaurant_space("Profitable pizzeria, gross sales $900K.") is None
    assert is_restaurant_space("below the build-out cost") and is_restaurant_space("a fraction of replacement cost")
    assert is_restaurant_space("Turnkey space available") and is_restaurant_space("a ground-up build-out") is None
    assert is_restaurant_space(None) is None
