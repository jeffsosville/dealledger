"""sellmorerestaurants.com (2026-12-08): the card's own element id is its
identity (index#listing-N), the title is the card h3 and never the page banner
(a fragment-only link must not be fetched as a detail page: the index <h1> won
the length comparison and 4 rows were titled "Restaurants, Businesses, and
Liquor Stores for SaleNear Me")."""
import sys
from pathlib import Path

from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from dealledger_scraper_v6 import (  # noqa: E402
    ListingExtractor, _is_same_page_fragment, card_selector_override, stable_listing_id)

INDEX = "https://sellmorerestaurants.com/listings"
AD = "https://courses.restaurantindustryacademy.com/pages/mentor-courses-only"


def _page(cards):
    return BeautifulSoup('<div class="grid"><h1>Restaurants, Businesses, and Liquor Stores for Sale<br>Near Me</h1>'
                         + "".join(cards) + "</div>", "html.parser")


def _card(n, title, price, badge=""):
    return (f'<div id="listing-{n}"><div class="rounded-xl"><div>#{n}</div>{badge}</div>'
            f'<div><h3>{title}</h3><p>{price}</p><p>Marietta, GA</p><p>Franchise</p>'
            f'<p>Priced competitively at $99,000 as an asset sale, monthly rent of $2,800.</p>'
            f'<a href="{AD}">Learn from experts</a><a href="/nda/{n}">Sign NDA</a></div></div>')


def _cards(html_cards, url=INDEX):
    soup = _page(html_cards)
    els = soup.select(card_selector_override("sellmorerestaurants.com"))
    return [c for c in (ListingExtractor.from_card(e, url, "x") for e in els) if c]


def test_identity_is_the_element_id_title_and_price_from_card_fields():
    c = _cards([_card(44, "Subway Franchise - Cobb County area", "$50,000")])[0]
    assert c["url"] == INDEX + "#listing-44" and c["_detail_url"] == INDEX + "#listing-44"
    assert c["title"] == "Subway Franchise - Cobb County area"
    assert c["asking_price"] == 50000
    # the id minted on 2026-11-13 from this url
    assert c["id"] == stable_listing_id("x", INDEX + "#listing-44", INDEX, "sellmorerestaurants.com")


def test_pager_query_does_not_change_the_id():
    a = _cards([_card(47, "Turn-key Absentee Franchise", "$1,799,000")])[0]
    b = _cards([_card(47, "Turn-key Absentee Franchise", "$1,799,000")], url=INDEX + "?page=2")[0]
    assert a["id"] == b["id"] and a["url"] == b["url"]


def test_distinct_cards_distinct_ids_and_sold_status():
    cs = _cards([_card(46, "Atlanta Restaurant", "$2,900,000",
                       '<span class="font-display">SOLD</span>'),
                 _card(51, "Chamblee Gas Station Restaurant", "$150,000")])
    assert len({c["id"] for c in cs}) == 2
    assert {c["title"]: c["status"] for c in cs}["Atlanta Restaurant"] == "sold"


def test_fragment_only_link_is_the_index_page_not_a_detail_page():
    assert _is_same_page_fragment(INDEX + "#listing-47", INDEX)
    assert _is_same_page_fragment(INDEX + "#listing-47", INDEX + "/")
    assert not _is_same_page_fragment("https://sellmorerestaurants.com/liquor-listing/1008", INDEX)
    assert not _is_same_page_fragment("https://x.com/a/b-1#top", "https://x.com/a/")
    assert not _is_same_page_fragment(None, INDEX)
