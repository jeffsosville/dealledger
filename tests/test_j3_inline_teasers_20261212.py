"""J3 2026-12-12: abileneacquisitions / nextstep-capital / isellrestaurantsandbars inline teasers,
gillagency empty sold-class + labelled price, griffin listing-field detail."""
import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
FIX = os.path.join(HERE, "fixtures")

import inline_teaser_scraper as I  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402


def _f(n):
    return open(os.path.join(FIX, n)).read()


def test_abilene_three_priced_cards_not_site_pages():
    rows = I.InlineTeaserScraper().scrape("abilene", "abileneacquisitions", _f("abilene_home_20261212.html"))
    assert [r["price"] for r in rows] == [250000, 45000, 150000]
    assert not any(v6.is_site_page(r["title"], r["listing_url"]) for r in rows)
    assert I.InlineTeaserScraper.last_displayed["abilene"]["count"] == 3


def test_nextstep_six_available_sold_and_coming_soon_skipped():
    rows = I.InlineTeaserScraper().scrape("nextstep", "nextstep-capital", _f("nextstep_home_20261212.html"))
    assert len(rows) == 6 and len({r["listing_url"] for r in rows}) == 6
    assert rows[0]["price"] == 900000 and rows[0]["state"] == "KY" and rows[5]["state"] == "NC"
    assert not any("Fresno" in r["title"] or "Rock Island" in r["title"] for r in rows)


def test_isell_eight_review_cards_titles_not_button_text():
    rows = I.InlineTeaserScraper().scrape("isell", "isellrestaurantsandbars", _f("isell_listings_20261212.html"))
    assert len(rows) == 8
    assert all("CONFIDENTIAL" not in r["title"].upper() for r in rows)
    assert rows[1]["listing_url"].endswith("/gclm-construction") and "Marine Construction" in rows[1]["title"]
    assert not any("copy-of-contact" in r["listing_url"] for r in rows)


def test_gill_empty_sold_span_ignored_only_for_gill():
    html = '<div class="block"><h2>X Co</h2><span class="sold position-absolute"></span></div>'
    el = BeautifulSoup(html, "html.parser").div
    assert v6.badge_status(el, "gillagency.co") is None
    assert v6.badge_status(el, "other.com") is not None
    sold = BeautifulSoup('<div><span class="sold">SOLD</span></div>', "html.parser").div
    assert v6.badge_status(sold, "gillagency.co")[0] == "sold"


def test_griffin_listing_fields():
    html = ('<div class="listing-details"><div class="listing-field"><strong>Price:</strong> 40000</div>'
            '<div class="listing-field"><strong>Cash Flow:</strong> 0</div>'
            '<div class="listing-field"><strong>Total Sales:</strong> 38000</div>'
            '<div class="listing-field"><strong>Status:</strong> Sold</div></div>')
    got = v6.read_listing_fields(BeautifulSoup(html, "html.parser"))
    assert got["asking_price"] == 40000 and got["cash_flow"] is None and got["revenue"] == 38000
    assert got["status"] == "sold"
    assert v6.read_listing_fields(BeautifulSoup("<p>x</p>", "html.parser")) is None
