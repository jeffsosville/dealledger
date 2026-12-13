"""J8 Dot pass 3 (2026-12-12): advancedbrokersny.com status + title, glasscitypartners.com
ID identity + labelled asking price (Gross Revenue sits beside it)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402

FX = os.path.join(os.path.dirname(__file__), "fixtures")


def cards(name, sel, base):
    soup = BeautifulSoup(open(os.path.join(FX, name), encoding="utf-8").read(), "html.parser")
    return [v6.ListingExtractor.from_card(c, base, "x") for c in soup.select(sel)]


def test_advancedbrokersny_title_and_sold_badge():
    r = cards("advancedbrokersny_cards_20261212.html", "div.listingInnerThreeColumn",
              "https://advancedbrokersny.com/listings/")
    assert all(r)
    assert r[0]["title"].startswith("Food and Beverage - Pepsi Route")
    assert [x["status"] for x in r] == ["active", "active", "sold"]
    assert len({x["url"] for x in r}) == 3


def test_glasscity_identity_title_and_price():
    r = cards("glasscitypartners_cards_20261212.html",
              "div.content-color-box-wrapper:has(> div > h2.wsite-content-title)",
              "https://www.glasscitypartners.com/available-listings.html")
    assert all(r)
    assert [x["asking_price"] for x in r][:3] == [700000, 949000, 700000]
    assert r[0]["title"].endswith("(ID 2010543)")
    assert len({x["id"] for x in r}) == len(r)
