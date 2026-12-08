"""bostonrestaurantgroup.com (2026-12-07): one row per li.post-card, price only
from the "Price:" row, "Sales:" -> revenue, rent ignored, weekly sales not
annualized, no index/price in identity."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402

BASE = "https://bostonrestaurantgroup.com/restaurants-for-sale/"
HTML = open(os.path.join(os.path.dirname(__file__), "fixtures",
                         "bostonrestaurantgroup_cards.html"), encoding="utf-8").read()


def rows():
    soup = BeautifulSoup(HTML, "html.parser")
    out = [v6.ListingExtractor.from_card(c, BASE, "x") for c in soup.select("li.post-card")]
    return out


def test_every_card_is_one_row_with_price_from_price_row():
    r = rows()
    assert all(r), "no card may be dropped (lease blurb on card 1 is not a lease)"
    assert [x["title"] for x in r][0] == "Former Bueno Malo - Andover"
    assert [x["asking_price"] for x in r] == [90000, 45000, 535000, 375000, 1750000]


def test_sales_is_revenue_weekly_not_annualized_rent_ignored():
    r = rows()
    assert [x["revenue"] for x in r] == [None, None, 2600000, None, 6500000]


def test_identity_is_title_only_never_index_or_price():
    r = rows()
    assert len({x["id"] for x in r}) == 5
    assert all(x["city"] is None and x["state"] is None for x in r)
    assert all(x["url"] in (None, BASE) or x.get("_no_detail_link") is not None or "buyer-registration" not in (x["url"] or "") for x in r)
