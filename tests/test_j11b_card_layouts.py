"""J11b (2026-12-12): mscommercialgroup.com Duda table cards (15 on /listings/, 3 shopping-center
investments out of scope) and laundrybroker.com title banners (fixtures cut from the live pages)."""
import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def test_mscommercial_twelve_in_scope_three_shopping_centers_out():
    dom = "mscommercialgroup.com"
    soup = BeautifulSoup(open(os.path.join(FIX, "j11b_mscommercial_cards.html"), encoding="utf-8").read(), "html.parser")
    cards = soup.select(v6.card_layout(dom)["card"])
    assert len(cards) == 15
    r = [v6.ListingExtractor.from_card(c, "https://mscommercialgroup.com/listings/", "x") for c in cards]
    kept = [x for x in r if x]
    assert len(kept) == 12
    assert len({x["id"] for x in kept}) == 12            # GS268 appears twice, different counties
    assert sorted(x["asking_price"] for x in kept) == sorted(
        [4000000, 5000000, 2100000, 2200000, 8500000, 800000, 10000000, 950000, 2500000, 4600000, 390000, 12500000])
    assert not any(x["title"].startswith("Shopping center") for x in kept)
    assert all(re.search(r"\([A-Z]+\d+\)$", x["title"]) for x in kept)


def test_laundrybroker_layout_strips_banners_and_skips_login_stub():
    lay = v6.card_layout("laundrybroker.com")
    assert lay["no_detail"] and lay["strip_status_label"]
    for raw, want in [("NEW LISTING! LUCKY BEAR LAUNDROMAT", "LUCKY BEAR LAUNDROMAT"),
                      ("NEW LOW PRICE $98K! PAL-HURST CLEANERS", "PAL-HURST CLEANERS"),
                      ("Price Reduced! CITY LAUNDRY", "CITY LAUNDRY"),
                      ("NOW AVAILABLE! Laundromat & Building North-East Area, Chicago, IL",
                       "Laundromat & Building North-East Area, Chicago, IL"),
                      ("CONTRACT PENDING! SUNRISE LAUNDRY", "SUNRISE LAUNDRY"),
                      ("SOLD! M&T'S LAUNDRY, WHEATON, IL", "M&T'S LAUNDRY, WHEATON, IL")]:
        assert re.sub(lay["title_strip"], "", raw, count=1, flags=re.I).strip() == want
