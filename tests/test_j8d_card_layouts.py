"""J8d (2026-12-12): smithallengroup.com and legacy-eta.com card layouts (live pages, Dec 12)."""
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


def test_smithallen_asking_price_not_blurb_sales_leases_and_coming_soon_out():
    r = [x for x in rows("j8d_smithallen.html", "https://smithallengroup.com/listings/",
                         "smithallengroup.com") if x]
    assert sorted(x["asking_price"] for x in r if x["status"] == "active") == \
        [49000, 180000, 317000, 320000, 350000, 865000]
    assert not any("lease" in x["title"].lower() for x in r)


def test_legacyeta_labelled_price_not_revenue_distinct_ids():
    r = [x for x in rows("j8d_legacyeta.html", "https://legacy-eta.com/tennessee-business-for-sale",
                         "legacy-eta.com") if x]
    assert len(r) == 6 and len({x["id"] for x in r}) == 6
    assert r[0]["asking_price"] == 5600000 and r[0]["revenue"] == 11200000
