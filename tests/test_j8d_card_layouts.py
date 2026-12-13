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


def test_psa_distinct_titles_under_contract_active_revenue_not_price():
    r = [x for x in rows("j8d2_psa.html", "https://www.practicesalesadvisors.com/listings",
                         "practicesalesadvisors.com") if x]
    assert len(r) == 12 and len({x["title"] for x in r}) == 12 and len({x["id"] for x in r}) == 12
    nc2 = [x for x in r if "NC0002" in x["title"]][0]
    assert nc2["status"] == "active" and "under contract" in (nc2.get("broker_status_text") or "").lower()
    assert all(not x.get("asking_price") for x in r)
    assert sorted(x["revenue"] for x in r)[0] == 720000


def test_greenland_dollarless_labelled_price_domain_only():
    t = "Under Contract DeSoto County, MS 5M Regional Market Leader Industry: Mechanical Services Asking Price: 3,500,000"
    assert v6.labelled_asking_price(t, dollarless=True) == 3500000
    assert v6.labelled_asking_price(t) is None            # shared behaviour unchanged
    assert v6.labelled_asking_price("Price: 555-1212", dollarless=True) is None
    assert "greenlandadvisors.com" in v6.DOLLARLESS_PRICE_DOMAINS


def test_tbbinc_table_rows_price_from_cell_distinct():
    r = [x for x in rows("j8d2_tbbinc.html", "https://tbbinc.com/listings-business-for-sale-in-iowa/",
                         "tbbinc.com") if x]
    assert len(r) == 9 and len({x["id"] for x in r}) == 9
    assert sorted(x["asking_price"] for x in r)[-1] == 6850000 and r[0]["title"] == "Drive With Cops"
    assert all(x["status"] == "active" for x in r)


def test_greenland_cards_label_and_dollarless_price():
    r = [x for x in rows("j8d2_greenland.html", "https://greenlandadvisors.com/businesses-for-sale/",
                         "greenlandadvisors.com") if x]
    assert [x["asking_price"] for x in r] == [3500000, 850000, 2600000]
    assert all(x["status"] == "active" for x in r)
    assert r[0].get("broker_status_text") == "Under Contract" and not r[1].get("broker_status_text")


def test_vantage_cards_ten_offers_license_out():
    r = [x for x in rows("j8d2_vantage.html", "https://www.vantage-business-brokerage.com/listings/",
                         "vantage-business-brokerage.com") if x]
    assert len(r) == 9 and len({x["id"] for x in r}) == 9
    assert not any("liquor" in x["title"].lower() for x in r)
    assert all(not x.get("asking_price") for x in r)      # price comes from the detail page
