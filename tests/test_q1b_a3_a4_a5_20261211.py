"""Q1 batch 1 (2026-12-11): agency-broker.com (V6 CARD_LAYOUT, 196 rows -> 2 listings) and
medicalpracticesusa.com (specialized scraper; V6 read the sold archive as 20 active listings).
Fixtures are the live pages of 11 Dec 2026 (agency-broker: header + 4 sold + 10 for-sale rows)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402
import medicalpracticesusa_scraper as M  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")
AB_URL = "https://agency-broker.com/available-agencies-book-business/"


def _ab_rows():
    html = open(os.path.join(FIX, "agency_broker_table_20261211.html")).read()
    lay = v6.card_layout("agency-broker.com")
    soup = BeautifulSoup(html, "html.parser")
    return [v6.ListingExtractor.from_card(c, AB_URL, "x") for c in soup.select(lay["card"])]


def test_agency_broker_every_row_is_a_card_with_ref_identity():
    r = _ab_rows()
    assert len(r) == 14 and all(r)
    assert len({x["id"] for x in r}) == 14
    assert all(x["url"] is not None for x in r)


def test_agency_broker_status_and_count():
    r = _ab_rows()
    sold = [x for x in r if x["status"] == "sold"]
    active = [x for x in r if x["status"] == "active"]
    assert len(sold) == 4 and len(active) == 10
    pending = [x for x in active if x.get("broker_status_text") == "Pending"]
    assert len(pending) == 5            # stay active with the broker's label


def test_agency_broker_ref_beats_glued_location():
    # "Maricopa Cnty, AZ#120718": the generic hash rule's lookbehind missed it
    assert v6.extract_broker_ref("Niche Commercial Ins BookMaricopa Cnty, AZ#120718 This", "agency-broker.com") == "120718"


def test_agency_broker_price_is_sale_price_not_cashflow_column():
    r = {x["title"] + str(x["asking_price"]): x for x in _ab_rows() if x["status"] == "active"}
    assert any(x["asking_price"] == 300000 for x in r.values())   # 120718: Sale Price $300,000, column $135,000
    assert not any(x["asking_price"] == 135000 for x in r.values())


def _mp():
    return open(os.path.join(FIX, "medicalpracticesusa_listings_20261211.html")).read()


def test_medicalpracticesusa_three_for_sale_above_sold_divider():
    p = M.parse_page(_mp())
    assert [c["title"] for c in p["for_sale"]] == [
        "Family Medical Practice", "ESTABLISHED CONCIERGE PRACTICE", "Physical Therapist (PT, EdD)"]
    assert p["saw_divider"]


def test_medicalpracticesusa_rows_and_displayed():
    rows = M.MedicalPracticesUsaScraper().scrape(html=_mp())
    assert len(rows) == 3 and len({r["listing_url"] for r in rows}) == 3
    by = {r["title"]: r for r in rows}
    fam = by["Family Medical Practice"]
    assert (fam["price"], fam["cash_flow"], fam["revenue"], fam["state"]) == (295000, 245000, 525000, "CA")
    assert by["Physical Therapist (PT, EdD)"]["price"] == 575000
    assert by["ESTABLISHED CONCIERGE PRACTICE"]["price"] is None        # annual member fee is not a price
    assert M.MedicalPracticesUsaScraper.last_displayed["count"] == 3
    assert all(r["status"] == "active" for r in rows)


def test_medicalpracticesusa_layout_change_is_loud_not_zero():
    import pytest
    with pytest.raises(RuntimeError):
        M.MedicalPracticesUsaScraper().scrape(html="<html><body><h1>Current Listings</h1></body></html>")
