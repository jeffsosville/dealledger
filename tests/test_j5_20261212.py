"""J5 2026-12-12: thenybbgroup, behavioralhealthbusinessbroker, legacyadvisors, wesellstations,
earnedexits (CARD_LAYOUT_DOMAINS), seilertucker (DealRelations feed first + feed layout),
unitedmedcarecapital + dakinbusinessgroup (text blocks)."""
import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
FIX = os.path.join(HERE, "fixtures")

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402
import textblock_scraper as T  # noqa: E402


def _html(name):
    return open(os.path.join(FIX, name), encoding="utf-8").read()


def _rows(name, base, domain_layout_selector):
    soup = BeautifulSoup(_html(name), "html.parser")
    return [v6.ListingExtractor.from_card(c, base, "x") for c in soup.select(domain_layout_selector)]


def test_nyb_prices_never_revenue_and_scope():
    rows = [r for r in _rows("thenybbgroup_businesses_20261212.html",
                             "https://thenybbgroup.com/businesses-for-sale/", "div.clearfix.list-post") if r]
    assert len(rows) == 20                                  # license + franchise dropped by title
    assert not any("License" in r["title"] or "Franchise" in r["title"] for r in rows)
    by = {r["title"][:20]: r for r in rows}
    # card prints only Revenue: price is None on the card (the detail page's byline fills it), never revenue
    assert by["Social Healthcare Serv"[:20]]["asking_price"] is None            # revenue-only card: never revenue as price
    assert by["Social Healthcare Serv"[:20]]["revenue"] == 4102306
    assert by["Nassau County HVAC C"]["revenue"] == 1141941 and by["Nassau County HVAC C"]["cash_flow"] == 355747
    assert by["Contractor/Wholesale"]["asking_price"] == 2495000      # the card's own p.list-pri
    assert sum(1 for r in rows if r["status"] == "sold") == 5
    assert sum(1 for r in rows if r["status"] == "active") == 15
    assert sum(1 for r in rows if r.get("broker_status_text") == "UNDER CONTRACT") == 5


def test_nyb_detail_price_byline_only():
    row = {"broker_domain": "thenybbgroup.com", "asking_price": None, "title": "Nassau County HVAC Company"}
    html = ("<html><body><h1>Nassau County HVAC Company</h1><p>Likes Price: $950,000 Location: Nassau County, "
            "New York</p><p>Revenue: $1,141,941 Cash Flow: $355,747 Real Estate: $1,000,000 (Not Included in Price)</p>"
            "</body></html>")
    out = v6.ListingExtractor.enrich_from_detail(row, html)
    assert out["asking_price"] == 950000
    row2 = {"broker_domain": "thenybbgroup.com", "asking_price": None, "title": "x"}
    assert v6.ListingExtractor.enrich_from_detail(row2, "<html><body>Revenue: $4,102,306</body></html>")["asking_price"] is None


def test_behavioralhealth_asking_price_not_revenue():
    rows = _rows("behavioralhealth_listings_20261212.html",
                 "https://behavioralhealthbusinessbroker.com/listings/", "article.srals__card")
    assert [r["asking_price"] for r in rows] == [1250000, 1100000]
    assert [r["revenue"] for r in rows] == [1005741, 2117290]


def test_legacyadvisors_one_in_scope_card_no_link_identity():
    rows = [r for r in _rows("legacyadvisors_listings_20261212.html", "https://legacyadvisors.info/listings-1",
                             "div[data-ux='ContentCard']") if r]
    assert [r["title"] for r in rows] == ["Art Consulting Business"]     # liquor licence + horse farm out


def test_wesellstations_six_cards_one_for_sale_price_per_card():
    rows = _rows("wesellstations_listings_20261212.html", "https://wesellstations.com/businesses-for-sale/",
                 "div.listing-wrap")
    assert len(rows) == 6 and len({r["id"] for r in rows}) == 6
    assert [r["status"] for r in rows] == ["active"] + ["sold"] * 5
    assert [r["asking_price"] for r in rows] == [2900000, 1750000, 2350000, 2400000, 5900000, 7500000]


def test_earnedexits_asking_price_status_and_scope():
    rows = [r for r in _rows("earnedexits_listings_20261212.html", "https://earnedexits.com/listings/",
                             "li.kb-query-item") if r]
    assert len(rows) == 5                                  # page 1 of 3: software dropped
    by = {r["title"][:12].strip(): r for r in rows}
    assert by["Texas Powers"]["asking_price"] == 1275000 and by["Texas Powers"]["revenue"] is None
    assert by["Texas Powers"]["broker_status_text"] == "Under Contract"
    assert by["Mobile Trash"]["status"] == "sold"
    assert not any("Software" in r["title"] for r in rows)


def test_seilertucker_feed_first_and_layout():
    assert v6.DR_FEED_FIRST["seilertucker.com"] is None and "cfbb.biz" in v6.DR_FEED_FIRST
    assert v6._DR_FEED_IFRAME_RE.search('<iframe id="listings-frame" src="https://seilertucker.dealrelations.com/listing_feeds/127">')
    rows = _rows("seilertucker_feed_p1_20261212.html", "https://seilertucker.dealrelations.com/listing_feeds/127",
                 "ul.listings > li")
    hair = rows[0]
    assert hair["title"] == "Profitable Multi-Location Hair Salon"
    assert (hair["asking_price"], hair["revenue"], hair["cash_flow"]) == (2226967, 4620367, 636276)   # price != revenue
    assert rows[1]["asking_price"] is None and rows[1].get("broker_price_text") == "Undisclosed"
    assert v6.listing_id_key("https://seilertucker.dealrelations.com/listings/abc?item_id=127&from=listing_feeds#top") == \
        "https://seilertucker.dealrelations.com/listings/abc"


def test_unitedmedcare_ten_headings_seven_for_sale():
    rows = T.UnitedMedcareScraper().scrape(html=_html("unitedmedcare_listings_20261212.html"))
    assert len(rows) == 10 and len({r["listing_url"] for r in rows}) == 10
    act = [r for r in rows if r["status"] == "active"]
    assert len(act) == 7 and T.UnitedMedcareScraper.last_displayed["count"] == 7
    assert sorted(r["broker_status_text"] or "" for r in act) == ["", "", "", "UNDER LOI", "UNDER LOI", "UNDER LOI", "UNDER LOI"]
    assert {r["state"]: r["price"] for r in act}["MA"] == 5400000      # "$5.4 M" spaced unit
    assert all(r["listing_url"].startswith("https://unitedmedcarecapital.com/") for r in rows)
    assert all(r["price"] is None for r in rows if r["status"] == "sold")


def test_dakin_single_teaser_and_under_contract_mention_not_emitted():
    rows = T.DakinScraper().scrape(html=_html("dakin_listings_20261212.html"))
    assert len(rows) == 1 and rows[0]["state"] == "NM" and rows[0]["price"] is None
    assert T.DakinScraper.last_stats["under_contract_mentions"] == ["Landscaping"]


def test_textblock_domains_are_specialized_in_v6():
    assert "unitedmedcarecapital.com" in v6.SPECIALIZED_DOMAINS and "dakinbusinessgroup.com" in v6.SPECIALIZED_DOMAINS


def test_empty_textblock_page_is_loud():
    import pytest
    with pytest.raises(RuntimeError):
        T.UnitedMedcareScraper().scrape(html="<html><body>nothing</body></html>")


def test_cfbb_feed_table_price_column_only_and_statuses():
    rows = _rows("cfbb_feed_p1_20261212.html", "https://cfbb.dealrelations.com/listing_feeds/5415",
                 "tr[class*='element_row']")
    assert len(rows) == 15 and all(rows)
    by = {r["title"][:14]: r for r in rows}
    assert by["Established Tr"]["asking_price"] == 550000 and by["Established Tr"]["revenue"] == 708263
    assert by["Legacy Tree Ca"]["asking_price"] is None and by["Legacy Tree Ca"]["revenue"] == 2601354
    assert sum(1 for r in rows if r["status"] == "sold") == 7 - 2        # page 1 carries 5 of the 7 sold rows
    assert v6.DR_FEED_FIRST["cfbb.biz"].endswith("/listing_feeds/5415")
