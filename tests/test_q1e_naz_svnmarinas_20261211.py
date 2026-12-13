"""Q1-A round 2 (q1e): naz-business.com (81 server-rendered ref cards) and svnmarinas.com (Buildout JSON)."""
import json
import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
FIX = os.path.join(HERE, "fixtures")

import naz_business_scraper as N  # noqa: E402
import svnmarinas_scraper as S  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402


def _naz():
    return open(os.path.join(FIX, "naz_business_listings_20261211.html")).read()


def test_naz_all_81_cards_unique_ref_ids():
    rows = N.NazBusinessScraper().scrape(html=_naz())
    assert len(rows) == 81 and len({r["listing_url"] for r in rows}) == 81
    assert rows[0]["listing_url"] == "https://naz-business.com/listings#dl-2293"
    assert N.NazBusinessScraper.last_displayed["count"] == 81
    assert N.NazBusinessScraper.last_stats["for_lease_kept"] == 15


def test_naz_prices_revenue_and_typo():
    by = {r["listing_url"][-4:]: r for r in N.NazBusinessScraper().scrape(html=_naz())}
    assert by["2293"]["price"] == 2200000                 # not the "$1.8M+" in the title
    assert by["2283"]["price"] == 1100000                 # "$ 1.100,000"
    assert by["2282"]["price"] == 2000000
    assert by["2284"]["price"] is None and by["2160"]["price"] is None      # blank = missing
    assert (by["2089"]["price"], by["2089"]["revenue"]) == (150000, 700000)  # for-Lease card kept
    assert by["2088"]["revenue"] == 3645000 and by["2088"]["price"] == 2500000


def test_naz_titles_are_the_cards_own_not_carousel_copies():
    by = {r["listing_url"][-4:]: r for r in N.NazBusinessScraper().scrape(html=_naz())}
    assert by["2291"]["title"].startswith("Gas Station & Convenience store for Lease in Milwaukee")
    assert by["2288"]["title"].startswith("Grocery store for sale")


def test_naz_layout_change_is_loud():
    import pytest
    with pytest.raises(RuntimeError):
        N.NazBusinessScraper().scrape(html="<html><body>nothing</body></html>")


def test_naz_is_specialized_in_v6():
    assert "naz-business.com" in v6.SPECIALIZED_DOMAINS


def _svn():
    return json.load(open(os.path.join(FIX, "svnmarinas_inventory_20261211.json")))["inventory"]


def test_svnmarinas_split_53_36_17_10():
    rows = S.SvnMarinasScraper().scrape(records=_svn())
    st = S.SvnMarinasScraper.last_stats
    assert (st["shown"], st["closed"], st["for_sale_or_pending"], st["in_scope"]) == (53, 36, 17, 10)
    assert len(rows) == 10 and len({r["listing_url"] for r in rows}) == 10
    assert len(st["out_of_scope"]) == 7 and not st["unreviewed"]
    assert S.SvnMarinasScraper.last_displayed["count"] == 10


def test_svnmarinas_rows_prices_status_and_urls():
    rows = {r["listing_url"].split("propertyId=")[1]: r for r in S.SvnMarinasScraper().scrape(records=_svn())}
    assert all(u.startswith("https://svnmarinas.com/marina-listings/?propertyId=") for u in
               (r["listing_url"] for r in rows.values()))
    assert rows["Two-Rivers-Marina-sale"]["price"] == 1250000
    assert rows["osprey-point-rock-hall-md-sale"]["price"] is None
    assert rows["osprey-point-rock-hall-md-sale"]["price_text"] == "Subject To Offer"
    assert rows["1560089-sale"]["price"] is None
    assert rows["myrtle-grove-marina-port-sulphur-la-for-sale"]["broker_status_text"] == "Under Contract"
    assert "broker_status_text" not in rows["Two-Rivers-Marina-sale"]
    assert all(r["status"] == "active" for r in rows.values())


def test_svnmarinas_closed_and_development_never_emitted():
    urls = " ".join(r["listing_url"] for r in S.SvnMarinasScraper().scrape(records=_svn()))
    for bad in ("Georgetown-Dry-Stack", "hammock-harbour", "miami-deeded", "1284167", "1626904"):
        assert bad not in urls
    assert S.parse_price("$4,990,000 (priced with the marina completely restored)") == 4990000


def test_svnmarinas_unreviewed_new_card_is_flagged():
    rec = dict(_svn()[0], show_link="https://svnmarinas.com/marina-listings/?propertyId=new-marina-sale",
               display_name="New Harbor Marina", closed=False, under_contract=False)
    S.SvnMarinasScraper().scrape(records=[rec])
    assert S.SvnMarinasScraper.last_stats["unreviewed"] == ["new-marina-sale"]


def test_svnmarinas_empty_is_loud_and_specialized():
    import pytest
    with pytest.raises(RuntimeError):
        S.SvnMarinasScraper().scrape(records=[])
    assert "svnmarinas.com" in v6.SPECIALIZED_DOMAINS
