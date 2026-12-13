"""J8d2 (2026-12-12): natbiz.com category articles + rlcbizbrokers.com JS roster (live pages, Dec 12)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import own_roster_scrapers as o  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def fx(n):
    return open(os.path.join(FIX, n), encoding="utf-8").read()


def test_natbiz_category_links_and_detail_labels():
    links = o.natbiz_index_links(fx("j8d2_natbiz_cat.html"))
    assert len(links) == 2 and all(l["url"].startswith("https://natbiz.com/listings/food-beverage") for l in links)
    d = o.natbiz_parse_detail(fx("j8d2_natbiz_detail.html"), links[0]["url"], links[0]["label"])
    assert d["code"] == "GE-0931" and d["title"].startswith("Established Wings Restaurant")
    assert (d["price"], d["revenue"], d["cash_flow"]) == (275000, 750000, 84000)


def test_rlc_roster_ids_prices_and_scope_skips():
    s = o.RlcBizBrokersScraper()
    rows = s.scrape(html=fx("j8d2_rlc.html"))
    assert len(rows) == 7 and len({r["listing_url"] for r in rows}) == 7
    assert sorted(s.skipped) == ["123-Acre Patented Lode Gold Mine", "Trademarked Jewelry Brand · 4 Sales Channels"]
    assert {r["price"] for r in rows} >= {149000, 199000, 550000}
    assert all(r["status"] == "active" for r in rows)


def test_searidge_template_cards():
    s = o.SearidgeScraper()
    rows = s.scrape(html=fx("j8d2_searidge.html"))
    assert len(rows) == 4 and len({r["listing_url"] for r in rows}) == 4
    assert [r["price"] for r in rows] == [1030000, 950000, 1250000, 1100000]
    assert [r["state"] for r in rows] == ["OR", "PA", "PA", "MA"]
    assert rows[1]["title"] == "Established Home Care Business in Pennsylvania | $2.6M Rev"


def test_tait_prices_from_free_text():
    links = o.tait_available_links(fx("j8d2_tait_home.html"))
    assert len(links) == 4
    got = [o.tait_price(o._clean(o.BeautifulSoup(fx(f"j8d2_tait_{i}.html"), "html.parser").get_text(" ", strip=True)))
           for i in (1, 2, 3, 4)]
    assert got == [280000, 800000, 3400000, 300000]


def test_naig_three_pages_offering_price():
    assert len(o.naig_links(fx("j8d2_naig_home.html"))) == 3
    d = o.naig_parse(fx("j8d2_naig_5.html"), "https://naigllc.com/midwest-rv-center-sales-service/")
    assert d["price"] == 1740000 and d["title"].startswith("Midwest RV Center")


def test_dreb_feed_available_only():
    import json
    rows = o.dreb_rows(json.loads(fx("j8d2_dreb_api.json")))
    assert len(rows) == 6 and len({r["listing_url"] for r in rows}) == 6
    assert sorted(r["price"] for r in rows)[0] == 210000 and all(r["state"] == "CO" for r in rows)
