"""J8-B (2026-12-12): per-broker parsers for known brokers whose V6 crawl read 0 rows, plus the
output-anomaly changes (DealRelations feed host is not off-domain; sold rows are not 'no financials')."""
import glob
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import j8b_scrapers as J            # noqa: E402
import output_anomaly as oa         # noqa: E402

FX = os.path.join(os.path.dirname(__file__), "fixtures")


def rd(n):
    with open(os.path.join(FX, n)) as f:
        return f.read()


def active(rows):
    return [r for r in rows if r["status"] == "active"]


def test_corbett_scope_and_count():
    S = J.CorbettScraper()
    rows = S.scrape(index_html=rd("j8b_corbett_index_20261212.html"))      # static astro-island prop, no browser
    assert len(active(rows)) == 18 and len([r for r in rows if r["status"] == "sold"]) == 2
    out = dict(J.CorbettScraper.last_stats["out"])
    assert "Liquor Licenses" in out and "Beer and Wine License" in out
    assert any("Salena" in k for k in out) and any("Formerly Fresh" in k for k in out)
    assert any("Prime Commercial Condo" in k for k in out)
    assert any("Off Market" in v for v in out.values())               # theater leaves observation
    pizza = next(r for r in rows if r["title"] == "Neighborhood Icon Pizza Shop")
    assert pizza["price"] == 315000 and pizza["revenue"] == 700000 and pizza["cash_flow"] == 195000
    assert pizza["listing_url"].endswith("/listings/neighborhood-icon-pizza-shop")
    assert J.CorbettScraper.last_displayed["count"] == 18


def test_practiceop_twelve_with_asking():
    rows = J.PracticeOpScraper().scrape(html=rd("j8b_practiceop_20261212.html"))
    assert len(rows) == 12 and {r["state"] for r in rows} == {"IL", "MN", "NE", "VA", "WI"}
    ask = {r["city"]: r["price"] for r in rows if r["price"]}
    assert ask == {"Bloomington/Normal": 135000, "Minneapolis S.E": 135000}
    assert len({r["listing_url"] for r in rows}) == 12


def test_liberty_nine_distinct_across_categories():
    pages = {"/businesses-for-sale/" + c + "/": rd(f"j8b_liberty_{c}.html")
             for c in ("automotive", "health-care", "restaurant-bars", "retail", "b2b", "unique-established")}
    rows = J.LibertyScraper().scrape(pages=pages)
    assert len(rows) == 9 == J.LibertyScraper.last_displayed["count"]
    tr = next(r for r in rows if "TRAILER" in r["title"])
    assert (tr["price"], tr["revenue"], tr["cash_flow"], tr["state"]) == (680000, 1462869, 201796, "TX")


def test_sellmyroutes_active_plus_under_contract():
    rows = J.SellMyRoutesScraper().scrape(html=rd("j8b_sellmyroutes_20261212.html"))
    assert len(rows) == 7
    assert sorted(r["broker_status_text"] for r in rows).count("Under Contract") == 3
    assert next(r for r in rows if "Rialto" in r["title"])["price"] == 2490000


def test_macor_license_out_and_dedupe():
    rows = J.MacorScraper().scrape(html=rd("j8b_macor_20261212.html"))
    assert sorted(r["listing_url"][-3:] for r in rows) == ["208", "210", "211", "215", "216"]
    assert any("liquor license" in t for t, _ in J.MacorScraper.last_stats["out"])


def test_ajv_four_for_sale():
    rows = J.AjvScraper().scrape(html=rd("j8b_ajv_lines_20261212.html"))
    assert len(rows) == 9 and J.AjvScraper.last_displayed["count"] == 4


def test_exit_three_for_sale_of_31():
    rows = J.ExitConsultingScraper().scrape(html=rd("j8b_exitconsulting_20261212.html"))
    assert len(rows) == 31 and J.ExitConsultingScraper.last_displayed["count"] == 3


def test_alexandercovington_digital_out():
    rows = J.AlexanderCovingtonScraper().scrape(html=rd("j8b_alexandercovington_20261212.html"))
    assert [r["price"] for r in rows] == [2900000, 1100000, 7700000]


def test_acuity_three_teasers_buyside_excluded():
    rows = J.AcuityScraper().scrape(html=rd("j8b_acuity_20261212.html"))
    assert [r["price"] for r in rows] == [995000, 520000, 500000]


def test_mw_one_for_sale():
    rows = J.MwScraper().scrape(html=rd("j8b_mw_lines_20261212.html"))
    assert J.MwScraper.last_displayed["count"] == 1 and len(rows) == 2


def test_orlov_one_active_ten_sold():
    rows = J.OrlovScraper().scrape(html=rd("j8b_orlov_20261212.html"))
    assert len(rows) == 11 and J.OrlovScraper.last_displayed["count"] == 1
    assert active(rows)[0]["price"] == 155000


def test_miba_three_cards():
    rows = J.MibaScraper().scrape(html=rd("j8b_mibusinessadvisors_20261212.html"))
    assert len(rows) == 3 and all(not r["title"].lower().endswith("by owner") for r in rows)


# ---- output_anomaly
def _rows(n_active, n_sold, host):
    base = f"https://{host}/listings/"
    r = [{"url": base + f"a{i}", "title": f"Business {i}", "asking_price": 100000 + i, "status": "active"} for i in range(n_active)]
    r += [{"url": base + f"s{i}", "title": f"Sold {i}", "status": "sold"} for i in range(n_sold)]
    return r


def test_anomaly_dealrelations_feed_and_sold_rows_do_not_trip():
    res = oa.evaluate(_rows(1, 11, "mgm.dealrelations.com"), None, "homecarebuysell.com")
    assert not res["tripped"] and res["signals"]["offdomain"] == 0.0 and res["signals"]["nofin"] == 0.0


def test_anomaly_still_trips_on_real_offdomain_and_nofin():
    rows = [{"url": f"https://elsewhere.example/x{i}", "title": f"T {i}", "status": "active"} for i in range(12)]
    res = oa.evaluate(rows, None, "somebroker.com")
    assert res["tripped"] and res["signals"]["offdomain"] == 1.0 and res["signals"]["nofin"] == 1.0


def test_liberty_contact_name():
    assert J.liberty_agent("Tom Given 915 585-1900") == "Tom Given"
    assert J.liberty_agent("tOM gIVEN, 915-585-1900") == "Tom Given"
    assert J.liberty_agent("Jim Goldman, 832- 746-1002") == "Jim Goldman"
    assert J.liberty_agent("Erin Bonner LREB 214-236-1099") == "Erin Bonner LREB"
    assert J.liberty_agent(None) is None
