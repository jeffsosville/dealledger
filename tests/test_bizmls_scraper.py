import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import bizmls_scraper as bm

FX = os.path.join(os.path.dirname(__file__), "fixtures")


def _read(name):
    with open(os.path.join(FX, name), encoding="utf-8") as f:
        return f.read()


def test_search_page_rows_and_total():
    p = bm.parse_search_page(_read("bizmls_search.html"))
    assert p["total"] == 2080
    assert [r["list_number"] for r in p["rows"]] == ["BBF-400-04448", "BBF-924-36211"]
    r = p["rows"][0]
    assert r["label"] == "Contract Pending"
    assert r["detail"] == "Tax Practice"
    assert (r["price"], r["down"], r["disc_earn"], r["sales"]) == (110000, 110000, 80004, 94549)
    assert p["rows"][1]["label"] == ""


def test_detail_fields_and_broker():
    d = bm.parse_detail(_read("bizmls_detail.html"))
    assert d["Category"] == "Accounting"
    assert d["Detail"] == "Tax Practice"
    assert d["County"] == "Sarasota"
    assert d["Price"] == "110,000" and d["Disc Earn"] == "80,004" and d["Sales"] == "94,549"
    assert d["label"] == "Contract Pending"
    assert d["agent"] == "BRIAN M. ZOBERG"
    assert d["brokerage"] == "Suncoast Business Consultants"
    assert d["phone"] == "(305) 301-2443"
    assert d["home_page"] == "http://www.suncoastbiz.net"
    assert d["description"].startswith("Bookkeeping and tax preparation")


def test_row_attribution_and_label():
    s = bm.parse_search_page(_read("bizmls_search.html"))["rows"][0]
    d = bm.parse_detail(_read("bizmls_detail.html"))
    r = bm.to_row(s, d)
    assert "LIST_NUMBER=BBF-400-04448" in r["listing_url"]
    assert r["title"] == "Tax Practice - Sarasota County, FL"
    assert (r["price"], r["cash_flow"], r["revenue"]) == (110000, 80004, 94549)
    assert r["broker_name"] == "Suncoast Business Consultants"
    assert r["contact_name"] == "Brian M. Zoberg"
    assert r["broker_status_text"] == "Contract Pending"
    assert r["status"] == "active"
    assert r["description"].startswith("Listed by Suncoast Business Consultants (Brian M. Zoberg), http://www.suncoastbiz.net. Down payment $110,000.")


def test_out_of_scope():
    s = {"list_number": "BBF-1-1", "detail": "Land"}
    assert bm.to_row(s, {"Category": "REAL PROPERTY RLTD"}) is None
    assert bm.to_row(s, {"Category": "Real Estate Related"}) is None
    assert bm.to_row(s, {"Category": "Restaurants", "Country": "Canada"}) is None
    assert bm.to_row(s, {"Category": "Restaurants", "State/Prov.": "Georgia"}) is None


def test_home_domain():
    assert bm.home_domain("http://www.suncoastbiz.net") == "suncoastbiz.net"
    assert bm.home_domain("www.Tempusbusiness.com/x") == "tempusbusiness.com"
    assert bm.home_domain(None) is None
