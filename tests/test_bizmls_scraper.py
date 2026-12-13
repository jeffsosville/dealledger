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
    # the contact block is the widget owner, never the listing broker: not read
    assert "agent" not in d and "brokerage" not in d
    assert d["description"].startswith("Bookkeeping and tax preparation")


def test_row_office_attribution_and_label():
    s = bm.parse_search_page(_read("bizmls_search.html"))["rows"][0]
    d = bm.parse_detail(_read("bizmls_detail.html"))
    office = {"name": "Crowne Atlantic Properties", "home_page": None}
    r = bm.to_row(s, d, office)
    assert "folder=BIZMLS" in r["listing_url"] and "LIST_NUMBER=BBF-400-04448" in r["listing_url"]
    assert r["title"] == "Tax Practice - Sarasota County, FL"
    assert (r["price"], r["cash_flow"], r["revenue"]) == (110000, 80004, 94549)
    # office label only; the parsed name goes to bizmls_office, not the row
    assert r["broker_name"] == "BizMLS member office 400"
    assert r["bizmls_office"] == "400"
    assert "contact_name" not in r
    assert r["broker_status_text"] == "Contract Pending"
    assert r["status"] == "active"
    assert r["description"].startswith("Listed on BizMLS by BizMLS member office 400. Down payment $110,000.")
    assert "Crowne" not in r["description"]


def test_row_unnamed_office():
    s = {"list_number": "BBF-249-01340", "detail": "Cafe"}
    r = bm.to_row(s, {"Category": "Restaurants", "County": "Pinellas"}, {"name": None, "home_page": None})
    assert r["broker_name"] == "BizMLS member office 249"
    assert r["description"].startswith("Listed on BizMLS by BizMLS member office 249.")


def test_office_page_names():
    t = lambda x, body="": f"<html><head><title>{x}</title></head><body>{body}</body></html>"
    assert bm.parse_office_page(t("Florida Businesses - MHP International Realty Inc - Business Brokers - Listings"))["name"] == "MHP International Realty Inc"
    assert bm.parse_office_page(t("Gutier Brokers - Listings"))["name"] == "Gutier Brokers"
    assert bm.parse_office_page(t("Crowne Atlantic Properties"))["name"] == "Crowne Atlantic Properties"
    assert bm.parse_office_page(t("SUNSHINEAGLE - Listings"))["name"] == "Sunshineagle"
    assert bm.parse_office_page(t(""))["name"] is None
    assert bm.parse_office_page(t("BizMLS - Find Businesses for Sale or Business Buyers Quickly and Easily"))["name"] is None
    assert bm.parse_office_page(t("Florida business for sale, Florida business brokers"))["name"] is None
    o = bm.parse_office_page(t("TransWorld", '<a href="http://orlando.tworld.com">site</a><a href="https://bizmls.com/x">x</a>'))
    assert o == {"name": "TransWorld", "home_page": "http://orlando.tworld.com",
                 "page_title": "TransWorld"}
    assert bm.parse_office_page(t("Listings Report"))["page_title"] == "Listings Report"


def test_office_id_and_direct():
    assert bm.office_id("BBF-400-04448") == "400"
    assert bm.office_id("junk") is None
    assert bm.is_direct({"name": "TransWorld", "home_page": None}, set())
    assert bm.is_direct({"name": "X", "home_page": "http://orlando.tworld.com"}, {"tworld.com"})
    assert not bm.is_direct({"name": "Gutier Brokers", "home_page": None}, {"tworld.com"})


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


def test_office_8940_is_direct_transworld():
    from scrapers.bizmls_scraper import is_direct
    assert is_direct({}, set(), "8940")
    assert not is_direct({}, set(), "1287")


def test_operating_businesses_under_real_estate_categories_are_kept():
    def row(cat, detail, sales="0", desc="", price="100,000"):
        s = {"list_number": "BBF-4186-00191", "detail": detail}
        d = {"Category": cat, "Detail": detail, "Price": price, "Sales": sales, "County": "Orange",
             "State/Prov.": "Florida", "Country": "USA", "description": desc}
        return bm.to_row(s, d)
    for detail in ("Property Management", "Home Inspection Service", "Inspection Service",
                   "R/E Appraisal", "Surveyors", "Vacation/Short Term Rentals",
                   "Commercial Property with Business", "Truck Stop/Property"):
        cat = "Real Property Rltd" if "Property" in detail or "Truck" in detail else "Real Estate Related"
        assert row(cat, detail, "250,000") is not None, detail
    assert row("Real Property Rltd", "Commercial Property with Business", "0") is not None
    # a running restaurant sold with its building stays; a vacated building does not
    assert row("Real Property Rltd", "Restaurant Lease", "1,201,739") is not None
    assert row("Real Property Rltd", "Restaurant Lease", "0") is None


def test_land_buildings_leases_portfolios_stay_out():
    for detail in ("Vacant Comml Land", "Vacant Farm Land", "Development", "Commercial Building",
                   "Commercial Lease", "Comm Improved Property", "Industrial Building",
                   "Office Building", "Retail/Warehouse", "Income Property", "Mobile Home Park",
                   "Broker Real Estate"):
        s = {"list_number": "BBF-416-1", "detail": detail}
        d = {"Category": "Real Property Rltd", "Detail": detail, "Sales": "45,600",
             "State/Prov.": "Florida", "Country": "USA"}
        assert bm.to_row(s, d) is None, detail
    s = {"list_number": "BBF-8908-19432", "detail": "Property Management"}
    d = {"Category": "Real Estate Related", "Detail": "Property Management", "Sales": "455,000",
         "State/Prov.": "Florida", "Country": "USA",
         "description": "Investment properties 22 Single-family rental homes package for sale."}
    assert bm.to_row(s, d) is None
    assert bm.to_row({"list_number": "BBF-1-1", "detail": "Pizza"},
                     {"Category": "Restaurants", "Detail": "Pizza", "State/Prov.": "Florida", "Country": "USA"}) is not None
