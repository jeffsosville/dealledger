import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import dental_hsdpt_scraper as d  # noqa: E402

FX = os.path.join(os.path.dirname(__file__), "fixtures", "dental_hsdpt_index.html")
HTML = open(FX, encoding="utf-8").read()


def rows():
    return {r["listing_url"]: r for r in (d.to_row(c) for c in d.parse_cards(HTML))}


def test_cards_and_total():
    cards = d.parse_cards(HTML)
    assert len(cards) == 5
    assert d.total_stated(HTML) == 453


def test_for_sale_row():
    r = rows()["https://dentalpracticetransitions.henryschein.com/listings/mi5095/"]
    assert r["status"] == "active"
    assert r["price"] is None
    assert r["revenue"] == 550000.0 and r["revenue_label"] == "Gross Collections"
    assert r["state"] == "Michigan" and r["business_type"] == "General"
    assert r["broker_status_text"] is None
    assert "Listing Code: MI5095" in r["financials_text"]
    assert "Office: Henry Schein" in r["financials_text"]


def test_under_contract_stays_active_with_label():
    r = rows()["https://dentalpracticetransitions.henryschein.com/listings/fl5094/"]
    assert r["status"] == "active" and r["broker_status_text"] == "Under Contract"
    assert "Operatories: 3" in r["financials_text"] and "Sq Ft: 1200" in r["financials_text"]


def test_sold_and_missing_collections():
    rs = list(rows().values())
    sold = [r for r in rs if r["status"] == "sold"]
    assert sold and all(r["broker_status_text"] == "Sold" for r in sold)
    nocoll = [r for r in rs if r["revenue"] is None]
    assert nocoll and all(r["revenue_label"] is None and r["price"] is None for r in nocoll)


def test_range_never_collapsed():
    x = d._revenue("$500,000 – $750,000")
    assert x == {"revenue": None, "revenue_low": 500000.0, "revenue_high": 750000.0}
    assert d._revenue("$1,200,000")["revenue"] == 1200000.0


def test_dental_title_never_bare_region():
    from dental_hsdpt_scraper import dental_title
    assert dental_title("West Michigan", "General", "Michigan") == "General Dental Practice - West Michigan"
    assert dental_title("Grapevine", "Pediatric", "Texas") == "Pediatric Dental Practice - Grapevine, Texas"
    assert dental_title("", "Oral Surgery", "Ohio") == "Oral Surgery Dental Practice, Ohio"
    assert dental_title("Omaha", None, None) == "Dental Practice - Omaha"
