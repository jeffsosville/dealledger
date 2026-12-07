"""paradigmbb.com / appbusinessbrokers.com detail-page figure strips (2026-12-06)."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
from specialized_scrapers import WPRestScraper as S


def _fin(html):
    return S._detail_strip_financials(html, S._detail_financials(html))


def test_paradigm_strip_cost_flow_and_bare_price():
    h = ("<div><h5>Asking Price:</h5><h5>$169,000</h5></div><div>Cost Flow: $81,000 "
         "Gross Revenue: $281,000 Inventory: $3,500 EBITDA: N/A Business Description: x</div>")
    f = _fin("<html><body><p>Asking Price: $169,000 Cost Flow: $81,000 Gross Revenue: "
             "$281,000 Inventory: EBITDA: N/A Business Description: x</p></body></html>")
    assert (f["price"], f["revenue"], f["cash_flow"]) == (169000.0, 281000.0, 81000.0)
    f = _fin("<html><body><p>Asking Price: 69,000 Cost Flow: Gross Revenue: Inventory: "
             "Business Description: x</p></body></html>")
    assert f["price"] == 69000.0 and not f["revenue"] and not f["cash_flow"]
    f = _fin("<html><body><p>Asking Price: $55,000 Cost Flow: Not Disclosed Gross Revenue: "
             "N/A Business Description: x</p></body></html>")
    assert f["price"] == 55000.0 and not f["revenue"] and not f["cash_flow"]


def test_app_label_in_sibling_column_and_currency():
    far = "<div><div><div><div><div><div><h2>Price:</h2></div></div></div></div></div>"
    html = ("<html><body><h2>Status: For Sale</h2><p>App Revenue: $291,943 Profit: $273,943 "
            "Price: $700,000 Request more information</p>" + far +
            "<div><div><div><div><div><div><h2>$700,000</h2></div></div></div></div></div></div></div>"
            "</body></html>")
    f = _fin(html)
    assert f["price"] == 700000.0 and f["revenue"] == 291943.0 and not f["cash_flow"]
    aud = ("<html><body><h2>Status: For Sale</h2><p>E-commerce Revenue: AUD $2,780,928 Profit: "
           "AUD $758,642 Price: AUD $7,000,000 (open to offers) Request more information</p></body></html>")
    f = _fin(aud)
    assert not f["price"] and not f["revenue"]


def test_app_status_and_malformed_price():
    h = ("<html><body><h2>Status: Sold</h2><p>App Revenue: $8,623,329 Profit: $1 Price: "
         "$20,000,0000 Request more information</p></body></html>")
    f = _fin(h)
    assert f["status_text"] == "Sold" and not f["price"] and f["price_text"] == "$20,000,0000"
    h = h.replace("$20,000,0000", "$185,00")
    assert not _fin(h)["price"]
    assert _fin(h.replace("$185,00", "$185,000").replace("Sold", "For Sale"))["price"] == 185000.0
