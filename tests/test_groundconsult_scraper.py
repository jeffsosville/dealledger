"""groundconsult.com parser. Fixtures are synthetic, shaped on the live pages as read
2026-12-03 (index links pasted by Jeff; Raleigh route page fields). Re-check against
the live HTML on the first run."""
import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))

import groundconsult_scraper as GC  # noqa: E402

INDEX = """<html><body><nav><a href="/available-routes">Available Routes</a>
<a href="/contact">Contact</a></nav>
<h2>FedEx P&amp;D Routes For sale</h2>
<div><img src="a.jpg"><a href="https://groundconsult.com/routes-in-maple-grove-mn">Learn More</a></div>
<div><a href="/raleigh-nc-fedex-routes">Learn More</a></div>
<div><a href="/raleigh-nc-fedex-routes">Learn More</a></div>
<div><a href="https://groundconsult.com/tulsa-fedex-routes-2m">Learn More</a></div>
<h2>Recently Sold</h2>
<div><a href="/sold-dallas-routes">Learn More</a></div>
<footer><a href="/about">About</a></footer></body></html>"""

DETAIL = """<html><body><header><a href="/">GroundConsult</a></header>
<h1>20 FedEx P&amp;D Routes for Sale in Raleigh, North Carolina</h1>
<p>Asking Price: $2,495,000</p><p>Cash Flow: $667,747</p>
<p>Gross Revenue: $2,561,059</p><p>Equipment Value: $1,032,000</p>
<h4>Details</h4><p>Location: Durham County, NC</p></body></html>"""


def test_index_learn_more_above_recently_sold_only():
    assert GC.parse_index(INDEX) == [
        "https://groundconsult.com/routes-in-maple-grove-mn",
        "https://groundconsult.com/raleigh-nc-fedex-routes",
        "https://groundconsult.com/tulsa-fedex-routes-2m",
    ]


def test_detail_fields():
    it = GC.parse_detail(DETAIL, "https://groundconsult.com/raleigh-nc-fedex-routes")
    assert it["title"] == "20 FedEx P&D Routes for Sale in Raleigh, North Carolina"
    assert (it["price"], it["cash_flow"], it["revenue"]) == (2495000, 667747, 2561059)
    assert it["location"] == "Durham County, NC" and it["state"] == "NC"
    assert it["business_type"] == "FedEx P&D Routes" and it["status_text"] is None


def test_detail_without_price_is_skipped():
    assert GC.parse_detail("<h1>20 FedEx Routes for Sale</h1>", "u") is None


def test_route_heading_beats_learn_more_heading():
    html = ("<h2>Learn more about routes for sale in Minnesota</h2>"
            "<h1>12 FedEx P&amp;D Routes for Sale in Maple Grove, Minnesota</h1>"
            "<p>Asking Price: $2,400,000</p>")
    it = GC.parse_detail(html, "u")
    assert it["title"] == "12 FedEx P&D Routes for Sale in Maple Grove, Minnesota"
    assert it["state"] == "MN"


def test_generic_heading_gets_city_from_slug_and_bare_state_code():
    it = GC.parse_detail("<h2>Routes for sale in Oklahoma</h2><p>Asking Price: $2,000,000</p>",
                         "https://groundconsult.com/tulsa-fedex-routes-2m")
    assert it["title"] == "FedEx Routes for Sale in Tulsa, Oklahoma" and it["state"] == "OK"
    it = GC.parse_detail("<h1>14 FedEx Pickup &amp; Delivery Routes for Sale in MN (Maple Grove)</h1>"
                         "<p>Asking Price: $2,400,000</p>", "https://groundconsult.com/routes-in-maple-grove-mn")
    assert it["state"] == "MN"
    assert GC._city_from_slug("https://groundconsult.com/tampa-1-25m") == "Tampa"
