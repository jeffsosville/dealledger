"""gatewayschoolsales.com parser. Synthetic cards shaped on the live available-schools
page as read 2026-12-03 (h4 link + '#id', labelled figures). Confirm on first run."""
import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))

import gatewayschools_scraper as GS  # noqa: E402

B = "https://www.gatewayschoolsales.com/business/"
AVAIL = f"""<main><h2>Available Listings</h2>
<div><h4><a href="{B}absentee-owned-highly-visible-school-in-north-east-dfw-2168b">Absentee Owned Highly Visible School in North East DFW #2168B</a></h4>
<p>Highly visible school, absentee owned.</p><p>{B}absentee-owned-highly-visible-school-in-north-east-dfw-2168b</p>
<ul><li>Asking Price: $3,500,000</li><li>Revenue: $1,177,308</li><li>Seller's Discretionary Earnings (SDE): $520,254</li></ul>
<a href="{B}absentee-owned-highly-visible-school-in-north-east-dfw-2168b">More Details</a></div>
<div><h4><a href="{B}established-school-for-sale-in-east-dfw-suburb-2174">Established School for Sale in East DFW Suburb #2174</a></h4>
<p>Established school.</p><ul><li>Asking Price: $925,000</li><li>Revenue: $469,071 (annualized)</li>
<li>Seller's Discretionary Earnings (SDE): $142,492 (annualized)</li></ul></div>
<div><h4><a href="{B}group-of-4-schools-in-north-texas-2168">Group of 3 Schools in North Texas #2168</a></h4>
<p>Three schools.</p><ul><li>Asking Price: $10,250,000</li><li>Revenue: $3,581,962</li>
<li>Seller's Discretionary Earnings (SDE): $1,505,236</li></ul></div>
<footer><a href="/contact">Contact</a></footer></main>"""


def test_cards():
    items = GS.parse_page(AVAIL)
    assert [i["ref"] for i in items] == ["2168B", "2174", "2168"]
    a = items[0]
    assert a["title"] == "Absentee Owned Highly Visible School in North East DFW"
    assert (a["price"], a["revenue"], a["cash_flow"]) == (3500000, 1177308, 520254)
    assert a["state"] == "TX" and a["url"].endswith("-2168b")
    assert items[1]["annualized"] and "annualized" in items[1]["revenue_text"]


def test_rows_notes_and_status():
    rows = GS.to_rows(GS.parse_page(AVAIL) + GS.parse_page(AVAIL.replace("2174", "2165"), "Under Contract"))
    by = {r["listing_url"].rsplit("-", 1)[-1]: r for r in rows}
    assert "Revenue: $469,071 (annualized)." in by["2174"]["description"]
    assert "#2168B" in by["2168"]["description"]            # group note
    assert by["2165"]["broker_status_text"] == "Under Contract" and by["2165"]["status"] == "active"
    assert by["2174"]["broker_status_text"] is None
