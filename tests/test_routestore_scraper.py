"""theroutestore.com parser. Synthetic table shaped on app.theroutestore.com as read
2026-12-03 (header names and two real rows). Confirm against the live page on first run."""
import os
import sys

import pytest

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))

import routestore_scraper as RS  # noqa: E402

HTML = """<table><thead><tr><th>Business ID</th><th>Business Type</th><th>Price</th>
<th>Down Payment</th><th>Weekly Net</th><th>City</th><th>State</th><th>Business Description</th></tr></thead>
<tbody>
<tr><td>FC-123</td><td><a href="detail.php?id=2391">Toufayan Bread Route Net $150k ask $320k</a></td>
<td>$320000</td><td>$320000</td><td>$2888</td><td>Brooklyn</td><td>New York</td>
<td>Protected territory... <a href="detail.php?id=2391">View Details</a></td></tr>
<tr><td>S-14</td><td><a href="detail.php?id=2390">Trucking Net $52k - $78k asking $140k</a></td>
<td>$140000</td><td>$140000</td><td>$1500</td><td>Cook county</td><td>Illinios</td>
<td>Trucking... <a href="detail.php?id=2390">View Details</a></td></tr>
</tbody></table>"""


def test_rows():
    items = RS.parse_table(HTML)
    assert [i["url"] for i in items] == ["https://app.theroutestore.com/detail.php?id=2391",
                                         "https://app.theroutestore.com/detail.php?id=2390"]
    a, b = items
    assert a["title"] == "Toufayan Bread Route Net $150k ask $320k" and a["price"] == 320000
    assert a["state"] == "NY" and a["city"] == "Brooklyn"
    assert b["state"] == "IL"                      # "Illinios" typo tolerated
    rows = RS.to_rows(items)
    assert "Weekly net: $2888." in rows[0]["description"]


def test_no_table_fails_loud():
    with pytest.raises(RuntimeError):
        RS.parse_table("<p>no table</p>")
