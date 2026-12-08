"""stillwellrx.com (stillwell-urls, 2026-12-07): BBCRM cards read from the CRM
POST, one distinct ?listing= URL per card, price from the detail's Asking Price.
Fixtures are trimmed live responses (7 Dec 2026)."""
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import rv_cards_b as rv  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402
from test_rv_cards_b import _Fetcher, ctx  # noqa: E402

FIX = Path(__file__).parent / "fixtures" / "rv"
IDX = "https://stillwellrx.com/listing/businesses-for-sale"
LIST, DET = (FIX / "stillwell_list.html").read_text(), (FIX / "stillwell_detail.html").read_text()


def _post(detail_html):
    def f(data):
        if "search" in data:
            page = int(data["search"].split("pagenumber=")[1].split("&")[0])
            body = LIST if page == 1 else "<div>No search results.</div>"
        else:
            body = detail_html
        return type("R", (), {"status_code": 200, "text": json.dumps({"body": {"html": body}})})()
    return f


def _rows(detail_html=DET):
    return rv.read(IDX, '<bbcrm presets="c_sales_stage:=:Active">', "t", _Fetcher(post=_post(detail_html)), ctx())


def test_four_distinct_listing_urls_never_the_index():
    rows = _rows()
    assert len(rows) == 4
    urls = [r["url"] for r in rows]
    assert len(set(urls)) == 4 and all("?listing=" in u for u in urls)
    assert not any(u.rstrip("/").endswith("businesses-for-sale") for u in urls)
    assert len({r["id"] for r in rows}) == 4


def test_price_from_detail_asking_price_block():
    assert _rows()[0]["asking_price"] == 3750000.0


def test_withheld_price_is_not_disclosed():
    det = DET.replace("$3,750,000 plus inventory (excluding cash, cash equivalents and A/R)",
                      "Please call for details.")
    rows = _rows(det)
    assert all(r["asking_price"] is None for r in rows)
    assert rows[0]["broker_price_text"] == "Please call for details."


def test_id_is_the_number_not_the_title():
    a = v6.stable_listing_id("t", "https://stillwellrx.com/listing/?listing=242-Old title", IDX, "stillwellrx.com")
    b = v6.stable_listing_id("t", "https://stillwellrx.com/listing/?listing=242-New title", IDX, "stillwellrx.com")
    assert a == b


def test_other_domains_untouched():
    assert rv.read("https://example.com/x", "", "t", _Fetcher(), ctx()) is None
