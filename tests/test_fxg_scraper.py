"""fxgcorp.com: routes.xlsx parser. Fixture is the broker's own sheet as of 2026-12-03."""
import os
import sys

import pytest

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))

import fxg_scraper as FX  # noqa: E402


def _data():
    with open(os.path.join(HERE, "fixtures", "fxg_routes.xlsx"), "rb") as f:
        return f.read()


def test_all_rows_parse_with_unique_codes():
    items = FX.parse_sheet(_data())
    assert len(items) == 361
    assert len({i["url"] for i in items}) == 361
    assert sum(i["business_type"] == "FedEx Linehaul Routes" for i in items) == 42  # by title; L3-L5 say Ground


def test_fields():
    g1 = FX.parse_sheet(_data())[0]
    assert g1["url"] == "https://fxgcorp.com/r/G1"
    assert g1["title"] == "11 FedEx Ground Routes - Burbank, CA (2)"
    assert (g1["city"], g1["state"]) == ("Burbank", "CA")
    assert (g1["price"], g1["cash_flow"], g1["revenue"]) == (225000, 98783, 942540)


def test_every_row_has_state_and_price():
    items = FX.parse_sheet(_data())
    assert all(i["state"] for i in items)
    assert all(i["price"] for i in items)


def test_spacing_fix():
    titles = [i["title"] for i in FX.parse_sheet(_data())]
    assert "12 FedEx Ground Routes - North Cincinnati, OH" in titles


def test_changed_layout_fails_loud():
    import io
    import openpyxl
    wb = openpyxl.Workbook()
    wb.active.append(["Link", "Name"])
    buf = io.BytesIO()
    wb.save(buf)
    with pytest.raises(RuntimeError):
        FX.parse_sheet(buf.getvalue())
