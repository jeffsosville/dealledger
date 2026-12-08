"""ecfa (2026-12-08): eCashflow Acquisitions Google-Sheet reader (gid=0 only)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
import cr_w3_platforms as w3  # noqa: E402
import rv_ecfa as ec  # noqa: E402

FX = Path(__file__).parent / "fixtures"
SHEET = ec.SHEET_URL


def _patch(monkeypatch, text=None, status=200):
    text = (FX / "ecfa_sheet.csv").read_text() if text is None else text
    monkeypatch.setattr(ec, "_get", lambda u: (status, text))
    monkeypatch.setattr(w3, "_H", {"make": lambda base, name, title, detail_url=None, **kw: dict(
        title=title, url=detail_url, broker_name=name, **kw)})


def test_parse_skips_title_lines_and_footer():
    deals = ec.parse_sheet_csv((FX / "ecfa_sheet.csv").read_text())
    assert len(deals) == 29 and deals[0]["deal #"] == "529" and deals[-1]["deal #"] == "603"


def test_scope_filter_service_or_offline():
    assert ec.in_scope("Offline/Brick & Mortar, Service")
    assert ec.in_scope("Inventory/Self, Service")
    for t in ("Inventory/Amazon", "Inventory/3PL", "Drop-Ship", "App", "Inventory/Self",
              "Inventory/Amazon, Inventory/3PL"):
        assert not ec.in_scope(t)


def test_handler_emits_18_with_stable_ids_and_fields(monkeypatch):
    _patch(monkeypatch)
    rows = ec.handler_ecfa(SHEET, "<html>docs.google.com/spreadsheets</html>", "eCashflow Acquisitions", None)
    assert len(rows) == 18
    assert all(r["source_listing_id"] and r["asking_price"] and r["revenue"] and r["cash_flow"] for r in rows)
    r0 = rows[0]
    assert r0["source_listing_id"] == "529" and r0["url"] == SHEET + "#deal-529"
    assert r0["asking_price"] == 9_000_000 and r0["revenue"] == 6_948_464 and r0["cash_flow"] == 2_378_279
    assert r0["title"].count("|") == 2 and r0["broker_domain"] == "ecashflowacquisitions.com"
    ids = {r["source_listing_id"] for r in rows}
    assert "560" not in ids and "563" not in ids and "571" not in ids  # Amazon / 3PL / App dropped


def test_location_only_when_named(monkeypatch):
    _patch(monkeypatch)
    by = {r["source_listing_id"]: r for r in ec.handler_ecfa(SHEET, "", "x", None)}
    assert by["582"]["state"] == "AZ" and by["595"]["state"] == "MA" and by["600"]["state"] == "FL"
    assert by["598"]["city"] == "Richmond" and by["598"]["state"] is None
    assert by["592"]["state"] is None and by["592"]["city"] is None


def test_price_not_disclosed_when_buy_price_blank(monkeypatch):
    txt = (FX / "ecfa_sheet.csv").read_text().replace("$3,000,000", "", 1)
    _patch(monkeypatch, txt)
    by = {r["source_listing_id"]: r for r in ec.handler_ecfa(SHEET, "", "x", None)}
    assert by["582"]["asking_price"] is None and by["582"]["price_not_disclosed"] is True
    assert by["582"]["broker_price_text"] == "Price not disclosed"


def test_failed_read_or_changed_header_emits_nothing(monkeypatch):
    _patch(monkeypatch, status=500)
    assert ec.handler_ecfa(SHEET, "", "x", None) is None
    _patch(monkeypatch, text="Listing,Price\n1,2\n")
    assert ec.handler_ecfa(SHEET, "", "x", None) is None


def test_other_urls_untouched_and_no_marketplace_link_stored(monkeypatch):
    _patch(monkeypatch)
    assert ec.handler_ecfa("https://docs.google.com/spreadsheets/d/other/edit", "", "x", None) is None
    assert ec.handler_ecfa("https://example.com/", "", "x", None) is None
    for r in ec.handler_ecfa(SHEET, "", "x", None):
        assert "bizbuysell" not in str(r).lower() and "bizquest" not in str(r).lower()
