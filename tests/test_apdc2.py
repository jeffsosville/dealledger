"""apd-c2 (2026-12-06): usapoolroutesales Google-Sheet reader, landscapedepotinvestments
results-page reader, and the DealRelations feed-table fixes (picture-anchor title, feed union)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
import cr_w3_platforms as w3  # noqa: E402
import rv_apdc2 as ap  # noqa: E402
import rv_dealrelations as rd  # noqa: E402

FX = Path(__file__).parent / "fixtures"


def test_sheet_csv_drops_type_row_and_blank_rows():
    rows = ap.parse_sheet_csv((FX / "usapool_sheet.csv").read_text())
    assert [r["_num"] for r in rows] == ["FL1914", "FL2012", "FL1542"]


def test_sheet_and_state_discovery():
    html = ('<a href="https://usapoolroutesales.com/listings/georgia/">x</a>'
            '<iframe src="https://docs.google.com/spreadsheets/d/e/2PACX-abc/pubhtml?onload=1"></iframe>')
    assert ap.sheet_ids(html) == ["https://docs.google.com/spreadsheets/d/e/2PACX-abc"]
    assert ap.state_slugs(html) == ["georgia"]


def test_usapool_handler_emits_for_sale_and_pending_not_sold(monkeypatch):
    csvtext = (FX / "usapool_sheet.csv").read_text()
    page = ('<iframe src="https://docs.google.com/spreadsheets/d/e/2PACX-abc/pubhtml?x=1"></iframe>')
    monkeypatch.setattr(ap, "_get", lambda u: (200, csvtext))
    monkeypatch.setattr(ap.time, "sleep", lambda s: None)
    monkeypatch.setattr(w3, "_H", {"make": lambda base, name, title, detail_url=None, **kw: dict(
        title=title, url=detail_url, state=kw.get("state"), asking_price=kw.get("asking_price")),
        "status": lambda t, d: ("sold", "SOLD") if "sold" in t.lower() else None})
    rows = ap.handler_usapool("https://usapoolroutesales.com/listings/florida/", page, "x", None)
    assert [r["source_listing_id"] for r in rows] == ["FL1914", "FL2012"]
    assert rows[0]["url"].endswith("/listings/florida/#FL1914") and rows[0]["state"] == "FL"
    assert ap.handler_usapool("https://other.com/", page, "x", None) is None


def test_usapool_failed_sheet_emits_nothing(monkeypatch):
    page = '<iframe src="https://docs.google.com/spreadsheets/d/e/2PACX-abc/pubhtml"></iframe>'
    monkeypatch.setattr(ap, "_get", lambda u: (500, ""))
    monkeypatch.setattr(ap.time, "sleep", lambda s: None)
    assert ap.handler_usapool("https://usapoolroutesales.com/listings/florida/", page, "x", None) is None


def test_ldi_parse_cards():
    cards = ap.parse_ldi((FX / "ldi_results.html").read_text())
    assert len(cards) == 3 and cards[0]["href"].startswith("business-summary.php?id=")
    assert cards[0]["price"].startswith("$") and cards[0]["title"] and cards[0]["county_state"]


def test_feed_table_picture_anchor_does_not_blank_the_title():
    html = ("<table class='listing-table'><thead><tr><th>Picture</th><th>Status</th><th>Title</th>"
            "<th>Price</th></tr></thead><tbody><tr class='element_row1'>"
            "<td><a href='/listings/a-b'><img src='x'></a></td><td>Active</td>"
            "<td><a href='/listings/a-b?x=1'>A Business</a></td><td>$5</td></tr></tbody></table>")
    rows, has_status, _n = rd.parse_feed_table(html)
    assert rows[0]["title"] == "A Business" and has_status
