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


def _fake_make(base_url, broker_name, title, detail_url=None, asking_price=None, cash_flow=None,
               revenue=None, city=None, state=None, description=None):
    return {"title": title, "url": detail_url or base_url, "asking_price": asking_price, "cash_flow": cash_flow,
            "revenue": revenue, "city": city, "state": state, "description": description}


class _LdiFetcher:
    """Serves the real Dec 7 pages: FL/GA/MO fixtures, the search form; other locids empty."""
    def __init__(self, fail=()):
        self.fail, self.asked = set(fail), []

    def fetch(self, url, use_proxy=False):
        self.asked.append(url)
        if "business-for-sale.php" in url:
            return (FX / "ldi_search_form.html").read_text(), "x"
        locid = url.split("locid=")[1].split("&")[0]
        if locid in self.fail:
            raise RuntimeError("boom")
        name = {"1": "ldi_fl.html", "139": "ldi_ga.html"}.get(locid, "ldi_mo_empty.html")
        return (FX / name).read_text(), "x"


FL_URL = "https://landscapedepotinvestments.com/search/business-search-results-desktop.php?locid=1&order_by=price&order=desc&cat=all"


def test_ldi_locations_come_from_the_selector():
    locs = ap.ldi_locations((FX / "ldi_search_form.html").read_text())
    assert [l for l, _ in locs] == ["1", "139", "156", "137", "126", "165", "160", "123"]


def test_ldi_reads_every_state_and_maps_fields(monkeypatch):
    monkeypatch.setitem(w3._H, "make", _fake_make)
    f = _LdiFetcher()
    rows = ap.handler_ldi(FL_URL, (FX / "ldi_fl.html").read_text(), "x", f)
    assert len(rows) == 14 and len({r["url"] for r in rows}) == 14      # FL 12 + GA 2 (SC fixture not served)
    ga = [r for r in rows if r["state"] == "GA"]
    assert len(ga) == 2
    r = next(r for r in rows if r["url"].endswith("id=1307"))
    assert r["asking_price"] == 1400000 and r["cash_flow"] == 371090 and r["revenue"] == 1565781
    assert "Category: Landscape Maintenance" in r["description"] and "FF&E: $345,355" in r["description"]
    assert r["title"].startswith("15-Yr-Old") and r["source_listing_id"] == "1307"
    assert _w3_displayed() == 14


def _w3_displayed():
    return w3.DISPLAYED["landscapedepotinvestments.com"]["count"]


def test_ldi_failed_state_page_emits_nothing():
    f = _LdiFetcher(fail=("139",))
    assert ap.handler_ldi(FL_URL, (FX / "ldi_fl.html").read_text(), "x", f) is None


def test_ldi_dedupes_a_business_shown_in_two_states(monkeypatch):
    monkeypatch.setitem(w3._H, "make", _fake_make)
    class Dup(_LdiFetcher):
        def fetch(self, url, use_proxy=False):
            if "locid=139" in url:
                return (FX / "ldi_fl.html").read_text(), "x"
            return super().fetch(url, use_proxy)
    rows = ap.handler_ldi(FL_URL, (FX / "ldi_fl.html").read_text(), "x", Dup())
    assert len(rows) == 12
