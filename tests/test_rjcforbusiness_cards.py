"""rjcforbusiness.com (2026-12-09): mixed firm; the heading "17 Opportunities in
Oregon" counts businesses + commercial property + spaces for lease. Only cards
with a Business chip and no For lease chip are businesses for sale (13)."""
import re
import sys
from pathlib import Path

from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scrapers"))
import dealledger_scraper_v6 as v6  # noqa: E402
from displayed_count import DisplayedCountTracker  # noqa: E402

HTML = (ROOT / "tests/fixtures/rjcforbusiness_listings_20261209.html").read_text()
LAY = v6.card_layout("www.rjcforbusiness.com")


def _cards():
    return BeautifulSoup(HTML, "html.parser").select(LAY["card"])


def _kept():
    sel, rx = LAY["skip"]
    out = []
    for c in _cards():
        el = c.select_one(sel)
        if not (el and re.fullmatch(rx, el.get_text(" ", strip=True), re.I)):
            out.append(c.select_one(LAY["title"]).get_text(" ", strip=True))
    return out


def test_skip_keeps_the_13_business_cards():
    assert len(_cards()) == 17
    kept = _kept()
    assert len(kept) == 13
    for gone in ("306 W Lawrence", "926 E Main", "Riverside Inn", "Restaurant for Lease"):
        assert not any(gone in t for t in kept), gone
    # business + real estate for sale stays
    assert any(t.startswith("Outdoor Power Equipment Dealership") for t in kept)


def test_location_element_not_title_tail():
    c = next(c for c in _cards() if "Pastry Shop" in c.get_text())
    loc = v6.LocationExtractor.extract(c.select_one(LAY["location"]).get_text(" ", strip=True))
    assert loc and loc["city"] == "Eugene" and loc["state"] == "OR"


def test_under_contract_chip():
    c = next(c for c in _cards() if "Iconic Mac" in c.get_text())
    assert c.select_one(LAY["status"]).get_text(strip=True) == "Under contract"


def test_card_count_beats_weak_heading_total_only_when_opted_in():
    t = DisplayedCountTracker()
    t.cards_over_weak_stated = True
    t.add_page(HTML, active=13)
    r = t.result(seen=13)
    assert r["count"] == 13 and r["source"] == "counted"
    assert "17" in r["note"]
    t2 = DisplayedCountTracker()           # not opted in: the heading still wins
    t2.add_page(HTML, active=13)
    assert t2.result(seen=13)["count"] == 17


def test_strong_stated_count_is_not_overridden():
    page = "<html><body><p>Showing 1-12 of 85 listings</p></body></html>"
    t = DisplayedCountTracker()
    t.cards_over_weak_stated = True
    t.add_page(page, active=12)
    assert t.result(seen=12)["count"] == 85
