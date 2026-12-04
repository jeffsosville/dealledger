"""mrrouteinc.com route table (2026-12-03): figures from their own cells, bare "79,000"
prices count, titles from the row link. Fixture: the broker's /routes-for-sale/ page
saved 2026-12-03 (20 routes)."""
import sys
from pathlib import Path

from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from dealledger_scraper_v6 import (  # noqa: E402
    ListingExtractor, card_fields_from_layout, card_selector_override)

BASE = "https://www.mrrouteinc.com/routes-for-sale/"
FIX = Path(__file__).resolve().parent / "fixtures" / "mrrouteinc_routes_for_sale.html"


def _rows():
    soup = BeautifulSoup(FIX.read_text(encoding="utf-8"), "html.parser")
    sel = card_selector_override("www.mrrouteinc.com")
    return [r for r in (ListingExtractor.from_card(e, BASE, "www.mrrouteinc.com")
                        for e in soup.select(sel)) if r]


def _by_slug():
    return {r["url"].rstrip("/").rsplit("/", 1)[-1]: r for r in _rows()}


def test_twenty_routes_each_with_its_own_link():
    rows = _rows()
    assert len(rows) == 20
    assert len({r["url"] for r in rows}) == 20


def test_prices_from_total_price_cell():
    by = _by_slug()
    assert by["mission-foods-route-21"]["asking_price"] == 79000      # was $1,300 (weekly net)
    assert by["3-day-week-vending-route"]["asking_price"] == 105000   # was unpriced
    assert by["unique-milk-and-grocery-route"]["asking_price"] == 225000
    assert by["snapple-beverage-route"]["asking_price"] == 350000
    assert by["flowers-bread-and-daves-killer-bread"]["asking_price"] == 249000


def test_titles_from_row_link():
    by = _by_slug()
    assert by["mission-foods"]["title"] == "Mission Foods"


def test_bare_numbers_only_when_opted_in_and_whole_cell():
    el = BeautifulSoup("<tr><td>79,000</td><td>Nets 2,000 a week</td></tr>", "html.parser")
    f = {"a": "td:nth-of-type(1)", "b": "td:nth-of-type(2)"}
    assert card_fields_from_layout(el, f) == {"a": None, "b": None}
    assert card_fields_from_layout(el, f, bare_numbers=True) == {"a": 79000.0, "b": None}


def test_detail_banner_does_not_replace_row_title():
    row = _by_slug()["mission-foods"]
    html = "<html><body><h1>Routes For Sale</h1><h2>Mission Foods</h2><p>Price: 150,000</p></body></html>"
    out = ListingExtractor.enrich_from_detail(dict(row), html)
    assert out["title"] == "Mission Foods"
