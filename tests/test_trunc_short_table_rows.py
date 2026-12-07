"""Short multi-column table rows are listings (loyaltybusinessbrokers.com's
DealRelations feed): 'Active | Sew Bridal | | |' is 17 chars of text, under
the 20-char floor, and 3 of its 38 rows were dropped every crawl."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402
import dealledger_scraper_v6 as v  # noqa: E402

FIX = Path(__file__).parent / "fixtures" / "trunc_dealrelations_short_rows.html"
BASE = "https://theloyaltybusinessbrokers.dealrelations.com/listing_feeds/3039?page=3"


def _cards():
    soup = BeautifulSoup(FIX.read_text(), "html.parser")
    return soup.select('tr[class*="element_row"]')


def test_short_dealrelations_rows_are_emitted():
    rows = _cards()
    assert len(rows) == 8
    got = [v.ListingExtractor.from_card(r, BASE, "x") for r in rows]
    assert all(g is not None for g in got)


def test_short_text_without_link_or_non_table_still_rejected():
    soup = BeautifulSoup("<div><a href='/x'>Sew Bridal</a></div>", "html.parser")
    assert v.ListingExtractor.from_card(soup.div, BASE, "x") is None
    soup = BeautifulSoup("<table><tr><td>A</td><td>Home</td><td></td></tr></table>",
                         "html.parser")
    assert v.ListingExtractor.from_card(soup.tr, BASE, "x") is None
