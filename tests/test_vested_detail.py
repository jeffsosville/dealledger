"""Vested detail-page revenue (VestedScraper.parse_detail_main / selection).

Fixture: https://www.vestedbb.com/...-listing-id-37882 saved 2026-11-27. Main
block: Asking $820,000, Gross Revenues $715,000, Cash Flow $300,000. The rest
of the page lists related listings with their own Asking/Cash Flow values.
"""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
from specialized_scrapers import VestedScraper  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures", "vested_detail_37882.html")


def test_main_block_only():
    d = VestedScraper.parse_detail_main(open(FIX, encoding="utf-8").read())
    assert d == {"asking": 820000, "revenue": 715000, "cash_flow": 300000}
    # related listings on the page show e.g. $1,495,000 / $510,000: never used
    assert d["asking"] != 1495000 and d["cash_flow"] != 510000


def test_no_main_block():
    assert VestedScraper.parse_detail_main("<html><li>Asking Price $5</li></html>") == \
        {"asking": None, "revenue": None, "cash_flow": None}


def _mk(ids):
    return [{"listing_url": f"https://www.vestedbb.com/x-listing-id-{i}"} for i in ids]


def _scraper():
    return VestedScraper.__new__(VestedScraper)   # no network session


def test_selection_rules():
    s = _scraper()
    ls = _mk(range(100, 200))
    known = {str(i) for i in range(100, 190)}
    day = date(2026, 1, 10)   # yday 10 -> slot 10
    t = s.select_detail_targets(ls, known, set(), True, today=day, env={})
    ids = [int(s.listing_id(l["listing_url"])) for l in t]
    assert ids[:10] == list(range(190, 200))                 # all new first
    assert all(i % 28 == 10 for i in ids[10:]) and len(ids) - 10 <= 50
    # backfill: only known ids lacking revenue
    t = s.select_detail_targets(ls, known, {"100"}, True, backfill=True, env={})
    assert len(t) == 89 and "100" not in {s.listing_id(l["listing_url"]) for l in t}


def test_no_db_degrades():
    s = _scraper()
    t = s.select_detail_targets(_mk(range(100, 200)), set(), set(), False,
                                env={"VESTED_DETAIL_LIMIT": "3"})
    assert len(t) == 3
