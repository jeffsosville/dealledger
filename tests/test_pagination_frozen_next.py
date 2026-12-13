"""Frozen 'Next' link + windowed numbered pager (franchiseflippers.com, 2026-12-11)."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scrapers"))
from bs4 import BeautifulSoup
import dealledger_scraper_v6 as v6

BASE = "https://example-broker.com/for-sale/"
PAGER = ('<div class="pagination">' + "".join(
    f'<a href="{BASE}?_listing_pagination={n}">{n}</a>' for n in (1, 2, 3, 28, 29))
    + f'<a href="{BASE}?_listing_pagination=2">Next &raquo;</a></div>')


def test_infer_param_template_from_windowed_pager():
    soup = BeautifulSoup(f"<html><body>{PAGER}</body></html>", "html.parser")
    assert v6.PaginationHandler.infer_param_template(soup, BASE) == ("param", "_listing_pagination")


def test_infer_param_template_needs_pager_and_two_links():
    one = BeautifulSoup(f'<div class="pagination"><a href="{BASE}?p=2">2</a></div>', "html.parser")
    assert v6.PaginationHandler.infer_param_template(one, BASE) is None
    menu = BeautifulSoup(f'<nav><a href="{BASE}?p=2">2</a><a href="{BASE}?p=3">3</a></nav>', "html.parser")
    assert v6.PaginationHandler.infer_param_template(menu, BASE) is None
