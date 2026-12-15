"""franchiseflippers.com: the ask is the figure before "Cashflow:", not the card's largest $.
Card texts are verbatim from stored rows (2026-12-15)."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scrapers"))
import pytest
from bs4 import BeautifulSoup
import dealledger_scraper_v6 as v6

CARDS = [
    ("Cash Flow Tops $200K + Nearly 500 Five-Star Reviews $199,999 Cashflow: $200,000 – $300,000", 199999),
    ("Seattle Bath Remodeling Franchise | $1.6M Revenue Run Rate $295,000 Cashflow: Upon Inquiry", 295000),
    ("Skip the $65K Startup: 5-Star Rated, Already Running $10,000 Cashflow: Upon Inquiry", 10000),
    ("$305K Cash Flow Staffing Biz | Built for a Hands-On Owner $399,000 Cashflow: $300,000 – $400,000", 399000),
    ("$30,000 – $35,000 Annual Recurring Revenue $45,000 Cashflow: $25,000 – $50,000", 45000),
    ("YogaSix $15,000 Cashflow: Less than $25,000", 15000),
    ("Bricks and Minifigs North Raleigh $360,000 Cashflow: $50,000 – $100,000", 360000),
]


@pytest.mark.parametrize("text,price", CARDS)
def test_anchor(text, price):
    assert v6.cashflow_anchored_price(text) == price


def test_no_anchor_is_none():
    assert v6.cashflow_anchored_price("Great studio $1.6M revenue") is None
    assert v6.cashflow_anchored_price("$5,500,00 Cashflow: Upon Inquiry") is None
    assert v6.cashflow_anchored_price("") is None


def test_detail_label():
    t = "Whitehall, Pennsylvania: $395,000 USD Inquire List Price: $395,000 USD Key Facts Cash Flow $300,000 - $400,000"
    assert v6.labelled_asking_price(t, skip_qualified=True) == 395000


def test_domain_is_opt_in():
    assert "franchiseflippers.com" in v6.LABELLED_PRICE_DOMAINS
    assert v6.CASHFLOW_ANCHOR_PRICE_DOMAINS == {"franchiseflippers.com"}
