"""wcibroker.com (audit 2026-11-30): the asking price is the "Listed Price"
label, never the largest dollar figure on the card. Turnkey Jewelry Store:
Listed Price $165,000; the description quotes $176,823 annualized revenue,
which the largest-$ rule stored as the price and the detector read as a cut.
Run: python3 -m pytest tests/test_wcibroker_listed_price.py -q"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import dealledger_scraper_v6 as v6  # noqa: E402

CARD = ("Turnkey Jewelry Store Listed Price $165,000 Cash Flow $58,599 "
        "Established store with more than $78,000 in owner cash flow and about "
        "$176,823 in annualized revenue. Monthly Rent $2,100")


def test_wcibroker_is_labelled_price_domain():
    assert "wcibroker.com" in v6.LABELLED_PRICE_DOMAINS


def test_listed_price_wins_over_larger_revenue():
    assert v6.ListingExtractor.extract_price(CARD) == 176823.0      # the bug: largest $
    assert v6.labelled_asking_price(CARD) == 165000.0                # the fix


def test_other_wcibroker_shapes():
    assert v6.labelled_asking_price("Luxury Nail Salon Listed Price $1,950,000 Cash Flow $433,975") == 1950000.0
    assert v6.labelled_asking_price("Gold and Silver Dealer Listed Price: $1,250,000") == 1250000.0
    # no label at all: no guess (detail page fills it)
    assert v6.labelled_asking_price("Nail Salon Cash Flow $448,500 Rent $9,800") is None
