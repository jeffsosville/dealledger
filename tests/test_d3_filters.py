"""D3 (2026-11-28): an operating business sold with its real estate must pass
is_listing_junk (metric words in the title) and looks_residential (bed count).
Every relaxation is paired with the cases the rule exists for (principle 8)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import pytest  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402
import junk_filter as jf  # noqa: E402

MUST_PASS = [
    "Business For Sale | Specialty Retail Pharmacy Avg 3 Yr Gross Sales $30",   # crebbgroup.com
    "26 Bed | Behavioral Health ALF | Business + Real Estate",                  # crebbgroup.com
    "Gas Station and Mini Mart with Real Estate",
    "Assisted Living Facility with Real Estate",
    "Motel + Real Estate",
    "$2.5 Million Gross Revenue Liquor Store In Upper Manhattan",
    "Grocery Store/Property - Gross Sales $2.6M",
]


@pytest.mark.parametrize("title", MUST_PASS)
def test_operating_business_with_real_estate_passes_both_gates(title):
    assert jf.is_listing_junk(title, "https://x.example/listing/abc") is False
    assert v6.looks_residential(title, title) is False
    if "Pharmacy" not in title:      # bed count in the body must not sink a named business
        assert v6.looks_residential(title, title + " 26 Bed facility, 4 bedrooms") is False


@pytest.mark.parametrize("title", [
    "Gross Sales",
    "Gross Revenue: $1,200,000",
    "Gross Sales $30M",
    "Annual Gross Revenue $2.1M Net Operating Income $400K",
    "Avg 3 Yr Gross Sales $30M",
    "Net Operating Income",
    "Business For Sale | Gross Sales $30M",
    "Price is $275,000\nCash Flow is N/A\nInventory: $60,000\nGross Revenue: N/A",
    "$450,000 Gross Sales",
    "Asking Price: $1,250,000",
    "Price: $450,000",
])
def test_metric_fragments_still_junk(title):
    assert jf.is_listing_junk(title) is True


@pytest.mark.parametrize("title,body", [
    ("Charming 3 Bedroom home", "Charming 3 Bedroom home 2 full baths"),
    ("Lovely 4 bed fixer rehab home", "Lovely 4 bed fixer rehab home 2 baths"),
    ("Colonial on quiet street", "Colonial on quiet street 4 bedrooms"),
    ("Lovely cottage near the Assisted Living", "Lovely cottage near the Assisted Living, 3 bedrooms"),
    ("Spacious 5 bed house with pool", "5 bedrooms 3 full baths"),
    ("Boston, MA - 123 Main Street", "26 Bed Assisted Living"),
    ("Assisted Living Facility", "Listing MLS # 1234567"),
])
def test_residential_still_rejected(title, body):
    assert v6.looks_residential(title, body) is True
