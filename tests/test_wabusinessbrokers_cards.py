"""wabusinessbrokers.com (2026-12-07): article.lrow cards pinned in CARD_LAYOUT_DOMAINS so the
FAQ answers (div.qa__a) can never be learned as listings again. Must-pass: another domain keeps
its own detection."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
from bs4 import BeautifulSoup  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402

BASE = "https://wabusinessbrokers.com/businesses-for-sale/"
HTML = open(os.path.join(os.path.dirname(__file__), "fixtures", "wabusinessbrokers_index.html")).read()


def rows():
    soup = BeautifulSoup(HTML, "html.parser")
    sel = v6.card_selector_override("wabusinessbrokers.com")
    return [v6.ListingExtractor.from_card(c, BASE, "wabb") for c in soup.select(sel)]


def test_pinned_selector_is_cards_not_faq():
    assert v6.card_selector_override("wabusinessbrokers.com") == "article.lrow"
    assert v6.card_selector_override("www.wabusinessbrokers.com") == "article.lrow"


def test_two_distinct_cards_with_fields():
    r = rows()
    assert len(r) == 2 and len({x["url"] for x in r}) == 2
    a, b = r
    assert all(x["url"].startswith(BASE) and x["url"] != BASE for x in r)
    assert a["asking_price"] is None and a["broker_price_text"] == "Accepting offers"
    assert (a["revenue"], a["cash_flow"]) == (6600000.0, 100000.0)
    assert b["title"] == "Applied Behavior Analysis (ABA) therapy clinic"
    assert (b["asking_price"], b["revenue"], b["cash_flow"]) == (1475000.0, 1520000.0, 498000.0)


def test_other_domains_untouched():
    assert v6.card_selector_override("example.com") is None
