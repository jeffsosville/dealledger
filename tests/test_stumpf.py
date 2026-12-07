"""stumpfandcompany.com (2026-12-06): mixed CRE / business firm. Only cards whose
own type chip (span.listing-property-type) says "Businesses" are emitted; lease,
Commercial-for-sale and Land cards are skipped. broker_domain is the registry
key whichever host the page was read on. Fixture: 6 real cards (lease, 1 office
for sale, 1 land lot, 3 businesses) trimmed from the 6 Dec 2026 page."""
import sys
from pathlib import Path

from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from dealledger_scraper_v6 import (  # noqa: E402
    ListingExtractor, broker_domain_of, card_layout, card_selector_override)

NAME = "stumpf and company"
FIX = Path(__file__).parent / "fixtures" / "stumpf_index.html"


def _rows(base):
    soup = BeautifulSoup(FIX.read_text(), "html.parser")
    return [ListingExtractor.from_card(e, base, NAME)
            for e in soup.select(card_selector_override("stumpfandcompany.com"))]


def test_only_business_cards_emitted():
    rows = _rows("https://stumpfandcompany.com/listings")
    assert len(rows) == 6
    kept = [r for r in rows if r]
    assert [r["title"] for r in kept] == [
        "FOR SALE – Dryer Vent Cleaning Business",
        "FOR SALE – Clovis Sub Sandwich Franchise",
        "PRICE REDUCED! Boba Tea Lounge in NE Fresno"]
    assert all(r["status"] == "active" for r in kept)


def test_broker_domain_and_ids_host_independent():
    bare = [r for r in _rows("https://stumpfandcompany.com/listings") if r]
    www = [r for r in _rows("https://www.stumpfandcompany.com/listings/page/2/") if r]
    assert {r["broker_domain"] for r in bare + www} == {"stumpfandcompany.com"}
    assert [r["id"] for r in bare] == [r["id"] for r in www]


def test_broker_domain_of_is_gated():
    assert broker_domain_of("https://www.stumpfandcompany.com/x") == "stumpfandcompany.com"
    assert broker_domain_of("https://www.example.com/x") == "www.example.com"
    assert broker_domain_of("https://example.com/x") == "example.com"


def test_count_from_cards_flag():
    assert card_layout("www.stumpfandcompany.com")["count_from_cards"] is True
