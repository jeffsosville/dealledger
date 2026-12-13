"""Q1-A bluegrassbusinessadvisors.com (sold cards active, count 96) and midwaybb.com (46 inline cards -> 1)."""
import sys
from pathlib import Path

from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scrapers"))
import dealledger_scraper_v6 as v6  # noqa: E402


def _cards(domain, fixture):
    lay = v6.card_layout(domain)
    soup = BeautifulSoup((ROOT / "tests/fixtures" / fixture).read_text(), "html.parser")
    base = f"https://{domain}/x"
    out = []
    for el in soup.select(lay["card"]):
        c = v6.ListingExtractor.from_card(el, base, "t")
        if c:
            out.append(c)
    return out


def test_bluegrass_status_from_badge():
    cards = _cards("bluegrassbusinessadvisors.com", "bluegrass_current_engagements_20261211.html")
    by_id = {c["id"]: c for c in cards}          # each deal is printed twice
    assert len(cards) == 94 and len(by_id) == 47
    assert sum(c["status"] == "active" for c in by_id.values()) == 5
    sold = [c for c in by_id.values() if c["status"] == "sold"]
    assert len(sold) == 42 and all(c["broker_status_text"] == "Sold" for c in sold)
    assert all(c["url"].startswith("https://bluegrassbusinessadvisors.com/businesses/") for c in cards)


def test_midwaybb_no_link_identity_and_scope():
    cards = _cards("midwaybb.com", "midwaybb_listings_20261211.html")
    # 46 blocks minus Amazon x3, e-commerce, software platform, the Investor/Buyer ad and the
    # Equity/Managing Partner solicitation (Jeff 2026-12-11)
    assert len(cards) == 39
    assert len({c["id"] for c in cards}) == 39
    v6.assign_synthetic_urls(cards, "https://midwaybb.com/listings")
    assert len({c["url"] for c in cards}) == 39
    assert all("#dl-" in c["url"] for c in cards)
    titles = " | ".join(c["title"] for c in cards)
    for gone in ("Amazon", "Ecommerce", "Video Messaging", "Investor/Buyer", "Equity/Managing Partner"):
        assert gone not in titles
    pharm = next(c for c in cards if c["title"].startswith("Established Independent Pharmacy"))
    assert pharm["asking_price"] == 800000
    assert all(c.get("revenue") is None for c in cards)   # Jeff 2026-12-11: SDE-as-revenue bug, revenue null


def test_labelled_price_forms():
    f = v6.labelled_asking_price
    assert f("Asking Price $2 Mil 2024") == 2_000_000
    assert f("Asking Price For The Business: $220,000") == 220_000
    assert f("Asking Price For Business and Real Estate : $1,400,000") == 1_400_000
    assert f("Asking Price: $250,000 or $125,000 for 50%") == 250_000
