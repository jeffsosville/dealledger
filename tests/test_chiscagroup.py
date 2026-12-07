"""chiscagroup.com index cards (2026-12-06): the title anchor is the card's URL
(never the /category/businesses-for-sale/ chip that precedes it), the price is the
"$X" in the title, SOLD / Sold / sold / OFF Market labels are read and stripped from
the stored title, and Investments / buyer-wanted / property-only cards are skipped.
Fixture: 18 real cards trimmed from the 6 Dec 2026 page."""
import hashlib
import sys
from pathlib import Path

from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from dealledger_scraper_v6 import (  # noqa: E402
    ListingExtractor, card_selector_override, listing_id_key, strip_status_label_from_title)

BASE = "https://www.chiscagroup.com/businesses-for-sale/"
NAME = "chiscagroup.com"
FIX = Path(__file__).parent / "fixtures" / "chiscagroup_index.html"


def _rows():
    soup = BeautifulSoup(FIX.read_text(), "html.parser")
    out = []
    for e in soup.select(card_selector_override("chiscagroup.com")):
        out.append((e.select_one("a.post-title").get_text(strip=True),
                    ListingExtractor.from_card(e, BASE, NAME)))
    return out


def _by_slug():
    return {r["url"].rstrip("/").rsplit("/", 1)[1]: r for _, r in _rows() if r}


def test_never_emits_category_url_and_ids_are_url_ids():
    rows = [r for _, r in _rows() if r]
    assert rows and all("/category/" not in r["url"] for r in rows)
    assert len({r["url"] for r in rows}) == len(rows)
    for r in rows:
        assert r["id"] == hashlib.sha256(listing_id_key(r["url"]).encode()).hexdigest()[:16]


def test_skips_investments_buyer_ads_and_property_only():
    kept = {t for t, r in _rows() if r}
    skipped = {t for t, r in _rows() if not r}
    assert any(t.startswith("Fast Growing Unique Federal") for t in skipped)   # Investments
    assert any(t.startswith("Looking to buy") for t in skipped)
    assert any("Commercial Property for sale" in t for t in skipped)           # Kenner
    assert len(skipped) == 3 and len(kept) == 15      # 18 fixture cards - cards 22, 46, 50


def test_price_is_the_title_price_of_the_same_card():
    s = _by_slug()
    assert s["high-revenue-medspa-for-sale-350000"]["asking_price"] == 350000.0
    assert s["smoothie-shop-for-sale-baton-rouge-top-location"]["asking_price"] == 250000.0
    assert s["prestigious-commercial-construction-business-for-sale-4615400"]["asking_price"] == 4615400.0
    # URL slug says 150000, title says $95,000: the title is the broker's price
    assert s["well-loved-restaurant-for-sale-st-tammany-parish-150000"]["asking_price"] == 95000.0
    assert s["coffee-shop-for-sale-395000-strong-projected-growth"]["asking_price"] == 395000.0


def test_off_market_without_price_has_no_price():
    r = _by_slug()["successful-long-standing-flower-shop-for-sale"]
    assert r["asking_price"] is None


def test_sold_labels_any_case_and_stripped_from_title():
    s = _by_slug()
    for slug, label in [("gorgeous-boutique-for-sale-baton-rouge", "SOLD"),
                        ("high-profit-established-seo-business-for-sale", "Sold"),
                        ("boat-dealer-and-repair-shop-for-sale-incredible-price", "sold"),
                        ("adorable-boutique-for-sale-great-location-st-tammany-parish", "SOLD"),
                        ("coffee-shop-for-sale-amazing-deal-150000", "SOLD")]:
        r = s[slug]
        assert r["status"] == "sold" and r["broker_status_text"] == label, slug
        assert not r["title"].lower().startswith("sold") and not r["title"].endswith("SOLD"), r["title"]
    assert s["coffee-shop-for-sale-amazing-deal-150000"]["title"].endswith("$150,000")


def test_off_market_follows_the_existing_rule():
    r = _by_slug()["mobile-al-coffee-shop-for-sale-great-location-169000"]
    assert r["status"] == "inactive" and r["broker_status_text"] == "OFF Market"
    assert r["title"].startswith("Mobile, Al Coffee Shop") and r["asking_price"] == 169000.0
    # slug says sold-, title says OFF Market: the title label is the broker's word
    r = _by_slug()["sold-celebrity-themed-restaurant-for-sale-99000"]
    assert r["status"] == "inactive" and r["asking_price"] == 99000.0


def test_unlabelled_cards_are_active_with_no_label():
    for slug in ("high-revenue-medspa-for-sale-350000", "smoothie-shop-for-sale-baton-rouge-top-location"):
        r = _by_slug()[slug]
        assert r["status"] == "active" and not r.get("broker_status_text")


def test_strip_helper_edges_only():
    assert strip_status_label_from_title("SOLD:Well-Known Boutique for Sale: $80,000.", "SOLD") \
        == "Well-Known Boutique for Sale: $80,000."
    assert strip_status_label_from_title("SOLD", "SOLD") == "SOLD"
    assert strip_status_label_from_title("A Business Sold Inc: $5,000", "SOLD") == "A Business Sold Inc: $5,000"
