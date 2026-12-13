"""J7 2026-12-11: Sanborn & Company cards (Price / Reference Number / Property Type / Status)."""
import os, sys
HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
import sanborn_scraper as S


def pages():
    return [open(os.path.join(HERE, "fixtures", f"sanborn_page{p}_20261211.html")).read() for p in (1, 2, 3)]


def test_count_scope_and_prices():
    rows = S.SanbornScraper().scrape("sanborn", pages=pages())
    active = {r["financials_text"].split(" · ")[0].split(": ")[1]: r for r in rows if r["status"] == "active"}
    assert sorted(active) == sorted(["10140", "20154", "20148", "20157", "20156", "20153", "20152", "20149", "20140"])
    assert S.SanbornScraper.last_displayed["count"] == 9
    price = {k: r["price"] for k, r in active.items()}
    assert price["10140"] == 295000 and price["20148"] == 249000 and price["20157"] == 195000
    assert price["20156"] == 79000 and price["20153"] == 149000 and price["20149"] == 125000
    assert price["20152"] == 95000 and price["20140"] == 80000      # priced "For Lease" businesses are IN
    out = {o[0] for o in S.SanbornScraper.last_stats["out_of_scope"]}
    assert out == {"20155", "20151"}                                  # lease-only space; real estate for sale
    assert S.SanbornScraper.last_stats["pages_read"] == 3             # page 3 has no Active card -> stop


def test_sold_cards_carry_label_and_no_price():
    rows = S.SanbornScraper().scrape("sanborn", pages=pages())
    sold = [r for r in rows if r["status"] == "sold"]
    assert sold and all(r["price"] is None and r["broker_status_text"] == "Sold/Leased" for r in sold)
    assert not any(r["title"].upper().startswith(("SOLD", "LEASED")) for r in sold)
