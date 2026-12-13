"""J7 2026-12-11: Sanborn & Company cards (Price / Reference Number / Property Type / Status)."""
import os, sys
HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
import sanborn_scraper as S


def pages():
    return [open(os.path.join(HERE, "fixtures", f"sanborn_page{p}_20261211.html")).read() for p in (1, 2, 3)]


REFS = ["10140", "20154", "20148", "20157", "20156", "20153", "20152", "20149", "20140"]


def details():
    import re
    d = {}
    for ref in REFS:
        html = open(os.path.join(HERE, "fixtures", f"sanborn_detail_{ref}_20261212.html")).read()
        d[ref] = html
    # map card URL -> detail html via the index cards
    out = {}
    for pg in pages():
        for c in S.parse_page(pg):
            if c["ref"] in d:
                out[c["url"]] = d[c["ref"]]
    return out


def test_count_scope_and_prices():
    rows = S.SanbornScraper().scrape("sanborn", pages=pages(), details=details())
    active = {r["financials_text"].split(" · ")[0].split(": ")[1]: r for r in rows if r["status"] == "active"}
    assert sorted(active) == ["10140", "20140", "20148", "20153"]             # operating businesses only (Jeff Dec 12: no spaces)
    assert S.SanbornScraper.last_displayed["count"] == 4
    price = {k: r["price"] for k, r in active.items()}
    assert price["10140"] == 295000 and price["20148"] == 249000
    assert price["20140"] == 80000 and price["20153"] == 149000                                    # priced "For Lease" business is IN
    out = {o[0] for o in S.SanbornScraper.last_stats["out_of_scope"]}
    assert out == {"20155", "20151", "20154", "20156", "20152", "20149"}   # lease-only; RE; restaurant spaces
    assert {f[0] for f in S.SanbornScraper.last_stats["flagged"]} == {"20157"}
    assert S.SanbornScraper.last_stats["pages_read"] == 3             # page 3 has no Active card -> stop


def test_missing_detail_is_flagged_not_indexed():
    rows = S.SanbornScraper().scrape("sanborn", pages=pages(), details={})
    assert not [r for r in rows if r["status"] == "active"]
    assert len(S.SanbornScraper.last_stats["flagged"]) == 9


def test_classify_detail_phrases():
    assert S.classify_detail("Financials Annual Gross Sales: $1,549,000")["kind"] == "active"
    assert S.classify_detail("The space is ready for your concept, saving a costly build-out.")["kind"] == "out"
    assert S.classify_detail("This popular restaurant fits any concept.")["kind"] == "flag"


def test_sold_cards_carry_label_and_no_price():
    rows = S.SanbornScraper().scrape("sanborn", pages=pages(), details={})
    sold = [r for r in rows if r["status"] == "sold"]
    assert sold and all(r["price"] is None and r["broker_status_text"] == "Sold/Leased" for r in sold)
    assert not any(r["title"].upper().startswith(("SOLD", "LEASED")) for r in sold)
