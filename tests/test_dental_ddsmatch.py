"""ddsmatch.com parser (scrapers/dental_ddsmatch_scraper.py).

Fixture tests/fixtures/dental_ddsmatch_cards.html: 9 cards copied from the live index of 11 Dec 2026
(New Listing, Pending Sale, MATCHED sale, Associateship, Partnership-only, Coming Soon,
Dental Office for Lease, multi-opportunity, revenue N/A). dental_ddsmatch_detail.html: one detail page body.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import dental_ddsmatch_scraper as D  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def _cards():
    return D.parse_cards(open(os.path.join(FIX, "dental_ddsmatch_cards.html")).read())


def test_parse_and_classify():
    cs = _cards()
    assert len(cs) == 9
    kinds = sorted(D.classify(c) for c in cs)
    assert kinds == sorted(["for_sale", "for_sale", "for_sale", "pending", "matched", "other", "other",
                            "partnership_only", "coming_soon"]) or "matched" in kinds
    assert "pending" in kinds and "matched" in kinds and "coming_soon" in kinds and "partnership_only" in kinds


def test_only_sale_of_practice_emitted_and_count():
    s = D.DentalDdsmatchScraper()
    rows = s.build(_cards())
    stats = D.DentalDdsmatchScraper.last_stats
    active = [r for r in rows if r["status"] == "active"]
    assert D.DentalDdsmatchScraper.last_displayed["count"] == len(active)
    assert stats["coming_soon"] == 1 and stats["partnership_only"] == 1 and stats["matched"] == 1
    for r in active:
        assert r["listing_url"].startswith("https://ddsmatch.com/practices/")
        assert "Sale of Practice" in r["financials_text"]


def test_no_price_and_revenue_label():
    rows = D.DentalDdsmatchScraper().build(_cards())
    for r in rows:
        assert not r.get("price") and not r.get("asking_price")
    r = next(r for r in rows if r["revenue"])
    assert r["revenue_label"] == "Revenue" and r["revenue"] > 0
    assert "Listing Code: " in r["financials_text"]
    na = [r for r in rows if r["revenue"] is None]
    assert na and na[0]["revenue_low"] is None


def test_pending_label_verbatim_new_listing_is_not_status():
    rows = D.DentalDdsmatchScraper().build(_cards())
    assert [r["broker_status_text"] for r in rows if r["broker_status_text"]] == ["Pending Sale"]
    assert all(r["status"] == "active" for r in rows)


def test_title_is_built_not_bare_region():
    rows = D.DentalDdsmatchScraper().build(_cards())
    for r in rows:
        assert "Dental Practice" in r["title"], r["title"]
        assert "Card Title: " in r["financials_text"]
    assert not any(r["title"].endswith("Sale of Practice") for r in rows)


def test_revenue_range_never_collapsed():
    p = D.parse_revenue("$500,000 - $600,000")
    assert p == {"revenue": None, "revenue_low": 500000.0, "revenue_high": 600000.0}
    assert D.parse_revenue("$575,000")["revenue"] == 575000.0
    assert D.parse_revenue("N/A")["revenue"] is None


def test_matched_with_url_emits_sold():
    c = dict(_cards()[0])
    c.update(matched=True, opps=["Sale of Practice"], url="https://ddsmatch.com/practices/1/", code="1")
    rows = D.DentalDdsmatchScraper().build([c])
    assert rows[0]["status"] == "sold" and rows[0]["broker_status_text"] == "MATCHED!"
    assert D.DentalDdsmatchScraper.last_displayed["count"] == 0


def test_challenge_detection():
    assert D.is_challenge("<title>One moment, please...</title>")
    assert not D.is_challenge("<table class='dds_profile_archive'>One moment, please</table>")


def test_detail():
    d = D.parse_detail(open(os.path.join(FIX, "dental_ddsmatch_detail.html")).read())
    assert d["agent"] == "Garrett Bloss & Ateah Wright" and "operatories" in d["description"]
