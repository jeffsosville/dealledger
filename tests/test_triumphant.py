"""triumphanttransitionpartners.com JSON feed (scrapers/triumphant_scraper.py).
Fixture tests/fixtures/triumphant_feed.json: 6 Active + 2 'Not specified' items from the live feed, 11 Dec 2026."""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import triumphant_scraper as T  # noqa: E402

FEED = json.load(open(os.path.join(os.path.dirname(__file__), "fixtures", "triumphant_feed.json")))


def test_only_active_emitted_and_count():
    rows = T.TriumphantScraper().build(FEED)
    assert len(rows) == 6
    assert T.TriumphantScraper.last_displayed["count"] == 6
    assert T.TriumphantScraper.last_stats["Not specified"] == 2
    for r in rows:
        assert r["listing_url"].startswith("https://triumphanttransitionpartners.com/listing/")
        assert r["status"] == "active" and not r.get("price")


def test_single_state_mapped():
    it = dict(FEED["listings"][0], states=["Texas"])
    assert T.to_row(it)["state"] == "TX"
    assert T.to_row(dict(it, states=["Texas", "Ohio"]))["state"] is None
