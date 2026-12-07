"""apd-c (2026-12-06): DealRelations /listing_feeds table reader (rv_dealrelations).
Fixtures are trimmed live feed pages: dr_feed_status.html = brgbrokers feed 1048
(Status|Title|Price|Revenue|Profits, 6 Active + 3 New + 5 Sold), dr_feed_nostatus.html
= vinilramchandran feed 625 (no Status column)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
import rv_dealrelations as rd  # noqa: E402

FX = Path(__file__).parent / "fixtures"


def test_parse_status_table():
    rows, has_status, has_next = rd.parse_feed_table((FX / "dr_feed_status.html").read_text())
    assert has_status and len(rows) == 14
    assert sum(r["status"] == "Sold" for r in rows) == 5
    assert rows[0]["href"].startswith("/listings/") and rows[0]["price"].startswith("$")


def test_nostatus_table_is_flagged():
    rows, has_status, _n = rd.parse_feed_table((FX / "dr_feed_nostatus.html").read_text())
    assert rows and not has_status


def test_walk_stops_without_pager_and_follows_pager():
    page = (FX / "dr_feed_status.html").read_text()
    calls = []

    def get(u):
        calls.append(u)
        return 200, page
    rows, info = rd.walk_feed_table("https://x.dealrelations.com/listing_feeds/1", get=get, sleep=0)
    # fixture has a next link: page 2 returns the same rows -> stops "added no new rows"
    assert len(rows) == 14 and calls[1].endswith("?page=2") and info["pages_seen"] == 2


def test_walk_marks_blocked_page_incomplete():
    page = (FX / "dr_feed_status.html").read_text()
    get = lambda u: (200, page) if "page=" not in u else (403, "x")  # noqa: E731
    rows, info = rd.walk_feed_table("https://x.dealrelations.com/listing_feeds/1", get=get, sleep=0)
    assert not info["complete"] and "HTTP 403" in info["stop"]


def test_handler_is_domain_gated_and_refuses_status_less_feed(monkeypatch):
    assert rd.handler_dr_feed_table("https://someone.dealrelations.com", "", "x", None) is None
    monkeypatch.setitem(rd.FEED_TABLE_SOURCES, "vinil.dealrelations.com", "625")
    monkeypatch.setattr(rd, "_plain_get", lambda u: (200, (FX / "dr_feed_nostatus.html").read_text()))
    monkeypatch.setattr(rd.time, "sleep", lambda s: None)
    assert rd.handler_dr_feed_table("https://vinil.dealrelations.com", "", "x", None) is None
