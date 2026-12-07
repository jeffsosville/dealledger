"""A gate that discards a whole broker's cards must leave a counted failure
record (2026-12-06, principle 17), and a CHECK-rejected failure_type must not
cost the rest of the batch. No network, no DB."""
import os
import sys
from collections import Counter

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import dealledger_scraper_v6 as v6  # noqa: E402


def _scraper():
    s = object.__new__(v6.DealLedgerScraper)
    s.failures, s.failure_writer = [], None
    s.stats = {"failure_types": Counter()}
    return s


def test_discard_records_failure_and_prints_would_be(capsys):
    s = _scraper()
    s._record_gate_discard("B", "https://x.com/for-sale", "SITE_PAGE_GATE_REJECT",
                           "site-page gate dropped every card", 12, 0)
    f = s.failures[-1]
    assert f["type"] == "SITE_PAGE_GATE_REJECT" and "12 cards in, 0 kept" in f["error"]
    assert f["domain"] == "x.com"
    assert s.stats["failure_types"]["SITE_PAGE_GATE_REJECT"] == 1
    out = capsys.readouterr().out
    assert "would-be crawl_failures record" in out and "12 cards in" in out


def test_writer_record_maps_gate_failure():
    class C:
        rows = []
        def table(self, _): return self
        def insert(self, rows): self.rows += rows; return self
        def execute(self): return self
    w = object.__new__(v6.CrawlFailureWriter)
    w.client, w.source_ids, w.unresolved = C(), {"x.com": "sid"}, set()
    s = _scraper(); s._record_gate_discard("B", "https://x.com/a", "NOLINK_GATE_REJECT", "r", 3, 0)
    assert w.record(s.failures) == 1
    assert w.client.rows[0]["failure_type"] == "NOLINK_GATE_REJECT"
    assert w.client.rows[0]["broker_source_id"] == "sid"


def test_writer_falls_back_when_type_rejected():
    class C:
        rows = []
        def table(self, _): return self
        def insert(self, rows):
            self._r = rows; return self
        def execute(self):
            if self._r[0]["failure_type"] == "NOLINK_GATE_REJECT":
                raise RuntimeError("check constraint")
            self.rows += self._r; return self
    w = object.__new__(v6.CrawlFailureWriter)
    w.client, w.source_ids, w.unresolved = C(), {"x.com": "sid"}, set()
    s = _scraper(); s._record_gate_discard("B", "https://x.com/a", "NOLINK_GATE_REJECT", "r", 3, 0)
    s.failures.append({"url": "https://x.com/a", "error": "e", "type": "NO_PATTERN"})
    assert w.record(s.failures) == 2
    types = [r["failure_type"] for r in w.client.rows]
    assert "NO_PATTERN" in types and "VALIDATION_REJECT" in types
    assert any(r["message"].startswith("[NOLINK_GATE_REJECT]") for r in w.client.rows)
