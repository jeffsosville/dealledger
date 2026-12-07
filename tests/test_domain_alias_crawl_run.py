"""Domain-key mismatch between listings_direct rows and crawl_run (2026-12-06).

V6's iframe unwrap rebinds `url` to the feed, so rows for loyaltybusinessbrokers.com
are stamped theloyaltybusinessbrokers.dealrelations.com while the crawl_run row is
under loyaltybusinessbrokers.com. absence_candidates()/v_dom_direct join crawl_run
on the rows' domain. scrape_broker() must now write one closed 'ok' row per extra
row domain (same mechanism as specialized runs). No network, no DB.
"""
import os
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import crawl_run_log as crl  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402

CASES = [
    ("loyaltybusinessbrokers.com", "theloyaltybusinessbrokers.dealrelations.com", 36),
    ("list.roibusinessbrokers.com", "roibusinessbrokers.dealrelations.com", 27),
    ("atlanticbusinessbroker.com", "atlanticbizbrokers.dealrelations.com", 22),
]


def _rows(dom, n, sold=0):
    return [{"broker_domain": dom, "status": "sold" if i < sold else "active"} for i in range(n)]


@pytest.fixture
def harness(monkeypatch):
    calls = {"start": [], "finish": [], "alias": []}
    monkeypatch.setattr(v6, "start_run", lambda s, d: calls["start"].append((s, d)) or 5)
    calls["final"] = "ok"      # what finish_run reports it wrote
    monkeypatch.setattr(v6, "finish_run",
                        lambda rid, st, *a, **k: calls["finish"].append((rid, st)) or calls["final"])
    monkeypatch.setattr(v6, "record_domain_runs",
                        lambda src, reg, dc, status_counts=None, **k: calls["alias"].append(
                            (src, reg, dict(dc), dict(status_counts or {}), k))
                        or ({d: 1 for d in crl.domain_counts_excluding(dc, reg)}, []))
    fake = SimpleNamespace(supabase_writer=object(), failures=[], stats={}, _stop_reason=None,
                           _INCOMPLETE_STOPS=v6.DealLedgerScraper._INCOMPLETE_STOPS)
    fake._record_alias_domain_runs = lambda b, l, fs=None, dc=None: v6.DealLedgerScraper._record_alias_domain_runs(fake, b, l, fs, dc)
    return calls, fake


def _run(fake, broker, listings, monkeypatch):
    fake._scrape_broker_inner = lambda b: list(listings)
    return v6.DealLedgerScraper.scrape_broker(fake, broker)


@pytest.mark.parametrize("reg,feed,n", CASES)
def test_feed_host_rows_get_their_own_ok_row(harness, monkeypatch, reg, feed, n):
    calls, fake = harness
    _run(fake, {"domain": reg, "name": "x", "url": f"https://{reg}/l"}, _rows(feed, n, sold=2), monkeypatch)
    assert calls["start"] == [("v6", reg)] and calls["finish"][0][1] == "ok"
    (src, regd, dc, st, kw), = calls["alias"]
    assert kw["status"] == "ok" and kw["error"] is None
    assert src == "v6" and regd == reg
    assert crl.domain_counts_excluding(dc, reg) == {feed: n}
    assert st[feed] == (n - 2, 2)


def test_same_domain_and_www_variants_write_no_extra_row(harness, monkeypatch):
    calls, fake = harness
    L = _rows("www.mrroutesunstates.com", 5) + _rows("mrroutesunstates.com", 3)
    _run(fake, {"domain": "mrroutesunstates.com", "name": "x", "url": "u"}, L, monkeypatch)
    assert calls["alias"] == []


def test_no_extra_rows_on_failure_or_empty(harness, monkeypatch):
    calls, fake = harness
    _run(fake, {"domain": "a.com", "name": "x", "url": "u"}, [], monkeypatch)
    assert calls["alias"] == []


def test_test_gate_writes_nothing(harness, monkeypatch):
    calls, fake = harness
    fake.supabase_writer = None                      # --broker without --write
    _run(fake, {"domain": "a.com", "name": "x", "url": "u"}, _rows("b.dealrelations.com", 3), monkeypatch)
    assert calls["start"] == [] and calls["alias"] == []


def test_alias_failure_never_breaks_the_crawl(harness, monkeypatch, capsys):
    calls, fake = harness
    monkeypatch.setattr(v6, "record_domain_runs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    out = _run(fake, {"domain": "a.com", "name": "x", "url": "u"}, _rows("b.dealrelations.com", 3), monkeypatch)
    assert len(out) == 3 and "alias rows failed" in capsys.readouterr().out


def test_alias_row_posts_closed_ok_under_feed_domain(monkeypatch):
    posts = []
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", "k")

    class R:
        ok, status_code, text = True, 201, ""
        def __init__(s, b): s._b = b
        def json(s): return [{"id": 9, **s._b}]
    monkeypatch.setattr(crl.requests, "post", lambda u, headers=None, json=None, **k: posts.append(json) or R(json))
    monkeypatch.setattr(crl.requests, "get", lambda *a, **k: type("G", (), {"ok": True, "json": lambda s: []})())
    ids, failed = crl.record_domain_runs("v6", "loyaltybusinessbrokers.com",
                                         {"theloyaltybusinessbrokers.dealrelations.com": 36})
    assert failed == [] and posts[0]["broker_domain"] == "theloyaltybusinessbrokers.dealrelations.com"
    assert posts[0]["status"] == "ok" and posts[0]["source"] == "v6" and posts[0]["finished_at"]


# ── review fix: the alias row carries the main run's FINAL status ───────────
B = {"domain": "a.com", "name": "x", "url": "u"}


def test_main_partial_makes_alias_partial(harness, monkeypatch):
    calls, fake = harness
    calls["final"] = "partial"                       # displayed-count mismatch / truncation
    _run(fake, B, _rows("b.dealrelations.com", 5), monkeypatch)
    (_s, _r, _dc, _st, kw), = calls["alias"]
    assert kw["status"] == "partial" and "partial" in kw["error"]


def test_unconfirmed_main_close_is_not_ok(harness, monkeypatch):
    calls, fake = harness
    calls["final"] = None                            # PATCH refused / unknown
    _run(fake, B, _rows("b.dealrelations.com", 5), monkeypatch)
    assert calls["alias"][0][4]["status"] == "partial"


@pytest.mark.parametrize("stop", ["fetch_error p3: ConnectionError", "time_budget",
                                  "card_ceiling", "max_pages"])
def test_early_pagination_stop_makes_alias_partial(harness, monkeypatch, stop):
    calls, fake = harness
    fake._scrape_broker_inner = lambda b: (setattr(fake, "_stop_reason", stop)
                                           or _rows("b.dealrelations.com", 24))
    out = v6.DealLedgerScraper.scrape_broker(fake, B)
    assert len(out) == 24
    assert calls["finish"][0][1] == "ok"             # the main run alone would have said ok
    kw = calls["alias"][0][4]
    assert kw["status"] == "partial" and stop in kw["error"]


def test_clean_stop_stays_ok(harness, monkeypatch):
    calls, fake = harness
    fake._scrape_broker_inner = lambda b: (setattr(fake, "_stop_reason", "no_next p3")
                                           or _rows("b.dealrelations.com", 35))
    v6.DealLedgerScraper.scrape_broker(fake, B)
    assert calls["alias"][0][4]["status"] == "ok"


def test_displayed_count_carried_only_when_alias_holds_all_rows(harness, monkeypatch):
    calls, fake = harness
    monkeypatch.setattr(v6, "DisplayedCountTracker",
                        lambda: SimpleNamespace(result=lambda seen=None: {"count": 5, "source": "stated"},
                                                add_page=lambda *a, **k: None,
                                                compare_excludes_sold=lambda: True,
                                                note_stop=lambda *a, **k: None,
                                                guard_note=None, sold_total=0))
    _run(fake, B, _rows("b.dealrelations.com", 5), monkeypatch)
    assert calls["alias"][0][4]["displayed"]["count"] == 5
    calls["alias"].clear()
    _run(fake, B, _rows("b.dealrelations.com", 3) + _rows("c.dealrelations.com", 2), monkeypatch)
    assert calls["alias"][0][4]["displayed"] is None


def _post_harness(monkeypatch):
    posts = []
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", "k")

    class R:
        ok, status_code, text = True, 201, ""
        def __init__(s, b): s._b = b
        def json(s): return [{"id": 9, **s._b}]
    monkeypatch.setattr(crl.requests, "post", lambda u, headers=None, json=None, **k: posts.append(json) or R(json))
    monkeypatch.setattr(crl.requests, "get", lambda *a, **k: type("G", (), {"ok": True, "json": lambda s: []})())
    return posts


def test_forced_partial_is_written_and_never_upgraded(monkeypatch):
    posts = _post_harness(monkeypatch)
    crl.record_domain_runs("v6", "a.com", {"b.com": 24}, status="partial", error="INCOMPLETE_CRAWL: x")
    assert posts[0]["status"] == "partial" and posts[0]["error"] == "INCOMPLETE_CRAWL: x"


def test_displayed_count_mismatch_downgrades_alias_and_records_fields(monkeypatch):
    posts = _post_harness(monkeypatch)
    crl.record_domain_runs("v6", "a.com", {"b.com": 24},
                           displayed={"count": 27, "source": "stated", "note": "n"})
    p = posts[0]
    assert p["status"] == "partial" and p["broker_displayed_count"] == 27 and p["count_complete"] is False


def test_finish_run_returns_final_status(monkeypatch):
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", "k")
    ok = type("R", (), {"ok": True, "status_code": 200, "text": "", "json": lambda s: []})()
    monkeypatch.setattr(crl.requests, "get", lambda *a, **k: ok)
    monkeypatch.setattr(crl.requests, "patch", lambda *a, **k: ok)
    assert crl.finish_run(1, "ok", 24, 24, displayed_count=27, displayed_source="stated") == "partial"
    assert crl.finish_run(1, "ok", 27, 27) == "ok"
    assert crl.finish_run(None, "ok") is None
