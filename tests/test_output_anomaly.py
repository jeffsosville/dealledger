"""Output-anomaly guard (2026-12-08). Fixtures are read-only copies of
listings_direct rows (tests/fixtures/output_anomaly/*.history.json) and
V6 output captured keys-blanked on 2026-12-08."""
import json, os, sys, copy
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import output_anomaly as oa
import crawl_run_log as crl

FX = os.path.join(os.path.dirname(__file__), "fixtures", "output_anomaly")


def load(name):
    return json.load(open(os.path.join(FX, name)))


def active(rows):
    return [r for r in rows if r["status"] == "active"]


def hist(domain):
    return oa.filter_history(load(f"{domain}.history.json"), None)


# ---- must trip
def test_p1_spam_trips_against_real_history():
    rows = load("p1businessbrokers.com.history.json")
    spam = [r for r in rows if r["status"].startswith("quarantined")]
    real = [r for r in rows if r["status"] == "active"]
    assert len(spam) == 12 and len(real) == 16
    v = oa.evaluate(spam, real, "p1businessbrokers.com")
    assert v["tripped"], v
    assert v["signals"]["title_overlap"] == 0
    assert v["signals"]["off_pattern"] == 1.0


def test_p1_spam_trips_without_history_only_if_absolute_signals_agree():
    # no history: 'all new URLs' must not be a reason; nofin alone is one signal
    spam = [r for r in load("p1businessbrokers.com.history.json") if r["status"].startswith("quarantined")]
    v = oa.evaluate(spam, [], "p1businessbrokers.com")
    assert not v["has_history"] and not v["tripped"]
    assert "new_urls" not in v["signals"]


def test_p1_real_crawl_does_not_trip():
    real = [r for r in load("p1businessbrokers.com.history.json") if r["status"] == "active"]
    assert not oa.evaluate(real, real, "p1businessbrokers.com")["tripped"]


def test_livmo_trips_history_free():
    out = load("livmo.com.output.json")
    v = oa.evaluate(out, None, "livmo.com")
    assert v["tripped"] and not v["has_history"], v
    assert v["signals"]["offdomain"] > 0.2


def test_livmo_trips_with_its_own_junk_history_too():
    out = load("livmo.com.output.json")
    assert oa.evaluate(out, hist("livmo.com"), "livmo.com")["tripped"]


# ---- must not trip
def test_known_good_brokers_do_not_trip():
    for dom, n in (("atbcal.com", 22), ("crebbgroup.com", 100), ("resolutionep.com", 20)):
        h = hist(dom)
        out = [r for r in active(h)]
        assert len(out) >= n - 5, (dom, len(out))
        v = oa.evaluate(out, h, dom)
        assert not v["tripped"], (dom, v)
        # and with no history at all
        assert not oa.evaluate(out, None, dom)["tripped"], dom


def test_resolutionep_blog_urls_are_real_listings():
    out = active(hist("resolutionep.com"))
    blog = [r for r in out if "/blog/" in r["url"]]
    # if the broker's listings sit under /blog/ the shape is learned from
    # history, so no blanket /blog/ rule exists
    h = hist("resolutionep.com")
    v = oa.evaluate(out, h, "resolutionep.com")
    assert not v["tripped"]
    if blog:
        assert v["signals"]["off_pattern"] < oa.OFF_PATTERN_SHARE


def test_first_crawl_all_new_does_not_trip():
    out = active(hist("atbcal.com"))
    v = oa.evaluate(out, [], "atbcal.com")
    assert not v["tripped"] and "no history" in v["note"]
    v = oa.evaluate(out, out[:3], "atbcal.com")        # < MIN_HISTORY rows
    assert not v["tripped"] and not v["has_history"]


def test_url_scheme_migration_with_same_titles_does_not_trip():
    h = hist("atbcal.com")
    out = copy.deepcopy(active(h))
    for r in out:
        r["url"] = "https://atbcal.com/new-site/biz/" + r["url"].rstrip("/").split("/")[-1] + "-v2"
    v = oa.evaluate(out, h, "atbcal.com")
    assert v["signals"]["new_urls"] == 1.0 and v["signals"]["title_overlap"] > 0.8
    assert not v["tripped"]


def test_inventory_turnover_alone_does_not_trip():
    # all titles new but same URL shape, prices present: title_low only
    h = hist("atbcal.com")
    out = copy.deepcopy(active(h))
    for i, r in enumerate(out):
        r["title"] = f"Brand new unrelated business number {i} xq{i}"
        r["url"] = r["url"].rstrip("/") + f"-n{i}"
    assert not oa.evaluate(out, h, "atbcal.com")["tripped"]


def test_too_few_rows_not_applied():
    assert not oa.evaluate(load("livmo.com.output.json")[:2], None, "livmo.com")["tripped"]


# ---- history handling / degrade
def test_anomaly_streak_excludes_poisoned_rows():
    runs = [{"started_at": "2026-12-08T11:00", "status": "failed", "error": "ANOMALY: x"},
            {"started_at": "2026-12-07T11:00", "status": "anomaly", "error": None},
            {"started_at": "2026-11-28T11:00", "status": "ok", "error": None}]
    assert oa.anomaly_streak_start(runs) == "2026-12-07T11:00"
    assert oa.anomaly_streak_start([{"status": "ok"}]) is None
    rows = [{"first_seen": "2026-11-10", "status": "active"},
            {"first_seen": "2026-12-07T12:00", "status": "active"},
            {"first_seen": "2026-11-11", "status": "quarantined_nonlisting"}]
    assert len(oa.filter_history(rows, "2026-12-07T11:00")) == 1


def test_check_degrades_with_blank_keys(monkeypatch):
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", "")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "")
    v = oa.check("livmo.com", load("livmo.com.output.json"))
    assert "no history" in v["note"] and v["tripped"]
    v = oa.check("atbcal.com", active(hist("atbcal.com")))
    assert not v["tripped"]
    assert "no history" in oa.log_line("atbcal.com", v)


def test_check_never_raises():
    v = oa.check("x.com", [{"url": None, "title": None}] * 5, history=[{"url": 5}] * 9)
    assert isinstance(v["tripped"], bool)


# ---- crawl_run status handling
def test_anomaly_status_coerced_to_failed_until_constraint_allows(monkeypatch):
    sent = {}
    class R:
        ok = True
        def json(self): return []
    monkeypatch.setattr(crl, "_key", lambda: "k")
    monkeypatch.setattr(crl.requests, "patch", lambda u, **kw: sent.update(kw["json"]) or R())
    monkeypatch.setattr(crl, "ANOMALY_STATUS_ALLOWED", False)
    assert crl.finish_run(1, "anomaly", 3, 3, error="offdomain 1/3") == "failed"
    assert sent["status"] == "failed" and sent["error"].startswith("ANOMALY")
    monkeypatch.setattr(crl, "ANOMALY_STATUS_ALLOWED", True)
    assert crl.finish_run(1, "anomaly", 3, 3, error="x") == "anomaly"
    assert sent["status"] == "anomaly" and sent["error"] == "ANOMALY: x"
