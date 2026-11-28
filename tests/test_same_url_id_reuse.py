"""A2 (2026-11-28): a broker that moved from V6 to run_specialized hashes the same URL
under a different id scheme and minted a second active row (commercialroutesforsale.com,
52 pairs). remap_same_url_ids sends the row under the existing ACTIVE row's id.
Each rule has a must-still-pass case (principle 8)."""
import hashlib
import os
import sys
from unittest import mock

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.environ.get("SCRAPERS", os.path.join(HERE, "..", "scrapers")))

import cr_w2_wp_status_identity as m  # noqa: E402

URL = "https://commercialroutesforsale.com/RouteListDetail.aspx?RouteID=6250"
V6_ID = hashlib.sha256(URL.encode()).hexdigest()[:16]


def _spec_id(url):
    return "spec:" + hashlib.md5(url.encode()).hexdigest()[:16]


class _Lookup:
    """Fake DB: rows is the table; the lookup answers like PostgREST url=in.(...)."""
    def __init__(self, table, fail=False):
        self.table, self.fail, self.calls = table, fail, []

    def __call__(self, urls):
        self.calls.append(list(urls))
        if self.fail:
            raise RuntimeError("boom")
        return [dict(r) for r in self.table if r["url"] in urls and r["status"] == "active"]


def _row(url=URL, rid=None, **kw):
    return {"id": rid or _spec_id(url), "url": url, "title": "t", **kw}


def test_old_v6_id_is_reused():
    db = [{"id": V6_ID, "url": URL, "status": "active", "first_seen": "2026-10-10"}]
    rows, st = m.remap_same_url_ids(_Lookup(db), [_row()], log=lambda *_: None)
    assert [r["id"] for r in rows] == [V6_ID]
    assert st["remapped"] == 1 and st["lookup_failed"] == 0


def test_row_whose_own_id_is_active_is_never_rekeyed():
    own = _spec_id(URL)
    db = [{"id": V6_ID, "url": URL, "status": "active", "first_seen": "2026-10-10"},
          {"id": own, "url": URL, "status": "active", "first_seen": "2026-10-10"}]   # an existing pair
    rows, st = m.remap_same_url_ids(_Lookup(db), [_row()], log=lambda *_: None)
    assert rows[0]["id"] == own and st["kept_own"] == 1 and st["remapped"] == 0


def test_no_existing_row_means_new_row_keeps_its_id():
    rows, st = m.remap_same_url_ids(_Lookup([]), [_row()], log=lambda *_: None)
    assert rows[0]["id"] == _spec_id(URL) and st["no_active_match"] == 1


def test_non_active_old_row_is_not_a_target():
    db = [{"id": V6_ID, "url": URL, "status": "sold", "first_seen": "2026-10-10"}]
    rows, _ = m.remap_same_url_ids(_Lookup(db), [_row()], log=lambda *_: None)
    assert rows[0]["id"] == _spec_id(URL)


def test_own_id_superseded_with_active_twin_goes_to_twin():
    own = _spec_id(URL)
    db = [{"id": own, "url": URL, "status": "superseded", "first_seen": "2026-10-01"},
          {"id": V6_ID, "url": URL, "status": "active", "first_seen": "2026-10-10"}]
    rows, _ = m.remap_same_url_ids(_Lookup(db), [_row()], log=lambda *_: None)
    assert rows[0]["id"] == V6_ID


def test_www_http_and_trailing_slash_spellings_match():
    old = "http://www.commercialroutesforsale.com/RouteListDetail.aspx?RouteID=6250"
    db = [{"id": "old1", "url": old, "status": "active", "first_seen": "2026-10-10"}]
    lk = _Lookup(db)
    rows, _ = m.remap_same_url_ids(lk, [_row()], log=lambda *_: None)
    assert rows[0]["id"] == "old1"
    assert old in lk.calls[0]
    # path-only difference
    db2 = [{"id": "old2", "url": "https://b.com/x/", "status": "active", "first_seen": "1"}]
    rows, _ = m.remap_same_url_ids(_Lookup(db2), [_row("https://b.com/x")], log=lambda *_: None)
    assert rows[0]["id"] == "old2"


def test_a_different_listing_is_not_matched():
    # same site, different RouteID; and same path, different query
    db = [{"id": "old", "url": URL.replace("6250", "6251"), "status": "active", "first_seen": "1"}]
    rows, st = m.remap_same_url_ids(_Lookup(db), [_row()], log=lambda *_: None)
    assert rows[0]["id"] == _spec_id(URL) and st["remapped"] == 0


def test_several_active_picks_earliest_first_seen():
    db = [{"id": "b", "url": URL, "status": "active", "first_seen": "2026-10-20"},
          {"id": "a", "url": URL, "status": "active", "first_seen": "2026-10-01"}]
    rows, st = m.remap_same_url_ids(_Lookup(db), [_row()], log=lambda *_: None)
    assert rows[0]["id"] == "a" and st["multi_active"] == 1


def test_index_page_urls_are_not_resolved():
    idx = "https://b.com/listings/"
    db = [{"id": "other", "url": idx, "status": "active", "first_seen": "1"}]
    r = _row(idx, url_is_listing_specific=False)
    rows, st = m.remap_same_url_ids(_Lookup(db), [r], log=lambda *_: None)
    assert rows[0]["id"] == _spec_id(idx) and st["checked"] == 0


def test_two_rows_landing_on_one_id_are_collapsed():
    a, b = URL, URL.replace("https://", "http://www.")
    db = [{"id": "old", "url": a, "status": "active", "first_seen": "1"}]
    rows, st = m.remap_same_url_ids(_Lookup(db), [_row(a), _row(b)], log=lambda *_: None)
    assert [r["id"] for r in rows] == ["old"] and st["collapsed"] == 1


def test_lookup_failure_changes_nothing_and_says_so():
    msgs = []
    r = _row()
    rows, st = m.remap_same_url_ids(_Lookup([], fail=True), [r], log=msgs.append)
    assert rows[0]["id"] == _spec_id(URL) and st["lookup_failed"] == 1
    assert any("FAILED" in x for x in msgs)
    assert m.remap_same_url_ids(None, [r])[0] == [r]


# ── through the real writer ──────────────────────────────────────────────────
class _Resp:
    def __init__(self, code, rows=None):
        self.status_code, self.text, self.ok = code, "", code < 300
        self._rows = rows or []

    def json(self):
        return self._rows

    def raise_for_status(self):
        if not self.ok:
            raise RuntimeError(self.status_code)


def _rs():
    try:
        import run_specialized as RS
    except Exception as exc:
        pytest.skip(f"run_specialized not importable here: {exc}")
    return RS


def _upsert(RS, table, lookup_fails=False):
    posts = []

    def fake_post(url, headers=None, json=None, timeout=None):
        posts.append([dict(r) for r in json])
        return _Resp(201)

    def fake_get(url, headers=None, params=None, timeout=None):
        if "url" in (params or {}):                      # the same-url lookup
            if lookup_fails:
                return _Resp(500)
            have = (params["url"][len("in.("):-1]).split('","')
            have = [h.strip('"') for h in have]
            return _Resp(200, [t for t in table if t["url"] in have and t["status"] == "active"])
        ids = params["id"][len("in.("):-1].replace('"', "").split(",")
        return _Resp(200, [{"id": t["id"]} for t in table if t["id"] in ids])

    listing = {"listing_url": URL, "title": "Bread Route - Totowa, NJ", "price": 499000,
               "status": "active", "broker_account": "30194"}
    with mock.patch.object(RS.http_requests, "post", side_effect=fake_post), \
         mock.patch.object(RS.http_requests, "get", side_effect=fake_get):
        n = RS.upsert_listings([listing], display_name="Routes To Success")
    return n, [r for p in posts for r in p]


def test_writer_refreshes_old_row_instead_of_minting_a_pair():
    RS = _rs()
    table = [{"id": V6_ID, "url": URL, "status": "active", "first_seen": "2026-10-10"}]
    n, sent = _upsert(RS, table)
    assert n == 1 and sent[0]["id"] == V6_ID
    # the old row exists, so this is an UPDATE: first_seen/created_at are not sent
    assert "first_seen" not in sent[0] and "created_at" not in sent[0]


def test_writer_unchanged_when_no_old_row_or_lookup_fails():
    RS = _rs()
    own = _spec_id(URL)
    assert _upsert(RS, [])[1][0]["id"] == own
    table = [{"id": V6_ID, "url": URL, "status": "active", "first_seen": "x"}]
    assert _upsert(RS, table, lookup_fails=True)[1][0]["id"] == own
