"""cleanup_stale_wesell_rows() retires rows by status change; it never
DELETEs (owner decision 2026-11-28). Offline: a fake requests layer stands in
for Supabase; nothing is read or written for real."""
import os
import sys

import pytest

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import run_specialized as rs  # noqa: E402

GOOD = "https://wesellrestaurants.com/restaurant-for-sale/pizza-place/123"
IDX = "https://wesellrestaurants.com/restaurant-for-sale-near-me/ohio"
IDX2 = "https://wesellrestaurants.com/restaurants"


class Resp:
    def __init__(self, code=200, data=None, text=""):
        self.status_code, self._d, self.text = code, data, text

    def json(self):
        return self._d

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class FakeHTTP:
    def __init__(self, rows, patch_code=200, trigger_pins=()):
        self.rows = {r["id"]: dict(r) for r in rows}
        self.calls, self.patch_code, self.pins = [], patch_code, set(trigger_pins)
        self.audit = []

    def delete(self, *a, **k):
        self.calls.append(("DELETE", a, k))
        raise AssertionError("DELETE issued")

    def _visible(self):
        return [r for r in self.rows.values()
                if r["status"] != "superseded" and not r["status"].startswith("quarantined")]

    def get(self, url, **k):
        self.calls.append(("GET", url, k))
        return Resp(200, [dict(r) for r in self._visible()])

    def patch(self, url, **k):
        self.calls.append(("PATCH", url, k))
        if self.patch_code != 200:
            return Resp(self.patch_code, text="boom")
        ids = k["params"]["id"][4:-1].replace('"', "").split(",")
        out = []
        for i in ids:
            r = self.rows[i]
            if r in self._visible() and i not in self.pins:
                r["status"] = k["json"]["status"]
                out.append(dict(r))
        return Resp(200, out)

    def post(self, url, **k):
        self.calls.append(("POST", url, k))
        self.audit.extend(k["json"])
        return Resp(201)


@pytest.fixture
def mk(monkeypatch):
    def _mk(rows, **kw):
        f = FakeHTTP(rows, **kw)
        monkeypatch.setattr(rs, "http_requests", f)
        monkeypatch.setattr(rs, "SUPABASE_SERVICE_KEY", "k")
        return f
    return _mk


def rows():
    return [
        {"id": "a", "url": GOOD, "status": "active", "title": "Good"},
        {"id": "b", "url": IDX, "status": "active", "title": "Idx"},
        {"id": "c", "url": IDX2, "status": "sold", "title": "Idx2"},
        {"id": "d", "url": IDX, "status": "superseded", "title": "Done"},
        {"id": "e", "url": IDX, "status": "quarantined_x", "title": "Held"},
    ]


def test_patch_not_delete(mk):
    f = mk(rows())
    assert rs.cleanup_stale_wesell_rows() == 2
    assert not [c for c in f.calls if c[0] == "DELETE"]
    patches = [c for c in f.calls if c[0] == "PATCH"]
    assert len(patches) == 1
    kw = patches[0][2]
    assert kw["json"]["status"] == "superseded" and set(kw["json"]) == {"status", "updated_at"}
    assert kw["params"]["and"] == "(status.neq.superseded,status.not.like.quarantined*)"
    assert kw["headers"]["Prefer"] == "return=representation"
    assert set(kw["params"]["id"][4:-1].replace('"', "").split(",")) == {"b", "c"}
    assert f.rows["a"]["status"] == "active" and f.rows["e"]["status"] == "quarantined_x"
    assert {a["id"]: a["prior_status"] for a in f.audit} == {"b": "active", "c": "sold"}
    assert all(a["new_status"] == "superseded" for a in f.audit)


def test_idempotent(mk):
    f = mk(rows())
    assert rs.cleanup_stale_wesell_rows() == 2
    n = len([c for c in f.calls if c[0] == "PATCH"])
    assert rs.cleanup_stale_wesell_rows() == 0
    assert len([c for c in f.calls if c[0] == "PATCH"]) == n
    assert len(f.audit) == 2


def test_http_error_logged(mk, caplog):
    mk(rows(), patch_code=500)
    with caplog.at_level("ERROR"):
        assert rs.cleanup_stale_wesell_rows() == 0
    assert "patch error 500" in caplog.text


def test_pinned_row_not_counted(mk, caplog):
    f = mk(rows(), trigger_pins={"c"})
    with caplog.at_level("WARNING"):
        assert rs.cleanup_stale_wesell_rows() == 1
    assert "1 of 2" in caplog.text
    assert [a["id"] for a in f.audit] == ["b"]


def test_no_key_noop(mk, monkeypatch):
    f = mk(rows())
    monkeypatch.setattr(rs, "SUPABASE_SERVICE_KEY", "")
    assert rs.cleanup_stale_wesell_rows() == 0 and not f.calls
