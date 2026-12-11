"""run_specialized writer (D1 dental, 2026-12-11): sold_updates_only and the
financial-basis keys reaching the POST body."""
import hashlib
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import specialized_scrapers as ss  # noqa: E402


class _Resp:
    def __init__(self, code=201, body=None):
        self.status_code, self._body, self.text, self.ok = code, body or [], "", True

    def json(self):
        return self._body


def _setup(monkeypatch, existing):
    import run_specialized as rs
    posts = []

    class FakeHTTP:
        @staticmethod
        def get(url, headers=None, params=None, timeout=None):
            return _Resp(200, [{"id": i} for i in existing])

        @staticmethod
        def post(url, headers=None, json=None, timeout=None):
            posts.append(json)
            return _Resp(201)

    monkeypatch.setattr(rs, "http_requests", FakeHTTP)
    return rs, posts


def _id(url):
    return f"spec:{hashlib.md5(url.encode()).hexdigest()[:16]}"


BASE = "https://dentalpracticetransitions.henryschein.com/listing/"


def _rows():
    return [
        dict(ss.format_listing(url=BASE + "a", broker_account="hsdpt", title="General Dental Practice - Omaha, Nebraska",
                               revenue=1856000),
             revenue_label="Gross Collections", financials_text="Listing Code: NE5040 · Operatories: 8"),
        ss.format_listing(url=BASE + "b", broker_account="hsdpt", title="General Dental Practice - Waco, Texas",
                          status="sold"),
        ss.format_listing(url=BASE + "c", broker_account="hsdpt", title="Pediatric Dental Practice - Reno, Nevada",
                          status="sold"),
    ]


def test_sold_card_never_held_is_not_written(monkeypatch):
    existing = {}
    rs, posts = _setup(monkeypatch, existing)
    existing[_id(BASE + "c")] = 1                     # we hold c; b was never seen for sale
    rs.upsert_listings(_rows(), display_name="Henry Schein Dental Practice Transitions", sold_updates_only=True)
    sent = {r["url"]: r for batch in posts for r in batch}
    assert set(sent) == {BASE + "a", BASE + "c"}
    assert sent[BASE + "c"]["status"] == "sold"       # broker label on a row we hold: written
    assert sent[BASE + "a"]["revenue"] == 1856000 and "asking_price" in sent[BASE + "a"]
    assert sent[BASE + "a"]["asking_price"] is None
    assert sent[BASE + "a"]["revenue_label"] == "Gross Collections"
    assert sent[BASE + "a"]["financials_text"] == "Listing Code: NE5040 · Operatories: 8"
    assert "price_not_disclosed_basis" not in sent[BASE + "a"]   # no policy without a key / policy row


def test_default_keeps_writing_new_sold_rows(monkeypatch):
    rs, posts = _setup(monkeypatch, {})
    rs.upsert_listings(_rows(), display_name="Henry Schein Dental Practice Transitions")
    sent = {r["url"] for batch in posts for r in batch}
    assert sent == {BASE + "a", BASE + "b", BASE + "c"}


def test_policy_not_published_marks_unpriced_rows(monkeypatch):
    import run_specialized as rs
    posts = []

    class FakeHTTP:
        @staticmethod
        def get(url, headers=None, params=None, timeout=None):
            if url.endswith("/broker_sources"):
                return _Resp(200, [{"price_policy": "not_published"}])
            return _Resp(200, [])

        @staticmethod
        def post(url, headers=None, json=None, timeout=None):
            posts.append(json)
            return _Resp(201)

    monkeypatch.setattr(rs, "http_requests", FakeHTTP)
    monkeypatch.setattr(rs, "SUPABASE_SERVICE_KEY", "test")
    monkeypatch.setattr(rs, "_PRICE_POLICY_CACHE", {})
    rs.upsert_listings(_rows()[:1], display_name="Henry Schein Dental Practice Transitions")
    sent = [r for batch in posts for r in batch][0]
    assert sent["price_not_disclosed"] is True and sent["price_not_disclosed_basis"] == "broker_policy"
    assert sent["asking_price"] is None
