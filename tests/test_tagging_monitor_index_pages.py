"""tagging_monitor: index-page and vertical-freshness checks read every row (paged)
and judge only active rows on unblocked domains (Dec 9: retired rows and a
1,000-row PostgREST cap made the check fail on fixed / blocked brokers)."""
import importlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scrapers"))
m = importlib.import_module("tagging_monitor")


class _Resp:
    def __init__(self, rows):
        self._rows = rows

    def raise_for_status(self):
        pass

    def json(self):
        return self._rows


def _fake_db(listings, blocked, calls):
    def get(url, headers=None, params=None, timeout=None):
        calls.append((url, dict(params)))
        if url.endswith("/broker_block"):
            rows = [{"broker_domain": d} for d in blocked]
        else:
            rows = [r for r in listings
                    if params.get("status") in (None, "eq." + r["status"])]
        off, lim = int(params["offset"]), int(params["limit"])
        return _Resp(rows[off:off + lim])
    return get


def _rows(domain, n, n_titles, status="active"):
    return [{"id": f"{domain}-{status}-{i}", "broker_domain": domain,
             "title": f"t{i % n_titles}", "status": status,
             "vertical": "vending", "last_seen": "2099-01-01"} for i in range(n)]


def test_retired_and_blocked_rows_are_not_judged(monkeypatch):
    listings = (_rows("smith.com", 12, 12) + _rows("smith.com", 295, 11, "superseded")
                + _rows("pavilion.com", 1200, 18, "parse_error")
                + _rows("blockedidx.com", 40, 2)
                + _rows("realidx.com", 40, 3))
    calls = []
    monkeypatch.setattr(m.requests, "get", _fake_db(listings, ["blockedidx.com"], calls))
    res = m.check_index_pages()
    assert res["failed"]
    assert res["detail"] == ["realidx.com - 40 rows, 3 titles (8%)"]


def test_fetch_all_pages_past_the_cap(monkeypatch):
    listings = _rows("big.com", 2500, 2500)
    calls = []
    monkeypatch.setattr(m.requests, "get", _fake_db(listings, [], calls))
    rows = m._fetch_all({"select": "id", "status": "eq.active"})
    assert len(rows) == 2500
    assert [c[1]["offset"] for c in calls] == ["0", "1000", "2000"]
    assert all(c[1]["order"] == "id.asc" for c in calls)
