"""Public export + verification gate, offline (no database).
Run: python3 tests/test_public_export.py"""
import csv
import json
import sys
import tempfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import export_public_listings as ex  # noqa: E402
import verify_public_export as vf  # noqa: E402
from public_scope import host_denied, host_of, listing_number  # noqa: E402

TODAY = date(2026, 11, 10)


def test_listing_number_matches_database():
    # Values computed by Postgres: 900000000 + ('x'||substr(md5(id),1,7))::bit(28)::bigint
    assert listing_number("spec:81b92ae4c21c14e7") == 1018150679
    assert listing_number("c5b50f856f31e1eb") == 1037617042


def test_scope_is_host_based():
    assert host_denied(host_of("https://www.bizbuysell.com/Business-Opportunity/x/123/"))
    assert host_denied(host_of("https://app.quietlight.com/listings/1"))
    assert host_denied(host_of("https://broker.com/x"), blocked={"broker.com"})
    # A broker whose own domain contains a marketplace word is fine.
    assert not host_denied(host_of("https://businessesforsalehamptonroads.com/listing/1"))
    assert not host_denied(host_of("https://fcbb.com/food/x"))


def src(i, **kw):
    r = {"id": i, "title": "T", "asking_price": 100000, "cash_flow": None, "revenue": None, "city": None,
         "state": "NY", "vertical": "other", "broker_name": "B", "broker_domain": "b.com",
         "url": f"https://b.com/{i}"}
    r.update(kw)
    return r


def test_export_rows_take_age_from_listing_age_v2():
    ages = {listing_number("a"): {"age_basis": "window", "age_date": "2026-10-20", "listed_after": "2026-10-10"},
            listing_number("b"): {"age_basis": "observed", "age_date": "2026-05-01", "listed_after": "2026-04-01"}}
    a, b, c = src("a"), src("b"), src("c")
    assert ex.apply_age(a, ages) and a["age_basis"] == "window" and a["listed_after"] == "2026-10-10"
    assert ex.apply_age(b, ages) and b["listed_after"] is None   # only windows carry listed_after
    assert not ex.apply_age(c, ages)                             # no age yet: held for tomorrow
    assert a["dealledger_url"] == f"https://dealledger.org/listing/{listing_number('a')}"


def test_dedupe_one_row_per_listing_key():
    rec = {"listing_key": "k", "row_ids": ["a", "b"], "last_seen": "2026-11-09"}
    out = ex.dedupe([src("a"), src("b")], {"a": rec, "b": rec})
    assert [r["id"] for r in out] == ["a"] and out[0]["last_seen"] == "2026-11-09"


# ---- verification gate against a fake database --------------------------
class FakeDb:
    def __init__(self, direct, ages, page, exits, blocked=(), site=20000):
        self.direct, self.ages, self.page, self.exits = direct, ages, page, exits
        self.blocked, self.site = blocked, site

    def all(self, table, select, order):
        return [{"broker_domain": d} for d in self.blocked]

    def by_values(self, table, col, values, select, chunk=0):
        vs = set(values)
        if table == "listings_direct":
            return [r for r in self.direct if r["id"] in vs]
        if table == "listing_age_v2":
            return [dict(a, listing_number=n) for n, a in self.ages.items() if n in vs]
        if table == "mv_listings_page_v2":
            return [{"listing_number": n, "dom_basis": a["age_basis"], "estimated_listed_date": a["age_date"],
                     "listed_after": a["listed_after"]} for n, a in self.page.items() if n in vs]
        if table == "v_listings_left_observation":
            return [{"id": i} for i in self.exits if i in vs]
        raise AssertionError(table)

    def get(self, table, params):
        return [{"listings_on_site": self.site}]


def write_export(folder, rows, left):
    def w(name, fields, rs):
        with open(folder / name, "w", newline="") as f:
            d = csv.DictWriter(f, fieldnames=fields)
            d.writeheader()
            d.writerows(rs)
    w("listings.csv", ex.FIELDS, rows)
    w("listings_left_observation.csv", ex.LEFT_FIELDS, left)
    (folder / "listings.json").write_text(json.dumps(rows))
    (folder / "meta.json").write_text(json.dumps({"rows": len(rows), "left_observation_rows": len(left),
                                                  "generated_at": TODAY.isoformat() + "T15:55:00+00:00"}))


def scenario(n=16000):
    rows, direct, ages = [], [], {}
    for i in range(n):
        rid = f"r{i}"
        r = src(rid)
        ages[listing_number(rid)] = {"age_basis": "observed", "age_date": "2026-06-01", "listed_after": None}
        ex.apply_age(r, ages)
        r["last_seen"] = "2026-11-09"
        rows.append({k: r.get(k) for k in ex.FIELDS})
        direct.append({"id": rid, "status": "active", "published": True, "source": "broker_direct",
                       "url": r["url"], "broker_domain": "b.com"})
    lrow = src("gone")
    ages[listing_number("gone")] = {"age_basis": "in_db", "age_date": "2026-04-01", "listed_after": None}
    ex.apply_age(lrow, ages)
    lrow.update(last_seen="2026-10-30", left_observation_on="2026-11-09",
                left_observation_reason="absent from 3 complete crawls of the broker's site")
    left = [{k: lrow.get(k) for k in ex.LEFT_FIELDS}]
    direct.append({"id": "gone", "status": "inactive", "published": False, "source": "broker_direct",
                   "url": lrow["url"], "broker_domain": "b.com"})
    return rows, left, direct, ages


def run(rows, left, db):
    with tempfile.TemporaryDirectory() as t:
        write_export(Path(t), rows, left)
        rep, _ = vf.verify(t, db, today=TODAY)
        return {c["check"]: c for c in rep.checks}, rep.passed


def test_clean_export_passes():
    rows, left, direct, ages = scenario()
    checks, ok = run(rows, left, FakeDb(direct, ages, dict(ages), {"gone"}, site=16500))
    assert ok, [c for c in checks.values() if not c["passed"]]


def test_gate_catches_bad_exports():
    rows, left, direct, ages = scenario()
    rows[0]["url"] = "https://www.bizbuysell.com/Business-Opportunity/x/1/"          # marketplace
    direct[0]["url"] = rows[0]["url"]
    direct[1]["status"] = "quarantined_platform"                                     # no longer active
    rows[2]["age_basis"] = "window"                                                  # not what the site shows
    page = dict(ages)
    page[int(rows[3]["listing_number"])] = {"age_basis": "in_db", "age_date": "2026-03-01", "listed_after": None}
    left[0]["left_observation_reason"] = "sold"
    checks, ok = run(rows, left, FakeDb(direct, ages, page, set(), site=16500))
    assert not ok
    for code in ("P2", "P3", "A1", "A2", "A3", "L1"):
        assert not checks[code]["passed"], code


def run_q(rows, left, db):
    with tempfile.TemporaryDirectory() as t:
        write_export(Path(t), rows, left)
        rep, _, q = vf.verify_with_quarantine(t, db, today=TODAY)
        _, kept = vf.read_csv(Path(t) / "listings.csv")
        meta = json.loads((Path(t) / "meta.json").read_text())
        jrows = json.loads((Path(t) / "listings.json").read_text())
        return rep.passed, q, kept, meta, jrows


def test_a_few_bad_rows_are_quarantined_not_blocking():
    # 2026-11-16: one row's age date before the record start froze the file for 24 days.
    rows, left, direct, ages = scenario()
    rows[0]["age_date"] = "2025-11-03"
    n = int(rows[0]["listing_number"])
    ages[n] = dict(ages[n], age_date="2025-11-03")
    ok, q, kept, meta, jrows = run_q(rows, left, FakeDb(direct, ages, dict(ages), {"gone"}, site=16500))
    assert ok
    assert [x["id"] for x in q] == ["r0"] and q[0]["reasons"][0].startswith("A2")
    assert len(kept) == len(rows) - 1 and "r0" not in {r["id"] for r in kept}
    assert meta["rows"] == len(kept) == len(jrows) and meta["quarantined_rows"] == 1


def test_many_bad_rows_still_block():
    rows, left, direct, ages = scenario()
    for i in range(400):                                       # > 1% of 16,000
        direct[i]["status"] = "inactive"
    ok, q, kept, _, _ = run_q(rows, left, FakeDb(direct, ages, dict(ages), {"gone"}, site=16500))
    assert not ok and not q and len(kept) == len(rows)       # files untouched


def test_file_level_failure_is_never_quarantined():
    rows, left, direct, ages = scenario(n=100)               # S1: too few rows
    direct[0]["status"] = "inactive"
    ok, q, kept, _, _ = run_q(rows, left, FakeDb(direct, ages, dict(ages), {"gone"}, site=21000))
    assert not ok and not q and len(kept) == len(rows)


def test_gate_rejects_description_column_and_low_counts():
    assert vf.check_columns(ex.FIELDS + ["description"], ex.FIELDS)
    rows, left, direct, ages = scenario(n=100)
    checks, ok = run(rows, left, FakeDb(direct, ages, dict(ages), {"gone"}, site=21000))
    assert not ok and not checks["S1"]["passed"]


# ── 2026-11-30 audit: asking price equal to revenue is suppressed in the file ──

def test_price_equal_to_revenue_is_blanked_unless_site_shows_it():
    r = src("a", asking_price=500000, revenue=500000)
    r["listing_number"] = 1
    assert ex.suppress_price(r, {1: None}) and r["asking_price"] is None
    r = src("b", asking_price=500000, revenue=500000)
    r["listing_number"] = 2
    assert not ex.suppress_price(r, {2: 500000}) and r["asking_price"] == 500000   # verified on site
    r = src("c", asking_price="500000.0", revenue=500000)                           # string vs number
    r["listing_number"] = 3
    assert ex.suppress_price(r, {}) and r["asking_price"] is None
    r = src("d", asking_price=500000, revenue=1200000)
    r["listing_number"] = 4
    assert not ex.suppress_price(r, {}) and r["asking_price"] == 500000              # different values
    r = src("e", asking_price=500000, revenue=None)
    r["listing_number"] = 5
    assert not ex.suppress_price(r, {}) and r["asking_price"] == 500000              # no revenue


def test_gate_fails_when_suppression_did_not_run():
    rows = [src(str(i), asking_price=100000 + i, revenue=100000 + i) for i in range(vf.MAX_PRICE_EQ_REVENUE + 1)]
    assert vf.check_price_suppression(rows)
    assert not vf.check_price_suppression(rows[:vf.MAX_PRICE_EQ_REVENUE])


# ── 2026-12-10: export health block for the Today issue ──
import export_status as es  # noqa: E402
from datetime import datetime, timezone  # noqa: E402

NOW = datetime(2026, 12, 10, 16, 7, tzinfo=timezone.utc)


def _run(n, concl, when):
    return {"number": n, "status": "completed", "conclusion": concl, "createdAt": when, "url": f"u{n}"}


def test_export_status_ok():
    out = es.status_block([_run(63, "success", "2026-12-10T15:55:00Z")], {"rows": 21634}, NOW)
    assert out.startswith("Public data export: OK") and "21,634" in out


def test_export_status_flags_failure_streak_and_stale():
    rs = [_run(62, "failure", "2026-12-09T15:55:00Z"), _run(61, "failure", "2026-12-08T15:55:00Z"),
          _run(38, "success", "2026-11-16T15:55:00Z")]
    out = es.status_block(rs, None, NOW)
    assert "⚠️" in out and "2 failed in a row" in out and "days ago" in out


def test_export_status_flags_quarantine():
    v = {"rows": 100, "quarantined": [{"id": "x", "reasons": ["A2 age_date 2025-11-03 outside"]}]}
    out = es.status_block([_run(63, "success", "2026-12-10T15:55:00Z")], v, NOW)
    assert "1 row(s) quarantined" in out and "`x`" in out


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
