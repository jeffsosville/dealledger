"""labels (2026-12-06): thomashospitality path-segment aliases in the same-URL id check;
preferredbrokers title status ("-SOLD" kept out of the category-slug junk rule, bare
trailing "Sold"). Each rule has a must-still-pass / must-not-change case (principle 8)."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.environ.get("SCRAPERS", os.path.join(HERE, "..", "scrapers")))

import cr_w2_wp_status_identity as m  # noqa: E402
import junk_filter  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402

TH = "https://thomashospitality.com/"


def _lookup(table):
    return lambda urls: [dict(r) for r in table if r["url"] in urls and r["status"] == "active"]


def test_thomas_old_path_active_row_is_reused():
    old = {"id": "spec:old", "url": TH + "business-property/ultra-lounge/", "status": "active",
           "first_seen": "2026-07-03"}
    new = {"id": "spec:new", "url": TH + "property/ultra-lounge/", "title": "Ultra Lounge"}
    rows, st = m.remap_same_url_ids(_lookup([old]), [new], log=lambda *_: None)
    assert rows[0]["id"] == "spec:old" and st["remapped"] == 1


def test_thomas_own_active_row_never_rekeyed():
    old = {"id": "spec:old", "url": TH + "business-property/x/", "status": "active", "first_seen": "2026-07-03"}
    cur = {"id": "spec:cur", "url": TH + "property/x/", "status": "active", "first_seen": "2026-11-26"}
    rows, st = m.remap_same_url_ids(_lookup([old, cur]), [{"id": "spec:cur", "url": TH + "property/x/", "title": "x"}],
                                    log=lambda *_: None)
    assert rows[0]["id"] == "spec:cur" and st["kept_own"] == 1 and st["remapped"] == 0


def test_other_domain_path_segment_is_identity():
    a = "https://other.com/business-property/x/"
    b = "https://other.com/property/x/"
    assert m.norm_listing_url(a) != m.norm_listing_url(b)
    rows, st = m.remap_same_url_ids(_lookup([{"id": "o", "url": a, "status": "active"}]),
                                    [{"id": "n", "url": b, "title": "x"}], log=lambda *_: None)
    assert rows[0]["id"] == "n" and st["remapped"] == 0


def test_thomas_unrelated_segment_untouched():
    assert m.norm_listing_url(TH + "about/team/") == "thomashospitality.com/about/team"


def test_trailing_sold_is_not_a_category_slug():
    assert not junk_filter.is_junk_title("Home Based Wholesale/Retail-SOLD")
    assert junk_filter.is_junk_title("Food/Liquor-Liquor Store")          # must still be junk
    assert junk_filter.is_junk_title("Food/Liquor-Convenience Store")


def test_bare_trailing_sold_only_at_preferredbrokers():
    t = "Plumbing Service Business Sold"
    assert v6.title_status(t, "preferredbrokers.com") == ("sold", "Sold")
    assert v6.title_status(t, "www.preferredbrokers.com") == ("sold", "Sold")
    assert v6.title_status(t, "otherbroker.com") is None
    assert v6.title_status("Sold Plumbing Supply Distributor", "preferredbrokers.com") is None
    assert v6.title_status("Child Care Center for Sale", "preferredbrokers.com") is None
