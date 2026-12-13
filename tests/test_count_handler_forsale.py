"""The broker's displayed count is for-sale cards only, also when a handler or
the page's own total made it (2026-12-11, class: the count reader counts sold
cards). businessusa "Showing 1 to 15 of 602" = 65 + 537 sold; DealRelations
pager 53 = 9 + 44 sold; tupelo feed 88 = 36 + 52 sold; Deal Studio cards;
clandbiz "153 Results Found" = 116 + 37 sold; indianabusinessadvisors
"125 item(s) found" = 29 + 96 sold (sold archive on pages 6-11);
synergybb stated total - sold REST rows."""
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import cr_w3_platforms as w3  # noqa: E402
import cr_dealstudio as ds  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402
import run_specialized as rs  # noqa: E402
from displayed_count import DisplayedCountTracker, count_verdict  # noqa: E402

FX = Path(__file__).parent / "fixtures"
BU = "https://www.businessusa.biz/business-for-sale"


def _rows(n_active, n_sold):
    return ([{"status": "active"}] * n_active + [{"status": "sold"}] * n_sold
            + [{"status": None}])


def test_forsale_count_counts_active_only():
    assert w3.forsale_count(_rows(3, 4)) == 4          # 3 active + 1 unset
    assert w3.forsale_count([]) == 0 and w3.forsale_count(None) == 0
    assert w3.forsale_count([{"status": "inactive"}, {"status": "sold"}]) == 0


def test_active_only_handler_count_beats_page_total_and_compares_active_rows():
    t = DisplayedCountTracker()
    t.add_page("<html><p>Showing 1 to 15 of 602 results</p></html>", count=False)
    w3.DISPLAYED.clear()
    w3.note_displayed("businessusa.biz", 65, "Showing N of 602", "stated 602 includes 537 sold",
                      source="counted", active_only=True)
    w3.feed_displayed(t, BU)
    r = t.result(seen=602)
    assert r["count"] == 65 and r["source"] == "counted"
    assert t.compare_excludes_sold() is True            # crawl compares active rows (65), not 602
    assert count_verdict(65, r["count"]) is True
    assert count_verdict(602, r["count"]) is False      # the old comparison would have failed


def test_plain_note_displayed_unchanged_for_other_handlers():
    t = DisplayedCountTracker()
    w3.DISPLAYED.clear()
    w3.note_displayed("x.com", 12, "12 cards", "n")
    w3.feed_displayed(t, "https://x.com/")
    r = t.result()
    assert r["count"] == 12 and r["source"] == "stated" and not t.compare_excludes_sold()


def test_businessusa_handler_states_for_sale_count():
    sys.path.insert(0, os.path.dirname(__file__))
    from test_businessusa_remarks import _page, _row

    class R:
        status_code = 200
        text = ""

    class F:
        class session:
            @staticmethod
            def get(*a, **k):
                return R()
    page = _page(_row(1001, "SOLD"), _row(1002, "SOLD"), _row(1003, "Under Contract"),
                 _row(1004, "Great opportunity"), _row(1005, "SOLD"))
    page = page.replace("Showing <b>5</b> of 5", "Showing <b>1 to 15</b> of 5")
    w3.DISPLAYED.clear()
    out = v6._handler_businessusa(BU, page, "businessusa.biz", F())
    d = w3.DISPLAYED["businessusa.biz"]
    assert len(out) == 5 and d["active_only"] and d["source"] == "counted"
    assert d["count"] == 2                               # Under Contract + plain; 3 sold left out
    assert "3 sold" in d["note"]


def test_dealstudio_handler_counts_forsale_only():
    html = (FX / "dealstudio" / "rpm_cards.html").read_text()
    w3.DISPLAYED.clear()
    out = ds.handler_dealstudio("https://www.rpmshopsales.com/businesses-for-sale/", html, "rpm", None)
    d = w3.DISPLAYED["rpmshopsales.com"]
    assert d["active_only"] and d["count"] == w3.forsale_count(out)
    sold_html = html.replace("ACTIVE", "SOLD", 1).replace("activeButton", "soldButton", 1)
    w3.DISPLAYED.clear()
    out2 = ds.handler_dealstudio("https://www.rpmshopsales.com/businesses-for-sale/", sold_html, "rpm", None)
    d2 = w3.DISPLAYED["rpmshopsales.com"]
    assert d2["count"] == w3.forsale_count(out2) <= d["count"]


# ---- generic page: stated total includes sold cards -------------------------
PAGE = ("<html><body><div class='n'>153 Results Found</div>"
        + "".join(f"<div class='card'>card {i}</div>" for i in range(6)) + "</body></html>")


def _tracker(total, pages):
    t = DisplayedCountTracker()
    t.add_page(f"<html><div>{total} Results Found</div></html>", count=False)
    for i, (cards, sold) in enumerate(pages):
        t.add_page(f"<html><p>page {i}</p></html>", cards=cards, sold=sold)
    return t


def test_stated_total_minus_sold_when_whole_list_was_read():
    t = _tracker(153, [(100, 20), (53, 17)])
    r = t.result(seen=116)
    assert r["count"] == 116 and r["source"] == "counted"
    assert "includes 37 sold" in r["note"]
    assert t.compare_excludes_sold() is True


def test_stated_total_minus_sold_covers_sold_archive_pages_not_kept():
    # 60 rows kept (29 for sale), 65 more sold cards read but not kept: total 125
    t = _tracker(125, [(60, 31), (65, 65)])
    r = t.result(seen=60)
    assert r["count"] == 29 and r["source"] == "counted"


def test_stated_total_not_subtracted_after_early_stop_or_partial_read():
    t = _tracker(125, [(60, 31)])
    assert t.result(seen=60) is None                    # only 60 of 125 cards read
    t = _tracker(125, [(125, 96)])
    t.note_stop("max_pages")
    assert t.result(seen=125) is None


def test_no_sold_cards_leaves_stated_total_alone():
    t = _tracker(125, [(125, 0)])
    r = t.result(seen=125)
    assert r["count"] == 125 and r["source"] == "stated"


# ---- synergybb (specialized WP-REST) ----------------------------------------
def test_synergybb_displayed_is_total_minus_sold_rows_compared_to_active():
    ls = [{"status": "active"}] * 138 + [{"status": "sold"}] * 222
    dc = {"count": 359, "source": "stated", "text": "Showing 20 of 359 businesses"}
    out = rs._forsale_displayed("wp_synergybb_com", dc, ls)
    active, _ = rs._compared_count("wp_synergybb_com", ls)
    assert out["count"] == 137 and out["source"] == "counted" and active == 138
    assert count_verdict(active, out["count"]) is True


# ---- "Sold Price:" labels are sold cards (abausa.com) -------------------------
def test_sold_price_label_is_not_a_for_sale_card():
    from displayed_count import count_cards
    sold = "".join(f"<div><h3>Sold Biz {i}</h3><p>Sold Price: $1,00{i},000</p></div>" for i in range(5))
    live = "".join(f"<div><h3>Biz {i}</h3><p>Price: $2,00{i},000</p></div>" for i in range(4))
    c = count_cards("<html><body>" + live + sold + "</body></html>")
    assert c and c["count"] == 4
