"""Displayed count = for-sale cards only (Available + Pending / Under Contract /
In Escrow). Sold / Closed cards never count, and an "N Results" total that may
include them is not used (2026-12-06).

Fixtures are trimmed live pages (2026-12-06):
  count_forsale_therouteexchange.html  3 Avail + 2 Pending + 5 SOLD route cards
  count_forsale_lbaweb.html            page 1: "Showing 5 Results Out Of 601",
                                       3 Sold + 2 Available cards
  count_forsale_greenlife.html         3 For Sale cards, 1 In Escrow card (a For
                                       Sale card relabelled: the live escrow
                                       page was empty), 2 Sold cards
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))

from displayed_count import (DisplayedCountTracker, count_verdict,  # noqa: E402
                             verdict_label)

FX = Path(__file__).parent / "fixtures"


def _html(name):
    return (FX / name).read_text(errors="ignore")


def _feed(name, sold):
    t = DisplayedCountTracker()
    t.add_page(_html(name), count=False)
    t.add_page(_html(name), sold=sold)
    return t


# ---- therouteexchange: sold cards excluded, pending included ----------------
def test_routeexchange_counts_avail_plus_pending_not_sold():
    t = _feed("count_forsale_therouteexchange.html", sold=5)
    r = t.result(seen=10)
    assert r["source"] == "counted"
    assert r["count"] == 5            # 3 Avail + 2 Pending; 5 SOLD left out
    assert t.compare_excludes_sold()
    assert "5 sold" in r["note"]


def test_routeexchange_without_sold_info_overcounts_as_before():
    # Documents the bug: label count alone includes the sold cards.
    r = _feed("count_forsale_therouteexchange.html", sold=0).result()
    assert r["count"] == 10


def test_routeexchange_verdict_compares_nonsold_rows():
    t = _feed("count_forsale_therouteexchange.html", sold=5)
    r = t.result()
    assert verdict_label(5, r["count"]) == "COMPLETE"        # 5 non-sold rows
    assert verdict_label(10, r["count"]) == "INCOMPLETE_HIGH"  # sold rows included


# ---- lbaweb: "N Results" including sold is not the displayed count ----------
def test_lbaweb_results_total_not_used_when_sold_cards_present():
    h = _html("count_forsale_lbaweb.html")
    assert "Showing" in h and "601" in h
    t = DisplayedCountTracker()
    t.add_page(h, count=False)
    assert t.result()["source"] == "stated"       # the page does say it (pre-fix reading)
    t = _feed("count_forsale_lbaweb.html", sold=3)
    r = t.result(seen=5)
    assert r["source"] == "counted"
    assert r["count"] == 2            # 2 Available; 3 Sold left out
    assert r["count"] not in (5, 601)
    assert "not used" in r["note"] and "sold" in r["note"]
    assert t.compare_excludes_sold()


# ---- greenlife (Houzez): escrow stays, sold never produces a count ----------
def test_greenlife_sold_page_gives_no_total():
    t = _feed("count_forsale_greenlife.html", sold=2)
    r = t.result(seen=4)
    # no per-card price label family on this theme and no stated total:
    # nothing to compare, and certainly not a number that includes the sold cards
    assert r is None or r["count"] <= 4
    assert count_verdict(4, None) is None


# ---- must still pass --------------------------------------------------------
SECTIONED = ("<div><ul><li>For Sale (56)</li><li>Under Contract (16)</li>"
             "<li>Sold (30)</li></ul></div>")


def test_sectioned_for_sale_plus_under_contract_kept_with_sold_cards():
    t = DisplayedCountTracker()
    t.add_page(SECTIONED + "<p>Asking Price: $1</p>" * 4, sold=2)
    r = t.result()
    assert r["count"] == 72 and r["source"] == "stated"


def test_stated_total_kept_when_no_sold_cards():
    t = DisplayedCountTracker()
    t.add_page("<p>Showing 62 items</p>" + "<p>Asking Price: $1</p>" * 4)
    r = t.result()
    assert r["count"] == 62 and r["source"] == "stated"
    assert not t.compare_excludes_sold()


def test_counted_unchanged_without_sold():
    t = DisplayedCountTracker()
    t.add_page("<p>Asking Price: $1</p>" * 7)
    assert t.result()["count"] == 7


# ================= round 2 (2026-12-06) =====================================
from displayed_count import filtered_total, status_facet  # noqa: E402


def test_lbaweb_facet_urls_and_totals():
    page = _html("count_forsale_lbaweb_facet_available.html")
    urls = dict(status_facet(page, "https://www.lbaweb.com/search-result/?status=Status"))
    assert urls["Available"].endswith("search-result/?status=available")
    assert urls["Pending"].endswith("status=pending")
    assert "Sold" not in urls and "For Rent" not in urls and "Withdraw" not in urls
    assert filtered_total(page) == 193
    # the "For Sale" filter on lbaweb is an empty "Not Found" page: 0, not unknown
    assert filtered_total(_html("count_forsale_lbaweb_facet_forsale.html")) == 0


def test_greenlife_facet_array_param():
    page = _html("count_forsale_greenlife_facet.html")
    urls = [u for _, u in status_facet(page, "https://greenlifebusiness.com/status/for-sale/")]
    assert urls == ["https://greenlifebusiness.com/search-result/?status%5B%5D=for-sale",
                    "https://greenlifebusiness.com/search-result/?status%5B%5D=pending"]
    assert filtered_total(page) == 100


def test_facet_total_beats_stated_total_with_sold_and_compares_non_sold():
    t = _feed("count_forsale_lbaweb.html", sold=3)     # "Out Of 601" + sold cards
    t.set_facet(215, "status filter totals: Available 193 + Pending 22")
    r = t.result(seen=8)
    assert r["count"] == 215 and r["source"] == "stated"
    assert t.compare_excludes_sold()
    assert verdict_label(8, r["count"]) == "INCOMPLETE_LOW"   # truncation visible


def test_no_facet_without_status_select():
    assert status_facet(_html("count_forsale_lbaweb.html"), "https://x.com/") == []


def test_counted_figure_withheld_after_early_stop():
    t = _feed("count_forsale_therouteexchange.html", sold=0)
    assert t.result()["source"] == "counted"
    t.note_stop("sold_only p4")
    assert t.result() is None and "stopped early" in t.guard_note


def test_natural_end_stops_do_not_withhold():
    for reason in ("single_page", "no_next p5", "repeat_titles p3", "no_cards p2"):
        t = _feed("count_forsale_therouteexchange.html", sold=0)
        t.note_stop(reason)
        assert t.result()["source"] == "counted"


def test_stated_figure_survives_early_stop():
    t = DisplayedCountTracker()
    t.add_page("<html><body>Showing 40 businesses for sale</body></html>")
    t.note_stop("max_pages")
    r = t.result()
    assert r and r["source"] == "stated"


def test_gillagency_all_sold_reads_zero_complete():
    html = _html("count_forsale_gillagency.html")
    t = DisplayedCountTracker()
    t.add_page(html, count=False)
    t.add_page(html, sold=6)       # V6 classifies every card sold (span.sold)
    r = t.result(seen=0)
    assert r["count"] == 0 and r["source"] == "counted"
    assert verdict_label(0, 0) == "COMPLETE"
    assert verdict_label(2, 0) == "INCOMPLETE_HIGH"
    assert count_verdict(0, None) is None


def test_sold_only_stop_ignored_when_sold_is_its_own_section():
    # therouteexchange.com: Available / Pending / Sold headings, the pager is the
    # Sold section's. The for-sale cards are all on page 1.
    page = ("<h2>Available Routes for Sale</h2>" + "<h2>Pending Routes for Sale</h2>"
            + "<h2>Sold Routes</h2>" + _html("count_forsale_therouteexchange.html"))
    t = DisplayedCountTracker()
    t.add_page(page, sold=5)
    t.note_stop("sold_only p2")
    r = t.result()
    assert r and r["count"] == 5 and t.guard_note is None
    # lbaweb: no section headings -> same stop is withheld
    t2 = _feed("count_forsale_lbaweb.html", sold=3)
    t2.note_stop("sold_only p4")
    assert t2.result() is None


# ================= round 3: compare against ACTIVE rows =====================
def test_is_forsale_row_is_active_only():
    from dealledger_scraper_v6 import _is_forsale_row
    assert _is_forsale_row({"status": "active"}) and _is_forsale_row({})
    assert not _is_forsale_row({"status": "sold"})
    assert not _is_forsale_row({"status": "inactive"})     # OFF Market


def test_card_status_count_replaces_price_label_count():
    # chiscagroup.com: 45 price labels on 64 cards; the active cards are the count
    t = DisplayedCountTracker()
    t.add_page(_html("count_forsale_therouteexchange.html"), sold=36, active=28)
    r = t.result(seen=28)
    assert r["count"] == 28 and r["source"] == "counted" and t.compare_excludes_sold()
    assert verdict_label(28, r["count"]) == "COMPLETE"
    t.note_stop("max_pages")
    assert t.result() is None          # still withheld after an early stop


def test_dealrelations_table_counts_unpriced_rows():
    # loyaltybusinessbrokers.com page 3: 8 listing rows, only 3 show a $ amount.
    # Counting priced rows alone gave 3 (< minimum -> not counted at all).
    from displayed_count import count_cards
    c = count_cards(_html("count_dealrelations_unpriced_rows.html"))
    assert c == {"count": 8, "family": "table_rows"}
