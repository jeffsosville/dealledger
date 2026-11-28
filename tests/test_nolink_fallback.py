"""No-link fallback cards (2026-11-28): drop on a mixed page, never invent a
paginated listing URL, keep decision-4 inline brokers (principle 8)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
import dealledger_scraper_v6 as v6  # noqa: E402
from dealledger_scraper_v6 import (  # noqa: E402
    assign_synthetic_urls, drop_nolink_fallback_cards, is_paginated_url,
    stable_listing_id,
)

IDX = "https://example-broker.com/listings"


def card(title, url, specific, domain="example-broker.com", marker=None):
    c = {"id": stable_listing_id(title, url, url if not specific else IDX, domain),
         "title": title, "url": url, "url_is_listing_specific": specific}
    if marker is not None:
        c[v6._SYNTH_FLAG] = marker
    return c


def linked(n):
    return [card(f"L{i}", f"{IDX}/biz-{i}", True) for i in range(n)]


def test_is_paginated_url():
    for u in ("https://a.com/x?page=2", "https://a.com/business?page=3&data=10",
              "https://a.com/RouteList.aspx?page=4", "https://a.com/listings/page/2/",
              "https://a.com/x?start=20", "https://a.com/x?offset=10"):
        assert is_paginated_url(u), u
    for u in ("https://a.com/business-directory", "https://a.com/listings/biz-1", ""):
        assert not is_paginated_url(u), u


# ---- must pass -----------------------------------------------------------
def test_all_inline_broker_kept():
    cards = [card(f"T{i}", IDX, False) for i in range(20)]
    ids = [c["id"] for c in cards]
    out = drop_nolink_fallback_cards(cards, IDX)
    assert len(cards) == 20 and [c["id"] for c in cards] == ids
    assert not any(out.values())


def test_gated_synthetic_broker_untouched():
    cards = [card(f"T{i}", IDX, False, marker={"ref": None}) for i in range(5)] + linked(8)
    drop_nolink_fallback_cards(cards, IDX)
    assert len(cards) == 13
    assign_synthetic_urls(cards, IDX)
    assert sum("#dl-" in c["url"] for c in cards) == 5


def test_normal_detail_link_broker_untouched():
    cards = linked(30)
    drop_nolink_fallback_cards(cards, IDX)
    assert len(cards) == 30


def test_few_linked_not_mixed():
    cards = linked(2) + [card(f"T{i}", IDX, False) for i in range(10)]
    drop_nolink_fallback_cards(cards, IDX)
    assert len(cards) == 12


def test_minority_linked_inline_kept():
    cards = linked(12) + [card(f"T{i}", IDX, False) for i in range(63)]  # liberty shape
    drop_nolink_fallback_cards(cards, IDX)
    assert len(cards) == 75


def test_unique_url_unflagged_card_kept():
    cards = linked(6) + [card("odd", f"{IDX}/own-page", False)]
    drop_nolink_fallback_cards(cards, IDX)
    assert len(cards) == 7


def test_inline_paginated_rewritten_not_dropped_id_unchanged():
    p2 = "https://example-broker.com/listings/page/2/"
    cards = [card(f"T{i}", IDX, False) for i in range(4)] + [card(f"P{i}", p2, False) for i in range(4)]
    ids = [c["id"] for c in cards]
    out = drop_nolink_fallback_cards(cards, IDX)
    assert out["rewritten_paginated"] == 4 and len(cards) == 8
    assert [c["id"] for c in cards] == ids
    assert all(c["url"] == IDX for c in cards)


def test_drop_paginated_inline_switch(monkeypatch):
    monkeypatch.setattr(v6, "DROP_PAGINATED_INLINE", True)
    cards = [card("T", IDX, False), card("P", IDX + "?page=2", False)]
    out = drop_nolink_fallback_cards(cards, IDX)
    assert out["dropped_paginated"] == 1 and [c["title"] for c in cards] == ["T"]


# ---- must drop -----------------------------------------------------------
def test_mixed_page_drops_nolink_cards():
    cards = linked(9) + [card("nav tile", IDX, False)]
    out = drop_nolink_fallback_cards(cards, IDX)
    assert out["dropped_mixed"] == 1 and len(cards) == 9
    assert all(c["url_is_listing_specific"] for c in cards)


def test_is_mixed_page():
    assert v6.is_mixed_page(linked(9) + [card("n", IDX, False)])
    assert not v6.is_mixed_page(linked(2) + [card("n", IDX, False)])
    assert not v6.is_mixed_page(linked(12) + [card(f"n{i}", IDX, False) for i in range(63)])
    assert not v6.is_mixed_page([card(f"n{i}", IDX, False) for i in range(20)])


def test_mixed_trailing_slash_fallback_dropped():
    cards = linked(9) + [card("nav", IDX + "/", False)]
    out = drop_nolink_fallback_cards(cards, IDX)
    assert out["dropped_mixed"] == 1 and len(cards) == 9


def test_mixed_paginated_fallback_dropped():
    cards = linked(10) + [card("x", IDX + "?page=3&data=10", False)]
    out = drop_nolink_fallback_cards(cards, IDX)
    assert out["dropped_mixed"] == 1 and len(cards) == 10


def test_mixed_does_not_touch_gated_marker_cards():
    cards = linked(9) + [card("g", IDX, False, marker={"ref": None})]
    drop_nolink_fallback_cards(cards, IDX)
    assert len(cards) == 10
