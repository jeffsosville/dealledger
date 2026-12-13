"""j2b 2026-12-12: WP blog-post card links, <link rel=next>, Key Money price label."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
from bs4 import BeautifulSoup  # noqa: E402
import dealledger_scraper_v6 as v  # noqa: E402

CARD = ('<div class="entry-container"><header><div class="cat-links"><a href="https://x.com/category/listings/">'
        'Listings</a></div><h2 class="entry-title"><a href="https://x.com/2026/11/11/501-hudson-street/" '
        'rel="bookmark">501 Hudson Street</a></h2></header></div>')


def test_wp_post_card_uses_title_link_not_category_chip():
    el = BeautifulSoup(CARD, "html.parser").select_one("div.entry-container")
    assert v._best_detail_link(el, "https://x.com/category/listings/") == "https://x.com/2026/11/11/501-hudson-street/"


def test_head_link_rel_next():
    s = BeautifulSoup('<html><head><link rel="next" href="https://x.com/category/listings/page/2/"></head><body></body></html>',
                      "html.parser")
    assert v.PaginationHandler.find_next_page(s, "https://x.com/category/listings/") == "https://x.com/category/listings/page/2/"


def test_key_money_is_the_price_rent_is_not():
    t = "Key Money: $375,000 | Rent: Available Upon Request | Size: 984 Sq. Ft."
    assert v.labelled_asking_price(t, skip_qualified=True) == 375000.0
    t2 = "Key Money: Upon Request | Rent: $5,200/Month | Size: 600 Sq. Ft."
    assert v.labelled_asking_price(t2, skip_qualified=True) is None
