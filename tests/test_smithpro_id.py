"""thesmithpro.com: /listings/<slug>/<position>/<per-load token> - the id keys on the slug."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
import dealledger_scraper_v6 as v6  # noqa: E402

BASE = "https://thesmithpro.com/davids-all-current-listings/"


def _id(url, title="Coffee Shop"):
    return v6.stable_listing_id(title, url, BASE, "thesmithpro.com")


def test_id_ignores_position_and_token():
    a = _id("https://thesmithpro.com/listings/coffee-shop-w-drive-thru/2/avhL")
    b = _id("https://thesmithpro.com/listings/coffee-shop-w-drive-thru/7/0XKv")
    assert a == b


def test_different_slugs_differ_and_www_matches():
    a = _id("https://thesmithpro.com/listings/pizza-a/0/avhL")
    assert a != _id("https://thesmithpro.com/listings/pizza-b/0/avhL")
    assert a == _id("https://www.thesmithpro.com/listings/pizza-a/3/zzzz")


def test_unmatched_url_is_left_alone():
    u = "https://thesmithpro.com/about-david/"
    assert v6.listing_id_key(u) == u
