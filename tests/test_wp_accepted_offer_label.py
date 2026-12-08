"""synergybb.com 'Has Accepted Offer' titles: active + label verbatim (2026-12-08)."""
import os, sys
import pytest
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "scrapers"))
from specialized_scrapers import WPRestScraper  # noqa: E402


def _res(title, slug="x-for-sale"):
    s = WPRestScraper.__new__(WPRestScraper)
    s.domain, s.rest_base, s.status_handlers = "synergybb.com", "listing", []
    item = {"title": {"rendered": title}, "slug": slug, "class_list": ["status-publish"]}
    return s._resolve_status(item, title, {})


@pytest.mark.parametrize("title,label", [
    ("Premier Boutique Law Firm: Has Accepted Offer", "Has Accepted Offer"),
    ("Tax Resolution Company: High Growth &#8211; Has Accepted Offer", "Has Accepted Offer"),
    ("Environmental Consulting Firm — Has Accepted Offer", "Has Accepted Offer"),
    ("Widget Co (Offer Accepted)", "Offer Accepted"),
])
def test_accepted_offer_active_verbatim(title, label):
    assert _res(title) == ("active", "title", label)


@pytest.mark.parametrize("title", [
    "Accepted Offer Consulting Firm", "Acme Plumbing Company", "Acme - Sold"])
def test_non_matches(title):
    st, src, txt = _res(title)
    assert not (st == "active" and txt and "ccepted" in txt)


def test_sold_slug_still_beats_label():
    assert _res("Foo: Has Accepted Offer", slug="foo-sold")[0] == "sold"
