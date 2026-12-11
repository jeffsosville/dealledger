"""truncE2 2026-12-08: bizbuyandsellga premises-lease tag, marigold tracking links."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from specialized_scrapers import WPRestScraper  # noqa: E402
import rv_nodetail  # noqa: E402


def _status(domain, classes):
    s = WPRestScraper(domain, "listing")
    return s._resolve_status({"class_list": classes, "slug": "x"}, "A business for $35K", {})[0]


def test_bizbuyandsellga_leased_and_for_rent_tags_are_not_for_lease():
    assert _status("bizbuyandsellga.com", ["property_status-leased", "property_status-reduced"]) == "active"
    assert _status("bizbuyandsellga.com", ["property_status-for-rent", "property_status-new-listing"]) == "active"


def test_bizbuyandsellga_sold_and_coming_soon_still_apply():
    assert _status("bizbuyandsellga.com", ["property_status-leased", "property_status-sold"]) == "sold"
    assert _status("bizbuyandsellga.com", ["property_status-coming-soon"]) == "DROP"


def test_other_domains_still_drop_leased():
    assert _status("example-broker.com", ["property_status-leased"]) == "DROP"
    assert _status("example-broker.com", ["property_status-for-rent"]) == "DROP"


def test_marigold_index_accepts_campaign_monitor_links():
    html = ('<div class="entry-content"><ul>'
            '<li><a href="https://marigoldresources.createsend1.com/t/y-i-fkklyut-l-o/">A</a></li>'
            '<li><a href="https://public.3.basecamp.com/p/abc123">B</a></li>'
            '<li><a href="https://www.bizbuysell.com/business-broker/x/">C</a></li></ul></div>')
    links, _ = rv_nodetail.parse_marigold_index(html, "https://www.marigoldresources.com/for-sale/")
    assert [h for h, _l in links] == ["https://marigoldresources.createsend1.com/t/y-i-fkklyut-l-o/",
                                      "https://public.3.basecamp.com/p/abc123"]
