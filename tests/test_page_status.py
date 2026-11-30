"""tests/test_page_status.py — audit 2026-11-30: a listing page only changes
status on the broker's own label for that listing. Generic "sold" text, site
names, menus and related-listing cards never do.
Run: python3 -m pytest tests/test_page_status.py -q"""
import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from page_status import classify_page, label_from  # noqa: E402


def page(body, title="Acme Business Brokers | Businesses Sold & For Sale", og=None):
    meta = f'<meta property="og:title" content="{og}">' if og else ""
    return f"<html><head><title>{title}</title>{meta}</head><body>{body}</body></html>"


NAV = '<nav><a href="/sold">Sold Listings</a> <a href="/buy">Buy</a></nav>'


def v(html, domain="acme.com", rules=None):
    return classify_page(html, domain, rules)[:2]


# ── generic text is not evidence ──────────────────────────────────────────────

def test_site_title_and_menu_are_not_evidence():
    html = page(NAV + "<main><h1>Pizza Shop in Austin</h1><p>Asking $250,000</p></main>")
    assert v(html)[0] in ("text_hint", "live")
    assert v(html)[0] != "sold_label"


def test_body_prose_is_only_a_hint():
    html = page("<main><h1>Pizza Shop</h1><p>The owner has sold three other shops.</p>"
                "<p>This business has been sold before and rebuilt.</p></main>", title="Pizza Shop")
    assert v(html) == ("text_hint", None)


def test_related_listing_cards_do_not_count():
    html = page("<main><article class='listing status-for-sale'><h1>HVAC Company</h1></article>"
                "<section class='related'><article class='listing listing_status-sold'>"
                "<h2>Other Co</h2><span class='status-sold'>SOLD</span></article></section></main>")
    assert v(html)[0] != "sold_label"


def test_title_containing_sold_inside_a_word_or_phrase_is_not_a_label():
    for h in ("Soldering Equipment Manufacturer", "Sold-Out Bakery With Lines Daily Wait",
              "Closed-Loop Recycling Company", "Pending Sale? No - Fully Available Laundromat"):
        assert v(page(f"<main><h1>{h}</h1></main>", title=h))[0] not in ("sold_label", "label_inactive"), h


# ── the broker's own label is evidence ───────────────────────────────────────

def test_heading_label_sold():
    assert v(page("<main><h1>SOLD - Pizza Shop in Austin</h1></main>")) == ("sold_label", "SOLD")
    assert v(page("<main><h1>Sold! Pizza Shop</h1></main>")) == ("sold_label", "Sold")
    assert v(page("<main><h1>SOLD</h1></main>")) == ("sold_label", "SOLD")


def test_heading_label_under_contract_stays_active():
    assert v(page("<main><h1>UNDER CONTRACT – Established Subway Store</h1></main>")) == \
        ("label_active", "UNDER CONTRACT")


def test_heading_label_off_market_is_inactive_not_sold():
    assert v(page("<main><h1>Off Market: Bagel Shop</h1></main>")) == ("label_inactive", "Off Market")


def test_status_badge_class_and_text():
    assert v(page("<main><h1>HVAC Co</h1><span class='listing-status-sold'>x</span></main>"))[0] == "sold_label"
    assert v(page("<main><h1>HVAC Co</h1><span class='status-badge'>Sale Pending</span></main>")) == \
        ("label_active", "Sale Pending")
    assert v(page("<main><h1>HVAC Co</h1><span class='status-badge'>Under Contract</span></main>"))[0] == \
        "label_active"


def test_own_article_container_class():
    html = page("<main><article class='post listing_status-under-contract'><h1>Med Spa</h1></article></main>")
    assert v(html) == ("label_active", "listing_status-under-contract")
    html = page("<main><article class='post listing_status-sold'><h1>Med Spa</h1></article></main>")
    assert v(html)[0] == "sold_label"


def test_verified_broker_rule():
    rules = {"sunbeltnetwork.com": re.compile(r"\bhas been sold\b", re.I)}
    html = page("<main><h1>Irish Pub</h1><p>This business has been sold.</p></main>")
    assert v(html, "www.sunbeltnetwork.com", rules) == ("sold_label", "has been sold")
    assert v(html, "acme.com", rules)[0] == "text_hint"


def test_expired_follows_shared_vocabulary():
    # listing_status.py decides; reputedbrokerage's domain override is applied there.
    assert label_from("Expired", "acme.com") == ("inactive", "Expired")


def test_plain_page_is_live():
    assert v(page("<main><h1>Laundromat</h1><p>Asking $300,000</p></main>", title="Laundromat")) == ("live", None)
