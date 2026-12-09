"""drwp (2026-12-08): DealRelations own-site widget with json_url (cbiteam.com).

Principle 8: each rejecting/overriding case sits next to input that must still
pass (a broker not in DR_JSON_DOMAINS, a listing whose JSON is unreachable).
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import cr_w3_platforms as c  # noqa: E402
import dealledger_scraper_v6 as v6  # noqa: E402

IDX = "https://cbiteam.com/businesses-for-sale/"


def _link(slug, host="cbiteam.com"):
    return (f"https://{host}/deal-listing/{slug}/?back=https%3A%2F%2Fcbiteam.com%2Fbusinesses-for-sale%2F"
            f"&amp;source&amp;listing_button_text=Inquire&amp;css_source=562280"
            f"&amp;json_url=https://cbiteam.dealrelations.com/listings/{slug}.json?item_id=5282")


def _card(slug, title, price, status="Active", rev="$100,000"):
    return (f'<article class="dr-card"><a class="dr-card__image" href="{_link(slug)}"></a>'
            f'<h3 class="dr-card__title"><a href="{_link(slug)}">{title}</a></h3>'
            f'<div class="dr-card__toprow"><div class="dr-card__price">{price}</div>'
            f'<div class="dr-card__status">{status}</div></div>'
            f'<div class="dr-card__meta">Revenue: {rev}</div>'
            f'<a class="dr-button" href="{_link(slug)}">View Details</a></article>')


def _page(cards, shown):
    return (f'<div class="dr-total">Showing {shown} of 3 listings</div>'
            f'<div class="dr-grid" data-feed-url="https://cbiteam.dealrelations.com/listing_feeds/5282.json">'
            + "".join(cards) + "</div>")


def _json(price, status="Active", office="TULSA", sales="500000.0", profits="90000.0"):
    return json.dumps({"price": price, "link_title": "x", "view_status": status, "sales": sales,
                       "profits": profits, "Office Location": office, "description": "<p>Real &amp; good</p>"})


class _Resp:
    def __init__(self, text, code=200):
        self.text, self.status_code = text, code


class _Sess:
    def __init__(self, js):
        self.js = js

    def get(self, url, timeout=None):
        for k, v in self.js.items():
            if f"/listings/{k}.json" in url:
                return _Resp(v)
        return _Resp("", 404)


class _F:
    def __init__(self, pages, js):
        self.pages, self.session = pages, _Sess(js)

    def fetch(self, url, use_proxy=False):
        for k, v in self.pages.items():
            if k in url:
                return v, "t"
        return "", "t"


def _helpers():
    c.install([], {"make": v6._make_api_listing, "status": v6._ls_lookup,
                   "needs_proxy": lambda d: False, "user_agents": v6.USER_AGENTS,
                   "stable_id": v6.stable_listing_id})


def _run(js, domain_url=IDX):
    _helpers()
    c.time.sleep = lambda *_: None
    p1 = _page([_card("a_one", "A One", "$999", rev="$1"), _card("b_two", "B Two", "$200,000")], 2)
    p2 = _page([_card("c_three", "C Three", "$300,000", status="Under Contract")], 1)
    f = _F({"dl_page=2": p2}, js)
    return c.handler_dealrelations(domain_url, p1, "CBI Team", f)


def test_json_url_only_from_dealrelations_https():
    assert c.dr_json_url(_link("x")) == "https://cbiteam.dealrelations.com/listings/x.json?item_id=5282"
    assert c.dr_json_url("https://cbiteam.com/deal-listing/x/?json_url=https://evil.example/listings/x.json") is None
    assert c.dr_json_url("https://cbiteam.com/deal-listing/x/") is None


def test_cbiteam_canonical_url_json_fields_and_total():
    js = {"a_one": _json(1300000.0), "b_two": _json(200000.0, office="MEM"),
          "c_three": _json(300000.0, status="Under Contract", office="NWA")}
    rows = _run(js)
    assert [r["url"] for r in rows] == [
        f"https://cbiteam.com/deal-listing/{s}/?json_url=https://cbiteam.dealrelations.com/listings/{s}.json?item_id=5282"
        for s in ("a_one", "b_two", "c_three")]
    assert len({r["id"] for r in rows}) == 3
    a, b, k = rows
    assert a["asking_price"] == 1300000.0               # JSON beats the card's "$999"
    assert a["revenue"] == 500000.0 and a["cash_flow"] == 90000.0
    assert (a["city"], a["state"]) == ("Tulsa", "OK") and (b["city"], b["state"]) == ("Memphis", "TN")
    assert k["state"] == "AR" and k["city"] is None
    assert a["description"] == "Real & good"
    assert c.DISPLAYED["cbiteam.com"]["count"] == 3


def test_cbiteam_ids_do_not_depend_on_page_query():
    rows = _run({"a_one": _json(1.0), "b_two": _json(2.0), "c_three": _json(3.0)})
    other = c.dr_identity_url(_link("a_one").replace("562280", "999") + "&dl_page=3", IDX, None)[0]
    assert other == rows[0]["url"]


def test_cbiteam_json_unreachable_falls_back_to_card():
    rows = _run({})                                     # every JSON fetch 404s
    assert len(rows) == 3
    assert rows[1]["asking_price"] == 200000.0 and rows[1]["state"] is None


def test_cbiteam_json_status_drives_status_label():
    rows = _run({"a_one": _json(1.0, status="Sold"), "b_two": _json(2.0), "c_three": _json(3.0)})
    by = {r["url"].split("/deal-listing/")[1].split("/")[0]: r for r in rows}
    assert by["a_one"]["status"] == "sold" and by["b_two"]["status"] == "active"


def test_non_json_domain_widget_unchanged():
    # sunbeltofflorida is a widget domain without DR_JSON_DOMAINS: card values, no JSON fetch
    _helpers()
    c.time.sleep = lambda *_: None
    p1 = _page([_card("a_one", "A One", "$999")], 1).replace("cbiteam.com", "sunbeltofflorida.com")
    f = _F({}, {"a_one": _json(1300000.0)})
    rows = c.handler_dealrelations("https://sunbeltofflorida.com/exclusive-listings/", p1, "x", f)
    assert rows[0]["asking_price"] == 999.0 and rows[0]["state"] is None


def test_cbiteam_id_is_the_bare_path_not_the_json_url_link():
    """drwp-link (2026-12-09): link carries json_url; id must equal the id the bare URL had."""
    rows = _run({"a_one": _json(1.0), "b_two": _json(2.0), "c_three": _json(3.0)})
    assert rows[0]["id"] == v6.stable_listing_id("t", "https://cbiteam.com/deal-listing/a_one/", IDX, "cbiteam.com")
