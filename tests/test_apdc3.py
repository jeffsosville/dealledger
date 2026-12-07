"""apd-c3 (2026-12-06): cabizopps, chiroequity, graphicartsadvisors, cpasales, businessacquisition readers."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
import cr_w3_platforms as w3  # noqa: E402
import rv_apdc3 as ap  # noqa: E402

FX = Path(__file__).parent / "fixtures"


def _make(monkeypatch):
    monkeypatch.setattr(w3, "_H", {"make": lambda base, name, title, detail_url=None, **kw: dict(
        title=title, url=detail_url, **kw),
        "status": lambda t, d: ("sold", "SOLD") if "sold" in t.lower() else None})


CABI = """
<div class="et_pb_text_inner"><h1>Active Listings</h1></div>
<div class="et_pb_text_inner"><h1>Active Listings</h1><p>Please see our current list of active business listings.</p></div>
<div class="et_pb_text_inner"><p><a href="https://cabizopps.com/contact-us/">Security Guard and Patrol Business</a></p><h4>$565,000</h4><p>Northern California </p></div>
<div class="et_pb_text_inner"><p><a href="https://cabizopps.com/contact-us/">Fantastic Sams Franchises</a></p><h4>$125,000</h4><p>(3 within the Coachella Valley)</p><p>Coachella Valley</p></div>
<div class="et_pb_text_inner"><h1>Sold Listings</h1><p>Please see our current list of sold business listings.</p></div>
<div class="et_pb_text_inner"><p>The Beer Hunter, La Quinta, CA.</p></div>
"""


def test_cabizopps_active_tiles_only_distinct_ids(monkeypatch):
    _make(monkeypatch)
    rows = ap.handler_cabizopps("https://cabizopps.com/active-listing/", CABI, "x", None)
    assert [r["title"] for r in rows] == ["Security Guard and Patrol Business", "Fantastic Sams Franchises"]
    assert len({r["url"] for r in rows}) == 2 and rows[0]["asking_price"] == 565000.0
    assert ap.handler_cabizopps("https://other.com/", CABI, "x", None) is None


CHIRO = """<h2>Practices for Sale</h2>
<p><strong>Practice for Sale: Overland Park, Kansas</strong></p> A fine practice. Contact me.<hr>
<p><img src="images/sold.png" style="position:absolute;"><strong>Practice for Sale: Littleton, CO</strong></p> Gone.<hr>
<p><strong>Practice for Sale: Apex, NC </strong></p> Another.<hr>
<p><img src="images/sold.png"> unnamed sold block</p><hr><!-- InstanceEndEditable -->"""


def test_chiroequity_skips_sold_block(monkeypatch):
    _make(monkeypatch)
    rows = ap.handler_chiroequity("https://chiroequity.com/practicesforsale.html", CHIRO, "x", None)
    assert [r["source_listing_id"] for r in rows] == ["overland-park-kansas", "apex-nc"]
    assert rows[0]["state"] == "KS" and rows[1]["state"] == "NC"


def _rep(items):
    return '<div class="wixui-repeater">' + "".join(
        f'<div class="wixui-repeater__item"><h6>{t}</h6><p>{d}</p></div>' for t, d in items) + "</div>"


GAA = (_rep([("Print Co for Sale - $9.4 million revenue, Northeast", "d1")])
       + "<h6>Selected Companies for Sale</h6>" + _rep([("Print Co for Sale - $9.4 million revenue, Northeast", "d1"),
                                                         ("Book Co for Sale - $6.0 million revenue, Eastern US", "d2")])
       + "<h6>For Sale - Under Letter of Intent</h6>" + _rep([("Commercial Co for Sale UNDER LOI - $3.3 million revenue, VA.", "d3")])
       + "<h6>For Sale - Coming Soon</h6>" + _rep([("Midwest Co - $24+ million revenue, Midwest.", "d4")])
       + "<h6>Recently Sold</h6>" + _rep([("Brody Printing - Acquired by GHP", "d5")]))


def test_gaa_sections_dedupe_and_status_free_identity(monkeypatch):
    _make(monkeypatch)
    rows = ap.handler_gaa("https://www.graphicartsadvisors.com/buyer-ops", GAA, "x", None)
    assert len(rows) == 3                                  # 2 for sale + 1 under LOI; soon / sold / repeated not emitted
    loi = [r for r in rows if r.get("broker_status_text")][0]
    assert "loi" not in loi["source_listing_id"] and loi["revenue"] == 3300000.0
    assert ap.handler_gaa("https://x.com/", GAA, "x", None) is None


CPA_CSV = ('Location,Status,Sales Price\nMore Practices Available Soon,,\n'
           '"{""type"":""PageLink"",""text"":""Ft Myers area"",""pageId"":""#jnxf5"",""cellType"":""complex""}",Now Available ,"$1,299,000"\n'
           '"{""type"":""PageLink"",""text"":""Tucson, AZ"",""pageId"":""#rg424"",""cellType"":""complex""}",Closing Late December,"$1,600,000"\n'
           '"{""type"":""PageLink"",""text"":""Boston"",""pageId"":""#g4akt"",""cellType"":""complex""}",On Hold,"$1,500,000"\n'
           '"{""type"":""PageLink"",""text"":""Old one"",""pageId"":""#l375l"",""cellType"":""complex""}",S O L D,"$500,000"\n')
CPA_PAGE = 'x "csvString":' + json.dumps(CPA_CSV) + ',"y":1'


def test_cpasales_csv_rows_and_status():
    pages = {"jnxf5": ("Ft Myers", "ft-myers-area"), "rg424": ("T", "tucson"), "g4akt": ("B", "boston"), "l375l": ("O", "old")}
    rows = ap.cpa_rows(ap.cpa_csv_rows(CPA_PAGE), pages, "practices-florida")
    assert [r["text"] for r in rows] == ["Ft Myers area", "Tucson, AZ", "Boston", "Old one"]   # "Available Soon" row is not a listing
    assert [ap.cpa_status(r["status"])[0] for r in rows] == ["active", "active", "inactive", "sold"]
    assert rows[0]["detail"] == "ft-myers-area"


def test_cpasales_table_comp_and_regions():
    pg = '<div id="comp-j15gmulo" class="x"><iframe class="UkML6" title="Table Master" aria-label="Table Master"'
    assert ap.cpa_table_comp(pg) == "comp-j15gmulo" and ap.cpa_table_comp("<p>none</p>") is None
    home = ('<a href="https://www.cpasales.com/practices-florida">a</a><a href="https://www.cpasales.com/join-us">b</a>'
            '<a href="https://www.cpasales.com/practices-florida">c</a><a href="https://www.cpasales.com/midwest-practices">d</a>')
    assert ap.cpa_regions(home) == ["practices-florida", "midwest-practices"]


def test_cpasales_failed_region_emits_nothing(monkeypatch):
    _make(monkeypatch)

    class R:
        def __init__(self, text="", code=200, js=None):
            self.text, self.status_code, self._js = text, code, js

        def json(self):
            return self._js

    home = '"abcde":{"pageId":"abcde","title":"T","pageUriSEO":"practices-florida"} href="https://www.cpasales.com/practices-florida"'

    class S:
        headers = {}

        def get(self, u, **kw):
            if u.endswith("/practices-for-sale"):
                return R(home)
            if "access-tokens" in u:
                return R(js={"apps": {ap.CPA_APP: {"instance": "i"}}})
            return R("<p>no table</p>")

    monkeypatch.setattr(ap.requests, "Session", lambda: S())
    monkeypatch.setattr(ap.time, "sleep", lambda s: None)
    assert ap.handler_cpasales("https://www.cpasales.com/practices-for-sale", "", "x", None) is None


def test_businessacquisition_fragment():
    cards, total = ap.parse_ba((FX / "ba_crm_fragment.html").read_text())
    assert total == 3 and len(cards) == 3
    c = cards[0]
    assert c["num"] == "296" and c["price"] == "$750,000" and c["loc"] == "Palm Beach"
    assert c["title"].startswith("Established Light Manufacturing")
