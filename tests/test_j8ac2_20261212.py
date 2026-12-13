"""J8 pass 3 part A (j8ac2) 2026-12-12: bizbrothers, kubyco, optometrypracticesales, oakcapitaladvisors,
fortunebta, serafinre (scrapers/j8ac2_scrapers.py)."""
import glob
import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
FIX = os.path.join(HERE, "fixtures")

import j8ac2_scrapers as J  # noqa: E402


def _h(name):
    return open(os.path.join(FIX, name), encoding="utf-8").read()


def test_bizbrothers_cards_prices_and_flagged_placeholders():
    rows = J.BizBrothersScraper().scrape(html=_h("bizbrothers_listings_20261212.html"))
    assert len(rows) == 7 and J.BizBrothersScraper.last_displayed["count"] == 7
    by = {r["title"][:12]: r for r in rows}
    assert by["Profitable G"]["price"] == 4600000 and by["Profitable G"]["cash_flow"] is None   # "Inside Sales" is not cash flow
    assert by["ABSENTEE OWN"]["state"] == "TX"
    assert len(J.BizBrothersScraper.last_stats["flagged"]) == 2          # the two Under Review truck stops
    assert not any("tupelosmb" in r["listing_url"] for r in rows)         # third-party CRM link never stored


def test_kubyco_two_reference_blocks():
    rows = J.KubycoScraper().scrape(html=_h("kubyco_paths_20261212.html"))
    assert [r["listing_url"].split("#")[1] for r in rows] == ["C326MJ04", "C326JD02"]
    assert [r["price"] for r in rows] == [1695000, 7900000]
    assert rows[1]["revenue"] == 7000000 and rows[1]["cash_flow"] == 1000000        # not the F.Y. 2024 income table
    assert all(r["state"] == "AL" for r in rows)


def test_optometry_three_for_sale_five_sold_duplicate_flagged():
    rows = J.OptometryScraper().scrape(html=_h("optometry_listings_20261212.html"))
    act = [r for r in rows if r["status"] == "active"]
    assert len(act) == 3 and len(rows) == 8
    assert sum(1 for r in rows if r["status"] == "sold") == 5
    assert all(r["price"] is None for r in rows)
    assert len(J.OptometryScraper.last_stats["flagged"]) == 1
    assert act[0]["revenue"] == 400000


def test_oak_asking_price_not_annual_sales():
    links = J.parse_oak_index(_h("oak_forsale_20261212.html"))
    assert links == ["https://oakcapitaladvisors.net/documentation/chem-dry-franchises-for-sale/"]
    rows = J.OakScraper().scrape(index_html=_h("oak_forsale_20261212.html"), details={links[0]: _h("oak_detail_20261212.html")})
    assert len(rows) == 1
    r = rows[0]
    assert r["price"] == 250000 and r["revenue"] == 350000 and r["cash_flow"] == 100000 and r["state"] == "NC"


def test_fortunebta_scope():
    cats = {c: _h(f"fortunebta_cat_{c}_20261212.html") for c in J.FB_CATS}
    det = {}
    for f in glob.glob(os.path.join(FIX, "fortunebta_detail_*_20261212.html")):
        det[os.path.basename(f).split("detail_")[1].split("_2026")[0]] = open(f, encoding="utf-8").read()

    class S(J.FortuneBtaScraper):
        def fetch(self, url):
            return det[url.rstrip("/").split("/")[-1][:30].rstrip(".-")]
    J.PAUSE = 0
    rows = S().scrape(cats=cats, details=None) if False else None
    # details keyed by url for the injected path
    byurl = {}
    for c in cats.values():
        for it in J.parse_fb_category(c):
            k = it["url"].rstrip("/").split("/")[-1][:30].rstrip(".-")
            if k in det:
                byurl[it["url"].rstrip("/") + "/"] = det[k]
    rows = J.FortuneBtaScraper().scrape(cats=cats, details=byurl)
    act = [r for r in rows if r["status"] == "active"]
    assert len(act) == 6 and sum(1 for r in rows if r["status"] == "sold") == 20
    titles = " ".join(r["title"] for r in act)
    assert "Mining" not in titles and "Software" not in titles and "Oil" not in titles
    dme = next(r for r in act if r["title"].startswith("Durable"))
    assert dme["price"] == 820000 and dme["revenue"] == 532746 and dme["cash_flow"] == 196182 and dme["state"] == "FL"
    assert len(J.FortuneBtaScraper.last_stats["out"]) == 3


def test_serafin_business_listings_only():
    idx = _h("serafin_inventory_20261212.html")
    slugs = J.parse_sf_index(idx)
    assert len(slugs) == 6 and not any(s.endswith(("sale", "lease")) for s in slugs)
    det = {s: _h(f"serafin_{s}_20261212.html") for s in slugs}
    rows = J.SerafinScraper().scrape(index_html=idx, details=det)
    names = sorted(r["title"] for r in rows)
    assert len(rows) == 4, names
    st = J.SerafinScraper.last_stats
    assert len(st["flagged"]) == 2                       # wedding venue + sports facility (scope unclear)
    early = next(r for r in rows if "Early Education" in r["title"])
    assert early["price"] == 11000000
    assert sum(1 for r in rows if r["price"] is None) == 3
