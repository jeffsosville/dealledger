"""J8d4 (2026-12-12): okcorporate / crestrealtyutah card layouts + five own-roster readers (fixtures saved Dec 12)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from bs4 import BeautifulSoup  # noqa: E402

import dealledger_scraper_v6 as v6  # noqa: E402
import j8d4_scrapers as j  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def fx(n):
    return open(os.path.join(FIX, n), encoding="utf-8").read()


def card_rows(fixture, base, domain):
    soup = BeautifulSoup(fx(fixture), "html.parser")
    sel = v6.card_layout(domain)["card"]
    return [x for x in (v6.ListingExtractor.from_card(c, base, "x") for c in soup.select(sel)) if x]


def test_okcorporate_one_active_glass_one_sold_electrical():
    r = card_rows("j8d4_okc.html", "https://www.okcorporate.com/business-for-sale/", "okcorporate.com")
    assert len(r) == 2
    by = {x["status"]: x for x in r}
    assert "Glass" in by["active"]["title"] and by["active"]["asking_price"] == 895000
    assert "Electrical" in by["sold"]["title"]
    assert len({x["url"] for x in r}) == 2


def test_crest_two_business_cards_with_detail_urls():
    r = card_rows("j8d4_crest.html", "https://crestrealtyutah.com/category/business-sale/", "crestrealtyutah.com")
    assert len(r) == 2 and all(x["url"].startswith("https://crestrealtyutah.com/") for x in r)


def test_arch_five_in_scope_playroom_held_sold_dropped():
    s = j.ArchScraper()
    rows = s.scrape(html=fx("j8d4_arch.html"))
    assert len(rows) == 5 and len({r["listing_url"] for r in rows}) == 5
    assert s.skipped == ["Indoor Playroom & Learning Center"]
    assert sorted(r["price"] for r in rows if r["price"]) == [199000, 199950, 3250000]
    assert j.ArchScraper.last_displayed["count"] == 5


def test_pageolson_two_teasers():
    rows = j.PageOlsonScraper().scrape(html=fx("j8d4_pageolson.html"))
    assert len(rows) == 2 and len({r["listing_url"] for r in rows}) == 2
    wd = [r for r in rows if r["title"].startswith("Wholesale")][0]
    assert (wd["revenue"], wd["cash_flow"], wd["price"]) == (4600000, 600000, None)


def test_thriveacq_sitemap_deal_pages_only():
    urls = j.thriveacq_sitemap_urls(fx("j8d4_thrive_sitemap.xml"))
    assert any(u.endswith("/profitable-meat-and-deli-business-for-sale/") for u in urls)
    pages = {"sitemap": fx("j8d4_thrive_sitemap.xml"),
             "https://thriveacquisition.com/seller-questions/profitable-meat-and-deli-business-for-sale/": fx("j8d4_thrive_1.html"),
             "https://thriveacquisition.com/seller-questions/turnkey-business-the-flower-cart-llc-and-real-estate/": fx("j8d4_thrive_2.html")}
    for u in urls:
        pages.setdefault(u, "<html><h1>Seller question</h1><p>no price here</p></html>")
    rows = j.ThriveAcquisitionScraper().scrape(pages=pages)
    assert sorted(r["price"] for r in rows) == [277500, 475000]
    fc = [r for r in rows if r["price"] == 277500][0]
    assert (fc["cash_flow"], fc["revenue"], fc["state"]) == (55391, 334000, "MI")


def test_bluestone_17_current_sold_rows_dropped_photoless_row_kept():
    rows = j.BluestoneScraper().scrape(html=fx("j8d4_bluestone.html"))
    assert len(rows) == 17 and len({r["listing_url"] for r in rows}) == 17
    assert any("Restaurant business for sale in Bethlehem" in r["title"] for r in rows)
    assert sorted(r["price"] for r in rows)[-1] == 27228000


def test_calbridge_for_sale_tab_minus_leases_and_space():
    s = j.CalbridgeScraper()
    rows = s.scrape(html=fx("j8d4_calb.html"))
    assert len(rows) == 11 and len(s.skipped) == 3
    assert not any("Lease" in r["title"] or "Sushi" in r["title"] for r in rows)
    assert [r["state"] for r in rows if "Tous Les Jours" in r["title"]] == ["CO"]
