"""J10 2026-12-12: Thrive Financial Group sitemap + labelled detail fields (fixtures saved Dec 12)."""
import glob, os, sys
HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
import thrive_scraper as T

FX = os.path.join(HERE, "fixtures", "thrive")


def run():
    pages = {os.path.basename(f)[:-5]: open(f).read() for f in glob.glob(os.path.join(FX, "*.html"))
             if not f.endswith("sitemap.xml")}
    return T.ThriveScraper().scrape("thrive", sitemap=open(os.path.join(FX, "listing-sitemap.xml")).read(), pages=pages)


def test_sitemap_skips_index():
    urls = T.sitemap_urls(open(os.path.join(FX, "listing-sitemap.xml")).read())
    assert len(urls) == 17 and "https://thrivefinancialgrp.com/listing/" not in urls
    assert T.sitemap_urls("<loc>https://www.bizbuysell.com/listing/x/</loc><loc>https://other.com/listing/y/</loc>") == []


def test_count_and_labelled_fields():
    rows = {r["listing_url"].rstrip("/").rsplit("/", 1)[-1]: r for r in run()}
    assert len(rows) == 17 and T.ThriveScraper.last_displayed["count"] == 17
    b = rows["cpa-practice-for-sale-in-baltimore-county-md"]
    assert (b["price"], b["revenue"], b["cash_flow"], b["state"], b["broker_status_text"]) == (1950000, 1480000, 602000, "MD", "New")
    u = rows["accounting-practice-for-sale-in-utah-county-ut"]
    assert (u["price"], u["revenue"], u["cash_flow"], u["status"], u["broker_status_text"]) == (5250000, 3551000, 868000, "active", "Under Contract")
    g = rows["accounting-practice-for-sale-in-gloucester-county-nj"]
    assert g["price"] == 675000 and g["broker_status_text"] is None and g["status"] == "active"
    v = rows["virtual-cpa-firm-for-sale"]
    assert v["state"] is None and v["price"] == 1200000


def test_price_conflicts_use_labelled_price():
    rows = {r["listing_url"].rstrip("/").rsplit("/", 1)[-1]: r for r in run()}
    bk = rows["accounting-practice-for-sale-in-bucks-county-pa"]
    assert bk["price"] == 725000 and "PRICE CONFLICT" in bk["financials_text"] and "$805,000" in bk["financials_text"]
    assert rows["tax-practice-for-sale-in-northbrook-il"]["price"] == 1125000


def test_sold_label_not_active():
    html = open(os.path.join(FX, "accounting-practice-for-sale-in-phoenix-az.html")).read().replace("Under Contract", "Sold", 1)
    d = T.parse_detail(html, "https://thrivefinancialgrp.com/listing/x/")
    r = T.to_row(d)
    assert r["status"] == "sold" and r["price"] is None and r["broker_status_text"] == "Sold"


def test_incomplete_read_claims_no_count():
    T.ThriveScraper().scrape("thrive", sitemap=open(os.path.join(FX, "listing-sitemap.xml")).read(), pages={})
    assert T.ThriveScraper.last_displayed is None


def test_no_marketplace_links_stored():
    assert not any("bizbuysell" in str(r).lower() for r in run())


def test_missing_price_label_uses_stated_asking_price():
    rows = {r["listing_url"].rstrip("/").rsplit("/", 1)[-1]: r for r in run()}
    c = rows["cfo-advisory-practice-for-sale"]
    assert c["price"] == 1900000 and c["revenue"] == 1465000 and c["cash_flow"] == 326000 and c["state"] is None
    assert "no Price label" in c["financials_text"] and c["broker_status_text"] is None
