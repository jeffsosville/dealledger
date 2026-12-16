"""Grady Collins' five brokers (2026-12-15): Keate index-table figures, bbrokers labelled price,
Lexington table columns, Impact accordion + Sale Pending, ADS out of the default run.
HTML here is built from the pages' printed values, not saved page source."""
import os
import sys

from bs4 import BeautifulSoup

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))

import dealledger_scraper_v6 as v6  # noqa: E402
import inline_teaser_scraper as I  # noqa: E402
import run_specialized as R  # noqa: E402
import specialized_scrapers as S  # noqa: E402

K = "https://www.keatepartners.com/business_listings/"
_K = [("S-2762", "s-2760-2", "Dry Cleaning Company – With Real Estate", "$299,000", "$199,327", "$43,332", "Active"),
      ("S-2733", "s-2733", "Greater Dayton Area Auto Repair With Property", "$359,000", "$951,667", "$81,749", "Active"),
      ("R-2763", "r-2763", "Greater Cincinnati Specialty Ethnic Market", "$170,000 plus inventory", "$1,103,914", "$65,250", "Active"),
      ("F-2765", "f-2765", "Cincinnati Food Service Company", "$1,250,000", "$1,689,049", "$355,758", "Active")]


def _keate_html(asking="Asking"):
    body = "".join(f'<tr><td>{i}</td><td><a href="{K}{s}/">{t}</a></td><td>{p}</td><td>{r}</td><td>{c}</td>'
                   f'<td>Service</td><td>{st}</td></tr>' for i, s, t, p, r, c, st in _K)
    return (f'<table id="tablepress-1"><thead><tr><th>Listing ID</th><th>Description</th><th>{asking}</th>'
            f'<th>Revenue</th><th>Cash Flow</th><th>Industry</th><th>Status</th></tr></thead><tbody>{body}'
            '<tr><td>R-2766</td><td>Furniture Distribution Company</td><td></td><td></td><td></td><td>Retail</td>'
            '<td>Coming Soon</td></tr></tbody></table><h2>Recent Businesses Sold</h2><table><tr><th>Description</th>'
            '<th>Asking</th></tr><tr><td>Flooring Company</td><td>$385,000</td></tr></table>')


def _keate_rows(html):
    w = S.WPRestScraper("www.keatepartners.com", "business_listings", index_url="https://x/")
    w._fetch_index_pages = lambda *a, **k: [("https://www.keatepartners.com/business-listings/", html)]
    rows = [w._parse({"link": f"{K}{s}/", "slug": s, "title": {"rendered": t}}, "50107")
            for _, s, t, *_ in _K] + [w._parse({"link": K + "s-1/", "slug": "s-1", "title": {"rendered": "Old Gone Company"}}, "50107")]
    w._apply_index(rows, verbose=False)
    return {r["wp_slug"]: r for r in rows}


def test_keate_figures_come_from_table_headers():
    r = _keate_rows(_keate_html())
    assert (r["s-2733"]["price"], r["s-2733"]["revenue"], r["s-2733"]["cash_flow"]) == (359000, 951667, 81749)
    assert r["r-2763"]["price"] == 170000
    assert all(r[s]["status"] == "active" for _, s, *_ in _K)
    assert r["s-1"]["status"] != "active"                      # not on the live page
    hook = R.BROKERS["wp_keatepartners_com"]["displayed"]()
    assert hook["count"] == 4                                  # Coming Soon and sold table not counted


def test_keate_no_price_header_means_no_guess():
    r = _keate_rows(_keate_html(asking="Fee"))
    assert r["s-2733"]["price"] is None


def test_misaligned_or_malformed_row_is_not_guessed():
    t = BeautifulSoup("<table><tr><th>Name</th><th>Asking</th></tr><tr><td colspan=2>$5,000</td></tr>"
                      "<tr><td>Fab Shop</td><td>$2,200,00</td></tr></table>", "html.parser").find_all("tr")
    assert S.index_table_row(t[1]) is None
    assert S.index_table_row(t[2])["price"] is None


def test_bbrokers_price_is_the_label_not_the_title_figure():
    def card(title, blurb, price, cf):
        return BeautifulSoup(f'<div class="listing"><h3><a href="https://bbrokers.com/listing/x-y-z/">{title}</a></h3>'
                             f'<p>Kentucky</p><p>Price: {price}</p><p>Cash Flow: {cf}</p><p>{blurb}</p></div>', "html.parser").div
    page = "https://bbrokers.com/businesses-for-sale/"
    a = v6.ListingExtractor.from_card(card("Established Window &amp; Home Improvement Company- Over $5.5M in Sales", "",
                                           "$2,499,000.00", "$472,038.00"), page, "BB&C")
    b = v6.ListingExtractor.from_card(card("Convenience Store, Restaurant &amp; Fuel Station", "Offered at $399,000",
                                           "$389,000", "$23,537.00"), page, "BB&C")
    assert (a["asking_price"], b["asking_price"]) == (2499000, 389000)


LEX = [("Weight Loss/Spa Business", "$3,500,000", "$800,000", "$3,200,000"),
       ("Metals Manufacturing/Fabrication", "$6,000,000", "$600,000", "$2,950,000"),
       ("Window/Door Replacement", "$1,500,000", "$350,000", "$1,195,000"),
       ("Supply Distributor", "$2,100,000", "$250,000", "$950,000"),
       ("**SOLD** Research Business", "$1,700,000", "$250,000", "$350,000"),
       ("**SOLD** Industrial Repair", "$1,300,000", "$150,000", "$275,000"),
       ("**SOLD** Vacation Rental Business", "$1,400,000", "$400,000", "$1,100,000"),
       ("HVAC", "$600,000", "$95,000", "$250,000"), ("Sports Camps", "$200,000", "$35,000", "$125,000"),
       ("**SOLD** Sports Distributor", "$985,000", "$150,000", "$450,000"),
       ("**SOLD** Ecommerce/Internet", "$2,300,000", "$300,000", "$750,000")]


def test_lexington_six_active_with_asking_price_not_sales():
    html = ("<table><tr><td>Description</td><td>Annual Sales</td><td>Annual Adjusted Cash Flow</td><td>Asking Price</td></tr>"
            + "".join("<tr>" + "".join(f"<td>{x}</td>" for x in r) + "</tr>" for r in LEX) + "</table>")
    rows = I.InlineTeaserScraper().scrape("lexington", "lexingtonbizbroker", html)
    act = [r for r in rows if r["status"] == "active"]
    assert len(rows) == 11 and len(act) == 6
    assert act[0]["price"] == 3200000 and act[0]["revenue"] == 3500000 and act[0]["cash_flow"] == 800000
    assert len({r["listing_url"] for r in rows}) == 11
    assert all("for Sale" in r["title"] and not r["state"] for r in act)
    assert I.InlineTeaserScraper.last_displayed["lexington"]["count"] == 6
    assert not any(v6.is_site_page(r["title"], r["listing_url"]) for r in rows)


def test_impact_panels_plus_pending_without_double_counting():
    names = ["Multi-Unit Franchise with Exclusive Territory", "Automotive Parts Distributor", "Established Cafe and Bakery",
             "Disaster Restoration &amp; Cleaning Services"]
    html = "".join(f'<div class="vc_tta-panel"><h4 class="vc_tta-panel-title"><span class="vc_tta-title-text">{n}</span></h4>'
                   '<div class="vc_tta-panel-body"><p>A signed Non-Disclosure Agreement (NDA) is required.</p></div></div>' for n in names)
    html += ('<div class="vc_tta-panel"><span class="vc_tta-title-text">How do I buy?</span><div class="vc_tta-panel-body">Call.</div></div>'
             "<h2>Sale Pending</h2><p>Disaster Restoration &amp; Cleaning Services (Kentucky)</p>"
             "<p>Neighborhood Restaurant &amp; Bar (Kentucky)</p><h2>Sold Listings</h2><p>2026</p><p>Electronic Parts Distributor (Kentucky)</p>")
    rows = I.InlineTeaserScraper().scrape("impact", "impactbusinessbrokerage", html)
    assert len(rows) == 5 and all(r["price"] is None for r in rows)
    lab = {r["title"]: r["broker_status_text"] for r in rows}
    assert lab["Disaster Restoration & Cleaning Services"] == "Sale Pending"
    assert lab["Neighborhood Restaurant & Bar"] == "Sale Pending" and rows[-1]["state"] == "KY"
    assert "How do I buy?" not in lab and "Electronic Parts Distributor" not in lab


def test_default_run_excludes_ads_and_impact():
    assert R.BROKERS["ads"]["standalone"] and R.BROKERS["impactbusinessbrokerage"]["standalone"]
    assert not R.BROKERS["lexingtonbizbroker"].get("standalone")  # trial row added 2026-12-16
