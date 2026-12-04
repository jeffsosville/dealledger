"""Card layouts added 2026-12-04 for brokers whose titles were a figures line or a
blurb (naz-business, atbcal, preferredbrokers). HTML mirrors each site's structure
as read in Chrome on 2026-12-04."""
import sys
from pathlib import Path

from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from dealledger_scraper_v6 import ListingExtractor, card_selector_override  # noqa: E402


def _rows(html, base, domain):
    soup = BeautifulSoup(html, "html.parser")
    return [r for r in (ListingExtractor.from_card(e, base, domain)
                        for e in soup.select(card_selector_override(domain))) if r]


def _naz(name, ref, price):
    return f"""<div class="x-el c1-1 c1-5u"><div class="x-el"><div><span><img src="a.jpg"></span></div>
 <div class="x-el c1-1"><h4 class="x-el x-el-h4">{name}</h4><h4 class="x-el x-el-h4"></h4></div>
 <div class="x-el c1-1 c1-2"><p><span><strong>{ref}</strong></span></p>
 <p><span><strong>Asking Price :    $  {price}</strong></span></p></div></div></div>"""


def test_naz_title_from_h4():
    html = "<html><body><main>" + _naz("Liquor Store for Sale with Real Estate in Rock County", "2125", "950,000") \
        + _naz("Grocery store for sale with real estate in Racine County, WI", "2288", "750,000") + "</main></body></html>"
    rows = _rows(html, "https://naz-business.com/listings", "naz-business.com")
    assert [r["title"] for r in rows] == ["Liquor Store for Sale with Real Estate in Rock County",
                                          "Grocery store for sale with real estate in Racine County, WI"]
    assert rows[0]["asking_price"] == 950000


def _atb(name, rev, sde, ask, status=""):
    return f"""<article class="listing-row"><div class="listing-row-status"><span class="status-badge">{status}</span></div>
 <div class="listing-row-main"><h4 class="listing-row-name">{name}</h4><p class="listing-row-location">Los Angeles, CA</p></div>
 <div class="listing-row-metrics">
  <div class="row-metric"><span class="row-metric-label">REV</span><span class="row-metric-value">{rev}</span></div>
  <div class="row-metric"><span class="row-metric-label">SDE</span><span class="row-metric-value">{sde}</span></div>
  <div class="row-metric"><span class="row-metric-label">ASKING</span><span class="row-metric-value row-metric-highlight">{ask}</span></div>
 </div></article>"""


def test_atbcal_title_and_figures_by_cell():
    html = "<html><body>" + _atb("Torrance #TOR126", "$275,357", "$208,971", "$345,000", "PENDING") \
        + _atb("Davis #DAV126", "$198,000", "$132,828", "$248,000") + "</body></html>"
    rows = _rows(html, "https://atbcal.com/listings", "atbcal.com")
    assert [r["title"] for r in rows] == ["Torrance #TOR126", "Davis #DAV126"]
    assert (rows[0]["asking_price"], rows[0]["cash_flow"], rows[0]["revenue"]) == (345000, 208971, 275357)


def _post(n, title, slug, blurb):
    return f"""<article class="post-{n} post type-post"><header class="entry-header">
 <h1 class="entry-title"><a href="https://preferredbrokers.com/{slug}/">{title}</a></h1>
 <div class="entry-meta"><span class="posted-on"><a href="https://preferredbrokers.com/{slug}/"><time>June 5, 2017</time></a></span>
 <span class="byline"><a class="url fn n" href="https://preferredbrokers.com/author/admin/">admin</a></span></div></header>
 <div class="entry-content"><p>{blurb}</p></div>
 <footer class="entry-footer"><span class="cat-links"><a href="https://preferredbrokers.com/category/medical-services/">Medical Services</a></span></footer></article>"""


def test_preferredbrokers_title_and_link_from_post():
    html = "<html><body><main>" + _post(666, "Hardwood Flooring Showroom", "hardwood-flooring-showroom",
                                        "This showroom/sales center works with designers, builders and end users. Asking $1,750,000.") \
        + _post(667, "Corporate Team Building Franchise", "corporate-team-building",
                "Corporate team building is a top priority in todays work environment. $900,000.") + "</main></body></html>"
    rows = _rows(html, "https://preferredbrokers.com/listings", "preferredbrokers.com")
    assert [r["title"] for r in rows] == ["Hardwood Flooring Showroom", "Corporate Team Building Franchise"]
    assert rows[0]["url"] == "https://preferredbrokers.com/hardwood-flooring-showroom/"


def _ab(name, pdf, price, rev, status=""):
    return f"""<tr><td class="ninja_column_0 ninja_clmn_nm_tus">{status}</td>
 <td class="ninja_column_1 ninja_clmn_nm_businessdescription"><span><strong>{name}</strong></span><br>
  <small><em>*Price includes Liquor License</em></small><br><strong>Contact Agent:</strong>
  <a href="mailto:agent@arthurberry.com">Randy Limani</a><br>208-639-6172<br>
  <a href="https://arthurberry.com/wp-content/uploads/2026/09/{pdf}"><i class="icon-arrow-down"></i><span>Download Flyer</span></a><br>
  <a href="https://arthurberry.com/non-disclosure-agreement"><i class="icon-info-sign"></i><span>Submit NDA</span></a></td>
 <td class="ninja_column_2 ninja_clmn_nm_price">{price}<br><small>Plus Inventory</small></td>
 <td class="ninja_column_3 ninja_clmn_nm_revenue">{rev}</td>
 <td class="ninja_column_4">Restaurant</td><td class="ninja_column_5">Treasure Valley Idaho</td></tr>"""


def test_arthurberry_title_from_row_not_flyer_link():
    html = ("<html><body><table class='foo-table ninja_footable'><thead><tr><th>Status</th><th>Business Description</th>"
            "<th>Ask Price</th><th>Revenue</th><th>Subtype</th><th>Location</th></tr></thead><tbody>"
            + _ab("ESTABLISHED &amp; PROFITABLE GASTROPUB", "gastropub2.pdf", "$1,875,000*", "$3,177,000")
            + _ab("SPORTS PUB AND GRILL", "sportspub.pdf", "$500,000", "$2,021,186", "UPDATE")
            + "</tbody></table></body></html>")
    rows = _rows(html, "https://arthurberry.com/businesses-for-sale/food-and-beverage/", "arthurberry.com")
    assert [r["title"].upper() for r in rows] == ["ESTABLISHED & PROFITABLE GASTROPUB", "SPORTS PUB AND GRILL"]
    assert rows[0]["url"].endswith("gastropub2.pdf")
    assert (rows[0]["asking_price"], rows[0]["revenue"]) == (1875000, 3177000)


def _ps(n, title, slug, badge):
    return f"""<div class="js-es-listing es-listing es-listing--{n}"><div class="es-listing__image">
 <ul class="es-badges es-badges--rounded"><li class="es-badge"><a href="https://psbroker.com/es_label/x/">{badge}</a></li></ul>
 <div class="es-listing__image__background"><a class="es-listings__image__link" href="https://psbroker.com/property/{slug}/"></a></div></div>
 <div class="es-listing__content"><div class="es-listing__content__inner"><div class="es-listing__content__left">
 <h3 class="es-listing__title"><a href="https://psbroker.com/property/{slug}/">{title}</a></h3>
 <p class="es-excerpt">Small Animal Veterinary Hospital for Sale. $1.22M Revenue | Solo DVM 2,800 sq ft | 3 Exam Rooms</p>
 </div></div></div></div>"""


def test_psbroker_sold_badge_and_title():
    html = "<html><body>" + _ps(906, "Macomb County, Michigan | MI10", "macomb-county-michigan-mi10", "SOLD!") \
        + _ps(907, "Muskegon County, Michigan | MI12", "muskegon-county-michigan-mi12", "ACTIVE") + "</body></html>"
    rows = _rows(html, "https://psbroker.com/property-category/all-veterinary-practices-for-sale", "psbroker.com")
    by = {r["title"]: r for r in rows}
    assert by["Macomb County, Michigan | MI10"]["status"] == "sold"
    assert by["Muskegon County, Michigan | MI12"].get("status", "active") == "active"


def test_single_vertical_defaults():
    from broker_vertical import broker_default_vertical
    assert broker_default_vertical("psbroker.com", "Muskegon County, Michigan | MI12") == "pet"
    assert broker_default_vertical("atbcal.com", "Torrance #TOR126") == "accounting"
