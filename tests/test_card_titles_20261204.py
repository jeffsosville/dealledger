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
