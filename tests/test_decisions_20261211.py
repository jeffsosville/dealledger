"""Jeff's decisions 2026-12-11: iba e-commerce titles out; choicetransitions agent -> contact_name."""
import os, sys
HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
import dealledger_scraper_v6 as v6
import dental_choice_scraper as d


def test_iba_ecommerce_titles_skipped():
    rx = v6.TITLE_SKIP_DOMAINS["indianabusinessadvisors.com"]
    import re
    for t in ("E-Commerce Business", "E-Commerce Custom Embroidered & Printed Apparel", "Ecommerce Store"):
        assert any(re.search(r, t, re.I) for r in rx)
    assert not any(re.search(r, "Commercial Cleaning Company", re.I) for r in rx)


def test_choice_contact_name():
    html = open(os.path.join(HERE, "fixtures", "dental_choice_detail_ny2038.html")).read()
    assert d.parse_detail(html)["contact_name"] == "Robert Kirschner"
