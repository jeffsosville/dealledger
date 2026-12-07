"""D12 (2026-11-28): site-page titles on davidjacobs/independencegroup, the
ctacquisitions block, and the extra-start-URL mechanism (greenlife). Offline."""
import sys
from pathlib import Path
from urllib.parse import urlparse

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from dealledger_scraper_v6 import DealLedgerScraper, is_blocked  # noqa: E402
from junk_filter import is_site_page  # noqa: E402

DROP = [
    "Software, SaaS & Services Businesses for Sale",
    "Explore software and IT services businesses for sale across the USA with $3M-$20M in annual revenue.",
    "Core Values", "Our Core Values", "Deal Opportunities",
]
# real titles seen on these brokers and elsewhere: must pass
KEEP = [
    "Software for Agriculture (AgTech)", "Family Law Firm (Services)",
    "Total Sales: $4,224,000 | Cash Flow: $2,057,000 | Reason for Sale: Retirement",
    "Relocation, Moving & Storage Company", "Metal Recycling Company",
    "Premier Commercial Roofing Company", "Profitable HVAC Business for Sale",
    "Established Restaurant For Sale in Austin", "Exploration Drilling Contractor",
    "Explorer Pest Control Franchise", "Values-Driven Cleaning Company",
    "Deal Opportunities Fund Portfolio Company",
]


@pytest.mark.parametrize("t", DROP)
def test_site_page_titles_dropped(t):
    assert is_site_page(t, "https://example-broker.com/businesses-for-sale")


@pytest.mark.parametrize("t", KEEP)
def test_real_titles_kept(t):
    assert not is_site_page(t, "https://example-broker.com/businesses-for-sale")


def test_ctacquisitions_blocked():
    assert is_blocked("ctacquisitions.com") and is_blocked("www.ctacquisitions.com")


def _b(name, url):
    return {"name": name, "url": url, "domain": urlparse(url).netloc}


def _csv(tmp_path, rows):
    p = tmp_path / "extra.csv"
    p.write_text("domain,url,reason\n" + "".join(f"{d},{u},r\n" for d, u in rows))
    return str(p)


def test_extra_url_inserted_after_primary(tmp_path):
    prim = _b("Green", "https://greenlifebusiness.com/status/for-sale/")
    other = _b("O", "https://other.com/x")
    p = _csv(tmp_path, [("greenlifebusiness.com", "https://greenlifebusiness.com/status/pending/")])
    out = DealLedgerScraper._add_extra_start_urls([prim, other], p)
    assert [b["url"] for b in out] == [prim["url"],
                                        "https://greenlifebusiness.com/status/pending/", other["url"]]
    assert out[1]["domain"] == prim["domain"] and out[1]["name"] == "Green"
    assert out[0] is prim            # primary untouched


def test_extra_url_idempotent_and_needs_primary(tmp_path):
    prim = _b("Green", "https://greenlifebusiness.com/status/for-sale/")
    p = _csv(tmp_path, [("greenlifebusiness.com", "https://greenlifebusiness.com/status/pending/"),
                        ("nobody.com", "https://nobody.com/a")])
    once = DealLedgerScraper._add_extra_start_urls([prim], p)
    twice = DealLedgerScraper._add_extra_start_urls(once, p)
    assert len(once) == 2 and twice == once      # no primary for nobody.com -> skipped


def test_extra_url_not_for_blocked_domain(tmp_path):
    prim = _b("CT", "https://ctacquisitions.com/a")
    p = _csv(tmp_path, [("ctacquisitions.com", "https://ctacquisitions.com/b")])
    assert len(DealLedgerScraper._add_extra_start_urls([prim], p)) == 1


def test_missing_file_is_noop(tmp_path):
    prim = _b("G", "https://g.com/a")
    assert DealLedgerScraper._add_extra_start_urls([prim], str(tmp_path / "none.csv")) == [prim]


def test_repo_extra_file_has_greenlife():
    out = DealLedgerScraper._add_extra_start_urls(
        [_b("G", "https://greenlifebusiness.com/status/for-sale/")])
    assert any(b["url"] == "https://greenlifebusiness.com/status/pending/" for b in out)
