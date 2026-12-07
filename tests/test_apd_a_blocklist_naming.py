"""apd-a (2026-12-06): stage-3/4 brokers dropped by a blocklist are named, and
aria.net (human-unblocked in broker_sources 2026-10-09) is no longer in the code list."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import dealledger_scraper_v6 as v6


def test_aria_net_not_in_code_blocklist():
    assert "aria.net" not in v6.BLOCKLIST_DOMAINS
    assert not v6.is_blocked("aria.net")
    assert not v6.is_blocked("www.aria.net")


def test_jhcallahan_still_blocked_and_reason_named():
    assert v6.is_blocked("jhcallahan.com")
    assert v6.block_source("www.jhcallahan.com") == "cre_lease"


def test_block_source_empty_for_specialized_and_clean():
    assert v6.block_source("tworld.com") == ""       # specialized owns it: expected
    assert v6.block_source("practicendeavors.com") == ""


def test_load_brokers_names_dropped(tmp_path, capsys):
    p = tmp_path / "b.csv"
    p.write_text("broker_name,listing_url,domain\n"
                 "a,https://jhcallahan.com/x,jhcallahan.com\n"
                 "b,https://sagbrokerage.com/y,sagbrokerage.com\n"
                 "c,https://practicendeavors.com/practice-listings,practicendeavors.com\n"
                 "d,https://tworld.com/z,tworld.com\n")
    out = v6.DealLedgerScraper._load_brokers(str(p))
    txt = capsys.readouterr().out
    assert [b["domain"] for b in out] == ["practicendeavors.com"]
    assert "2 stage-3/4 brokers dropped by a blocklist" in txt
    assert "jhcallahan.com (cre_lease)" in txt and "sagbrokerage.com (blocklist)" in txt
    assert "tworld.com" not in txt.split("dropped by a blocklist")[1]
