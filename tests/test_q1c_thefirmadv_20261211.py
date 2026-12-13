"""thefirmadv.com: showAll POST returns the whole book (61 cards); out-of-scope firms dropped."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import thefirmadv_scraper as T  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def _html():
    return open(os.path.join(FIX, "thefirmadv_showall_20261211.html")).read()


def test_parse_cards_61_distinct():
    cards = T.parse_cards(_html())
    assert len(cards) == 61 and len({c["url"] for c in cards}) == 61
    assert all(c["url"].startswith("https://thefirmadv.com/Listing/") and c["url"].endswith("-For-Sale")
               for c in cards)
    assert all(c["price"] for c in cards)


def test_out_of_scope_drops_ten():
    rows = T.TheFirmAdvScraper().scrape(html=_html(), posted=61)
    assert len(rows) == 51
    titles = " | ".join(r["title"] for r in rows)
    for gone in ("SK Vet", "GTA Architecture", "Racking Systems", "Woman", "Amazon", "SaaS",
                 "Kauai" if False else "Boutique Architectural Practice", "LED Mirrors",
                 "Solutions for Building Automation", "Established Two-Location Veterinary"):
        assert gone not in titles, gone
    # Pet Wellness brand, Loveland CO spa (mentions Windsor), Kansas vet stay
    for kept in ("Pet Wellness", "Boutique Aesthetic", "Veterinary Care Serving Kansas",
                 "Scalable Platform for Apparel"):
        assert kept in titles, kept


def test_displayed_matches_rows():
    rows = T.TheFirmAdvScraper().scrape(html=_html(), posted=61)
    d = T.TheFirmAdvScraper.last_displayed
    assert d["count"] == len(rows) == 51 and d["source"] == "stated"


def test_empty_is_loud():
    with pytest.raises(RuntimeError):
        T.TheFirmAdvScraper().scrape(html="<html></html>", posted=61)
