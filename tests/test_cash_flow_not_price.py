"""Audit 2026-11-30: a detail page whose cash-flow label carries no figure
("TBD", "N/A", "contact broker") must not store the asking price as cash flow.
Checked against the brokers' own pages on 2026-11-30 (8 of 8 listings sampled
on armennazarian, atlasbrokers, fusionadvantage, eastcoastbusinessbrokers,
santarosabusinessandcommercial). Also tests input that must pass.
Run: python3 -m pytest tests/test_cash_flow_not_price.py -q"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

import dealledger_scraper_v6 as v6  # noqa: E402


def enrich(domain, body, **row):
    base = {"title": "Pizzeria", "url": f"https://{domain}/listing/x/", "broker_domain": domain,
            "description": ""}
    base.update(row)
    return v6.ListingExtractor.enrich_from_detail(base, f"<html><body><h1>Pizzeria</h1>{body}</body></html>")


def test_tbd_cash_flow_is_not_the_price_any_domain():
    for domain in ("fusionadvantage.com", "eastcoastbusinessbrokers.com", "santarosabusinessandcommercial.com"):
        out = enrich(domain, "<p>Asking Price: $1,100,000</p><p>Cash Flow: TBD</p>", asking_price=1100000.0)
        assert out.get("cash_flow") != 1100000.0, domain


def test_card_value_equal_to_price_is_dropped():
    out = enrich("fusionadvantage.com", "<p>Asking Price: $6,500,000</p><p>SDE: N/A</p>",
                 asking_price=6500000.0, cash_flow=6500000.0)
    assert out.get("cash_flow") is None


def test_real_cash_flow_survives():
    out = enrich("fusionadvantage.com", "<p>Asking Price: $400,000</p><p>Cash Flow: $120,000</p>",
                 asking_price=400000.0)
    assert out.get("cash_flow") == 120000.0
    out = enrich("fusionadvantage.com", "<p>Asking Price: $400,000</p>", asking_price=400000.0, cash_flow=95000.0)
    assert out.get("cash_flow") == 95000.0


def test_card_rule_matches():
    assert v6._sane_financials(500000.0, 500000.0, 900000.0)[1] is None
    assert v6._sane_financials(500000.0, 150000.0, 900000.0)[1] == 150000.0
