"""financial_basis: revenue label/range and price-policy rows (2026-12-11)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))

from financial_basis import financial_fields, policy_fields  # noqa: E402


def test_label_range_and_text_sent_when_present():
    f = financial_fields({"revenue_label": " Gross Collections ", "revenue_low": 800000,
                          "revenue_high": "1200000", "financials_text": "Listing Code: CA4875 ·  Operatories: 5"})
    assert f == {"revenue_label": "Gross Collections", "revenue_low": 800000, "revenue_high": 1200000,
                 "financials_text": "Listing Code: CA4875 · Operatories: 5"}


def test_nothing_sent_without_values():
    assert financial_fields({"revenue": 500000}) is None
    assert financial_fields({"revenue_label": "", "financials_text": "  "}) is None


def test_bad_or_inverted_range_not_sent():
    assert financial_fields({"revenue_low": 900000, "revenue_high": 100}) is None
    assert financial_fields({"revenue_low": "n/a", "revenue_high": 100}) is None


def test_policy_only_for_not_published_and_unpriced():
    row = {"revenue": 575000}
    assert policy_fields(row, "not_published") == {"price_not_disclosed": True,
                                                   "price_not_disclosed_basis": "broker_policy"}
    assert policy_fields(row, None) is None
    assert policy_fields(row, "listed") is None
    assert policy_fields({"price": 450000}, "not_published") is None
    assert policy_fields({"asking_price": 1}, "not_published") is None
