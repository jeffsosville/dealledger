"""
financial_basis.py: the financial-basis columns a specialized scraper row may
carry (migration financial_basis_20261211), and the price-policy rule.

Columns (listings_direct, added 2026-12-11):
  revenue_label / revenue_low / revenue_high   the broker's own label, and a
                                               range kept as a range (never
                                               collapsed into `revenue`)
  financials_text                              the card/detail facts verbatim
  price_not_disclosed_basis                    'broker_text' | 'broker_policy'

Rule: a key is sent only when the scraper row has a value, so a crawl that
didn't read a field never nulls a stored one (same as the disclosure and
status-label groups). run_specialized posts rows with different key sets in
separate batches (group_by_keys).

Price policy (broker_sources.price_policy): 'not_published' means the trial
verified the broker publishes no asking price (dental practice brokers,
2026-12-11). Only then does an unpriced row get price_not_disclosed = true
with basis 'broker_policy'. A row with a price never does. No policy row (or
a failed lookup, or test mode without keys) -> nothing sent; the row stays
unpublished rather than wrongly marked.
"""
from typing import Optional

MAX_FINANCIALS_TEXT = 2000
MAX_LABEL = 120


def _num(v) -> Optional[int]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return int(f) if f > 0 else None


def financial_fields(row: dict) -> Optional[dict]:
    """The financial-basis columns to send for this scraped row, or None."""
    out = {}
    lab = (row.get("revenue_label") or "").strip()
    if lab:
        out["revenue_label"] = lab[:MAX_LABEL]
    lo, hi = _num(row.get("revenue_low")), _num(row.get("revenue_high"))
    if lo is not None and hi is not None and lo <= hi:
        out["revenue_low"], out["revenue_high"] = lo, hi
    txt = " ".join((row.get("financials_text") or "").split())
    if txt:
        out["financials_text"] = txt[:MAX_FINANCIALS_TEXT]
    return out or None


def policy_fields(row: dict, price_policy: Optional[str]) -> Optional[dict]:
    """price_not_disclosed by broker policy, or None. Never for a priced row,
    and never when the scraper already found the broker's own phrase."""
    if price_policy != "not_published":
        return None
    if _num(row.get("price")) or _num(row.get("asking_price")):
        return None
    return {"price_not_disclosed": True, "price_not_disclosed_basis": "broker_policy"}
