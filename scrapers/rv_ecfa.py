"""ecfa (2026-12-08): eCashflow Acquisitions "Active Deals List" Google Sheet.

ecashflowacquisitions.com publishes its deal flow as one public Google Sheet;
the registry row points at it. The static page holds no listing text, so V6's
generic path cannot read it. The CSV export of tab gid=0 is a plain 200:
  https://docs.google.com/spreadsheets/d/<id>/export?format=csv&gid=0
Only gid=0 is read; the second tab ("Sample Off-Market Opportunities") is out
of scope (Jeff, 7 Dec).
  * identity = DEAL # -> url <sheet edit url>#deal-<N> (principle 4: never price);
  * scope    = DEAL TYPE contains "Service" or "Offline/Brick & Mortar"; rows that
    are only Amazon / 3PL / Drop-Ship / App / Inventory-online are dropped
    (ecommerce rule, 8 Nov);
  * asking_price <- BUY PRICE, revenue <- TTM REVENUE, cash_flow <- TTM SDE;
    never Financed Amount / Min. Cash; a missing BUY PRICE -> "Price not disclosed";
  * EXECUTIVE SUMMARY (a pre-NDA file name) and any marketplace link are never
    read, stored or fetched;
  * a failed read, a changed header, or zero kept rows returns None (no partial list).
Gated on the sheet id; any other URL returns None.
"""
from __future__ import annotations

import csv
import io
import re
from urllib.parse import urlparse

import requests

import cr_w3_platforms as _w3

SHEET_ID = "1wt6UQrbnQXjIvIhKQ8zSK1lkHTYN-9cQWe4hUV6ZlOM"
DOMAIN = "ecashflowacquisitions.com"
SHEET_URL = f"https://docs.google.com/spreadsheets/d/{SHEET_ID}/edit?gid=0"
CSV_URL = f"https://docs.google.com/spreadsheets/d/{SHEET_ID}/export?format=csv&gid=0"
_IN_SCOPE = ("service", "offline/brick & mortar")


def _get(url):
    ua = (_w3._H.get("user_agents") or ["Mozilla/5.0"])[0]
    try:
        r = requests.get(url, headers={"User-Agent": ua}, timeout=30)
        return r.status_code, r.text
    except Exception as e:
        return 0, str(e)


def parse_sheet_csv(text: str):
    """CSV text -> list of dicts keyed by lower-cased header. The two title lines
    above the header and the footer note are skipped; only rows with a numeric
    DEAL # count. Returns [] when the header row is not found."""
    rows = list(csv.reader(io.StringIO(text or "")))
    hi = next((i for i, r in enumerate(rows) if r and r[0].strip().lower() == "deal #"), None)
    if hi is None:
        return []
    head = [h.strip().lower() for h in rows[hi]]
    out = []
    for r in rows[hi + 1:]:
        d = {head[i]: (r[i].strip() if i < len(r) else "") for i in range(len(head))}
        if not re.fullmatch(r"\d{1,6}", d.get("deal #", "")):
            continue
        out.append(d)
    return out


def in_scope(deal_type: str) -> bool:
    t = (deal_type or "").lower()
    return any(k in t for k in _IN_SCOPE)


def short_title(desc: str) -> str:
    return " | ".join(p.strip() for p in (desc or "").split("|")[:3]).strip()


def _place(desc: str):
    """(city, state) only when the description names one."""
    low = " " + re.sub(r"[^a-z]+", " ", (desc or "").lower()) + " "
    state = next((abbr for name, abbr in _w3.STATE_ABBR.items() if f" {name} " in low), None)
    m = re.search(r"\b([A-Z][a-z]+)-Area\b", desc or "")
    return (m.group(1) if m else None), state


def handler_ecfa(url, html, broker_name, fetcher):
    if urlparse(url).netloc != "docs.google.com" or SHEET_ID not in url:
        return None
    status, text = _get(CSV_URL)
    if status != 200:
        print(f"   ecfa: sheet CSV HTTP {status} - not emitting")
        _w3.SCOPE_LOG.setdefault(DOMAIN, []).append(("sheet", f"failed: {status}"))
        return None
    deals = parse_sheet_csv(text)
    if not deals:
        print("   ecfa: header row 'DEAL #' not found - not emitting")
        _w3.SCOPE_LOG.setdefault(DOMAIN, []).append(("sheet", "header not found"))
        return None
    out, seen, dropped = [], set(), {}
    for d in deals:
        num = d["deal #"]
        if num in seen:
            continue
        seen.add(num)
        dtype = d.get("deal type", "") or "?"
        if not in_scope(dtype):
            dropped[dtype] = dropped.get(dtype, 0) + 1
            continue
        desc = d.get("short description", "")
        city, state = _place(desc)
        vertical = d.get("vertical", "")
        row = _w3._mk(SHEET_URL, broker_name or "eCashflow Acquisitions",
                      title=short_title(desc)[:200] or f"eCashflow deal {num}",
                      detail_url=f"{SHEET_URL}#deal-{num}",
                      asking_price=_w3.money(d.get("buy price")),
                      revenue=_w3.money(d.get("ttm revenue")),
                      cash_flow=_w3.money(d.get("ttm sde")),
                      city=city, state=state,
                      description=" | ".join(x for x in (desc, f"Vertical: {vertical}" if vertical else "",
                                                         f"Deal type: {dtype}") if x))
        if not row.get("asking_price"):
            row["price_not_disclosed"] = True
            row["broker_price_text"] = "Price not disclosed"
        row["source_listing_id"] = num
        row["status"] = "active"
        row["broker_domain"] = DOMAIN
        out.append(row)
    _w3.note_displayed(DOMAIN, len(out), f"{len(out)} Service/Offline rows of {len(seen)} on gid=0; "
                       f"{sum(dropped.values())} out of scope", "Google Sheet gid=0")
    print(f"   ecfa: {len(out)} in scope of {len(seen)} deals; dropped by type: {dropped}")
    return out or None


HANDLERS = [("docs.google.com/spreadsheets", handler_ecfa)]


def install(api_handlers: list) -> None:
    have = {id(h) for _s, h in api_handlers}
    for sig, fn in HANDLERS:
        if id(fn) not in have:
            api_handlers.append((sig, fn))
