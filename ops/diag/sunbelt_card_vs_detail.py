#!/usr/bin/env python3
"""
Read-only: compare the Sunbelt search-card price (what SunbeltScraper stores)
with the listing's own detail page. Audit 2026-11-30: two listings showed a
different asking price on the detail page than we have stored since mid-Nov.

    python3 ops/diag/sunbelt_card_vs_detail.py                # the 2 known cases + 3 card pages
    python3 ops/diag/sunbelt_card_vs_detail.py --pages 6      # bigger sample

No database, no writes. Prints one line per listing and a summary.
"""
import argparse, re, sys, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scrapers"))
from specialized_scrapers import SunbeltScraper, parse_money  # noqa: E402

KNOWN = ["western-usa-powersports-dealerships-60078", "prime-location-pizzeria-loyal-customers-59011"]
DETAIL_PRICE = re.compile(r"\$\s?([\d,]+)\s*Asking Price|Asking Price\s*\$\s?([\d,]+)", re.I)


def detail_price(sess, url):
    r = sess.get(url, timeout=30)
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", r.text))
    m = DETAIL_PRICE.search(text)
    if not m:
        return None, "no Asking Price on page"
    return float((m.group(1) or m.group(2)).replace(",", "")), ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", type=int, default=3)
    a = ap.parse_args()
    s = SunbeltScraper()
    cards = []
    for p in range(1, a.pages + 1):
        cards += s._parse_html(s._fetch_page(p))
        time.sleep(1.2)
    # the two known listings, found by keyword search on the same endpoint
    for slug in KNOWN:
        title = " ".join(slug.split("-")[:-1])
        payload_title = title
        r = s.session.post(s.AJAX_URL, data=[
            ("action", "sunbelt_business_results"), ("numberPaged", "1"), ("filterValue", "default"),
            ("keywords", payload_title), ("businessSearch", "pageBusinessSearch"),
            ("status[]", "sale_pending"), ("status[]", "published"), ("statusPrimary", "true")],
            headers={"Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                     "X-Requested-With": "XMLHttpRequest"}, timeout=30)
        cards += [c for c in s._parse_html(r.text) if slug in c["url"]]
        time.sleep(1.2)

    seen, same, diff, nodet = set(), 0, 0, 0
    for c in cards:
        if c["url"] in seen:
            continue
        seen.add(c["url"])
        card = parse_money(c["price_text"]) if c.get("price_text") else None
        det, why = detail_price(s.session, c["url"])
        time.sleep(1.2)
        if det is None:
            nodet += 1
            tag = "NO_DETAIL"
        elif card is not None and abs(card - det) < 1:
            same += 1
            tag = "same"
        else:
            diff += 1
            tag = "DIFF"
        print(f"{tag:9} card={c.get('price_text')!s:>10} detail={det!s:>12} {why} {c['url']}", flush=True)
    print(f"\n{len(seen)} listings: same {same} · DIFF {diff} · no detail price {nodet}")


if __name__ == "__main__":
    main()
