#!/usr/bin/env python3
"""Generate sitemap.xml for dealledger.org from Supabase.

Only emits URLs for pages worth indexing: active listings that have a
title, an asking price, a state and a cash flow figure, and broker firms
that currently have active listings. Listings missing those fields still
exist and are linked from browse and broker pages; they are just not
advertised to Google. In Oct 2026 Search Console had ~20K of the 21.4K
listing URLs parked at "Discovered - currently not indexed" while only
~2K were indexed: asking Google to index thin pages costs the strong ones. Dead
listings are deliberately excluded — submitting URLs that 404 or render
empty wastes crawl budget and can suppress the rest of the site.

Writes into public/:
    sitemap.xml              <- index pointing at the parts below
    sitemap-static.xml
    sitemap-brokers.xml
    sitemap-listings-N.xml

Usage:
    SUPABASE_SERVICE_KEY=... python3 scripts/generate_sitemap.py --dry-run
    SUPABASE_SERVICE_KEY=... python3 scripts/generate_sitemap.py
"""

import os
import sys
import math
import argparse
from datetime import date
from xml.sax.saxutils import escape

# One canonical host. Everything here must use it — mixing www and
# non-www in a sitemap makes the duplicate-host problem worse.
BASE = os.environ.get("SITE_BASE", "https://dealledger.org").rstrip("/")

OUT_DIR  = os.environ.get("SITEMAP_OUT", "public")
PER_FILE = 25000     # comfortably under Google's 50k / 50MB limit
PAGE     = 1000      # PostgREST caps a single response at 1000 rows

STATIC_PAGES = [
    ("/",                 "daily",   "1.0"),
    ("/brokers",          "daily",   "0.9"),
    ("/price-changes",    "daily",   "0.8"),
    ("/writing",          "weekly",  "0.7"),
    ("/methodology.html", "monthly", "0.6"),
    # /pulse.html removed 2026-11-30: page unlinked until rebuilt from verified data (tests/test_public_copy.py)
]


def client():
    from supabase import create_client
    url = os.environ.get("SUPABASE_URL", "https://kqckuedsyyosmccushyd.supabase.co")
    key = os.environ.get("SUPABASE_SERVICE_KEY") or os.environ.get("SUPABASE_ANON_KEY")
    if not key:
        sys.exit("[-] Set SUPABASE_SERVICE_KEY (or SUPABASE_ANON_KEY)")
    return create_client(url, key)


def fetch_all(sb, table, columns, key_col, label="rows", **eq):
    """Page through a table using keyset pagination on key_col.

    Offset paging with .range() is unreliable here: without a stable sort
    PostgREST can return overlapping or skipped rows between requests,
    which silently drops a chunk of the table. Walking forward on a
    unique ascending key can't drift.
    """
    out, cursor = [], None
    while True:
        q = sb.table(table).select(columns)
        for col, val in eq.items():
            q = q.eq(col, val)
        if cursor is not None:
            q = q.gt(key_col, cursor)
        rows = q.order(key_col).limit(PAGE).execute().data or []
        if not rows:
            break
        out.extend(rows)
        cursor = rows[-1][key_col]
        print(f"    ...{len(out):,} {label}", end="\r")
        if len(rows) < PAGE:
            break
    print(" " * 44, end="\r")
    return out


def url_entry(loc, lastmod=None, changefreq=None, priority=None):
    bits = [f"    <loc>{escape(loc)}</loc>"]
    if lastmod:
        bits.append(f"    <lastmod>{lastmod}</lastmod>")
    if changefreq:
        bits.append(f"    <changefreq>{changefreq}</changefreq>")
    if priority:
        bits.append(f"    <priority>{priority}</priority>")
    return "  <url>\n" + "\n".join(bits) + "\n  </url>"


def write_urlset(path, entries):
    xml = ('<?xml version="1.0" encoding="UTF-8"?>\n'
           '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
           + "\n".join(entries) + "\n</urlset>\n")
    with open(path, "w", encoding="utf-8") as f:
        f.write(xml)
    print(f"[+] {path}  ({len(entries):,} urls, "
          f"{os.path.getsize(path) / 1024:,.0f} KB)")


def write_index(path, files, today):
    parts = ["  <sitemap>\n"
             f"    <loc>{BASE}/{name}</loc>\n"
             f"    <lastmod>{today}</lastmod>\n"
             "  </sitemap>" for name in files]
    xml = ('<?xml version="1.0" encoding="UTF-8"?>\n'
           '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
           + "\n".join(parts) + "\n</sitemapindex>\n")
    with open(path, "w", encoding="utf-8") as f:
        f.write(xml)
    print(f"[+] {path}  (index of {len(files)} sitemaps)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true",
                    help="count URLs without writing any files")
    ap.add_argument("--no-brokers", action="store_true",
                    help="skip broker pages entirely")
    ap.add_argument("--min-listings", type=int,
                    default=int(os.environ.get("MIN_LISTINGS", "8000")),
                    help="fail rather than write a sitemap smaller than this")
    args = ap.parse_args()

    today = date.today().isoformat()
    sb = client()

    # ---- active listings -------------------------------------------------
    print("[*] Fetching active listings...")
    rows = fetch_all(sb, "listings",
                     "listing_number,last_seen,estimated_listed_date,header,price,state,cash_flow",
                     key_col="listing_number", label="listings",
                     is_active=True)

    def _pos(v):
        try:
            return float(v) > 0
        except (TypeError, ValueError):
            return False

    listings, seen_numbers, thin = [], set(), 0
    for r in rows:
        ln = r.get("listing_number")
        if not ln or ln in seen_numbers:
            continue
        if not (r.get("header") or "").strip():
            continue
        seen_numbers.add(ln)
        # Indexable bar: price, state and cash flow. A listing page without
        # them is a title and a broker link, which is all Google needs to
        # file it under thin content.
        if not (_pos(r.get("price")) and (r.get("state") or "").strip() and _pos(r.get("cash_flow"))):
            thin += 1
            continue
        listings.append(r)
    print(f"[+] {len(listings):,} indexable listings ({thin:,} active but thin, left out)")

    # Marketplaces are not brokers; keep in sync with lib/brokerRegistry.ts.
    MARKETPLACE_DOMAINS = ("bizbuysell.com", "bizquest.com", "businessesforsale.com",
                           "businessbroker.net", "bizben.com", "loopnet.com",
                           "dealstream.com", "flippa.com")

    # ---- broker pages ----------------------------------------------------
    # One page per broker website in the broker_directory view (built from
    # broker-direct observations). Only brokers with listings on their site
    # today are listed; lastmod is the last time we saw one of them.
    brokers = {}
    if not args.no_brokers:
        print("[*] Fetching broker registry...")
        firm_rows = fetch_all(sb, "broker_directory", "slug,domain,active_count,last_observed",
                              key_col="slug", label="brokers")
        for r in firm_rows:
            slug = (r.get("slug") or "").strip()
            if not slug or (r.get("active_count") or 0) <= 0:
                continue
            dom = (r.get("domain") or "").lower()
            if any(dom == m or dom.endswith("." + m) for m in MARKETPLACE_DOMAINS):
                continue
            brokers[slug] = (r.get("last_observed") or today)[:10]
        print(f"[+] {len(brokers):,} brokers with active listings")

    total = len(STATIC_PAGES) + len(brokers) + len(listings)
    files_needed = 1 + (1 if brokers else 0) + max(1, math.ceil(len(listings) / PER_FILE))

    # CLAUDE.md #1 — assert something, every run. A sitemap is write-once and
    # overwrites the live one; a half-empty one caused by a truncated crawl or
    # a bad query would quietly tell Google most of the site is gone.
    if len(listings) < args.min_listings:
        sys.exit(f"[-] ABORT: only {len(listings):,} listings, floor is "
                 f"{args.min_listings:,}. Refusing to overwrite the live "
                 f"sitemap. Pass --min-listings to override deliberately.")

    if args.dry_run:
        print(f"\n[dry run] {total:,} URLs across {files_needed} files")
        print(f"[dry run] canonical host: {BASE}")
        print(f"[dry run] would write into: {OUT_DIR}/")
        return

    os.makedirs(OUT_DIR, exist_ok=True)
    written = []

    # static
    write_urlset(os.path.join(OUT_DIR, "sitemap-static.xml"),
                 [url_entry(BASE + p, today, cf, pr) for p, cf, pr in STATIC_PAGES])
    written.append("sitemap-static.xml")

    # brokers
    if brokers:
        write_urlset(
            os.path.join(OUT_DIR, "sitemap-brokers.xml"),
            [url_entry(f"{BASE}/broker/{slug}", stamp, "weekly", "0.7")
             for slug, stamp in sorted(brokers.items())])
        written.append("sitemap-brokers.xml")

    # listings, newest first, chunked
    listings.sort(key=lambda l: l["listing_number"], reverse=True)
    chunks = max(1, math.ceil(len(listings) / PER_FILE))
    for i in range(chunks):
        part = listings[i * PER_FILE:(i + 1) * PER_FILE]
        # lastmod is when the LISTING changed, not when we crawled it.
        #
        # This used to be last_seen, which the scraper bumps every time it
        # sees a row. That made all ~32,000 URLs claim to have changed today
        # after every nightly run, which is false, and Google responds by
        # discounting the signal entirely. estimated_listed_date is the date
        # the listing actually dates from: it is stable between runs, it
        # genuinely differs per listing, and it never claims a change that
        # did not happen.
        entries = [
            url_entry(f"{BASE}/listing/{l['listing_number']}",
                      l.get("estimated_listed_date") or l.get("first_seen") or today,
                      "weekly", "0.6")
            for l in part
        ]
        name = f"sitemap-listings-{i + 1}.xml"
        write_urlset(os.path.join(OUT_DIR, name), entries)
        written.append(name)

    # If the index shrinks (25,000-per-file, so a drop below a multiple leaves
    # an orphan), the old part file stays on disk and keeps being served with
    # URLs nothing points at any more. Remove parts the index no longer lists.
    import glob as _glob
    for stale in _glob.glob(os.path.join(OUT_DIR, "sitemap-listings-*.xml")):
        if os.path.basename(stale) not in written:
            os.remove(stale)
            print(f"[-] removed orphaned {os.path.basename(stale)}")

    # Experiment 1 (2026-12-12): a frozen list of active listings left out of the
    # main sitemap only for missing cash flow. Separate file so Search Console
    # reports it on its own; data/sitemap-experiments/exp1-control.txt is the
    # matched group that stays out of every sitemap. The list never grows: a
    # listing that goes inactive drops out, and one that gains a cash flow is
    # already in the main sitemap, so it is skipped here rather than listed twice.
    exp_path = os.path.join(os.path.dirname(__file__), "..", "data",
                            "sitemap-experiments", "exp1-treatment.txt")
    if os.path.exists(exp_path):
        exp_ids = {int(x) for x in open(exp_path) if x.strip() and not x.startswith("#")}
        in_main = {l["listing_number"] for l in listings}
        active = {r["listing_number"]: r for r in rows if r.get("listing_number")}
        exp = [active[n] for n in sorted(exp_ids) if n in active and n not in in_main]
        print(f"[+] experiment-1: {len(exp):,} of {len(exp_ids):,} still active and outside "
              f"the main sitemap ({sum(1 for n in exp_ids if n in in_main):,} moved to main, "
              f"{sum(1 for n in exp_ids if n not in active):,} inactive)")
        if exp:
            write_urlset(os.path.join(OUT_DIR, "sitemap-experiment-1.xml"), [
                url_entry(f"{BASE}/listing/{l['listing_number']}",
                          l.get("estimated_listed_date"), "weekly", "0.6")
                for l in exp])
            written.append("sitemap-experiment-1.xml")

    # sitemap-browse.xml is served live by pages/api/sitemap-browse.ts (the
    # /businesses-for-sale pages); it is not a file here, but the index lists it.
    # Browse pages first: they are the pages that rank (state, type, combo).
    write_index(os.path.join(OUT_DIR, "sitemap.xml"), ["sitemap-browse.xml"] + written, today)

    print(f"\n[+] Done — {total:,} URLs.")
    print(f"[i] Canonical host: {BASE}")
    print(f"[i] Submit {BASE}/sitemap.xml in Search Console.")


if __name__ == "__main__":
    main()