#!/usr/bin/env python3
"""
stale_check.py — visit every listing in v_stale_check_queue and record what the URL says now.

    python3 agents/stale_check.py                 # dry run, prints verdicts + per-domain summary
    python3 agents/stale_check.py --write         # updates listings_direct
    python3 agents/stale_check.py --domain companysellers.com --limit 20

Verdicts (same conventions as the Oct 4 checker):
    gone_404       404/410                                -> status inactive, delisted_at
    gone_redirect  redirected away from the listing page  -> status inactive, delisted_at
    sold_label     the broker's own SOLD label on the listing (status badge,
                   listing heading, or a verified per-broker rule)
                                                          -> status sold, broker_status_text = label
    label_inactive the broker's own Off Market / Expired / Withdrawn label
                                                          -> status inactive, broker_status_text = label
    label_active   the broker's own Under Contract / Pending label
                                                          -> stays active, broker_status_text = label
    text_hint      the word "sold" / "no longer available" somewhere on the page,
                   but not as the listing's own label     -> nothing but stale_result (review)
    live           page still up                          -> stays active (stale_result only)

Audit 2026-11-30 (Jeff): generic page text containing "sold" is not evidence of
a sale, and a live detail page alone does not prove the listing is still on the
broker's list. Until then this script wrote `sold` for any page whose title,
first two headings or first 4,000 characters (navigation included) matched
"sold" / "under contract" / "pending", and stored no label: 4,114 sold rows
carry only that verdict (`stale_result = 'sold_text'`, the old name).
Labels are classified with scrapers/listing_status.py, the vocabulary every
writer shares.
    error          403/429/5xx/timeout                    -> nothing written; retried next run

A domain that comes back mostly `live` is not dead — its crawl is truncated
(pagination or page cap). Those are listed at the end as crawl-fix candidates.
"""
import argparse, os, re, sys, time, threading
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from curl_cffi import requests as creq
from supabase import create_client

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scrapers"))
from dealledger_scraper_v6 import _needs_proxy, build_proxy_url  # noqa: E402
from page_status import classify_page  # noqa: E402  (scrapers/page_status.py)

from page_status import SOLD_BODY, SOLD_HEAD  # noqa: E402,F401  (re-exported for price_review_check)
# Listing-specific sold wording, per broker. Searched in the page's main content only
# (not the first 4,000 characters of the whole page, where nav text dominates).
# Sunbelt keeps sold listing pages up with "This business has been sold" in the listing body;
# its live listings never contain "has been sold" (checked Nov 8 2026 against live controls).
DOMAIN_SOLD = {
    "sunbeltnetwork.com": re.compile(r"\bhas been sold\b", re.I),
}
PER_DOMAIN_DELAY = 1.5
_locks = defaultdict(threading.Lock)


def db():
    return create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"])


def load_queue(client, domain, limit, all_active=False, recheck_sold=False):
    rows, start = [], 0
    while True:
        if recheck_sold:
            # audit 2026-11-30: sold rows with no stored broker label (read only)
            q = (client.table("listings_direct").select("id,url,broker_domain,stale_result")
                 .eq("status", "sold").is_("broker_status_text", "null").order("id"))
            if domain:
                q = q.eq("broker_domain", domain)
        elif all_active:
            # one-off sweep of a whole domain (e.g. eatz: its WP-REST feed held
            # every sold listing as active)
            q = (client.table("listings_direct").select("id,url,broker_domain")
                 .eq("status", "active").eq("broker_domain", domain))
        else:
            q = client.table("v_stale_check_queue").select("id,url,broker_domain,reason")
        if domain and not all_active and not recheck_sold:
            q = q.eq("broker_domain", domain)
        page = q.range(start, start + 999).execute().data
        rows += page
        if len(page) < 1000 or (limit and len(rows) >= limit):
            break
        start += 1000
    return rows[:limit] if limit else rows


def _redirected_away(orig, final):
    o, f = urlparse(orig), urlparse(final)
    if o.netloc.replace("www.", "") != f.netloc.replace("www.", ""):
        return True
    op, fp = o.path.rstrip("/"), f.path.rstrip("/")
    if op == fp:
        return False
    slug = op.split("/")[-1]
    return fp == "" or fp.count("/") < op.count("/") or (slug and slug not in final)


def check(row):
    url, domain = row["url"], row["broker_domain"]
    proxy = build_proxy_url(f"stale{abs(hash(domain)) % 10_000}") if _needs_proxy(domain) else None
    with _locks[domain]:
        time.sleep(PER_DOMAIN_DELAY)
        try:
            r = creq.get(url, impersonate="chrome", timeout=25, allow_redirects=True,
                         proxies={"http": proxy, "https": proxy} if proxy else None)
        except Exception as e:
            return row, "error", type(e).__name__
    if r.status_code in (404, 410):
        return row, "gone_404", r.status_code
    if r.status_code >= 400:
        return row, "error", r.status_code
    if _redirected_away(url, str(r.url)):
        return row, "gone_redirect", str(r.url)[:80]
    verdict, label, detail = classify_page(r.text, domain, DOMAIN_SOLD)
    return ({**row, "_label": label} if label else row), verdict, detail


def write(client, row, verdict):
    now = datetime.now(timezone.utc).isoformat()
    patch = {"stale_checked_at": now, "stale_result": verdict}
    if verdict in ("gone_404", "gone_redirect"):
        patch.update(status="inactive", delisted_at=now)
    elif verdict == "sold_label":
        patch.update(status="sold", delisted_at=now)
    elif verdict == "label_inactive":
        patch.update(status="inactive", delisted_at=now)
    if verdict in ("sold_label", "label_inactive", "label_active") and row.get("_label"):
        patch.update(broker_status_text=row["_label"][:120], broker_status_seen_at=now)
    client.table("listings_direct").update(patch).eq("id", row["id"]).eq("status", "active").execute()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--domain")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--all-active", action="store_true", help="check every active row on --domain, not just the unseen queue")
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--recheck-sold", metavar="CSV",
                    help="read only: re-check sold rows that have no broker label with today's "
                         "evidence rules and write verdicts to CSV (never writes the database)")
    a = ap.parse_args()
    if a.recheck_sold and a.write:
        sys.exit("--recheck-sold is read only; chat applies the result as reviewed SQL.")

    client = db()
    if a.all_active and not a.domain:
        sys.exit("--all-active needs --domain")
    queue = load_queue(client, a.domain, a.limit, a.all_active, bool(a.recheck_sold))
    out_rows = []
    print(f"{len(queue)} URLs across {len({r['broker_domain'] for r in queue})} domains"
          + ("" if a.write else "  (dry run — add --write)"), flush=True)

    totals, by_domain = Counter(), defaultdict(Counter)
    reason = {r["broker_domain"]: r.get("reason", "all_active") for r in queue}
    with ThreadPoolExecutor(a.workers) as pool:
        for i, (row, verdict, detail) in enumerate(pool.map(check, queue), 1):
            totals[verdict] += 1
            by_domain[row["broker_domain"]][verdict] += 1
            if a.recheck_sold:
                out_rows.append({"id": row["id"], "broker_domain": row["broker_domain"],
                                 "old_stale_result": row.get("stale_result"), "verdict": verdict,
                                 "label": row.get("_label") or "", "detail": str(detail)[:200]})
            if a.write and verdict != "error":
                try:
                    write(client, row, verdict)
                except Exception as e:
                    print(f"  write failed {row['id']}: {e}", flush=True)
            if verdict != "live":
                print(f"  {verdict:13} {row['broker_domain']:32} {detail}", flush=True)
            if i % 250 == 0:
                print(f"--- {i}/{len(queue)} {dict(totals)}", flush=True)

    if a.recheck_sold:
        import csv
        with open(a.recheck_sold, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["id", "broker_domain", "old_stale_result", "verdict", "label", "detail"])
            w.writeheader()
            w.writerows(out_rows)
        print(f"wrote {len(out_rows)} verdicts to {a.recheck_sold}")
    print(f"\nTOTAL {dict(totals)}")
    print("\nPer domain (gone = 404+redirect+sold label+inactive label):")
    for d, c in sorted(by_domain.items(), key=lambda x: -sum(x[1].values())):
        gone = c["gone_404"] + c["gone_redirect"] + c["sold_label"] + c["label_inactive"]
        print(f"  {d:34} {reason[d]:19} n={sum(c.values()):4} gone={gone:4} live={c['live']:4} err={c['error']:4}")
    trunc = [d for d, c in by_domain.items()
             if reason[d] == "unseen_on_ok_crawl" and c["live"] >= 10 and c["live"] > sum(c.values()) / 2]
    if trunc:
        print("\nCrawl-fix candidates (crawl succeeds, but most unseen listings are still live):")
        for d in sorted(trunc, key=lambda d: -by_domain[d]["live"]):
            print(f"  {d}  live={by_domain[d]['live']}")


if __name__ == "__main__":
    main()
