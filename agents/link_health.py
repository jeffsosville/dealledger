#!/usr/bin/env python3
"""
link_health.py — do the links on dealledger.org actually open the listing? (read only)

Every crawl can keep "seeing" a listing while the URL we store and link to is
dead: on 2026-12-09, 100 DealRelations rows (cbiteam, sunbeltofflorida,
bizbrokeragehub) linked to /deal-listing/<slug>/ with the json_url param
stripped, and every one answered HTTP 500 "Sorry, listing not found". The
crawl was fine, so neither the crawl nor stale_check.py (which only visits
rows the crawl stopped seeing) could catch it.

This samples active on-site rows per broker, opens each stored URL, and
checks that the page is the listing:

    ok            2xx, same listing page, and the listing's title is on the page
    http_error    any 4xx/5xx (500 included — stale_check treats it as retryable)
    soft_404      2xx but the body says not found / no longer available / error
    redirect_away redirected off the listing (home page, index, other host)
    title_missing 2xx, no error text, but the title isn't on the page
                  (index page, wrong listing, JS-only page — look at these by hand)
    js_redirect   404 page that forwards with script: works for people, not for us —
                  not counted as broken, but the stored URL should be the final one
    fetch_error   timeout / connection / 403 / 429 — not counted against the broker

Samples come from legacy `listings` (source='broker_direct', is_active): the exact URLs
the public pages show. title_missing is a weak signal (JS-rendered pages, index/
synthetic URLs); check those by hand before acting.

Never writes the database. Output: per-broker summary (worst first) + CSV.

    python3 agents/link_health.py                       # 3 per broker, all on-site brokers
    python3 agents/link_health.py --per-broker 5 --csv /tmp/link_health.csv
    python3 agents/link_health.py --domain cbiteam.com --per-broker 50
"""
import argparse, csv, os, random, re, sys, threading, time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from html import unescape
from pathlib import Path
from urllib.parse import urlparse

from curl_cffi import requests as creq
from supabase import create_client

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scrapers"))
from dealledger_scraper_v6 import _needs_proxy, build_proxy_url  # noqa: E402

PER_DOMAIN_DELAY = 1.5
_locks = defaultdict(threading.Lock)

SOFT_404 = re.compile(
    r"(listing (?:was )?not found|page not found|no longer (?:available|listed|active)|"
    r"this listing (?:has been|is) (?:removed|unavailable|expired)|nothing (?:was )?found|"
    r"404 error|error 404|\b404\b[^<]{0,40}not found|wordpress\s*›\s*error|"
    r"the page you (?:are|were) looking for)", re.I)
# A 404 shell that sends the browser on with script (fcbb.com: "Loading Page..." then
# location -> /listing-property/...). People reach the listing; plain HTTP clients don't.
JS_REDIRECT = re.compile(r"(window\.)?location(\.href)?\s*=\s*['\"]|location\.replace\(|http-equiv=[\"']?refresh", re.I)
TAG = re.compile(r"<script.*?</script>|<style.*?</style>|<[^>]+>", re.I | re.S)
WORD = re.compile(r"[a-z0-9]{4,}")
STOP = {"business", "sale", "with", "company", "established", "profitable", "opportunity",
        "this", "that", "from", "your", "area"}


def db():
    return create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"])


def load(client, domain, per_broker, seed):
    """The links the public site actually shows: legacy `listings` rows the bridge keeps
    active (source='broker_direct'), one sample per broker host. Same rows the pages read."""
    rows, start = [], 0
    while True:
        q = (client.table("listings").select("listing_number,url,header")
             .eq("source", "broker_direct").eq("is_active", True))
        page = q.order("listing_number").range(start, start + 999).execute().data
        rows += page
        if len(page) < 1000:
            break
        start += 1000
    by = defaultdict(list)
    for r in rows:
        url = r.get("url")
        if not url:
            continue
        host = urlparse(url).netloc.lower()
        host = host[4:] if host.startswith("www.") else host
        if domain and host != domain.lower().removeprefix("www."):
            continue
        by[host].append({"id": r["listing_number"], "url": url, "title": r.get("header"),
                         "broker_domain": host})
    rnd = random.Random(seed)
    out = []
    for d, rs in by.items():
        # one row per distinct URL (synthetic/index-URL brokers share one link)
        uniq = list({r["url"]: r for r in rs}.values())
        out += rnd.sample(uniq, min(per_broker, len(uniq)))
    return out


def _redirected_away(orig, final):
    o, f = urlparse(orig), urlparse(final)
    if o.netloc.replace("www.", "") != f.netloc.replace("www.", ""):
        return True
    op, fp = o.path.rstrip("/"), f.path.rstrip("/")
    return op != fp and (fp == "" or fp.count("/") < op.count("/"))


def _title_on_page(title, text):
    words = [w for w in WORD.findall((title or "").lower()) if w not in STOP]
    if not words:
        return True                      # nothing distinctive to look for
    hits = sum(1 for w in words if w in text)
    return hits / len(words) >= 0.6


def check(row):
    url, domain = row["url"], row["broker_domain"]
    proxy = build_proxy_url(f"lh{abs(hash(domain)) % 10_000}") if _needs_proxy(domain) else None
    with _locks[domain]:
        time.sleep(PER_DOMAIN_DELAY)
        try:
            r = creq.get(url, impersonate="chrome", timeout=25, allow_redirects=True,
                         proxies={"http": proxy, "https": proxy} if proxy else None)
        except Exception as e:
            return row, "fetch_error", type(e).__name__
    if r.status_code in (403, 407, 429):
        return row, "fetch_error", r.status_code
    if r.status_code >= 400:
        if r.status_code == 404 and len(r.text or "") < 20000 and JS_REDIRECT.search(r.text or ""):
            return row, "js_redirect", "404 page that forwards with script (works in a browser; store the final URL)"
        body = TAG.sub(" ", r.text or "")[:2000]
        m = SOFT_404.search(body)
        return row, "http_error", f"{r.status_code}" + (f" {m.group(0)!r}" if m else "")
    if _redirected_away(url, str(r.url)):
        return row, "redirect_away", str(r.url)[:100]
    text = " ".join(unescape(TAG.sub(" ", r.text or "")).lower().split())
    m = SOFT_404.search(text[:20000])
    if m and not _title_on_page(row.get("title"), text):
        return row, "soft_404", m.group(0)
    if not _title_on_page(row.get("title"), text):
        return row, "title_missing", (row.get("title") or "")[:60]
    return row, "ok", r.status_code


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--domain")
    ap.add_argument("--per-broker", type=int, default=3)
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--seed", type=int, default=None, help="fix the sample (default: new sample each run)")
    ap.add_argument("--csv", default=f"link_health_{time.strftime('%Y-%m-%d')}.csv")
    a = ap.parse_args()

    sample = load(db(), a.domain, a.per_broker, a.seed)
    print(f"{len(sample)} links across {len({r['broker_domain'] for r in sample})} brokers (read only)", flush=True)
    by, out = defaultdict(Counter), []
    with ThreadPoolExecutor(a.workers) as pool:
        for row, verdict, detail in pool.map(check, sample):
            by[row["broker_domain"]][verdict] += 1
            out.append({"broker_domain": row["broker_domain"], "id": row["id"], "verdict": verdict,
                        "detail": str(detail)[:200], "title": (row.get("title") or "")[:100], "url": row["url"]})
            if verdict not in ("ok", "fetch_error"):
                print(f"  {verdict:13} {row['broker_domain']:32} {detail}", flush=True)

    with open(a.csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0].keys()) if out else ["broker_domain"])
        w.writeheader()
        w.writerows(sorted(out, key=lambda r: (r["broker_domain"], r["verdict"])))

    bad_kinds = ("http_error", "soft_404", "redirect_away", "title_missing")
    flagged = []
    for d, c in by.items():
        checked = sum(c.values()) - c["fetch_error"]
        bad = sum(c[k] for k in bad_kinds)
        if checked and bad:
            flagged.append((bad / checked, bad, checked, d, c))
    flagged.sort(reverse=True)
    total = Counter()
    for c in by.values():
        total.update(c)
    print(f"\nTOTAL {dict(total)}")
    print(f"\nBrokers with broken links (worst first) — {len(flagged)} of {len(by)}:")
    for share, bad, checked, d, c in flagged:
        kinds = ", ".join(f"{k}={c[k]}" for k in bad_kinds if c[k])
        print(f"  {d:34} {bad}/{checked} broken ({share:.0%})  {kinds}")
    print(f"\nCSV: {a.csv}")


if __name__ == "__main__":
    main()
