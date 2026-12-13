"""
Output-anomaly guard (2026-12-08, Jeff approved).

A crawl must not close `ok` when its output looks nothing like the broker's
history. Cases: p1businessbrokers.com (hijacked 2026-11-29, serves Indonesian
baby-clothing spam; V6 read nav links as listings and logged ok 12/12 daily),
livmo.com (V6 indexed nav / blog / form pages and an off-domain axial.net link).

Pure `evaluate()` does the maths and is tested offline with fixtures.
`check()` reads history (GET only, never writes) and degrades to "no history"
when keys are blank or the read fails; the history-free signals still run.

Signals
-------
History signals (need >= MIN_HISTORY prior rows for the domain):
  new_urls      share of this crawl's URLs never seen for the broker
  title_low     share of titles matching a historical title (exact or token
                Jaccard >= 0.6) is below TITLE_OVERLAP_LOW
  off_pattern   share of URLs whose (host, first-path-segment) shape is not one
                the broker has used (shapes holding >= 10% of rows or >= 3 rows)
  nofin_jump    rows with no price/cash flow/revenue/"not disclosed" flag jump
                from a minority of history to nearly all rows
History-free signals (always run, need >= MIN_ROWS rows):
  offdomain     URLs on a host that is not the broker's (or a host that already
                holds >= 3 history rows, e.g. a dealrelations feed)
  nonlisting    URL's LAST path segment is a page-type word (value-assessment,
                services, about, contact ...). NOT /blog/: resolutionep.com
                publishes 20 real listings under /blog/<slug>.
  article       titles shaped like articles (How/Why/What/Best/Top N/..., ends '?')
  nofin_abs     nearly all rows have no financial field (n >= 5)

Trip rule: (title_low AND (off_pattern OR nofin_jump))
           OR (title_low AND new_urls AND one history-free signal)
           OR two or more history-free signals.
new_urls alone never corroborates title_low: a broker that replaces its whole
inventory under the same URL shape with prices intact is turnover, not a hijack.
title_low alone never trips (a small broker can turn over); a URL-scheme
migration with the same titles never trips (title overlap stays high); a first
crawl (no history) can only trip on the history-free signals, never on
"everything is new".
"""

from __future__ import annotations

import os
import re
import logging
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

MIN_HISTORY = 5            # prior rows needed before history signals run
MIN_ROWS = 3               # crawl rows needed before any signal runs
NEW_URL_SHARE = 0.80
TITLE_OVERLAP_LOW = 0.20
OFF_PATTERN_SHARE = 0.50
NOFIN_CURRENT = 0.80
NOFIN_HISTORY_MAX = 0.40
OFFDOMAIN_SHARE = 0.20
NONLISTING_SHARE = 0.20
ARTICLE_SHARE = 0.30
NOFIN_ABS_MIN_ROWS = 5
HISTORY_DAYS = 60
HISTORY_LIMIT = 3000
TITLE_JACCARD = 0.60

_NONLISTING_LAST = {
    "value-assessment", "valuation", "business-valuation", "free-valuation",
    "about", "about-us", "contact", "contact-us", "services", "our-services",
    "team", "our-team", "careers", "privacy-policy", "terms", "faq", "faqs",
    "resources", "insights", "news", "press", "testimonials", "how-it-works",
    "login", "register", "cart", "checkout", "my-account", "shop",
    "sitemap", "search", "home",
}
_NAV_TITLES = {"services", "about", "about us", "contact", "contact us", "home",
               "m&a advisor", "resources", "team", "careers", "faq", "blog"}
_ARTICLE_RE = re.compile(
    r"^(how|why|what|when|who|which|best|top \d+|\d+ (ways|things|reasons|tips)|"
    r"does|do|is|are|should|can|will|guide|the (ultimate|complete) guide)\b", re.I)


def _bare(host: str) -> str:
    host = (host or "").lower().split(":")[0]
    return host[4:] if host.startswith("www.") else host


def norm_url(url: str) -> str:
    try:
        p = urlsplit((url or "").strip())
    except ValueError:
        return (url or "").strip().lower()
    q = "&".join(sorted(x for x in p.query.split("&")
                        if x and not x.lower().startswith("utm_")))
    return f"{_bare(p.netloc)}{p.path.rstrip('/').lower()}" + (f"?{q}" if q else "")


def _segs(url: str) -> list[str]:
    try:
        return [s for s in urlsplit(url).path.split("/") if s]
    except ValueError:
        return []


def shape(url: str) -> tuple[str, str]:
    """(host, first path segment). A lone root-level slug is '<slug>' so a
    broker whose listings sit at /acme-pizza/ does not look off-pattern for
    every new listing; query-only URLs are '<query>'."""
    try:
        p = urlsplit(url or "")
    except ValueError:
        return ("", "")
    segs = _segs(url)
    if not segs:
        return (_bare(p.netloc), "<query>")
    if len(segs) == 1:
        return (_bare(p.netloc), "<slug>")
    return (_bare(p.netloc), segs[0].lower())


def _tokens(title: str) -> frozenset:
    return frozenset(re.findall(r"[a-z0-9]+", (title or "").lower()))


def has_financial(row: dict) -> bool:
    return bool(row.get("asking_price") or row.get("cash_flow")
                or row.get("revenue") or row.get("price_not_disclosed"))


def _on_domain(host: str, domain: str) -> bool:
    h, d = _bare(host), _bare(domain)
    return bool(d) and (h == d or h.endswith("." + d))


def _title_overlap(cur_titles: list[str], hist_titles: list[str]) -> float:
    hist_exact = {" ".join(sorted(_tokens(t))) for t in hist_titles}
    hist_tok = [_tokens(t) for t in hist_titles[:HISTORY_LIMIT]]
    hit = 0
    for t in cur_titles:
        tk = _tokens(t)
        if not tk:
            continue
        if " ".join(sorted(tk)) in hist_exact:
            hit += 1
            continue
        for h in hist_tok:
            if h and len(tk & h) / len(tk | h) >= TITLE_JACCARD:
                hit += 1
                break
    return hit / len(cur_titles) if cur_titles else 1.0


def evaluate(listings: list[dict], history: list[dict] | None, domain: str) -> dict:
    """Pure. Returns {tripped, reasons, signals, history_rows, rows}.
    history = prior rows for the domain ({url,title,asking_price,...}) with
    poisoned rows (quarantined, written during an earlier anomaly) already
    removed by the caller. None / short history -> history signals skipped."""
    rows = [l for l in listings or [] if l.get("url") or l.get("title")]
    n = len(rows)
    hist = list(history or [])
    out = {"tripped": False, "reasons": [], "signals": {}, "rows": n,
           "history_rows": len(hist), "has_history": len(hist) >= MIN_HISTORY}
    if n < MIN_ROWS:
        out["note"] = f"{n} rows < {MIN_ROWS}, guard not applied"
        return out
    sig = out["signals"]

    # ---- history-free
    hosts_hist: dict[str, int] = {}
    for r in hist:
        h = shape(r.get("url") or "")[0]
        hosts_hist[h] = hosts_hist.get(h, 0) + 1
    def _host_ok(u):
        h = _bare(urlsplit(u or "").netloc) if u else ""
        # J8-B 2026-12-12: a DealRelations white-label feed host (<firm>.dealrelations.com) is the broker's own
        # embedded feed (V6 iframe unwrap / DR_FEED_FIRST), not an off-site redirect. homecarebuysell.com tripped
        # on its first crawl (feed host mgm.dealrelations.com has no history yet).
        return ((not h) or _on_domain(h, domain) or hosts_hist.get(h, 0) >= 3
                or h.endswith(".dealrelations.com"))
    off = sum(1 for l in rows if not _host_ok(l.get("url")))
    sig["offdomain"] = round(off / n, 3)
    nl = sum(1 for l in rows
             if (_segs(l.get("url") or "")[-1:] or [""])[0].lower() in _NONLISTING_LAST
             or (l.get("title") or "").strip().lower() in _NAV_TITLES)
    sig["nonlisting"] = round(nl / n, 3)
    art = sum(1 for l in rows
              if _ARTICLE_RE.match((l.get("title") or "").strip())
              or (l.get("title") or "").strip().endswith("?"))
    sig["article"] = round(art / n, 3)
    # J8-B 2026-12-12: broker-marked sold rows carry no figures by design (homecarebuysell: 11 sold + 1 active
    # read as "92% no financials"); judge the no-financial share on the non-sold rows only.
    live_rows = [l for l in rows if (l.get("status") or "active") != "sold"]
    nofin = (sum(1 for l in live_rows if not has_financial(l)) / len(live_rows)) if live_rows else 0.0
    sig["nofin"] = round(nofin, 3)
    abs_fired = []
    if sig["offdomain"] >= OFFDOMAIN_SHARE:
        abs_fired.append(f"offdomain {off}/{n} URLs off {domain}")
    if sig["nonlisting"] >= NONLISTING_SHARE:
        abs_fired.append(f"nonlisting {nl}/{n} nav/page-type URLs or titles")
    if sig["article"] >= ARTICLE_SHARE:
        abs_fired.append(f"article {art}/{n} article-shaped titles")
    if len(live_rows) >= NOFIN_ABS_MIN_ROWS and nofin >= NOFIN_CURRENT:
        abs_fired.append(f"nofin {nofin:.0%} of rows have no price/cash flow/revenue")

    # ---- history
    hist_fired = []
    title_low = False
    if out["has_history"]:
        hurls = {norm_url(r.get("url") or "") for r in hist}
        new = sum(1 for l in rows if norm_url(l.get("url") or "") not in hurls) / n
        ov = _title_overlap([l.get("title") or "" for l in rows],
                            [r.get("title") or "" for r in hist])
        counts: dict = {}
        for r in hist:
            s = shape(r.get("url") or "")
            counts[s] = counts.get(s, 0) + 1
        shapes = {s for s, c in counts.items() if c >= 3 or c / len(hist) >= 0.10}
        offp = sum(1 for l in rows if shape(l.get("url") or "") not in shapes) / n
        hist_nofin = sum(1 for r in hist if not has_financial(r)) / len(hist)
        sig.update(new_urls=round(new, 3), title_overlap=round(ov, 3),
                   off_pattern=round(offp, 3), hist_nofin=round(hist_nofin, 3))
        title_low = ov < TITLE_OVERLAP_LOW
        if new >= NEW_URL_SHARE:
            hist_fired.append(f"new_urls {new:.0%} of URLs never seen before")
        if offp >= OFF_PATTERN_SHARE:
            hist_fired.append(f"off_pattern {offp:.0%} of URLs off the broker's path shapes")
        if nofin >= NOFIN_CURRENT and hist_nofin <= NOFIN_HISTORY_MAX:
            hist_fired.append(f"nofin_jump {nofin:.0%} no-financial vs {hist_nofin:.0%} in history")
        if title_low:
            out["reasons"].append(f"title_low {ov:.0%} of titles match history")
    else:
        out["note"] = f"no history ({len(hist)} rows < {MIN_HISTORY}): history signals skipped"

    strong = [x for x in hist_fired if not x.startswith("new_urls")]
    weak_new = any(x.startswith("new_urls") for x in hist_fired)
    if ((title_low and strong) or (title_low and weak_new and abs_fired)
            or len(abs_fired) >= 2):
        out["tripped"] = True
    out["reasons"] += hist_fired + abs_fired
    return out


def summarize(v: dict) -> str:
    return "; ".join(v["reasons"])[:400]


# ---------------------------------------------------------------- history IO
def _env():
    url = os.environ.get("SUPABASE_URL", "https://kqckuedsyyosmccushyd.supabase.co")
    key = (os.environ.get("SUPABASE_SERVICE_KEY")
           or os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or "")
    return url, key


def anomaly_streak_start(runs: list[dict]) -> str | None:
    """runs = crawl_run rows newest first ({started_at,status,error}). Returns
    the started_at of the oldest run in the unbroken trailing anomaly streak,
    so rows first seen from then on (written by anomalous crawls) are not
    treated as the broker's history. None when the latest run is not one."""
    start = None
    for r in runs:
        is_anom = (r.get("status") == "anomaly"
                   or str(r.get("error") or "").startswith("ANOMALY"))
        if not is_anom:
            break
        start = r.get("started_at")
    return start


def filter_history(rows: list[dict], streak_start: str | None) -> list[dict]:
    out = []
    for r in rows:
        if str(r.get("status") or "").startswith(("quarantined", "superseded", "parse_error")):
            continue
        if streak_start and str(r.get("first_seen") or "") >= streak_start:
            continue
        out.append(r)
    return out


def load_history(domain: str) -> list[dict] | None:
    """GET-only. None when unreadable (keys blank, HTTP error, exception)."""
    url, key = _env()
    if not key:
        return None
    try:
        import requests
        from datetime import datetime, timedelta, timezone
        h = {"apikey": key, "Authorization": f"Bearer {key}"}
        dom = _bare(domain)
        since = (datetime.now(timezone.utc) - timedelta(days=HISTORY_DAYS)).isoformat()
        r = requests.get(f"{url}/rest/v1/listings_direct", headers=h, timeout=20, params={
            "select": "url,title,asking_price,cash_flow,revenue,price_not_disclosed,status,first_seen",
            "broker_domain": f"in.({dom},www.{dom})", "source": "eq.broker_direct",
            "last_seen": f"gt.{since}", "limit": str(HISTORY_LIMIT)})
        if not r.ok:
            log.warning("output_anomaly: history HTTP %s for %s", r.status_code, dom)
            return None
        rows = r.json()
        r2 = requests.get(f"{url}/rest/v1/crawl_run", headers=h, timeout=20, params={
            "select": "started_at,status,error", "broker_domain": f"in.({dom},www.{dom})",
            "source": "eq.v6", "order": "started_at.desc", "limit": "10"})
        runs = r2.json() if r2.ok else []
        return filter_history(rows, anomaly_streak_start(runs))
    except Exception as e:                                  # never raise
        log.warning("output_anomaly: history read failed for %s: %s", domain, e)
        return None


def check(domain: str, listings: list[dict], history: list[dict] | None = "load") -> dict:
    """Evaluate a crawl's output and log one line either way (principle 17).
    Never raises; on any internal error returns tripped=False and says so."""
    try:
        if history == "load":
            history = load_history(domain)
        v = evaluate(listings, history, domain)
        if history is None:
            v["note"] = "no history (keys blank or history unreadable); history-free signals only"
        return v
    except Exception as e:
        log.error("output_anomaly: guard errored for %s: %s", domain, e)
        return {"tripped": False, "reasons": [f"guard error: {e}"], "signals": {},
                "rows": len(listings or []), "history_rows": 0, "has_history": False}


def log_line(domain: str, v: dict) -> str:
    return (f"output-anomaly {domain}: {'TRIPPED' if v['tripped'] else 'ok'} "
            f"rows={v['rows']} hist={v['history_rows']} signals={v['signals']}"
            + (f" [{summarize(v)}]" if v["reasons"] else "")
            + (f" ({v['note']})" if v.get("note") else ""))
