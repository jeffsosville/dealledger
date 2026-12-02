// lib/clickout.ts
//
// Outbound click tracking.
//
// Dec 2 2026 (containment): links to brokers are DIRECT hrefs. A click is
// recorded by a browser beacon (CLICK_TRACKER_JS -> POST /api/click) that only
// fires on a trusted, user-initiated click. Crawlers that harvest links never
// pass through our servers on their way to a broker, and they no longer get
// counted.
//
// /go/{n} and /go/b/{slug} remain only for old links in crawler queues: they
// log the hit (source 'go_legacy', never human) and redirect to our OWN page,
// never to the broker. /go/0 is the honeypot (see TRAP_HREF).

import type { GetServerSidePropsContext } from 'next';
import { getSupabase } from './supabase';

/** Legacy tracked link (kept for reference; no longer rendered). */
export const goListing = (listingNumber: number | string, source: string) =>
  `/go/${encodeURIComponent(String(listingNumber))}?s=${encodeURIComponent(source)}`;

/** Honeypot click-out (/go/0). Rendered hidden on listing pages; people never see or reach it. */
export const TRAP_HREF = '/go/0?s=lp';

/** Link to a broker's homepage or listings page, tracked. */
export const goBroker = (slug: string, kind: 'home' | 'listings', source: string) =>
  `/go/b/${encodeURIComponent(slug)}?to=${kind}&s=${encodeURIComponent(source)}`;

/**
 * True only for a user-initiated click from a page on dealledger.org. Real
 * browsers send Sec-Fetch-User: ?1 for a click and Sec-Fetch-Site:
 * same-origin/same-site when the link was on our own page. Crawlers that pull
 * /go URLs out of the HTML (and ignore robots.txt) don't send these, which is
 * how ~10,000 fake click-outs a day got counted before Oct 19, 2026.
 */
export const isHumanClick = (ctx: GetServerSidePropsContext): boolean => {
  const h = ctx.req.headers;
  const user = h['sec-fetch-user'];
  const site = h['sec-fetch-site'];
  return user === '?1' && (site === 'same-origin' || site === 'same-site');
};

export const requestMeta = (ctx: GetServerSidePropsContext) => {
  const s = ctx.query.s;
  const fwd = ctx.req.headers['x-forwarded-for'];
  const ip = (Array.isArray(fwd) ? fwd[0] : fwd)?.split(',')[0]?.trim() || ctx.req.socket?.remoteAddress || null;
  return {
    ip,
    source: typeof s === 'string' ? s.slice(0, 32) : null,
    referrer: (ctx.req.headers.referer as string | undefined) ?? null,
    ua: (ctx.req.headers['user-agent'] as string | undefined) ?? null,
    human: isHumanClick(ctx),
  };
};

/**
 * Broker URLs can contain spaces, en/em dashes, curly quotes, etc. Node
 * rejects any non-ASCII byte in a Location header (ERR_INVALID_CHAR), which
 * surfaced as a 500 on /go. Percent-encode without double-encoding.
 */
const safeLocation = (url: string): string | null => {
  let decoded = url.trim();
  try { decoded = decodeURI(decoded); } catch { /* malformed %-seq: encode as-is */ }
  try {
    const out = encodeURI(decoded);
    return /^https?:\/\//i.test(out) ? out : null;
  } catch {
    return null; // lone surrogate etc.
  }
};

/**
 * Tag outbound traffic so brokers see it as dealledger.org / referral in
 * their own analytics. Never overwrites UTM params the broker URL already has.
 */
const withUtm = (url: string, campaign: 'listing' | 'broker'): string => {
  try {
    const u = new URL(url);
    if (u.searchParams.has('utm_source')) return url;
    u.searchParams.set('utm_source', 'dealledger.org');
    u.searchParams.set('utm_medium', 'referral');
    u.searchParams.set('utm_campaign', campaign);
    return u.toString();
  } catch {
    return url;
  }
};

/**
 * Direct href to the broker's own page, WITHOUT our UTM tags. The tags are
 * added by CLICK_TRACKER_JS only on a real click, so link harvesters that
 * fetch the raw href don't show up in brokers' analytics as DealLedger referrals.
 */
export const directHref = (url: string | null | undefined, _campaign: 'listing' | 'broker' = 'listing'): string | null => {
  void _campaign;
  return url ? safeLocation(url) : null;
};

/** data-dlc attribute value read by CLICK_TRACKER_JS. */
export const dlcListing = (listingNumber: number | string, source: string) => `l|${listingNumber}|${source}`;
export const dlcBroker = (slug: string, kind: 'home' | 'listings', source: string) => `b|${slug}|${kind}|${source}`;

/**
 * Click beacon. Fires only for trusted (real input) clicks on a[data-dlc], left
 * or middle button. Uses sendBeacon so the broker page opens immediately.
 * Kept as a string so the static homepage template can inline the same code.
 */
export const CLICK_TRACKER_JS = `(function(){
  function send(e){
    if(!e.isTrusted) return;
    var a = e.target && e.target.closest ? e.target.closest('a[data-dlc]') : null;
    if(!a) return;
    if(e.type==='auxclick' && e.button!==1) return;
    var d = a.getAttribute('data-dlc') || '';
    try {
      var u = new URL(a.href);
      if(!u.searchParams.has('utm_source')){
        u.searchParams.set('utm_source','dealledger.org');
        u.searchParams.set('utm_medium','referral');
        u.searchParams.set('utm_campaign', d.charAt(0)==='b' ? 'broker' : 'listing');
        a.href = u.toString();
      }
    } catch(_){}
    var body = JSON.stringify({d: d});
    try {
      if(navigator.sendBeacon){ navigator.sendBeacon('/api/click', new Blob([body], {type:'application/json'})); }
      else { fetch('/api/click', {method:'POST', body: body, headers:{'content-type':'application/json'}, keepalive:true}); }
    } catch(_){}
  }
  document.addEventListener('click', send, true);
  document.addEventListener('auxclick', send, true);
})();`;

export const redirectTo = (url: string | null, fallback: string, campaign: 'listing' | 'broker' = 'listing') => {
  const safe = url ? safeLocation(url) : null;
  return {
    redirect: { destination: (safe && withUtm(safe, campaign)) || fallback, permanent: false },
  };
};

export { getSupabase };
