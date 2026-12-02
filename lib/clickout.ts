// lib/clickout.ts
//
// Outbound click tracking. Every link from dealledger.org to a broker's site
// goes through /go/{listing_number} or /go/b/{slug}. Those routes log one row
// in listing_clicks (via the dl_click / dl_click_broker RPCs) and redirect.
// The destination always comes from the database, so /go is not an open
// redirect. See sql/2026-10-08_click_tracking.sql.

import type { GetServerSidePropsContext } from 'next';
import { getSupabase } from './supabase';

/** Link to a listing on the broker's own site, tracked. */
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

export const redirectTo = (url: string | null, fallback: string, campaign: 'listing' | 'broker' = 'listing') => {
  const safe = url ? safeLocation(url) : null;
  return {
    redirect: { destination: (safe && withUtm(safe, campaign)) || fallback, permanent: false },
  };
};

export { getSupabase };
