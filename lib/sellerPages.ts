// lib/sellerPages.ts
//
// Seller-question pages (six-industry, 90-day experiment, Jeff Dec 6 2026):
//   /businesses-for-sale/type/{slug}/asking-prices
//
// All numbers come from mv_seller_page_stats / mv_seller_page_listings
// (claude/staging/2026-12-06/seller-pages-PROPOSED.sql), refreshed daily after
// refresh_listings_page_v2. Nothing here hard-codes a figure. New file: nothing
// in lib/seo.ts or the existing type pages reads it.

import { getSupabase } from './supabase';

export const SELLER_MIN_PCT = 30;    // percentile block needs this many priced listings
export const SELLER_MIN_BAND = 10;   // a cash-flow band shows only at this n
export const SELLER_MIN_STATE = 5;   // a state row shows only at this n
export const SELLER_MIN_BASIS = 30;  // a separate SDE / EBITDA median needs this n
export const SELLER_MIN_CHANGES = 3; // recent price changes block needs this many

export type SellerPageDef = {
  slug: string;        // type-page slug (TYPES[vertical].slug)
  vertical: string;    // TYPES key and mv_seller_page_stats.industry
  singular: string;    // "laundromat", "HVAC business"
  title: string;       // {n} = listings
  h1: string;
  question: string;    // the searcher's question, answered in the FAQ
  multipleNoun: string; // "laundromats", used in "What multiple do ___ list at?"
  bothWays: boolean;   // show medians with and without real-estate mentions
};

export const SELLER_PAGES: SellerPageDef[] = [
  { slug: 'laundromats', vertical: 'laundromat', singular: 'laundromat',
    title: 'What Is a Laundromat Worth? Asking Prices From {n} Listings', h1: 'What laundromats are listed for',
    question: 'What is a laundromat worth?', multipleNoun: 'laundromats', bothWays: true },
  { slug: 'hvac', vertical: 'hvac', singular: 'HVAC business',
    title: 'HVAC Business Valuation: What {n} Current Listings Are Asking', h1: 'What HVAC businesses are listed for',
    question: 'How much is an HVAC business worth?', multipleNoun: 'HVAC businesses', bothWays: false },
  { slug: 'landscaping', vertical: 'landscaping', singular: 'landscaping business',
    title: 'Landscaping Business Valuation Multiples: What {n} Listings Ask', h1: 'Landscaping asking-price multiples',
    question: 'How much is a landscaping business worth?', multipleNoun: 'landscaping businesses', bothWays: false },
  { slug: 'cleaning', vertical: 'cleaning', singular: 'cleaning business',
    title: 'What Is a Cleaning Business Worth? Asking Prices From {n} Listings', h1: 'What cleaning businesses are listed for',
    question: 'What is a cleaning business worth?', multipleNoun: 'cleaning businesses', bothWays: false },
  { slug: 'plumbing', vertical: 'plumbing', singular: 'plumbing business',
    title: 'Plumbing Business Valuation: What {n} Current Listings Are Asking', h1: 'What plumbing businesses are listed for',
    question: 'How much is a plumbing business worth?', multipleNoun: 'plumbing businesses', bothWays: false },
  { slug: 'car-washes', vertical: 'car_wash', singular: 'car wash',
    title: 'What Is a Car Wash Worth? Asking Prices From {n} Listings', h1: 'What car washes are listed for',
    question: 'What is a car wash worth?', multipleNoun: 'car washes', bothWays: true },
];

// Broker-list display overrides (Jeff 2026-12-07). bizmls.com is a Florida MLS with multiple
// offices, not one broker: label it as that and give it no DealLedger broker page link.
export const SELLER_BROKER_OVERRIDES: Record<string, { label: string; brokerPage: boolean }> = {
  'bizmls.com': { label: 'BizMLS (Florida MLS, multiple offices)', brokerPage: false },
};

export const sellerPageFromSlug = (slug: string) => SELLER_PAGES.find((p) => p.slug === slug) ?? null;
export const sellerPath = (slug: string) => `/businesses-for-sale/type/${slug}/asking-prices`;

export type SellerStats = {
  industry: string; slug: string; listings: number;
  n_price: number; price_p25: number | null; price_p50: number | null; price_p75: number | null;
  n_cash_flow: number; cash_flow_p50: number | null;
  n_mult: number; n_mult_excluded: number; mult_p25: number | null; mult_p50: number | null; mult_p75: number | null;
  n_real_estate: number; n_price_ex_re: number; price_p50_ex_re: number | null;
  n_mult_ex_re: number; mult_p50_ex_re: number | null;
  brokers: number;
  cash_flow_basis: { sde?: number; ebitda?: number; unspecified?: number; sde_mult_p50?: number | null; ebitda_mult_p50?: number | null } | null;
  n_stats_excluded: number; stats_excluded_brokers: string | null;
  bands: { n: number; band: string; mult_p50: number | null }[] | null;
  states: { n: number; state: string; price_p50: number | null }[] | null;
  broker_list: { n: number; slug: string; domain: string }[] | null;
  n_price_changes: number; n_price_cuts: number;
  refreshed_at: string | null;
};

export type SellerListing = {
  listing_number: number; title: string | null; source_url: string | null; broker_domain: string | null;
  broker_slug: string | null; state_code: string | null; price: number | null; cash_flow: number | null;
  last_seen: string | null; stats_excluded: boolean;
};

export type SellerChange = {
  listing_number: number; title: string; prev_price: number; next_price: number; pct_change: number; date: string;
};

export async function sellerStats(industry: string): Promise<SellerStats | null> {
  const { data, error } = await getSupabase().from('mv_seller_page_stats').select('*').eq('industry', industry).maybeSingle();
  // Throw rather than return null: Next keeps the last good page instead of caching a thin one.
  if (error) throw new Error(`mv_seller_page_stats: ${error.message}`);
  return (data as SellerStats) ?? null;
}

const LCOLS = 'listing_number, title, source_url, broker_domain, broker_slug, state_code, price, cash_flow, last_seen, stats_excluded';

/** Ten current listings, preferring rows that count in the statistics and carry a price. */
export async function sellerSample(industry: string, limit = 10): Promise<SellerListing[]> {
  const { data, error } = await getSupabase().from('mv_seller_page_listings').select(LCOLS)
    .eq('industry', industry).eq('stats_excluded', false).gt('price', 0)
    .order('last_seen', { ascending: false }).order('listing_number', { ascending: false }).limit(limit);
  if (error) throw new Error(`mv_seller_page_listings: ${error.message}`);
  return (data || []) as SellerListing[];
}

/** Verified asking-price changes on this industry's listings (price_history is approved, broker-direct only). */
export async function sellerChanges(industry: string): Promise<SellerChange[]> {
  const sb = getSupabase();
  const { data: ls, error: e1 } = await sb.from('mv_seller_page_listings').select('listing_number, title')
    .eq('industry', industry).limit(2000);
  if (e1) throw new Error(`mv_seller_page_listings: ${e1.message}`);
  const title = new Map<number, string>((ls || []).map((l: any) => [Number(l.listing_number), String(l.title || '')]));
  const ids = Array.from(title.keys());
  const out: SellerChange[] = [];
  for (let i = 0; i < ids.length; i += 200) {
    const { data, error } = await sb.from('price_history')
      .select('listing_number, prev_price, prev_last_seen, next_price, next_first_seen, pct_change')
      .in('listing_number', ids.slice(i, i + 200));
    if (error) throw new Error(`price_history: ${error.message}`);
    for (const c of data || []) {
      const prev = Number(c.prev_price), next = Number(c.next_price);
      const day = String(c.next_first_seen).slice(0, 10);
      // Same guard as /price-changes: never show a change the listing page would hide.
      if (!(prev > 0 && next > 0) || day <= String(c.prev_last_seen).slice(0, 10)) continue;
      out.push({ listing_number: Number(c.listing_number), title: title.get(Number(c.listing_number)) || 'Untitled listing',
        prev_price: prev, next_price: next, pct_change: Number(c.pct_change), date: day });
    }
  }
  return out.sort((a, b) => (a.date < b.date ? 1 : -1)).slice(0, 10);
}
