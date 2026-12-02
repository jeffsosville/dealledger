// pages/api/click.ts — click beacon from CLICK_TRACKER_JS (lib/clickout.ts).
// Logs one row in listing_clicks via the existing dl_click / dl_click_broker
// RPCs. Never redirects anywhere. Counts as human only when the browser says
// the request came from our own page (Sec-Fetch-Site same-origin); bot and
// burst rules in the RPCs still apply.
import type { NextApiRequest, NextApiResponse } from 'next';
import { getServerSupabase } from '../../lib/supabaseServer';

const first = (v: string | string[] | undefined) => (Array.isArray(v) ? v[0] : v) ?? null;

export default async function handler(req: NextApiRequest, res: NextApiResponse) {
  res.setHeader('Cache-Control', 'no-store');
  if (req.method !== 'POST') return res.status(405).end();

  let d = '';
  try {
    const body = typeof req.body === 'string' ? JSON.parse(req.body) : req.body;
    d = typeof body?.d === 'string' ? body.d.slice(0, 200) : '';
  } catch { return res.status(204).end(); }

  // Only our own pages may send beacons; anything else is dropped unlogged.
  const origin = first(req.headers.origin);
  if (origin && !/^https:\/\/(www\.)?dealledger\.org$/.test(origin)) return res.status(204).end();
  const parts = d.split('|');
  const site = first(req.headers['sec-fetch-site']);
  const human = site === 'same-origin';
  const ua = first(req.headers['user-agent']);
  const referrer = first(req.headers.referer);
  const ip = first(req.headers['x-forwarded-for'])?.split(',')[0]?.trim() || req.socket?.remoteAddress || null;

  try {
    if (parts[0] === 'l' && /^\d{1,15}$/.test(parts[1] || '') && parts[1] !== '0') {
      await getServerSupabase().rpc('dl_click', {
        p_listing_number: Number(parts[1]), p_source: (parts[2] || '').slice(0, 32) || null,
        p_referrer: referrer, p_ua: ua, p_human: human, p_ip: ip,
      });
    } else if (parts[0] === 'b' && /^[a-z0-9-]{1,120}$/.test(parts[1] || '')) {
      await getServerSupabase().rpc('dl_click_broker', {
        p_slug: parts[1], p_kind: parts[2] === 'listings' ? 'listings' : 'home',
        p_source: (parts[3] || '').slice(0, 32) || null,
        p_referrer: referrer, p_ua: ua, p_human: human, p_ip: ip,
      });
    }
  } catch { /* never fail the beacon */ }
  return res.status(204).end();
}
