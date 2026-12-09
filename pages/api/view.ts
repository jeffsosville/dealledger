// pages/api/view.ts — listing page-view beacon (lib/viewBeacon.ts).
// One row per listing × daily IP hash × day in listing_page_views via dl_view.
// Human only when the browser says the request came from our own page.
import type { NextApiRequest, NextApiResponse } from 'next';
import { getServerSupabase } from '../../lib/supabaseServer';

const first = (v: string | string[] | undefined) => (Array.isArray(v) ? v[0] : v) ?? null;

export default async function handler(req: NextApiRequest, res: NextApiResponse) {
  res.setHeader('Cache-Control', 'no-store');
  if (req.method !== 'POST') return res.status(405).end();

  let n = '';
  let e = false;
  try {
    const body = typeof req.body === 'string' ? JSON.parse(req.body) : req.body;
    n = String(body?.n ?? '');
    e = body?.e === 1;
  } catch { return res.status(204).end(); }
  if (!/^\d{1,15}$/.test(n) || n === '0') return res.status(204).end();

  const origin = first(req.headers.origin);
  if (origin && !/^https:\/\/(www\.)?dealledger\.org$/.test(origin)) return res.status(204).end();

  const human = first(req.headers['sec-fetch-site']) === 'same-origin';
  const ip = first(req.headers['x-forwarded-for'])?.split(',')[0]?.trim() || req.socket?.remoteAddress || null;

  try {
    await getServerSupabase().rpc('dl_view', {
      p_listing_number: Number(n),
      p_ua: first(req.headers['user-agent']),
      p_referrer: first(req.headers.referer),
      p_ip: ip,
      p_human: human,
      p_engaged: e,
    });
  } catch { /* never fail the beacon */ }
  return res.status(204).end();
}
