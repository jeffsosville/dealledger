// GET or POST /api/pulse/unsubscribe?t=<token>
import type { NextApiRequest, NextApiResponse } from 'next';
import { resultPage, serviceDb } from '../../../lib/alerts';
import { UUID } from '../../../lib/pulse';

export default async function handler(req: NextApiRequest, res: NextApiResponse) {
  const t = typeof req.query.t === 'string' ? req.query.t : '';
  res.setHeader('Cache-Control', 'no-store');
  if (UUID.test(t)) await serviceDb().from('pulse_subscribers').update({ unsubscribed_at: new Date().toISOString() }).eq('token', t).is('unsubscribed_at', null);
  if (req.method === 'POST') return res.status(200).json({ ok: true });
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  return res.status(200).send(resultPage('Unsubscribed', 'You won’t get any more Pulse emails.', '/writing', 'Go to the Pulse'));
}
