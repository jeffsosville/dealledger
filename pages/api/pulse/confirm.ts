// GET /api/pulse/confirm?t=<token>
import type { NextApiRequest, NextApiResponse } from 'next';
import { resultPage, serviceDb } from '../../../lib/alerts';
import { UUID } from '../../../lib/pulse';

export default async function handler(req: NextApiRequest, res: NextApiResponse) {
  const t = typeof req.query.t === 'string' ? req.query.t : '';
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  if (!UUID.test(t)) return res.status(400).send(resultPage('Link not valid', 'This confirmation link is incomplete.', '/writing', 'Go to the Pulse'));
  const db = serviceDb();
  const { data } = await db.from('pulse_subscribers').select('confirmed_at').eq('token', t).maybeSingle();
  if (!data) return res.status(404).send(resultPage('Link not valid', 'We couldn’t find that subscription.', '/writing', 'Go to the Pulse'));
  if (!data.confirmed_at) await db.from('pulse_subscribers').update({ confirmed_at: new Date().toISOString(), unsubscribed_at: null }).eq('token', t);
  return res.status(200).send(resultPage('You’re subscribed', 'I’ll email you when a new essay goes up. Every email has a one-click unsubscribe, and you can always just reply.', '/writing', 'Back to the Pulse'));
}
