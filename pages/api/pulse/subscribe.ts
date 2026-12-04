// POST /api/pulse/subscribe { email, path?, website? } — `website` is a honeypot.
import type { NextApiRequest, NextApiResponse } from 'next';
import { serviceDb } from '../../../lib/alerts';
import { pulseConfirmEmail, sendPulseEmail } from '../../../lib/pulse';

export default async function handler(req: NextApiRequest, res: NextApiResponse) {
  if (req.method !== 'POST') return res.status(405).json({ error: 'POST only' });
  const b = (req.body || {}) as Record<string, unknown>;
  const str = (v: unknown) => (typeof v === 'string' && v.trim() ? v.trim() : null);
  if (str(b.website)) return res.status(200).json({ ok: true });
  const email = str(b.email)?.toLowerCase().slice(0, 254) ?? null;
  if (!email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) return res.status(400).json({ error: 'Enter a valid email.' });

  const db = serviceDb();
  const { data: existing, error: selErr } = await db.from('pulse_subscribers')
    .select('token, confirmed_at, unsubscribed_at').eq('email', email).maybeSingle();
  if (selErr) { console.error('pulse select', selErr); return res.status(500).json({ error: 'Something went wrong. Try again.' }); }
  if (existing?.confirmed_at && !existing.unsubscribed_at) return res.status(200).json({ ok: true, already: true });

  let token = existing?.token as string | undefined;
  if (existing) {
    await db.from('pulse_subscribers').update({ unsubscribed_at: null, confirmed_at: null }).eq('token', token!);
  } else {
    const { data, error } = await db.from('pulse_subscribers')
      .insert({ email, source_path: str(b.path)?.slice(0, 200) ?? null }).select('token').single();
    if (error || !data) { console.error('pulse insert', error); return res.status(500).json({ error: 'Something went wrong. Try again.' }); }
    token = data.token;
  }
  try {
    await sendPulseEmail(email, 'Confirm your Pulse subscription', pulseConfirmEmail(token!));
  } catch (e) {
    console.error('pulse confirm email', e);
    return res.status(502).json({ error: "Couldn't send the confirmation email. Try again." });
  }
  return res.status(200).json({ ok: true });
}
