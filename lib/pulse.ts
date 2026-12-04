// lib/pulse.ts — Pulse (essay) subscriptions. Table: pulse_subscribers (sql/2026-12-04_pulse_subscribers.sql).
import { SITE } from './alerts';

export const PULSE_FROM = 'Jeff Sosville <info@dealledger.org>';

export async function sendPulseEmail(to: string, subject: string, html: string) {
  const r = await fetch('https://api.resend.com/emails', {
    method: 'POST',
    headers: { Authorization: `Bearer ${process.env.RESEND_API_KEY}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ from: PULSE_FROM, reply_to: 'info@dealledger.org', to: [to], subject, html }),
  });
  if (!r.ok) throw new Error(`Resend ${r.status}: ${await r.text()}`);
}

export const pulseConfirmEmail = (token: string) => `<!doctype html><html><body style="margin:0;background:#fafaf9;">
<div style="max-width:560px;margin:0 auto;padding:32px 24px;font-family:Georgia,serif;font-size:17px;line-height:1.6;color:#1c1917;">
<p>Thanks for subscribing to the Pulse.</p>
<p>One click to confirm, and I’ll send you new essays when I publish them. Nothing else.</p>
<p style="margin:28px 0;"><a href="${SITE}/api/pulse/confirm?t=${token}" style="background:#1c1917;color:#fafaf9;padding:12px 20px;text-decoration:none;font-family:Menlo,monospace;font-size:13px;">Confirm</a></p>
<p>Jeff Sosville<br>Founder, DealLedger<br>info@dealledger.org · 315/430-8845</p>
<p style="margin-top:32px;padding-top:16px;border-top:1px solid #d4cfc4;font-family:Menlo,monospace;font-size:11px;color:#78716c;">If you didn’t ask for this, ignore it and you won’t hear from me.<br>DealLedger · 10 Academy St, Skaneateles, NY 13152</p>
</div></body></html>`;

export const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
