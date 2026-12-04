-- Pulse subscriptions: double opt-in + unsubscribe. Additive; existing 3 rows untouched (unconfirmed).
alter table public.pulse_subscribers
  add column if not exists token uuid not null default gen_random_uuid(),
  add column if not exists confirmed_at timestamptz,
  add column if not exists unsubscribed_at timestamptz,
  add column if not exists source_path text;
create unique index if not exists pulse_subscribers_token_key on public.pulse_subscribers(token);
create unique index if not exists pulse_subscribers_email_key on public.pulse_subscribers(lower(email));
-- Writes now go through the API with the service key; no anon access needed.
revoke insert on public.pulse_subscribers from anon;
