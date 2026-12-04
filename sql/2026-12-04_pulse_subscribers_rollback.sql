drop index if exists public.pulse_subscribers_email_key;
drop index if exists public.pulse_subscribers_token_key;
alter table public.pulse_subscribers
  drop column if exists source_path, drop column if exists unsubscribed_at,
  drop column if exists confirmed_at, drop column if exists token;
