-- 2026-12-03: title-vocabulary allowlist for the bridge (PR: fix/title-gate-allow).
-- looks_like_real_listing() passes a title only if it contains a word from a fixed
-- list. ~2,000 rows seen in the last 2 days (342 brokers) fail it; about half are
-- real listings. These 7 brokers produce clean, priced titles that miss the word
-- list. Their rows skip the word list only: needs_review, broker_block, title length
-- (10-200), is_listing_junk, is_real_estate_junk, and the page-level
-- is_publicly_hidden (incl. is_cre_listing) all still apply.
-- Review: ops/review_title_gate_allow_20261203.csv (1,086 listings; 502 were on the
-- site before). Rollback: 2026-12-03_title_gate_allow_rollback.sql.
-- Takes effect at the next bridge run (15:00 UTC) and page refreshes after it.

create table if not exists private.title_gate_allow (
  broker_domain text primary key,          -- bare host, no www.
  added_by text not null,
  added_at timestamptz not null default now(),
  note text
);

insert into private.title_gate_allow (broker_domain, added_by, note) values
  ('bizmls.com',            'jeff', '"Pet Grooming - Duval County, FL" style; 349 rows'),
  ('vestedbb.com',          'jeff', '"Optician in Galveston County, TX"; 261'),
  ('tworld.com',            'jeff', 'Transworld titles; 228'),
  ('sunbeltnetwork.com',    'jeff', '140'),
  ('fcbb.com',              'jeff', '56'),
  ('clandbiz.com',          'jeff', '29'),
  ('negociosenflorida.com', 'jeff', 'Spanish titles; 23')
on conflict (broker_domain) do nothing;

CREATE OR REPLACE FUNCTION public.bridge_direct_to_listings()
 RETURNS void
 LANGUAGE plpgsql
 SET statement_timeout TO '600s'
AS $function$
begin
  create temp table _blocked on commit drop as
    select distinct regexp_replace(lower(broker_domain), '^www\.', '') as dom from broker_block;

  create temp table _bridge_src on commit drop as
  select distinct on (synth_num) *
  from (
    select
      public.dl_listing_number(d.id) as synth_num,
      d.*
    from listings_direct d
    where d.status = 'active'
      and not coalesce(d.needs_review, false)
      and regexp_replace(lower(coalesce(d.broker_domain,'')), '^www\.', '') not in (select dom from _blocked)
      and (
        coalesce(regexp_replace(lower(substring(d.url from '^https?://([^/:?#]+)')), '^www\.', ''), '') not in (select dom from _blocked)
        -- 2026-11-20 (Jeff): named real brokers may host detail pages on a blocked listing tool (private.platform_host_allow)
        or exists (
          select 1 from private.platform_host_allow a
          where a.broker_domain = regexp_replace(lower(coalesce(d.broker_domain,'')), '^www\.', '')
            and (lower(substring(d.url from '^https?://([^/:?#]+)')) = a.host
                 or lower(substring(d.url from '^https?://([^/:?#]+)')) like '%.' || a.host)
        )
      )
      -- 2026-12-03 (Jeff): brokers whose titles are clean but outside the vocabulary
      -- ("Pet Grooming - Duval County, FL") skip the word list; length and every junk
      -- gate still apply. private.title_gate_allow, reviewed list only.
      and (looks_like_real_listing(d.title)
           or (length(trim(coalesce(d.title,''))) between 10 and 200
               and exists (select 1 from private.title_gate_allow t
                           where t.broker_domain = regexp_replace(lower(coalesce(d.broker_domain,'')), '^www\.', ''))))
      and not is_listing_junk(d.title, d.url)
      and not is_real_estate_junk(d.title)
  ) s
  order by synth_num, last_seen desc;

  create index on _bridge_src (synth_num);
  analyze _bridge_src;

  insert into listings (
    listing_number, source, header, price, cash_flow, state, city,
    category, broker_account, url, first_seen, last_seen, estimated_listed_date,
    days_on_market, is_active, contact_name, contact_phone,
    quality_score, quality_tier, direct_broker_url, created_at
  )
  select
    synth_num, 'broker_direct',
    left(coalesce(nullif(trim(title), ''), broker_name), 500),
    -- 2026-11-23 (Jeff): price equal to revenue is almost always revenue read as price.
    -- Show "Not disclosed" on the site until verified; stored value is untouched.
    case when asking_price is not null and asking_price = revenue
              and not exists (select 1 from private.price_eq_ok ok where ok.id = _bridge_src.id)
         then null else asking_price end::bigint,
    cash_flow::bigint,
    state, city, category, broker_name,
    url, first_seen::date, last_seen::date, coalesce(true_first_seen, first_seen)::date,
    greatest(0, current_date - coalesce(true_first_seen, first_seen)::date),
    true,
    contact_name, contact_phone,
    quality_score, quality_tier, url, now()
  from _bridge_src
  on conflict (listing_number) do update set
    header                = excluded.header,
    price                 = excluded.price,
    cash_flow             = excluded.cash_flow,
    state                 = coalesce(excluded.state, listings.state),
    city                  = coalesce(excluded.city, listings.city),
    last_seen             = excluded.last_seen,
    estimated_listed_date = coalesce(listings.estimated_listed_date, excluded.estimated_listed_date),
    days_on_market        = excluded.days_on_market,
    is_active             = excluded.is_active,
    quality_score         = excluded.quality_score,
    quality_tier          = excluded.quality_tier;

  update listings l
  set is_active = false
  where l.source = 'broker_direct'
    and l.is_active
    and not exists (select 1 from _bridge_src s where s.synth_num = l.listing_number);
end;
$function$;
