-- Applied 2026-12-01 (chat). Firm momentum for /brokers: New / Net / Growth.
-- Net change and growth come from the BROKER'S OWN count (crawl_run.broker_displayed_count
-- with source 'stated'), or, for specialized full-site scrapers, the active listings the
-- crawl saw (active_seen). Our cleanups never move either number. A change is shown only
-- when both ends use the same basis; a count-reader switch (counted -> stated) gives NULL,
-- never "growth". New = listings first observed in the window, only for firms with an ok
-- crawl at the window's start. Broker counts were first saved 2026-11-16 (stated) and
-- 2026-11-26 (active_seen): 14-day figures fill in first; the page switches to 30 days
-- once 30+ firms have a 30-day figure.
-- Rollback: drop view public.broker_momentum;
create or replace view public.broker_momentum as
with ok as (
  select lower(regexp_replace(broker_domain, '^www\.', '')) as domain,
         started_at,
         case when broker_displayed_count > 0 and broker_displayed_count_source = 'stated'
              then broker_displayed_count
              when source = 'specialized' and active_seen > 0 then active_seen end as n,
         case when broker_displayed_count > 0 and broker_displayed_count_source = 'stated'
              then 'stated' when source = 'specialized' and active_seen > 0 then 'seen' end as basis
  from crawl_run
  where status = 'ok' and broker_domain is not null
    and started_at > now() - interval '40 days'
),
pts as (select * from ok where n is not null),
cur as (
  select distinct on (domain) domain, n, basis, started_at
  from pts where started_at > now() - interval '4 days'
  order by domain, started_at desc
),
w14 as (
  select distinct on (domain) domain, n, basis
  from pts where started_at between now() - interval '18 days' and now() - interval '10 days'
  order by domain, abs(extract(epoch from started_at - (now() - interval '14 days')))
),
w30 as (
  select distinct on (domain) domain, n, basis
  from pts where started_at between now() - interval '34 days' and now() - interval '26 days'
  order by domain, abs(extract(epoch from started_at - (now() - interval '30 days')))
),
crawled_at as (
  select domain,
         bool_or(started_at between now() - interval '18 days' and now() - interval '10 days') as ok14,
         bool_or(started_at between now() - interval '34 days' and now() - interval '26 days') as ok30
  from ok group by domain
),
newl as (
  select lower(regexp_replace(broker_domain, '^www\.', '')) as domain,
         count(distinct url) filter (where first_seen > now() - interval '14 days') as new_14d,
         count(distinct url) filter (where first_seen > now() - interval '30 days') as new_30d
  from listings_direct
  where status = 'active' and not coalesce(needs_review, false)
    and first_seen > now() - interval '30 days'
  group by 1
)
select c.domain,
       c.n as count_now,
       c.basis,
       case when w14.basis = c.basis then c.n - w14.n end as net_14d,
       case when w14.basis = c.basis then round(100.0 * (c.n - w14.n) / w14.n, 1) end as growth_14d,
       case when w30.basis = c.basis then c.n - w30.n end as net_30d,
       case when w30.basis = c.basis then round(100.0 * (c.n - w30.n) / w30.n, 1) end as growth_30d,
       case when ca.ok14 then coalesce(nl.new_14d, 0) end as new_14d,
       case when ca.ok30 then coalesce(nl.new_30d, 0) end as new_30d,
       c.started_at as counted_at
from cur c
left join w14 using (domain)
left join w30 using (domain)
left join crawled_at ca using (domain)
left join newl nl using (domain);

grant select on public.broker_momentum to anon, authenticated;

-- 2026-12-01 later (applied, migration broker_momentum_seen_fallback): before Nov 26
-- specialized crawls recorded only listings_seen (active + sold seen). For firms whose
-- recent crawls show sold_seen <= 2% of listings_seen (Transworld, Hedgestone, Sunbelt,
-- FCBB, Vested, We Sell, Murphy, execbb), an older listings_seen minus that recent sold
-- count is used as the 'seen' count. Firms that publish sold cards (Synergy, Reputed)
-- stay NULL until active_seen has a full window. Firms with a 14-day figure: 44 -> 84.
-- The live definition is: select pg_get_viewdef('public.broker_momentum'::regclass, true);
