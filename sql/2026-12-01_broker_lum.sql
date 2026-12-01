-- sql/2026-12-01_broker_lum.sql
-- Listings Under Management (LUM): total asking price of each broker site's
-- active listings, for the /brokers registry. Same listing set as
-- broker_directory.active_count (legacy listings, source='broker_direct',
-- is_active), so the Active and LUM columns always agree.
--
-- A price counts only when it passes these checks:
--   * price > 0 (price-not-disclosed listings add nothing)
--   * price <> revenue (scraper read revenue as price; ~1,050 rows Dec 1)
--   * title isn't an error page (403 / Forbidden / timeout / not found)
--   * not a repeated sitewide figure: one price on >=5 rows and >=25% of the
--     site's active rows, at $1M+ (e.g. caldergr's 17 x $23,387,456)
-- lum_priced = listings counted; active_count - lum_priced = not counted.
--
-- Separate matview so broker_directory/public_stats are untouched.
-- Rollback: drop materialized view public.broker_lum; then restore the
-- old refresh_broker_registry() body (two lines, shown at the bottom).

create materialized view public.broker_lum as
with l as (
  select lower(regexp_replace(substring(url, '^https?://([^/:?#]+)'), '^www\.', '')) as domain,
         url, price
  from public.listings
  where source = 'broker_direct' and is_active and url is not null
), ld as (
  select distinct on (url) url, revenue, title
  from public.listings_direct
  order by url, last_seen desc nulls last
), j as (
  select l.domain, l.price, ld.revenue, ld.title,
         count(*) over (partition by l.domain, l.price) as same_price,
         count(*) over (partition by l.domain)          as site_rows
  from l left join ld using (url)
), g as (
  select domain, price,
         (price > 0
          and price is distinct from revenue
          and coalesce(title, '') !~* '(403|forbidden|timeout|not found)'
          and not (same_price >= 5 and same_price::numeric / site_rows >= 0.25 and price >= 1000000)
         ) as counted
  from j
)
select domain,
       coalesce(sum(price) filter (where counted), 0)::numeric as lum,
       count(*) filter (where counted)                         as lum_priced,
       now()                                                   as refreshed_at
from g
where domain is not null
group by domain;

create unique index broker_lum_domain_idx on public.broker_lum (domain);
grant select on public.broker_lum to anon, authenticated;

create or replace function public.refresh_broker_registry()
 returns void
 language sql
 security definer
 set search_path to 'public'
as $function$
  refresh materialized view concurrently public.broker_directory;
  refresh materialized view concurrently public.broker_lum;
  refresh materialized view public.public_stats;
$function$;

-- Test
-- select d.firm_name, d.active_count, b.lum_priced, b.lum
-- from broker_directory d join broker_lum b using (domain)
-- where d.active_count > 0 order by b.lum desc limit 25;

-- Rollback
-- drop materialized view public.broker_lum;
-- create or replace function public.refresh_broker_registry() returns void
--  language sql security definer set search_path to 'public' as $f$
--   refresh materialized view concurrently public.broker_directory;
--   refresh materialized view public.public_stats;
-- $f$;
