-- 2026-12-04: absence rule = gone after 2 good crawls (Jeff, 2026-12-04).
--
-- A listing is set inactive once its broker has had 2+ GOOD crawls since the
-- listing was last seen, by the same scraper that writes it. A good crawl
-- finished ok and either matched the broker's own count (count_complete) or
-- found >= 80% of its average over the previous 7 good runs. Failed, blocked
-- or short crawls count for nothing either way.
--
-- Was: the last 3 runs of ANY scraper had to be ok and >= 80% of the 45-day
-- max. A broker with a nightly failed attempt (routesforsale.net: CAPTCHA at
-- 08:00, ok at 13:00) or a shrinking inventory (294 -> 230) never qualified,
-- and v6 runs counted against spec: rows they never read. The daily job
-- (removal-rule-daily, 14:55 UTC) also timed out on 2026-11-28 and has been
-- off since, so nothing has been removed for a week.
--
-- Unchanged: the 30% guard (a broker whose candidates exceed 30% of its active
-- rows is HELD for review, nothing removed), the duplicate-URL check, ninbb
-- exclusion, observation_exit + quarantine_log records, and
-- restore_on_reappearance() setting a row active again if the broker shows it.
--
-- Preview 2026-12-04: 586 removed across 125 brokers (418 on the site), e.g.
-- routesforsale.net 69, tworld 105, fcbb 29, therouteexchange 1; 1,367 held at
-- 19 brokers (restaurantrealty, thesmithpro, hudsonvalley, ...). Full list:
-- ops/review_absence_rule_20261204.csv. Query runs in ~3 s (was timing out).
-- Rollback: 2026-12-04_absence_rule_2_crawls_rollback.sql.

CREATE OR REPLACE FUNCTION private.absence_candidates()
 RETURNS TABLE(listing_id text, broker_domain text, last_seen date, run_ids bigint[], run_counts integer[], max_45d integer)
 LANGUAGE sql
 STABLE
 SET search_path TO 'public', 'private', 'pg_temp'
AS $function$
  with runs as (
    select regexp_replace(lower(c.broker_domain), '^www\.', '') dom,
           case when c.source = 'specialized' then 'spec' else 'v6' end src,
           c.id, c.listings_seen, c.started_at, c.count_complete
    from crawl_run c
    where c.started_at > now() - interval '45 days' and c.status = 'ok'
      and c.broker_domain is not null and c.listings_seen > 0
  ), w as (
    select r.*, avg(r.listings_seen) over (partition by dom, src order by started_at
                                          rows between 7 preceding and 1 preceding) prev7
    from runs r
  ), good as (
    -- a crawl that counts: finished ok, and either matched the broker's own
    -- count or found at least 80% of its average over the previous 7 good runs
    select * from w where count_complete is true or prev7 is null or listings_seen >= 0.8 * prev7
  ), missed as (
    -- good crawls since the row was last seen, by the row's own scraper
    -- (spec: rows by 'specialized' runs, the rest by v6) - a v6 run never sees spec rows
    select l.id, l.broker_domain, l.last_seen, l.url, l.title, l.url_is_listing_specific,
           array_agg(g.id order by g.started_at) ids,
           array_agg(g.listings_seen order by g.started_at) counts,
           min(g.started_at) first_miss
    from listings_direct l
    join good g on g.dom = regexp_replace(lower(l.broker_domain), '^www\.', '')
               and g.src = case when l.id like 'spec:%' then 'spec' else 'v6' end
               and g.started_at > l.last_seen
    where l.status = 'active'
    group by l.id, l.broker_domain, l.last_seen, l.url, l.title, l.url_is_listing_specific
    having count(*) >= 2
  )
  select c.id, c.broker_domain, c.last_seen::date, c.ids, c.counts,
         (select max(x) from unnest(c.counts) x)::int
  from missed c
  where regexp_replace(lower(c.broker_domain), '^www\.', '') not in ('ninbb.com')
    -- 2026-11-09 / 11-11: a row whose URL was seen since under another id is a duplicate, not a removal
    and not exists (
      select 1 from listings_direct d
       where d.id <> c.id
         and lower(regexp_replace(d.url, '^https?://(www\.)?', '')) = lower(regexp_replace(c.url, '^https?://(www\.)?', ''))
         and d.last_seen >= c.first_miss
         and (coalesce(c.url_is_listing_specific, true)
              or lower(regexp_replace(d.title, '\W+', '', 'g')) = lower(regexp_replace(c.title, '\W+', '', 'g'))
              or (select count(distinct lower(regexp_replace(d2.title, '\W+', '', 'g')))
                    from listings_direct d2
                   where lower(regexp_replace(d2.url, '^https?://(www\.)?', ''))
                       = lower(regexp_replace(c.url, '^https?://(www\.)?', ''))) <= 3))
$function$;

CREATE OR REPLACE FUNCTION private.apply_absence_rule(p_apply boolean DEFAULT false)
 RETURNS TABLE(broker_domain text, active integer, candidates integer, pct numeric, action text, removed integer)
 LANGUAGE plpgsql
 SECURITY DEFINER
 SET search_path TO 'public', 'private', 'pg_temp'
AS $function$
begin
  drop table if exists _ac;
  create temp table _ac on commit drop as select * from private.absence_candidates();
  drop table if exists _ab;
  create temp table _ab on commit drop as
  with c as (select regexp_replace(lower(a.broker_domain), '^www\.', '') dom, count(*)::int cand
             from _ac a group by 1),
       act as (select regexp_replace(lower(l.broker_domain), '^www\.', '') dom, count(*)::int act
               from listings_direct l where l.status = 'active' group by 1)
  select c.dom, c.cand, coalesce(act.act, 0) act from c left join act using (dom);

  if p_apply then
    insert into private.observation_exit (listing_id, broker_domain, last_seen, run_ids, run_counts, max_45d)
    select a.listing_id, a.broker_domain, a.last_seen, a.run_ids, a.run_counts, a.max_45d
    from _ac a join _ab b on b.dom = regexp_replace(lower(a.broker_domain), '^www\.', '')
    where b.cand <= 0.30 * b.act
    on conflict do nothing;
    insert into quarantine_log (id, prior_status, new_status, reason, title, url, at)
    select l.id, 'active', 'inactive',
           'left observation: absent from 2+ good crawls since last seen (runs ' || array_to_string(a.run_ids, ',') ||
           '; seen ' || array_to_string(a.run_counts, '/') || ' max ' || a.max_45d || '); last seen ' || a.last_seen,
           l.title, l.url, now()
    from _ac a join _ab b on b.dom = regexp_replace(lower(a.broker_domain), '^www\.', '')
    join listings_direct l on l.id = a.listing_id
    where b.cand <= 0.30 * b.act;
    update listings_direct l set status = 'inactive'
    from _ac a join _ab b on b.dom = regexp_replace(lower(a.broker_domain), '^www\.', '')
    where l.id = a.listing_id and l.status = 'active' and b.cand <= 0.30 * b.act;
  end if;

  return query
  select b.dom, b.act, b.cand, round(100.0 * b.cand / nullif(b.act, 0), 1),
         case when b.cand > 0.30 * b.act then 'HELD (>30% of broker)'
              when p_apply then 'removed' else 'would remove' end,
         case when p_apply and b.cand <= 0.30 * b.act then b.cand else 0 end
  from _ab b order by b.cand desc;
end $function$;

-- turn the daily job back on (14:55 UTC, after the crawls, before the 15:00 bridge)
select cron.alter_job(job_id := 34, active := true);
