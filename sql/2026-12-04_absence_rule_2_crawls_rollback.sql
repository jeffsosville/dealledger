-- Rollback for 2026-12-04_absence_rule_2_crawls.sql: the absence rule as it was
-- live on 2026-12-04 (last 3 runs of any scraper, all ok and >= 80% of the 45-day
-- max), and the daily job switched off again (it was off since its 2026-11-28 timeout).
-- Listings already set inactive stay inactive; private.restore_on_reappearance()
-- reactivates any that the broker shows again.

select cron.alter_job(job_id := 34, active := false);

CREATE OR REPLACE FUNCTION private.absence_candidates()
 RETURNS TABLE(listing_id text, broker_domain text, last_seen date, run_ids bigint[], run_counts integer[], max_45d integer)
 LANGUAGE sql
 STABLE
 SET search_path TO 'public', 'private', 'pg_temp'
AS $function$
  with runs as (
    select regexp_replace(lower(c.broker_domain), '^www\.', '') dom, c.id, c.status,
           c.listings_seen, c.started_at,
           row_number() over (partition by regexp_replace(lower(c.broker_domain), '^www\.', '')
                              order by c.started_at desc) rn
    from crawl_run c
    where c.started_at > now() - interval '45 days' and c.status <> 'running'
  ), mx as (
    select dom, max(listings_seen) filter (where status = 'ok') max_45d from runs group by dom
  ), last3 as (
    select r.dom, array_agg(r.id order by r.started_at) ids,
           array_agg(r.listings_seen order by r.started_at) counts,
           min(r.started_at) oldest_of_3,
           bool_and(r.status = 'ok' and r.listings_seen >= 0.8 * m.max_45d) all_complete,
           count(*) n
    from runs r join mx m using (dom)
    where r.rn <= 3 and m.max_45d > 0
    group by r.dom
  )
  select l.id, l.broker_domain, l.last_seen::date, t.ids, t.counts, m.max_45d
  from listings_direct l
  join last3 t on t.dom = regexp_replace(lower(l.broker_domain), '^www\.', '')
  join mx m on m.dom = t.dom
  where l.status = 'active'
    and t.n = 3 and t.all_complete
    and l.last_seen < t.oldest_of_3            -- missing from all three
    and t.dom not in ('ninbb.com')
    -- 2026-11-09: a row whose URL was seen since under another id is a duplicate, not a removal
    -- 2026-11-11: also when the URL flag is false but the twin has the same title,
    --             or the URL has <= 3 distinct titles (detail page, not a shared index page)
    and not exists (
      select 1 from listings_direct d
       where d.id <> l.id
         and lower(regexp_replace(d.url, '^https?://(www\.)?', '')) = lower(regexp_replace(l.url, '^https?://(www\.)?', ''))
         and d.last_seen >= t.oldest_of_3
         and (coalesce(l.url_is_listing_specific, true)
              or lower(regexp_replace(d.title, '\W+', '', 'g')) = lower(regexp_replace(l.title, '\W+', '', 'g'))
              or (select count(distinct lower(regexp_replace(d2.title, '\W+', '', 'g')))
                    from listings_direct d2
                   where lower(regexp_replace(d2.url, '^https?://(www\.)?', ''))
                       = lower(regexp_replace(l.url, '^https?://(www\.)?', ''))) <= 3))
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
           'left observation: absent from 3 complete crawls (runs ' || array_to_string(a.run_ids, ',') ||
           '; seen ' || array_to_string(a.run_counts, '/') || ' of max ' || a.max_45d || '); last seen ' || a.last_seen,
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
