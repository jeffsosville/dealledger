-- 2026-12-04: narrow is_cta_nav()'s multi-pipe rule.
-- Any title with 2+ "|" was treated as a nav breadcrumb, through is_listing_junk()
-- (bridge) and is_publicly_hidden() (mv_listings_page_v2). Many brokers write real
-- titles that way: "Upscale Restaurant | $1.6M Projected Sales | $500K Build-Out".
-- Seen in the last 2 days and hidden only by this rule: 457 active rows, 76 brokers,
-- 448 priced (tworld 99, hedgestone 77, eastcoastbusinessbrokers 53, thesmithpro 24,
-- restaurantrealty 21, ...). Breadcrumbs still caught: a segment that is a site or
-- broker name ("Businesses for Sale in California (5,000+) | Buy or Sell a Business |
-- BizBen", "Aspect Commercial Realty & Business Brokers || Listing").
-- Takes effect at the next bridge (15:00 UTC) and page refresh. Rollback file restores it.
CREATE OR REPLACE FUNCTION public.is_cta_nav(t text)
 RETURNS boolean
 LANGUAGE sql
 IMMUTABLE
AS $function$
  select
    lower(trim(t)) = any(array[
      'let''s get started','how it works','meet an advisor','meet our advisors',
      'meet the advisors','get my free valuation','get a free valuation','free valuation',
      'register as a buyer','register as a seller','recent closed transactions',
      'complimentary business valuation','complimentary market valuation','get started',
      'request a valuation','contact an advisor','schedule a consultation',
      'book a consultation','our process','get in touch','start here','begin your journey',
      'sell a business','buy a business','sell your business','buy your business',
      'industry references','references','our advisors','advisors','meet the team',
      'our team','request valuation','free consultation','contact','apply now',
      'inquire now','request info','request information','learn how','watch the video',
      'see how it works','recent transactions','closed transactions',
      'business analysis & valuation assessment','financing the business acquisition',
      'the business sale process','the premier transaction','choosing an intermediary'])
    or lower(t) like 'active listings |%'
    or lower(t) like '%| exit mergers%'
    or lower(t) like '%business listings |%'
    or lower(t) ~ '^(your successful exit|trust before your transaction|our performance promise)'
    or lower(t) like '%performance promise%'
    or lower(t) like 'over $% in closed%'
    or lower(t) like 'over $% million in closed%'
    or lower(t) ~ 'references\s*[-–]\s'
    -- service/resource-page topics (process/how-to pages with business words)
    or lower(t) ~ '^(financing|complimentary|exit planning|succession planning|due diligence|preparing your business|marketing your business|structuring the|negotiating the)'
    or lower(t) ~ '^(business analysis|business valuation|valuation)\s*(&|and|:|for the|assessment|services|process|$)'
    or lower(t) ~ 'complimentary\s+(market|business)\s+valuation'
    or lower(t) ~ 'the (business sale|acquisition|valuation) process'
    -- multi-pipe nav breadcrumbs ("Total Business Brokers | Sell Your Business US | ...")
    -- 2026-12-04: only when one pipe segment is a site / broker name. Brokers write
    -- listing titles as "Upscale Restaurant | $1.6M Sales | $220K SDE" (East Coast,
    -- Transworld, Hedgestone...): 418 live listings, 76 brokers, were hidden as nav.
    or ((length(t) - length(replace(t, '|', ''))) >= 2
        and exists (select 1 from unnest(string_to_array(t, '|')) seg
                    where length(trim(seg)) < 45
                      and lower(trim(seg)) ~ '\m(business brokers?|brokerage|advisors|mergers|acquisitions$|listings|sell your business|businesses for sale|business for sale|realty|commercial real estate)\M'))
$function$;
