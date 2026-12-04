-- Rollback for 2026-12-04_pipe_title_rule.sql: is_cta_nav() as live before it.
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
    or (length(t) - length(replace(t, '|', ''))) >= 2
$function$;
