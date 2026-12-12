# Sitemap experiment 1: baseline (2026-12-12)

**Question:** does adding listings to a sitemap improve their indexing? This does not test
whether adding descriptions or revenue to the page would. The listing page design is unchanged.

**Change:** `sitemap-experiment-1.xml`, added to the sitemap index. Nothing else changed: the main
sitemap, eligibility rules, broker sitemap and listing pages stay as they were.

## Cohorts

Active listings left out of the main sitemap only because cash flow is missing, that also have:
a 600+ character broker description, a listing-specific URL, a sighting within 7 days, a broker in
`broker_directory` with active listings, a row in `mv_seo_listings_v2`, and a description opening
that no other listing in the pool shares. Max 15 per broker. Split by
`md5('exp1-' || listing_number)` parity.

| Cohort | File | Listings | Sum of listing numbers | With revenue/EBITDA | Brokers |
|---|---|---|---|---|---|
| Treatment (in sitemap) | `exp1-treatment.txt` | 575 | 593865082513 | 186 | 178 |
| Control (in no sitemap) | `exp1-control.txt` | 603 | 623756921022 | 238 | 193 |

Pool they came from: 6,491 listings left out only for missing cash flow.

## Site baseline

- Search Console (data as of 2026-12-06): 20.8K indexed, 5.74K not indexed. Of those, 2,684
  are discovered but not indexed, 950 crawled but not indexed, 1,753 blocked by robots.txt
  (/go/) and 83 are 404s.
- Live sitemap (run #64, 2026-12-12): browse 1,466, static 5, brokers 594, listings-1 12,698.

## Held until after the experiment

- lastmod fix (missing `first_seen` in the select, price-change lastmod)
- Non-broker hosts in the broker sitemap (drive.google.com, script.google.com and others) and
  brokers listed under platform domains or subdomains (dealrelations.com, listings.routeconsultant.com)

## Check-ins

- **2027-01-12** (30 days) and **2027-02-10** (60 days).
- Measure: share of each cohort indexed (URL Inspection on a random sample of 100 from each file,
  or the sitemap's own Search Console report for treatment), and how many in each cohort are still
  active. Compare only listings still active in both cohorts.
