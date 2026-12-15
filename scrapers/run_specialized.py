#!/usr/bin/env python3
"""
run_specialized.py

Runs all 8 specialized broker scrapers and upserts results
to DealLedger Supabase → listings_direct table.

CHANGES (2026-04-27):
- Now writes to listings_direct (the unified broker-direct table)
  instead of the legacy listings_broker table.
- Broker names are resolved from account IDs at write time, so rows
  land with "Transworld Business Advisors" instead of "28148".
- Adds url_is_listing_specific flag to mark broker-index URLs that
  need re-scraping later (some sites lack per-listing detail pages).

Usage:
    python3 scrapers/run_specialized.py
    python3 scrapers/run_specialized.py --brokers transworld,sunbelt,fcbb
    python3 scrapers/run_specialized.py --dry-run
"""

import os, sys, re, json, time, hashlib, argparse, logging
from datetime import datetime, timezone
import re
from urllib.parse import urlparse
import requests as http_requests

# Add parent dir to path so we can import specialized_scrapers
sys.path.insert(0, os.path.dirname(__file__))
import csv as _csv
from crawl_run_log import (start_run, finish_run, expire_stale_runs,
                           record_domain_runs, domain_counts_excluding)
from displayed_count import parse_stated_count, verdict_label
from junk_filter import is_junk_title, title_from_slug
from specialized_scrapers import (
    MurphyScraper, HedgestoneScraper, TransworldScraper,
    SunbeltScraper, VRScraper, FCBBScraper,
    LinkBusinessScraper, LarryBodnerScraper,
    WeSellRestaurantsScraper, VestedScraper, RoutesForSaleScraper,
    WPRestScraper, FacetWPScraper, WP_VERBATIM_LABEL_DOMAINS
)
from ere_property_scraper import EREPropertyScraper
from laundromat_broker_scraper import LaundromatBrokerScraper
from lbrokers_scraper import LBrokersScraper
from bma1_scraper import Bma1Scraper
from feldman_scraper import FeldmanScraper
from carwashbrokers_scraper import CaffeineIcpListingsScraper
from petroleumrealty_scraper import PetroleumRealtyScraper
from gasstationsusa_scraper import GasStationsUSAScraper
from buygasstations_scraper import BuyGasStationsScraper
from broker_vertical import broker_default_vertical
from financial_basis import financial_fields, policy_fields
from dental_hsdpt_scraper import DentalHsdptScraper
from commercialplus_scraper import CommercialPlusScraper
from dental_ddsmatch_scraper import DentalDdsmatchScraper
from triumphant_scraper import TriumphantScraper
from medicalpracticesusa_scraper import MedicalPracticesUsaScraper
from naz_business_scraper import NazBusinessScraper
from j8d4_scrapers import ArchScraper, PageOlsonScraper, ThriveAcquisitionScraper, BluestoneScraper, CalbridgeScraper
from own_roster_scrapers import NatbizScraper, RlcBizBrokersScraper, SearidgeScraper, TaitScraper, NaigScraper, DrebScraper
from northeast_bb_scraper import NortheastBBScraper
from inline_teaser_scraper import InlineTeaserScraper
from svnmarinas_scraper import SvnMarinasScraper
from thefirmadv_scraper import TheFirmAdvScraper
from sanborn_scraper import SanbornScraper
from therestaurantbrokers_scraper import TheRestaurantBrokersScraper
from thrive_scraper import ThriveScraper
from textblock_scraper import UnitedMedcareScraper, DakinScraper
import j8b_scrapers as _j8b
import j8ac2_scrapers as _j8c
from dental_ads_scraper import DentalADSScraper
from dental_choice_scraper import DentalChoiceScraper
try:                                    # same id-reuse mechanism V6 uses (principle 15)
    import cr_w2_wp_status_identity as _crw2
except ImportError:
    _crw2 = None
from carwashking_scraper import CarWashKingScraper
from globalpetro_scraper import GlobalPetroScraper
from commercialroutes_scraper import CommercialRoutesScraper
from routebrokers_scraper import RouteBrokersScraper
from routeworld_scraper import RouteWorldScraper
from routestore_scraper import RouteStoreScraper
from gatewayschools_scraper import GatewaySchoolsScraper
from fxg_scraper import FxgScraper
from groundconsult_scraper import GroundConsultScraper
from sunbelt_office_scraper import SunbeltOfficeScraper
from salehgroup_scraper import SalehGroupScraper
from aps_scraper import ApsScraper
from denverbbs_scraper import DenverBBSScraper
from bizmls_scraper import BizMLSScraper

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://kqckuedsyyosmccushyd.supabase.co")
SUPABASE_SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "")

_PRICE_POLICY_CACHE: dict = {}


def _price_policy(domain: str | None) -> str | None:
    """broker_sources.price_policy for a domain ('listed' | 'not_published' |
    None), read once per run. No key, no row or a failed read -> None, which
    means no policy-based price_not_disclosed is written (financial_basis.py)."""
    d = (domain or "").lower().removeprefix("www.")
    if not d or not SUPABASE_SERVICE_KEY:
        return None
    if d not in _PRICE_POLICY_CACHE:
        val = None
        try:
            h = {"apikey": SUPABASE_SERVICE_KEY, "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}"}
            r = http_requests.get(f"{SUPABASE_URL}/rest/v1/broker_sources", headers=h,
                                  params={"domain": f"in.({d},www.{d})", "select": "price_policy"},
                                  timeout=20)
            if r.ok:
                vals = {x.get("price_policy") for x in r.json()} - {None}
                val = vals.pop() if len(vals) == 1 else None
            else:
                log.warning(f"price_policy lookup {d}: HTTP {r.status_code}")
        except Exception as e:
            log.warning(f"price_policy lookup {d} failed: {e}")
        _PRICE_POLICY_CACHE[d] = val
    return _PRICE_POLICY_CACHE[d]

def _domain_urls(domain: str) -> tuple[set, set]:
    """(all known URLs, URLs that already have revenue) for one domain.
    Empty sets when there is no service key (dry runs)."""
    if not SUPABASE_SERVICE_KEY:
        return set(), set()
    h = {"apikey": SUPABASE_SERVICE_KEY, "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}"}
    known, have = set(), set()
    off = 0
    while True:
        r = http_requests.get(f"{SUPABASE_URL}/rest/v1/listings_direct", headers=h, timeout=60,
                              params={"select": "url,revenue", "broker_domain": f"eq.{domain}",
                                      "order": "id", "offset": str(off), "limit": "1000"})
        r.raise_for_status()
        rows = r.json()
        for row in rows:
            known.add(row["url"])
            if row.get("revenue"):
                have.add(row["url"])
        if len(rows) < 1000:
            return known, have
        off += 1000


def _transworld():
    s = TransworldScraper()
    listings = s.scrape("28148", max_pages=450, workers=8)
    try:
        known, have = _domain_urls("tworld.com")
        s.add_revenue(listings, have, known,
                      max_pages=int(os.environ.get("TWORLD_DETAIL_MAX", "400")))
    except Exception as e:   # revenue is extra; never fail the crawl over it
        log.warning(f"[transworld] revenue pass skipped: {e}")
    return listings


def _producing_domains() -> set:
    """broker_sources domains at 4_producing (we crawl them directly). BizMLS
    rows whose listing broker's home page is one of these are skipped: the
    broker's own site is the source and wins on dedupe (2026-12-01)."""
    if not SUPABASE_SERVICE_KEY:
        return set()
    h = {"apikey": SUPABASE_SERVICE_KEY, "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}"}
    out, off = set(), 0
    while True:
        r = http_requests.get(f"{SUPABASE_URL}/rest/v1/broker_sources", headers=h, timeout=60,
                              params={"select": "domain", "discovery_stage": "eq.4_producing",
                                      "order": "domain", "offset": str(off), "limit": "1000"})
        r.raise_for_status()
        rows = r.json()
        out |= {(x.get("domain") or "").lower().removeprefix("www.") for x in rows}
        if len(rows) < 1000:
            return {d for d in out if d}
        off += 1000


def _vested():
    s = VestedScraper()
    listings = s.scrape("1593", max_pages=250)
    try:
        known, have = _domain_urls("vestedbb.com")
        ids = lambda urls: {i for i in (s.listing_id(u) for u in urls) if i}
        s.add_revenue(listings, ids(known), ids(have),
                      db_available=bool(SUPABASE_SERVICE_KEY))
    except Exception as e:   # revenue is extra; never fail the crawl over it
        log.warning(f"[vested] revenue pass skipped: {e}")
    return listings


# ── Broker registry ───────────────────────────────────────────────────────────
# Each entry has:
#   account      → numeric account ID (matches broker_master / past data)
#   display_name → real broker name written to listings_direct.broker_name
#   fn           → callable that runs the scraper and returns List[Dict]
#   domain       → bare domain for crawl_run.broker_domain. Needed up front:
#                  a crawl that returns nothing (or raises) has no listing URL
#                  to derive it from, and those were exactly the rows left
#                  'running' with broker_domain NULL (96 of them by 09-24).
BROKERS = {
    "transworld": {
        "domain": "tworld.com",
        "account": "28148",
        "display_name": "Transworld Business Advisors",
        "fn": lambda: _transworld(),
    },
    "sunbelt": {
        "domain": "sunbeltnetwork.com",
        "account": "1001",
        "display_name": "Sunbelt Business Brokers",
        "fn": lambda: SunbeltScraper().scrape("1001", max_pages=130),
    },
    "fcbb": {
        "domain": "fcbb.com",
        "account": "1002",
        "display_name": "First Choice Business Brokers (FCBB)",
        "fn": lambda: FCBBScraper().scrape("1002", max_pages=79),
    },
    "murphy": {
        "domain": "murphybusiness.com",
        "account": "1003",
        "display_name": "Murphy Business",
        "fn": lambda: MurphyScraper.scrape("1003", max_pages=50),
    },
    "vr": {
        "domain": "vrbusinessbrokers.com",
        "account": "1004",
        "display_name": "VR Business Brokers",
        "fn": lambda: VRScraper().scrape("1004", max_pages=40),
    },
    "hedgestone": {
        "domain": "hedgestone.com",
        "account": "28149",
        "display_name": "Hedgestone Business Advisors",
        "fn": lambda: HedgestoneScraper().scrape("28149", max_pages=40),
    },
    "link": {
        "domain": "linkbusiness.com",
        "account": "1005",
        "display_name": "Link Business",
        "fn": lambda: LinkBusinessScraper().scrape("1005", max_pages=60),
    },
    "bodner": {
        "domain": "bodnergroup.com",
        "account": "1006",
        "display_name": "Executive Business Brokers (Larry Bodner)",
        "fn": lambda: LarryBodnerScraper().scrape("1006"),
    },
    "wesell": {
        "domain": "wesellrestaurants.com",
        "account": "2900",
        "display_name": "We Sell Restaurants",
        "fn": lambda: WeSellRestaurantsScraper().scrape("2900", max_pages=40),
    },
    "vested": {
        "domain": "vestedbb.com",
        "account": "1593",
        "display_name": "Vested Business Brokers",
        "fn": lambda: _vested(),
    },
    "routesforsale": {
        "domain": "routesforsale.net",
        "account": "13461",
        "display_name": "Routes For Sale",
        "fn": lambda: RoutesForSaleScraper().scrape("13461"),
    },
    # Eatz moved off WP-REST (Oct 6): its REST feed is the whole archive, ~93%
    # sold, with no status field. The FacetWP for-sale view is the real inventory.
    "eatz": {
        "domain": "eatz-associates.com",
        "account": "3477",
        "display_name": "Eatz & Associates",
        "fn": lambda: FacetWPScraper("eatz-associates.com", "listings",
                                     # under-contract is still listed (Oct 12: 11 such listings had
                                     # been marked sold because this list left them out).
                                     {"status": ["for-sale", "new-listing", "under-contract"]},
                                     link_match="/listings/").scrape("3477"),
    },
    # Reputed Brokerage (2026-11-11): G5 Beyot theme + Essential Real Estate
    # plugin. The `property` post type is not exposed in WP REST, so this reads
    # the server-filtered property-status archives: for-sale -> active,
    # not-available -> inactive, for-lease -> not emitted; a for-sale card the
    # broker labels Sold/Expired -> sold, Lands/Apartment types not emitted
    # (owner decision 7, 2026-11-12). Replaces the V6
    # generic crawl, which also wrote the search form's Min/Max Price dropdowns
    # as listings (see SPECIALIZED_DOMAINS in dealledger_scraper_v6.py).
    "reputedbrokerage": {
        "domain": "reputedbrokerage.com",
        "account": "reputedbrokerage",
        "display_name": "Reputed Brokerage",
        "fn": lambda: EREPropertyScraper("www.reputedbrokerage.com").scrape("reputedbrokerage"),
    },
    # laundromat-broker.com (2026-11-19): one Weebly page, every listing a
    # numbered <h2> heading with its status written at the end ("SOLD 2021",
    # "Under Deposit 2026", "Temporarily Off Market"). Replaces the V6 generic
    # crawl, which took body text as titles and read 35 of 154 as active.
    "laundromatbroker": {
        "domain": "laundromat-broker.com",
        "account": "laundromat-broker",
        "display_name": "john m. bedosky",
        "fn": lambda: LaundromatBrokerScraper().scrape("laundromat-broker"),
    },
    # lbrokers.com (2026-11-19): Laundry Brokers, Inc. A map + cards index
    # (V6: NO_PATTERN on every run) linking to one detail page per store.
    # New build-out / equipment packages ("This is not a business sale") are
    # not emitted.
    "lbrokers": {
        "domain": "www.lbrokers.com",
        "account": "lbrokers",
        "display_name": "Laundry Brokers",
        "fn": lambda: LBrokersScraper().scrape("lbrokers"),
    },
    # feldmanbrokerage.com (2026-11-19): Eric Feldman, laundromat specialist.
    # One Weebly page of text blocks (title "(ST)", Revenue, Net, Town, County,
    # State, Selling price). V6 stored each text line as its own listing.
    "feldman": {
        "domain": "feldmanbrokerage.com",
        "account": "feldman",
        "display_name": "Feldman Brokerage and Consulting",
        "fn": lambda: FeldmanScraper().scrape("feldman"),
    },
    # carwashbrokers.com (T1 2026-11-20, from loop-2 l2-carwash): Caffeine / ICP
    # SPA (2.9 KB HTML shell, V6 FETCH_ERROR since Mar 27); public anonymous
    # canister query, scrapers/icp_query.py.
    "carwashbrokers": {
        "domain": "carwashbrokers.com",
        "account": "carwashbrokers",
        "display_name": "Car Wash Brokers",
        "fn": lambda: CaffeineIcpListingsScraper().scrape("carwashbrokers"),
    },
    # petroleumrealty.net (T1 2026-11-20): one Weebly page of <h2> property
    # blocks since its mid-Nov redesign. V6 titled each block by its last
    # bullet and kept the old per-page rows alive (12 active / 8 URLs vs 6).
    "petroleumrealty": {
        "domain": "petroleumrealty.net",
        "account": "petroleumrealty",
        "display_name": "gus otaki",
        "fn": lambda: PetroleumRealtyScraper().scrape("petroleumrealty"),
    },
    # gasstationsusa.com (T1 2026-11-20): V6 HTTP_403 since Nov 17, and before
    # that it stored the call-to-action card, vacant lots and sold cards as
    # active with bullet-text prices. Card list + price box + status bullet.
    "gasstationsusa": {
        "domain": "gasstationsusa.com",
        "account": "gasstationsusa",
        "display_name": "mark amendolagine",
        "fn": lambda: GasStationsUSAScraper().scrape("gasstationsusa"),
    },
    # buygasstations.com (T1 2026-11-20): two GoDaddy pages of text blocks
    # keyed by the broker's "ID#" ref. V6 read slideshow captions: 3 rows.
    "buygasstations": {
        "domain": "buygasstations.com",
        "account": "buygasstations",
        "display_name": "daniel diaz",
        "fn": lambda: BuyGasStationsScraper().scrape("buygasstations"),
    },
    # carwashking.com (2026-11-20): Vincent Carfora Broker, car washes. The
    # /carwashes index is the whole archive (599 ids, no status); the homepage
    # cards are the current set. Rows keyed on the numeric id (listing_key).
    "carwashking": {
        "domain": "carwashking.com",
        "account": "carwashking",
        "display_name": "Vincent Carfora Broker (CarWashKing)",
        "fn": lambda: CarWashKingScraper().scrape("carwashking"),
    },
    # globalpetroadvisors.com (2026-11-20): Global Petro Advisors (FL), gas /
    # grocery / c-store. One server-rendered /listings/ page; land, condos and
    # terminal property on it are not emitted. Own site only, never crexi.
    "globalpetro": {
        "domain": "globalpetroadvisors.com",
        "account": "globalpetro",
        "display_name": "Global Petro Advisors",
        "fn": lambda: GlobalPetroScraper().scrape("globalpetro"),
    },
    # Route brokers (2026-11-20, n1). Each "displayed" returns the broker's own
    # count captured by the scraper on this run (see _scraper_displayed).
    # commercialroutesforsale.com: one ASP.NET GridView (60 routes + a "call
    # us" placeholder). V6 matched one of two row classes, then followed the
    # header's Sort$ postbacks as pages and failed TITLE_REPETITION_REJECT.
    # BizMLS (Florida broker MLS) - Jeff 2026-12-01: a Florida source with every
    # row attributed to its listing broker (claude/bizmls-decision-2026-12-01.md).
    "bizmls": {
        "domain": "bizmls.com",
        "account": "40100",
        "display_name": "BizMLS (Florida listing brokers)",
        "fn": lambda: BizMLSScraper().scrape(_producing_domains()),
        "displayed": lambda: BizMLSScraper.last_displayed,
        # Office page titles / names / home pages -> bizmls_office (not onto rows).
        "after_write": lambda: BizMLSScraper.save_offices(SUPABASE_URL, SUPABASE_SERVICE_KEY),
        # ~2,000 detail pages: runs in its own workflow job (specialized_scrape.yml
        # 'bizmls'), not inside the default all-brokers run.
        "standalone": True,
    },
    "commercialroutes": {
        "domain": "commercialroutesforsale.com",
        "account": "30194",
        "display_name": "Routes to Success (Tom Arceri)",
        "fn": lambda: CommercialRoutesScraper().scrape("30194"),
        "displayed": lambda: CommercialRoutesScraper.last_displayed,
    },
    # routebrokers.com: Duda accordion, one item per route, no detail pages.
    "routebrokers": {
        "domain": "routebrokers.com",
        "account": "10708",
        "display_name": "Route Brokers, Inc.",
        "fn": lambda: RouteBrokersScraper().scrape("10708"),
        "displayed": lambda: RouteBrokersScraper.last_displayed,
    },
    # fxgcorp.com: /buyers renders from a public routes.xlsx; downloaded every run.
    "fxg": {
        "domain": "fxgcorp.com",
        "account": "38691",
        "display_name": "FXG Management, Inc.",
        "fn": lambda: FxgScraper().scrape("38691"),
        "displayed": lambda: FxgScraper.last_displayed,
    },
    # groundconsult.com: GoDaddy cards ("Learn More") -> one plain-text page per route.
    "groundconsult": {
        "domain": "groundconsult.com",
        "account": "groundconsult",
        "display_name": "GroundConsult Inc",
        "fn": lambda: GroundConsultScraper().scrape("groundconsult"),
        "displayed": lambda: GroundConsultScraper.last_displayed,
    },
    # theroutestore.com: listings live in app.theroutestore.com, one table, detail.php?id=.
    "routestore": {
        "domain": "theroutestore.com",
        "account": "theroutestore",
        "display_name": "The Route Store",
        "fn": lambda: RouteStoreScraper().scrape("theroutestore"),
        "displayed": lambda: RouteStoreScraper.last_displayed,
    },
    # gatewayschoolsales.com: WP listing cards, available + under-contract pages, via proxy.
    "gatewayschools": {
        "domain": "gatewayschoolsales.com",
        "account": "gatewayschoolsales",
        "display_name": "Gateway School Sales",
        "fn": lambda: GatewaySchoolsScraper().scrape("gatewayschoolsales"),
        "displayed": lambda: GatewaySchoolsScraper.last_displayed,
    },
    # routeworldbrokers.com: one WordPress page, <h1> + prose per listing.
    "routeworld": {
        "domain": "routeworldbrokers.com",
        "account": "routeworldbrokers",
        "display_name": "Route World Brokers Inc",
        "fn": lambda: RouteWorldScraper().scrape("routeworldbrokers"),
        "displayed": lambda: RouteWorldScraper.last_displayed,
    },
    # sunbeltmidwest.com: one Next.js page whose __NEXT_DATA__ holds all listings.
    # sunbeltsd.com serves the identical feed: NOT registered (owner decides
    # which domain owns it; adding it is one more entry with its domain).
    "sunbeltmidwest": {
        "domain": "sunbeltmidwest.com",
        "account": "sunbeltmidwest",
        "display_name": "Sunbelt Business Advisors (Midwest)",
        "fn": lambda: SunbeltOfficeScraper("sunbeltmidwest.com").scrape("sunbeltmidwest"),
        "displayed": lambda: SunbeltOfficeScraper.last_displayed.get("sunbeltmidwest.com"),
    },
    # salehgroup.com (2026-11-23): Muzopilot page painted by JS from one public
    # JSON call; cards have no <a>, V6 stored the directory URL for every row.
    # Detail URL = /listing?id=<id>; identity = the SG number (listing_key).
    "salehgroup": {
        "domain": "salehgroup.com",
        "account": "salehgroup",
        "display_name": "The Saleh Group",
        "fn": lambda: SalehGroupScraper().scrape("salehgroup"),
        "displayed": lambda: SalehGroupScraper.last_displayed,
    },
    # accountingpracticesales.com: server-rendered card list, all statuses.
    "aps": {
        "domain": "accountingpracticesales.com",
        "account": "aps",
        "display_name": "Accounting Practice Sales (The Holmes Group)",
        "fn": lambda: ApsScraper().scrape("aps"),
        "displayed": lambda: ApsScraper.last_displayed,
    },
    # denverbbs.com: cards are built in the browser from the broker's CRM feed.
    "denverbbs": {
        "domain": "denverbbs.com",
        "account": "denverbbs",
        "display_name": "Business Brokerage Services",
        "fn": lambda: DenverBBSScraper().scrape("denverbbs"),
        "displayed": lambda: DenverBBSScraper.last_displayed,
    },
    # bma1.com (2026-11-23, f2): Brandywine M&A. WordPress archive of 3 cards,
    # each with its own detail page; no asking price. V6 stored the teaser as
    # the title, the table's revenue as the asking price, one shared URL, and
    # missed a card.
    "bma1": {
        "domain": "www.bma1.com",
        "account": "bma1",
        "display_name": "Brandywine Mergers & Acquisitions",
        "fn": lambda: Bma1Scraper().scrape("bma1"),
        "displayed": lambda: Bma1Scraper.last_displayed,
    },
}
# routesforsale.net: no stated count; the scraper counts every route row across
# its route-type tables (any status) on each run.
BROKERS["routesforsale"]["displayed"] = lambda: RoutesForSaleScraper.last_displayed

# Dental practice brokers (D1, 2026-12-11). No asking price is published on
# these sites: collections go to revenue (+ revenue_label), never to price;
# price_not_disclosed is written only once broker_sources.price_policy is
# 'not_published' (financial_basis.py). Sold cards only update rows we hold.
# commercialplus.com (Q1 2026-12-11): cw/b cards qualify, cr and NNN investment property do not;
# asking price from each detail page; count = qualifying for-sale + Under Contract cards.
BROKERS["commercialplus"] = {
    "domain": "commercialplus.com",
    "account": "commercialplus",
    "display_name": "Commercial Plus",
    "fn": lambda: CommercialPlusScraper().scrape("commercialplus"),
    "displayed": lambda: CommercialPlusScraper.last_displayed,
    "sold_updates_only": True,
}
BROKERS["hsdpt"] = {
    "domain": "dentalpracticetransitions.henryschein.com",
    "account": "hsdpt",
    "display_name": "Henry Schein Dental Practice Transitions",
    "fn": lambda: DentalHsdptScraper().scrape("hsdpt"),
    "displayed": lambda: DentalHsdptScraper.last_displayed,
    "sold_updates_only": True,
}
BROKERS["ads"] = {
    "domain": "adstransitions.com",
    "account": "ads",
    "display_name": "ADS Transitions",
    "fn": lambda: DentalADSScraper().scrape("ads"),
    "displayed": lambda: DentalADSScraper.last_displayed,
    "sold_updates_only": True,
    # 62-69 min a run since 2026-12-12: inside the default run it used up the job's
    # 120-minute limit, and the WP-REST brokers queued after it were never reached on
    # Dec 14 and 15. Own workflow job ('ads'), like bizmls.
    "standalone": True,
}
BROKERS["ddsmatch"] = {
    "domain": "ddsmatch.com",
    "account": "ddsmatch",
    "display_name": "DDSmatch",
    "fn": lambda: DentalDdsmatchScraper().scrape("ddsmatch"),
    "displayed": lambda: DentalDdsmatchScraper.last_displayed,
    "sold_updates_only": True,
}
# triumphanttransitionpartners.com (j2b): public JSON feed behind the /map/ practice finder;
# count = items marked Active (the finder's default filter).
BROKERS["triumphant"] = {
    "domain": "triumphanttransitionpartners.com",
    "account": "triumphant",
    "display_name": "Triumphant Partners",
    "fn": lambda: TriumphantScraper().scrape("triumphant"),
    "displayed": lambda: TriumphantScraper.last_displayed,
    "sold_updates_only": True,
}
# choicetransitions.com (Q1-A2): publishes an asking price on each detail page
# (no price_policy); count = the index footer's "of N results".
BROKERS["choicetransitions"] = {
    "domain": "choicetransitions.com",
    "account": "choicetransitions",
    "display_name": "Choice Transitions",
    "fn": lambda: DentalChoiceScraper().scrape("choicetransitions"),
    "displayed": lambda: DentalChoiceScraper.last_displayed,
    "sold_updates_only": True,
}
BROKERS["medicalpracticesusa"] = {
    "domain": "medicalpracticesusa.com",
    "account": "medicalpracticesusa",
    "display_name": "Medical Practices USA",
    "fn": lambda: MedicalPracticesUsaScraper().scrape("medicalpracticesusa"),
    "displayed": lambda: MedicalPracticesUsaScraper.last_displayed,
}
BROKERS["naz-business"] = {
    "domain": "naz-business.com",
    "account": "naz-business",
    "display_name": "Naz Business Group",
    "fn": lambda: NazBusinessScraper().scrape("naz-business"),
    "displayed": lambda: NazBusinessScraper.last_displayed,
}
# J8d2 2026-12-12: broker-own rosters read from category pages (natbiz) / an embedded JS array (rlc)
BROKERS["natbiz"] = {
    "domain": "natbiz.com",
    "account": "natbiz",
    "display_name": "National Business Brokers (Colorado Springs)",
    "fn": lambda: NatbizScraper().scrape("natbiz"),
    "displayed": lambda: NatbizScraper.last_displayed,
}
BROKERS["rlcbizbrokers"] = {
    "domain": "rlcbizbrokers.com",
    "account": "rlcbizbrokers",
    "display_name": "RLC Business Brokers",
    "fn": lambda: RlcBizBrokersScraper().scrape("rlcbizbrokers"),
    "displayed": lambda: RlcBizBrokersScraper.last_displayed,
}
BROKERS["searidgeadvisory"] = {
    "domain": "searidgeadvisory.com",
    "account": "searidgeadvisory",
    "display_name": "SeaRidge Advisory",
    "fn": lambda: SearidgeScraper().scrape("searidgeadvisory"),
    "displayed": lambda: SearidgeScraper.last_displayed,
}
BROKERS["taitassociates"] = {
    "domain": "taitassociates.com",
    "account": "taitassociates",
    "display_name": "Tait & Associates Business Brokers",
    "fn": lambda: TaitScraper().scrape("taitassociates"),
    "displayed": lambda: TaitScraper.last_displayed,
}
BROKERS["naigllc"] = {
    "domain": "naigllc.com",
    "account": "naigllc",
    "display_name": "National Acquisitions and Investment Group",
    "fn": lambda: NaigScraper().scrape("naigllc"),
    "displayed": lambda: NaigScraper.last_displayed,
}
BROKERS["drebonline"] = {
    "domain": "drebonline.com",
    "account": "drebonline",
    "display_name": "Denver Real Estate Brokers (DREB)",
    "fn": lambda: DrebScraper().scrape("drebonline"),
    "displayed": lambda: DrebScraper.last_displayed,
}
# J8d4 2026-12-12: broker-own rosters (scrapers/j8d4_scrapers.py). bluestone rows carry the roster host
# buyabusinesstoday.com (Blue Stone's own branded roster); calbrigerg rows carry calbridgerealty.com.
BROKERS["thearchcorporation"] = {
    "domain": "thearchcorporation.com",
    "account": "thearchcorporation",
    "display_name": "The Arch Corporation",
    "fn": lambda: ArchScraper().scrape("thearchcorporation"),
    "displayed": lambda: ArchScraper.last_displayed,
}
BROKERS["pageolson"] = {
    "domain": "pageolson.com",
    "account": "pageolson",
    "display_name": "Page Olson",
    "fn": lambda: PageOlsonScraper().scrape("pageolson"),
    "displayed": lambda: PageOlsonScraper.last_displayed,
}
BROKERS["thriveacquisition"] = {
    "domain": "thriveacquisition.com",
    "account": "thriveacquisition",
    "display_name": "Thrive Acquisition",
    "fn": lambda: ThriveAcquisitionScraper().scrape("thriveacquisition"),
    "displayed": lambda: ThriveAcquisitionScraper.last_displayed,
}
BROKERS["bluestonebusinessgroup"] = {
    "domain": "buyabusinesstoday.com",
    "account": "bluestonebusinessgroup",
    "display_name": "Blue Stone Business Group",
    "fn": lambda: BluestoneScraper().scrape("bluestonebusinessgroup"),
    "displayed": lambda: BluestoneScraper.last_displayed,
}
BROKERS["calbrigerg"] = {
    "domain": "calbridgerealty.com",
    "account": "calbrigerg",
    "display_name": "California Bridge Realty",
    "fn": lambda: CalbridgeScraper().scrape("calbrigerg"),
    "displayed": lambda: CalbridgeScraper.last_displayed,
}
# J9 2026-12-12: one long WordPress homepage of ALL-CAPS price headings; strict operating-business
# filter (land / lease / homes / asset-only / spaces out). Rows under northeastbusinessbrokers.com only;
# hudsonvalleybusinessbrokers.com (same inventory) stays blocked.
BROKERS["northeastbusinessbrokers"] = {
    "domain": "northeastbusinessbrokers.com",
    "account": "northeastbusinessbrokers",
    "display_name": "Northeast Business Brokers (Zengen Real Estate)",
    "fn": lambda: NortheastBBScraper().scrape("northeastbusinessbrokers"),
    "displayed": lambda: NortheastBBScraper.last_displayed,
    "sold_updates_only": True,
}
BROKERS["abileneacquisitions"] = {
    "domain": "abileneacquisitions.com",
    "account": "abileneacquisitions",
    "display_name": "Abilene Acquisitions",
    "fn": lambda: InlineTeaserScraper().scrape("abilene", "abileneacquisitions"),
    "displayed": lambda: InlineTeaserScraper.last_displayed.get("abilene"),
}
BROKERS["nextstep-capital"] = {
    "domain": "nextstep-capital.com",
    "account": "nextstep-capital",
    "display_name": "Next Step Capital",
    "fn": lambda: InlineTeaserScraper().scrape("nextstep", "nextstep-capital"),
    "displayed": lambda: InlineTeaserScraper.last_displayed.get("nextstep"),
}
BROKERS["isellrestaurantsandbars"] = {
    "domain": "isellrestaurantsandbars.com",
    "account": "isellrestaurantsandbars",
    "display_name": "I Sell Restaurants and Bars",
    "fn": lambda: InlineTeaserScraper().scrape("isell", "isellrestaurantsandbars"),
    "displayed": lambda: InlineTeaserScraper.last_displayed.get("isell"),
}
# Grady Collins (Main Street Exit Partners), reported 2026-12-10.
BROKERS["lexingtonbizbroker"] = {
    "domain": "lexingtonbizbroker.com",
    "account": "lexingtonbizbroker",
    "display_name": "Lexington Business Brokers",
    "fn": lambda: InlineTeaserScraper().scrape("lexington", "lexingtonbizbroker"),
    "displayed": lambda: InlineTeaserScraper.last_displayed.get("lexington"),
    "sold_updates_only": True,
    # Run by key only until its trial row exists: in the nightly run without one its
    # rows would go live unheld. Remove after the trial SQL is applied.
    "standalone": True,
}
BROKERS["impactbusinessbrokerage"] = {
    "domain": "impactbusinessbrokerage.com",
    "account": "impactbusinessbrokerage",
    "display_name": "Impact Business Brokerage",
    "fn": lambda: InlineTeaserScraper().scrape("impact", "impactbusinessbrokerage"),
    "displayed": lambda: InlineTeaserScraper.last_displayed.get("impact"),
    # No asking price on any listing (NDA first). Not in the nightly run until
    # Jeff decides whether an unpriced NDA teaser is indexable: run by key only.
    "standalone": True,
}
BROKERS["svnmarinas"] = {
    "domain": "svnmarinas.com",
    "account": "svnmarinas",
    "display_name": "SVN | Marinas",
    "fn": lambda: SvnMarinasScraper().scrape("svnmarinas"),
    "displayed": lambda: SvnMarinasScraper.last_displayed,
}
BROKERS["thefirmadv"] = {
    "domain": "thefirmadv.com",
    "account": "thefirmadv",
    "display_name": "The Firm Advisors",
    "fn": lambda: TheFirmAdvScraper().scrape("thefirmadv"),
    "displayed": lambda: TheFirmAdvScraper.last_displayed,
}
# J7 2026-12-11: card "Price:" + "Reference Number:"; V6 read teaser figures as price
# (gross sales, household income) and dropped priced "For Lease" businesses.
# restaurantsbarsforsale.com is the same broker (alias, no separate crawl).
BROKERS["sanborn"] = {
    "domain": "www.sanbornandcompany.com",
    "account": "sanborn",
    "display_name": "Sanborn & Company",
    "fn": lambda: SanbornScraper().scrape("sanborn"),
    "displayed": lambda: SanbornScraper.last_displayed,
    "sold_updates_only": True,
}
# J12 2026-12-12: one page, "$price. #id" paragraphs repeated per city section; restaurant spaces / licenses out.
BROKERS["therestaurantbrokers"] = {
    "domain": "www.therestaurantbrokers.com",
    "account": "therestaurantbrokers",
    "display_name": "The Restaurant Brokers",
    "fn": lambda: TheRestaurantBrokersScraper().scrape("therestaurantbrokers"),
    "displayed": lambda: TheRestaurantBrokersScraper.last_displayed,
}
# J10 2026-12-12: public /listing/<slug>/ pages from listing-sitemap.xml (index is member-gated).
BROKERS["thrive"] = {
    "domain": "thrivefinancialgrp.com",
    "account": "thrive",
    "display_name": "Thrive Financial Group",
    "fn": lambda: ThriveScraper().scrape("thrive"),
    "displayed": lambda: ThriveScraper.last_displayed,
    "sold_updates_only": True,
}
# J5 2026-12-12: text-block pages (heading + paragraph, no card / link / price field).
BROKERS["unitedmedcare"] = {
    "domain": "unitedmedcarecapital.com",
    "account": "unitedmedcare",
    "display_name": "United MedCare Capital",
    "fn": lambda: UnitedMedcareScraper().scrape("unitedmedcare"),
    "displayed": lambda: UnitedMedcareScraper.last_displayed,
    "sold_updates_only": True,
}
BROKERS["dakin"] = {
    "domain": "dakinbusinessgroup.com",
    "account": "dakin",
    "display_name": "Dakin Business Group",
    "fn": lambda: DakinScraper().scrape("dakin"),
    "displayed": lambda: DakinScraper.last_displayed,
}


# J8-B 2026-12-12: known brokers whose V6 crawl read 0 rows (text blocks / JSON-in-attribute / JS grid / category pages).
for _key, _dom, _name, _cls, _sold in [
    ("corbettbusinessgroup", "corbettbusinessgroup.com", "Corbett Business Group", _j8b.CorbettScraper, True),
    ("practiceop", "practiceop.com", "Practice Opportunities", _j8b.PracticeOpScraper, False),
    ("libertyexchange", "libertyexchange.com", "Liberty Business Exchange", _j8b.LibertyScraper, False),
    ("sellmyroutes", "sellmyroutes.com", "Premier Route Consulting", _j8b.SellMyRoutesScraper, False),
    ("macorassociates", "macorassociates.com", "MACOR Associates", _j8b.MacorScraper, False),
    ("ajvconsultinggroup", "ajvconsultinggroup.com", "AJV Consulting Group", _j8b.AjvScraper, True),
    ("exitconsultinggroup", "exitconsultinggroup.com", "Exit Consulting Group", _j8b.ExitConsultingScraper, True),
    ("alexandercovington", "alexandercovington.com", "Alexander, Covington & Co.", _j8b.AlexanderCovingtonScraper, False),
    ("acuityma", "acuityma.com", "Acuity Mergers + Acquisitions", _j8b.AcuityScraper, False),
    ("mwbusinessadvisors", "mwbusinessadvisors.com", "Midwest Business Advisors", _j8b.MwScraper, True),
    ("orlovcompany", "orlovcompany.com", "Orlov & Company", _j8b.OrlovScraper, True),
    ("mibusinessadvisors", "mibusinessadvisors.com", "Michigan Business Advisors", _j8b.MibaScraper, False),
]:
    BROKERS[_key] = {
        "domain": _dom, "account": _key, "display_name": _name,
        "fn": (lambda _c=_cls, _k=_key: _c().scrape(_k)),
        "displayed": (lambda _c=_cls: _c.last_displayed),
    }
    if _sold:
        BROKERS[_key]["sold_updates_only"] = True

# J8 pass 3 part A (j8ac2) 2026-12-12: held firms with text-block / category / custom-post pages.
# bizbrothers.net (BizBrothersScraper) is NOT registered: its site served a "Checking your browser" challenge (flagged for Jeff).
for _key, _dom, _name, _cls, _sold in [
    ("kubyco", "kubyco.com", "The Kuby Company", _j8c.KubycoScraper, False),
    ("optometrypracticesales", "optometrypracticesales.com", "Optometry Practice Sales (OPTCO)", _j8c.OptometryScraper, True),
    ("oakcapitaladvisors", "oakcapitaladvisors.net", "Oak Capital Advisors", _j8c.OakScraper, False),
    ("fortunebta", "fortunebta.com", "American Fortune M&A", _j8c.FortuneBtaScraper, True),
    ("serafinre", "serafinre.com", "Serafin Real Estate (business listings only)", _j8c.SerafinScraper, False),
]:
    BROKERS[_key] = {
        "domain": _dom, "account": _key, "display_name": _name,
        "fn": (lambda _c=_cls, _k=_key: _c().scrape(_k)),
        "displayed": (lambda _c=_cls: _c.last_displayed),
    }
    if _sold:
        BROKERS[_key]["sold_updates_only"] = True


WP_TABLE_COUNT_DOMAINS = {"keatepartners.com"}


def _register_wp_rest_brokers():
    """Register the WordPress-REST brokers from data/wp_rest_brokers.csv —
    one generic WPRestScraper, ~54 brokers as (domain, rest_base, account)
    rows. Keeps the big registry version-controlled and out of the code."""
    path = os.path.join(os.path.dirname(__file__), "..", "data", "wp_rest_brokers.csv")
    if not os.path.exists(path):
        return
    with open(path) as f:
        for row in _csv.DictReader(f):
            domain = (row.get("domain") or "").strip()
            rest = (row.get("rest_base") or "").strip()
            if not domain or not rest:
                continue
            acct = (row.get("account") or "").strip()
            slug = re.sub(r"[^a-z0-9]+", "_", domain.replace("www.", "").lower()).strip("_")
            key = "wp_" + slug
            account = acct or key
            display = (row.get("display_name") or "").strip() or domain
            # Live "for sale" page. With it, REST posts that are not on the
            # page go out as status='inactive' instead of active (a WP post
            # type keeps every listing ever published — vikingmergers: 411
            # posts, 62 live). Blank = REST status fields only.
            index_url = (row.get("index_url") or "").strip() or None
            # 'drop' only for a broker whose off-index rows are handled by hand
            # (truforte: quarantined); blank = 'inactive'.
            off_index = (row.get("off_index") or "").strip() or "inactive"
            # yes = follow each active post's detail page for price / revenue /
            # cash flow (synergybb: REST and its FacetWP grid carry none).
            fetch_fin = (row.get("fetch_financials") or "").strip().lower() in ("yes", "true", "1")
            BROKERS[key] = {
                "domain": domain.replace("www.", "").lower(),
                "account": account,
                "display_name": display,
                "wp_rest": True,
                "fn": (lambda d=domain, rb=rest, a=account, iu=index_url, oi=off_index, ff=fetch_fin:
                       WPRestScraper(d, rb, fetch_financials=ff, index_url=iu,
                                     off_index=oi).scrape(a, max_pages=60)),
            }
            # thomashospitality.com: the broker's own count is the For Sale
            # cards only (its page also shows For Lease / Sold / Leased / Off
            # Market cards). Counted by WPRestScraper._check_verbatim_labels.
            if domain.replace("www.", "").lower() in WP_VERBATIM_LABEL_DOMAINS:
                BROKERS[key]["displayed"] = (lambda d=domain.replace("www.", "").lower(): (
                    {"count": WPRestScraper.last_for_sale_cards[d], "source": "counted",
                     "note": "cards labelled For Sale on the index (Sold / Off Market / "
                             "Leased / For Lease cards excluded)"}
                    if WPRestScraper.last_for_sale_cards.get(d) else None))
            # keatepartners.com (2026-12-15): the index is one table with no stated
            # total; its count is the live rows of that table this run.
            if domain.replace("www.", "").lower() in WP_TABLE_COUNT_DOMAINS:
                BROKERS[key]["displayed"] = (lambda d=domain, u=index_url: (
                    {"count": WPRestScraper.last_table_rows[d], "source": "counted",
                     "note": f"live rows of the for-sale table on {u} (Coming Soon / sold excluded)"}
                    if WPRestScraper.last_table_rows.get(d) else None))
            # A POST-grid index (routeconsultant) cannot be fetched by
            # _displayed_count_for's GET: its count is the cards the scraper
            # matched on that grid this run.
            if index_url and index_url.upper().startswith("POST "):
                BROKERS[key]["displayed"] = (lambda d=domain, u=index_url: (
                    {"count": WPRestScraper.last_index_cards[d], "source": "counted",
                     "note": f"cards on {u}"} if WPRestScraper.last_index_cards.get(d) else None))


_register_wp_rest_brokers()

# Build reverse lookup: account_id → display_name
ACCOUNT_TO_BROKER_NAME = {b["account"]: b["display_name"] for b in BROKERS.values()}
# Defensive: handle float-as-string from CSV imports (e.g. "28148.0")
ACCOUNT_TO_BROKER_NAME.update({
    f"{int(acct)}.0": name
    for acct, name in list(ACCOUNT_TO_BROKER_NAME.items())
    if acct.isdigit()
})


# ── Helpers ───────────────────────────────────────────────────────────────────
# Pagination markers. These appear ANYWHERE in the path or query, not only at
# the end, which is how they slipped past the original suffix-only check.
#
# Aug 2026: aria.net produced 343 rows for 3 real listings because the crawler
# walked /listings/page/2/, /page/3/ ... and each one carried the same detail
# slug appended. Every row came back flagged as a specific listing, so the
# vertical views trusted them and one amusement park rendered 42 times on
# VendingExits.
_PAGINATION_PATTERNS = (
    re.compile(r"/(?:page|pg|p)/\d+", re.I),      # /page/10/  /pg/3  /p/7
    re.compile(r"[?&](?:page|pg|start|offset)=\d+", re.I),
    re.compile(r"/\d+/\d+/?$"),                    # trailing /2/10
)

# Index path segments. Checked mid-path as well as at the end - a detail slug
# appended to an index path does not make it a detail page.
_INDEX_SEGMENTS = (
    "listings", "businesses-for-sale", "business-for-sale",
    "business-listings", "business-directory", "restaurants-for-sale",
    "routes-for-sale", "search", "results", "browse", "archive",
)


def detect_index_page_url(url: str) -> bool:
    """
    Return False if the URL looks like a broker's listings INDEX or a paginated
    page rather than an individual listing detail page.

    True means "safe to treat as a listing". The vertical marketplace views
    filter on this, so a false positive here puts junk on a live site.
    """
    if not url:
        return False

    lower = url.lower()
    stripped = lower.rstrip("/")

    junk_schemes = ("javascript:", "mailto:", "tel:")
    if any(scheme in lower for scheme in junk_schemes):
        return False

    # Pagination anywhere in the URL disqualifies it.
    if any(pat.search(lower) for pat in _PAGINATION_PATTERNS):
        return False

    # A doubled slash mid-path is a crawler join bug, not a real URL.
    path = lower.split("://", 1)[-1]
    if "//" in path:
        return False

    junk_suffixes = tuple(f"/{seg}" for seg in _INDEX_SEGMENTS) + ("/routelist.aspx",)
    if any(stripped.endswith(suf) for suf in junk_suffixes):
        return False

    return True


def derive_broker_domain(url: str) -> str | None:
    """Extract the bare domain (no www) from a listing URL."""
    if not url:
        return None
    try:
        netloc = urlparse(url).netloc or ""
        return netloc.replace("www.", "") or None
    except Exception:
        return None


def resolve_broker_name(broker_account: str, fallback_display_name: str | None = None) -> str:
    """
    Map a numeric account ID to a real broker name.
    Falls back to the explicit display_name from the BROKERS registry,
    then to the raw account string, then to "Unknown".
    """
    raw = str(broker_account or "").strip()
    if raw in ACCOUNT_TO_BROKER_NAME:
        return ACCOUNT_TO_BROKER_NAME[raw]
    if fallback_display_name:
        return fallback_display_name
    return raw or "Unknown"


# NOTE: the old local derive_title_from_url() was removed — it duplicated
# title_from_slug() WITHOUT the script-filename/reserved-route guards and would
# happily turn listingdetail.asp into "Listingdetail". junk_filter.title_from_slug
# is the single source of truth.
derive_title_from_url = title_from_slug


def listing_key(url: str, broker_domain: str | None = None) -> str:
    """
    Stable per-broker identity for a listing URL. The upsert conflict key
    (row `id`) is derived from THIS, not the raw URL — so cosmetic variance
    (execbb's trailing ID letters, vested's changing slug, http/https/www/
    trailing-slash flips) maps the same listing to the same row instead of
    inserting a duplicate.

    Per-broker, because each site encodes identity differently:
      execbb  -> numeric listingid only   (…listingid=44836130SXS4 == …44836130)
      vested  -> numeric listing-id only   (slug is volatile; the id is stable)
      default -> the raw URL, verbatim     (a different URL — e.g. a VR/bizbiz
                 slug append — is a genuine relist and must stay a distinct row)

    Returning the raw URL for the default case is deliberate: it keeps the id
    of every non-execbb/vested row IDENTICAL to the old md5(url) scheme, so the
    key change is surgical — only execbb and vested rows re-key, nothing else,
    and no full-table migration is needed. Index/placeholder URLs (e.g.
    'javascript:void(0)', broker '/listings/' pages) therefore behave exactly
    as before and are never merged by this function.
    """
    u = (url or "").strip()
    if not u:
        return ""
    host = (broker_domain or urlparse(u).netloc or "").replace("www.", "").lower()

    if "execbb.com" in host or "execbb.com" in u.lower():
        m = re.search(r"listingid=(\d+)", u, re.I)
        if m:
            return f"execbb:{m.group(1)}"

    if "vestedbb.com" in host or "vestedbb.com" in u.lower():
        m = re.search(r"listing-id-(\d+)", u, re.I)
        if m:
            return f"vestedbb:{m.group(1)}"

    # carwashking: the slug changes between pages (.../Title/GA vs .../Title-GA)
    if "carwashking.com" in host:
        m = re.search(r"/carwash/(\d+)/", u)
        if m:
            return f"carwashking:{m.group(1)}"

    # accountingpracticesales: numeric internal id leads the slug; region/state
    # segments change when a practice is re-filed.
    if "accountingpracticesales.com" in host:
        m = re.search(r"/(\d+)-[^/]*/?$", u)
        if m:
            return f"aps:{m.group(1)}"

    return u


# ── Supabase upsert ───────────────────────────────────────────────────────────
# One rule, shared with dealledger_scraper_v6.py, for "the broker explicitly
# withholds the price" -> listings_direct.price_not_disclosed / broker_price_text.
from price_disclosure import (
    DisclosureColumns, disclosure_fields, flagged_without_phrase,
    group_by_keys, is_missing_disclosure_column, strip_disclosure,
)

# price_not_disclosed / broker_price_text may not exist yet (w14 migration);
# remembered for the whole process so the fallback is logged once.
_DISCLOSURE = DisclosureColumns()

# The broker's verbatim status label (decision 6) -> broker_status_text, with
# broker_status_seen_at. Same optional-column mechanism and the same field
# builder as dealledger_scraper_v6.SupabaseWriter (principle 15); the columns
# may not exist yet (j3 migration).
from optional_columns import missing_group, new_status_label_columns, status_label_fields
_STATUS_LABEL = new_status_label_columns()


def _optional_groups():
    """Looked up at call time (tests rebind the module globals)."""
    return (_DISCLOSURE, _STATUS_LABEL)


def domain_breakdown(listings: list[dict]) -> dict:
    """Pure. {broker_domain: n} the way upsert_listings would key the rows
    (URL required, deduped by listing_key). Rows later dropped for a missing
    title or a refused write are still counted - dry-run estimate only."""
    seen, out = set(), {}
    for l in listings or []:
        url = l.get("listing_url") or l.get("url") or ""
        if not url:
            continue
        d = derive_broker_domain(url)
        k = listing_key(url, d)
        if k in seen:
            continue
        seen.add(k)
        out[d] = out.get(d, 0) + 1
    return out


def status_breakdown(listings: list[dict]) -> tuple[dict, dict]:
    """Pure. (totals, per_domain) of listings by status, deduped the way
    upsert_listings dedupes (URL required, first row per listing_key wins,
    status 'DROP' never written). totals = {"active", "sold", "other"};
    per_domain = {broker_domain: (active, sold)}. A missing status is active
    (upsert writes `status or 'active'`); 'other' is everything that is
    neither (inactive, pending-variants a scraper maps elsewhere)."""
    seen, tot, per = set(), {"active": 0, "sold": 0, "other": 0}, {}
    for l in listings or []:
        if (l.get("status") or "") == "DROP":
            continue
        url = l.get("listing_url") or l.get("url") or ""
        if not url:
            continue
        d = derive_broker_domain(url)
        k = listing_key(url, d)
        if k in seen:
            continue
        seen.add(k)
        st = l.get("status") or "active"
        bucket = st if st in ("active", "sold") else "other"
        tot[bucket] += 1
        a, so = per.get(d, (0, 0))
        per[d] = (a + (bucket == "active"), so + (bucket == "sold"))
    return tot, per


def upsert_listings(listings: list[dict], display_name: str | None = None,
                    domain_counts: dict | None = None,
                    sold_updates_only: bool = False) -> int:
    """
    Upsert specialized-scraper results to listings_direct.

    listings:     list of dicts as returned by specialized_scrapers.format_listing()
    display_name: explicit broker name from the BROKERS registry; used as a
                  fallback when account-ID resolution fails.
    domain_counts: optional dict, filled with {broker_domain: rows written}
                  for rows the server ACCEPTED (crawl_run per-domain rows).
    sold_updates_only: a 'sold' row only updates a listing we already hold
                  (broker label on a URL we observed); a sold card we never saw
                  for sale is not written as a new row (D1 dental, 2026-12-11:
                  Henry Schein's index carries 183 sold cards).
    """
    if not listings:
        return 0

    # A 'DROP' row (Coming Soon / For Lease, scrapers/listing_status.py) is
    # never written: the scrapers filter them and log the count; this catches
    # one that slipped through, loudly, instead of sending status='DROP'
    # through the explicit-status path below (2026-11-12).
    slipped = sum(1 for l in listings if (l.get("status") or "") == "DROP")
    if slipped:
        log.warning(f"{slipped} row(s) with status DROP reached the writer - not written")
        listings = [l for l in listings if (l.get("status") or "") != "DROP"]
        if not listings:
            return 0

    # Deduplicate by STABLE per-broker key within this batch before upserting
    seen_keys = set()
    deduped = []
    for l in listings:
        url = l.get("listing_url") or l.get("url") or ""
        if not url:
            deduped.append(l)
            continue
        k = listing_key(url, derive_broker_domain(url))
        if k not in seen_keys:
            seen_keys.add(k)
            deduped.append(l)
    listings = deduped

    headers = {
        "apikey": SUPABASE_SERVICE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates",
    }

    # Normalize to listings_direct schema (the unified table)
    rows = []
    now = datetime.now(timezone.utc).isoformat()
    flag_no_phrase = 0
    for l in listings:
        url = l.get("listing_url") or l.get("url", "")
        if not url:
            continue
        # Sent only with evidence: a price (-> false) or the broker's explicit
        # phrase (-> true + verbatim). Neither -> not sent, so an existing row
        # keeps its value (principle 14) and a new row gets the default (false).
        disclosure = disclosure_fields(l)
        if flagged_without_phrase(l):
            flag_no_phrase += 1
        # Same rule for the broker's status label: sent only when the row
        # carries one, so a row without a label never nulls a stored one.
        label = status_label_fields(l, now)

        broker_domain = derive_broker_domain(url)
        # Financial-basis columns (2026-12-11): revenue label / range and the
        # verbatim facts, sent only when the scraper read them; and
        # price_not_disclosed by broker policy, only for a broker whose
        # broker_sources.price_policy is 'not_published' and only when the
        # broker's own phrase didn't already decide it.
        fin = financial_fields(l)
        policy = None if disclosure else policy_fields(l, _price_policy(broker_domain))
        key = listing_key(url, broker_domain)
        uid = f"spec:{hashlib.md5(key.encode()).hexdigest()[:16]}"
        # A per-row listing broker (BizMLS: one feed, many brokers) wins over the
        # registry name.
        broker_name = (l.get("broker_name") or "").strip()[:200] or \
            resolve_broker_name(l.get("broker_account", ""), display_name)
        url_is_listing_specific = detect_index_page_url(url)

        # ONE RULE: if the scraper's title is blank OR junk (a CTA/status/
        # category string rather than a business name), fall back to the URL
        # slug. Covers every specialized scraper in one place — Sunbelt's
        # register-modal string (971), Link's blanks (429), Bodner's category
        # column (~200), plus Transworld/Hedgestone's missing headings.
        title = (l.get("title") or "").strip()[:500]
        if is_junk_title(title, firm_name=broker_name):
            title = title_from_slug(url) or derive_title_from_url(url) or title or None

        rows.append({
            "id":            uid,
            "title":         title,
            "url":           url,
            "broker_name":   broker_name,
            "broker_domain": broker_domain,
            "city":          l.get("city") or l.get("location_city"),
            "state":         l.get("state") or l.get("location_state"),
            "asking_price":  int(l["price"]) if l.get("price") else None,
            "cash_flow":     int(l["cash_flow"]) if l.get("cash_flow") else None,
            "revenue":       int(l["revenue"]) if l.get("revenue") else None,
            "description":   (l.get("description") or "")[:2000] or None,
            # The scraper's industry/business type. format_listing() has always
            # carried it as business_type, but it was never written, so every
            # specialized feed landed with no category (tworld 1%, execbb 0%).
            "category":      (l.get("business_type") or "").strip()[:200] or None,
            "contact_name":  l.get("contact_name"),
            "contact_phone": l.get("contact_phone"),
            "location_raw":  l.get("location"),
            "status":        l.get("status") or "active",
            # Only a non-'active' status is evidence (a sold/pending badge the
            # scraper saw). format_listing() defaults status to 'active', so
            # treating that as evidence flipped every sold/inactive row the
            # scraper still saw back to active (112 Vested rows by Oct 11).
            "_status_explicit": (l.get("status") or "active") != "active",  # stripped before write; see below
            "source":        "broker_direct",
            "quality_tier":  "Unverified",
            "url_is_listing_specific": url_is_listing_specific,
            # Broker-reported publication date (e.g. WordPress `date`). Stored as
            # reported; never treated as the proven original listing date. Null
            # values don't overwrite (listings_direct_keep_filled trigger).
            "broker_published_on": l.get("broker_published_on"),
            "broker_modified_on":  l.get("broker_modified_on"),
            "broker_date_source":  l.get("broker_date_source"),
            "broker_date_first_recorded": now[:10] if l.get("broker_published_on") else None,
            "first_seen":    now,
            "last_seen":     now,
            "created_at":    now,
            "updated_at":    now,
            **(disclosure or {}),
            **(policy or {}),
            **(fin or {}),
            **(label or {}),
            # Single-vertical broker default (scrapers/broker_vertical.py, the
            # same rule V6 writes with). Sent only when it applies; otherwise
            # the key is absent and classify_verticals fills a NULL as before.
            **({"vertical": dv} if (dv := broker_default_vertical(broker_domain, title)) else {}),
        })
    if flag_no_phrase:
        log.warning(f"{flag_no_phrase} row(s) flagged price_not_disclosed by the scraper "
                    f"with no broker phrase (broker_price_text/price_text) - flag not written")

    # Drop rows still missing a NOT NULL title (no scraper title, no usable
    # slug) so they can't reject an entire batch.
    dropped_null = sum(1 for r in rows if not r.get("title"))
    if dropped_null:
        log.warning(f"Skipping {dropped_null} row(s) with no derivable title")
    rows = [r for r in rows if r.get("title")]

    endpoint = f"{SUPABASE_URL}/rest/v1/listings_direct"

    # Same-URL id reuse (A2, 2026-11-28): a listing this runner writes under a
    # 'spec:' id may already exist as an ACTIVE row under another scheme (the
    # V6 sha256 id, from before the broker moved here). Send it under that
    # row's id so the old row is refreshed instead of a second one minted.
    # Rows whose own id is already an active row are never re-keyed. A failed
    # lookup leaves every id as it was and logs it.
    if _crw2 is not None:
        def _lookup_same_url(urls):
            quoted = ",".join('"' + u.replace('"', '%22') + '"' for u in urls)
            rr = http_requests.get(endpoint, headers=headers,
                                   params={"url": f"in.({quoted})", "status": "eq.active",
                                           "select": "id,url,status,first_seen"},
                                   timeout=30)
            rr.raise_for_status()
            return rr.json()
        rows, _same_url = _crw2.remap_same_url_ids(_lookup_same_url, rows, log=log.info)
        if _same_url["remapped"] or _same_url["lookup_failed"]:
            log.warning(f"same-url id reuse: {_same_url}")

    def write_chunk(chunk: list[dict]) -> int:
        """Post a chunk; on rejection, split-and-retry down to single rows so
        one bad record can't take out its 99 good neighbours."""
        if not chunk:
            return 0
        groups = _optional_groups()
        for g in groups:
            g.strip_if_missing(chunk)
        r = http_requests.post(endpoint, headers=headers, json=chunk, timeout=60)
        if r.status_code in (200, 201):
            if domain_counts is not None:
                for row in chunk:
                    d = row.get("broker_domain")
                    domain_counts[d] = domain_counts.get(d, 0) + 1
            return len(chunk)
        # An optional column group (w14 disclosure, j3 status label) isn't
        # there yet: strip it and retry this chunk, instead of splitting it
        # down to single rows that all fail. Once per group per process.
        g = missing_group(r.text, groups)
        if g is not None:
            g.note_missing(log.warning, g.strip(chunk))
            return write_chunk(chunk)
        if len(chunk) == 1:
            log.error(f"Dropping bad row id={chunk[0].get('id')}: "
                      f"{r.status_code} {r.text[:150]}")
            return 0
        mid = len(chunk) // 2
        time.sleep(0.05)
        return write_chunk(chunk[:mid]) + write_chunk(chunk[mid:])

    # first_seen guard: existing rows must keep their original first_seen /
    # created_at (that anchor drives days-on-market). merge-duplicates would
    # otherwise overwrite them on every run, so figure out which ids already
    # exist and split the write: new rows carry first_seen/created_at, updates
    # drop them. (PostgREST also requires uniform keys per POST, so two batches.)
    existing = set()
    all_ids = [r["id"] for r in rows]
    for i in range(0, len(all_ids), 200):
        idl = ",".join(f'"{x}"' for x in all_ids[i:i + 200])
        try:
            rr = http_requests.get(endpoint, headers=headers,
                                   params={"id": f"in.({idl})", "select": "id"},
                                   timeout=30)
            if rr.ok:
                existing.update(row["id"] for row in rr.json())
        except Exception as e:
            log.warning(f"first_seen guard: existence check failed: {e}")

    new_rows = [r for r in rows if r["id"] not in existing]
    upd_rows = [r for r in rows if r["id"] in existing]
    if sold_updates_only:
        n_before = len(new_rows)
        new_rows = [r for r in new_rows if r.get("status") != "sold"]
        if n_before != len(new_rows):
            log.info(f"{n_before - len(new_rows)} sold card(s) never held as listings - not written (sold_updates_only)")
    for r in new_rows:
        r.pop("_status_explicit", None)

    # status guard: an existing row keeps whatever status it has (active,
    # superseded, a manual correction) unless THIS scraper run has positive
    # evidence otherwise (e.g. a detected sold/pending badge). Without this,
    # every successful re-scrape silently flipped a superseded row back to
    # active — restoring listing_key()'s id stability made this worse, not
    # better: once the id matched the original row again, upsert found it
    # and stamped over the supersession every run. No row's manual state
    # survives a scrape unless this guard is here.
    #
    # Split further (not just new vs. existing): PostgREST requires uniform
    # keys within one POST batch, and only SOME existing rows will carry
    # positive status evidence, so "status" can't be a key on some objects
    # in a batch and absent on others. One pass, each row lands in exactly
    # one of the two lists.
    upd_rows_status, upd_rows_nostatus = [], []
    for r in upd_rows:
        r.pop("first_seen", None)
        r.pop("created_at", None)
        if r.pop("_status_explicit"):
            upd_rows_status.append(r)
        else:
            r.pop("status", None)
            upd_rows_nostatus.append(r)

    upserted = 0
    for batch in (new_rows, upd_rows_status, upd_rows_nostatus):
        # Uniform keys per POST: rows with and without the optional fields
        # (disclosure, status label) are posted separately.
        for group in group_by_keys(batch):
            for i in range(0, len(group), 500):
                upserted += write_chunk(group[i:i + 500])
                time.sleep(0.1)

    for g in _optional_groups():
        if g.summary():
            log.warning(g.summary())
    return upserted


# ── Broker-displayed count (2026-11-11) ──────────────────────────────────────
# vikingmergers.com's REST post type holds 411 posts; its page says "Showing 62
# items". Every run closed 'ok'. For a broker whose public index page is known,
# fetch it once, read the count the broker states, and hand it to finish_run(),
# which closes the run 'partial' when we are outside 90-110% of it.
# Index page: wp_rest_brokers.csv `index_url` if that column exists, else the
# domain's row in data/brokers_clean.csv (regenerated from broker_sources at
# job start); other specialized brokers only via DISPLAYED_INDEX_URLS below. Stated counts only: one page
# cannot be card-counted when the index paginates.
DISPLAYED_INDEX_URLS = {
    # FacetWP status facet carries "For Sale (56)" / "Under Contract (16)".
    "eatz": "https://eatz-associates.com/listings/",
}


# Brokers whose stated count ("Showing 20 of 359 businesses") counts the sold
# cards too: the grid lists every listing the broker ever posted and badges
# each one (synergybb.com: 359 shown = 136 active + 226 sold REST posts, minus
# a few drops). The displayed count is for-sale only (Dec 6 rule), so for
# these brokers it is the stated total MINUS the sold rows read from the full
# REST walk (recorded as 'counted' with the arithmetic in the note), and the
# crawl compares it against the active rows. Before 2026-12-11 the compared
# number was active + sold, which made the broker's count read 359 on the
# scorecard. Add a broker only after checking its page total against the
# grid's own sold cards.
STATED_COUNT_INCLUDES_SOLD = {"wp_synergybb_com"}


def _compared_count(name: str, listings: list[dict]) -> tuple[int, str]:
    """(count compared with the broker's displayed number, note text):
    always the active rows."""
    active = sum(1 for l in listings if (l.get("status") or "active") == "active")
    return active, ""


def _forsale_displayed(name: str, dc: dict, listings: list[dict]) -> dict:
    """The displayed count for a broker whose stated total includes sold
    cards: total - sold rows read. Returns dc unchanged for other brokers."""
    if name not in STATED_COUNT_INCLUDES_SOLD or not dc:
        return dc
    sold = sum(1 for l in listings if l.get("status") == "sold")
    if sold <= 0 or sold >= dc["count"]:
        return dc
    out = dict(dc)
    out["count"] = dc["count"] - sold
    out["source"] = "counted"
    out["note"] = (f"stated total {dc['count']} ('{dc.get('text')}') includes sold cards; "
                   f"for-sale count = total - {sold} sold rows read from the full walk")
    return out


def _index_url_for(name: str, broker_meta: dict) -> str | None:
    if name in DISPLAYED_INDEX_URLS:
        return DISPLAYED_INDEX_URLS[name]
    # Scope: the WP-REST brokers (whose REST feed is known to over-count).
    # The hand-written scrapers (Transworld, Sunbelt, VR...) get an entry in
    # DISPLAYED_INDEX_URLS once someone has checked their page's count.
    if not name.startswith("wp_"):
        return None
    dom = (broker_meta.get("domain") or "").lower().removeprefix("www.")
    if not dom:
        return None
    here = os.path.dirname(__file__)
    for fname, col in (("wp_rest_brokers.csv", "index_url"), ("brokers_clean.csv", None)):
        path = os.path.join(here, "..", "data", fname)
        try:
            with open(path, newline="") as f:
                for row in _csv.DictReader(f):
                    if col:
                        d = (row.get("domain") or "").lower().removeprefix("www.")
                        u = (row.get(col) or "").strip()
                    else:
                        u = (row.get("listing_url") or "").strip()
                        d = (urlparse(u).netloc or "").lower().removeprefix("www.")
                    if d == dom and u:
                        return u
        except Exception:
            continue
    return None


def _displayed_count_for(name: str, broker_meta: dict, listings: list[dict]) -> dict:
    """finish_run() kwargs for the broker's displayed count. Never raises;
    {} when no index page is known or it states no count."""
    try:
        own = _scraper_displayed(name, broker_meta, listings)
        if own is not None:
            return own
        url = _index_url_for(name, broker_meta)
        if not url:
            return {}
        r = http_requests.get(url, timeout=30, headers={
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"})
        if r.status_code != 200:
            log.info(f"[{name}] displayed count: index HTTP {r.status_code} ({url})")
            return {}
        dc = parse_stated_count(r.text, seen=len(listings))   # seen: plausibility signal
        dc = _forsale_displayed(name, dc, listings)
        # Compare against what we would publish as for sale, not every REST
        # post: sold / inactive rows are not on the broker's for-sale page.
        active, cmp_note = _compared_count(name, listings)
        if not dc:
            log.info(f"[{name}] displayed count: none stated on {url}")
            return {"compared_count": active}
        log.info(f"[{name}] broker displays {dc['count']} (stated: '{dc['text']}'"
                 f"{'; ' + dc['note'] if dc.get('note') else ''}) vs {active} "
                 f"{'compared' if cmp_note else 'active'} seen "
                 f"of {len(listings)} -> {verdict_label(active, dc['count'])}")
        return {"displayed_count": dc["count"], "displayed_source": dc.get("source") or "stated",
                "displayed_note": (f"matched: {dc['text']}; {dc.get('note') or ''}; "
                                   f"{cmp_note + '; ' if cmp_note else ''}index {url}")[:500],
                "compared_count": active}
    except Exception as e:                                  # never raise
        log.warning(f"[{name}] displayed count failed: {e}")
        return {}


def _scraper_displayed(name: str, broker_meta: dict, listings: list[dict]) -> dict | None:
    """The broker's count as the scraper itself captured it on this run
    (broker_meta['displayed'] -> {'count', 'source', 'note'}): pages with no
    stated count whose cards the scraper reads in full (routesforsale.net's
    route-type tables, commercialroutesforsale.com's GridView, the
    routeconsultant POST grid). None when there is no such hook or the
    scraper captured nothing."""
    hook = broker_meta.get("displayed")
    if not hook:
        return None
    dc = hook()
    if not dc or not dc.get("count"):
        return None
    active = sum(1 for l in listings if (l.get("status") or "active") == "active")
    log.info(f"[{name}] broker shows {dc['count']} ({dc.get('source')}: {dc.get('note')}) "
             f"vs {active} active seen of {len(listings)} -> {verdict_label(active, dc['count'])}")
    return {"displayed_count": int(dc["count"]), "displayed_source": dc.get("source") or "counted",
            "displayed_note": (dc.get("note") or "")[:500], "compared_count": active}


def cleanup_stale_wesell_rows() -> int:
    """
    Retire stale We Sell Restaurants rows that predate the dedicated scraper.

    The old generic scrape left index-page rows under
    broker_domain='wesellrestaurants.com' (e.g. the account-2900 row stuck
    at a single '/restaurant-for-sale-near-me/...' URL since 2026-03-27).
    The new scraper writes per-listing detail URLs with 'spec:'-prefixed ids,
    so those legacy rows don't get superseded by the upsert. Mark any
    wesellrestaurants.com row whose URL is NOT a per-listing detail page as
    status='superseded' ("never a real listing row", the same status the
    not-a-listing SQL uses). Nothing is deleted (CLAUDE.md principle 6;
    DELETE on history tables is blocked after 2026-12-04).

    Idempotent: only rows not already 'superseded' (and not 'quarantined*',
    which are held for review) are fetched and patched, and the PATCH repeats
    the status filter. trg_listings_direct_lock_superseded pins writes to
    superseded rows, so those are never touched again; active -> superseded
    is allowed, and trg_listings_direct_keep_filled only coalesces
    price/city/date columns, never status. Every response is read
    (principle 17): the PATCH uses Prefer: return=representation and the
    count returned, not the status code, is what is reported. Each changed
    row is also written to quarantine_log (id, prior_status, new_status,
    reason, title, url, at), as the other status retirements do.
    Returns the number of rows actually changed.
    """
    if not SUPABASE_SERVICE_KEY:
        return 0
    headers = {
        "apikey": SUPABASE_SERVICE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
        "Content-Type": "application/json",
    }
    NEW_STATUS = "superseded"
    # not already in the target status, and not held as quarantined*
    status_filter = {"and": "(status.neq.superseded,status.not.like.quarantined*)"}
    reason = "wesell cleanup: legacy index-page row, not a per-listing detail URL"

    # A valid per-listing detail URL looks like
    # /restaurant-for-sale/<slug>/<id>. Anything else (index pages, the
    # legacy /restaurant-for-sale-near-me/... row) is stale. Paginate the
    # fetch so we don't miss rows beyond Supabase's default 1000-row window.
    def _is_detail_url(u: str) -> bool:
        u = (u or "").rstrip("/")
        if "/restaurant-for-sale-near-me/" in u:
            return False
        return bool(re.search(r"/restaurant-for-sale/[^/]+/\d+$", u))

    stale = {}   # id -> row
    offset, page_size = 0, 1000
    while True:
        try:
            r = http_requests.get(
                f"{SUPABASE_URL}/rest/v1/listings_direct",
                headers={**headers, "Range-Unit": "items",
                         "Range": f"{offset}-{offset + page_size - 1}"},
                params={"broker_domain": "eq.wesellrestaurants.com",
                        "select": "id,url,status,title", **status_filter},
                timeout=30,
            )
            r.raise_for_status()
            rows = r.json()
        except Exception as e:
            log.error(f"[wesell cleanup] fetch failed: {e}")
            break
        if not rows:
            break
        for row in rows:
            if not _is_detail_url(row.get("url", "")):
                stale[row["id"]] = row
        if len(rows) < page_size:
            break
        offset += page_size

    if not stale:
        log.info("[wesell cleanup] no stale index-page rows left to retire")
        return 0

    changed, errors = 0, 0
    ids = list(stale)
    for i in range(0, len(ids), 100):
        chunk = ids[i:i + 100]
        id_list = ",".join(f'"{sid}"' for sid in chunk)
        try:
            pr = http_requests.patch(
                f"{SUPABASE_URL}/rest/v1/listings_direct",
                headers={**headers, "Prefer": "return=representation"},
                params={"id": f"in.({id_list})", **status_filter},
                json={"status": NEW_STATUS,
                      "updated_at": datetime.now(timezone.utc).isoformat()},
                timeout=30,
            )
        except Exception as e:
            errors += len(chunk)
            log.error(f"[wesell cleanup] patch raised: {e}")
            continue
        if pr.status_code not in (200, 204):
            errors += len(chunk)
            log.error(f"[wesell cleanup] patch error {pr.status_code}: {pr.text[:200]}")
            continue
        try:
            done = [d for d in (pr.json() or []) if d.get("status") == NEW_STATUS]
        except Exception as e:
            errors += len(chunk)
            log.error(f"[wesell cleanup] patch response unreadable: {e}")
            continue
        changed += len(done)
        if len(done) != len(chunk):
            # e.g. a trigger pinned the write, or the row changed since the fetch
            errors += len(chunk) - len(done)
            log.warning(f"[wesell cleanup] patch took effect on {len(done)} of "
                        f"{len(chunk)} rows in this chunk")
        if done:
            audit = [{"id": d["id"], "prior_status": stale.get(d["id"], {}).get("status"),
                      "new_status": NEW_STATUS, "reason": reason,
                      "title": stale.get(d["id"], {}).get("title"),
                      "url": stale.get(d["id"], {}).get("url"),
                      "at": datetime.now(timezone.utc).isoformat()} for d in done]
            try:
                qr = http_requests.post(
                    f"{SUPABASE_URL}/rest/v1/quarantine_log",
                    headers={**headers, "Prefer": "return=minimal"},
                    json=audit, timeout=30)
                if qr.status_code not in (200, 201, 204):
                    log.error(f"[wesell cleanup] quarantine_log insert error "
                              f"{qr.status_code}: {qr.text[:200]}")
            except Exception as e:
                log.error(f"[wesell cleanup] quarantine_log insert raised: {e}")
    log.info(f"[wesell cleanup] retired {changed} stale index-page row(s) to "
             f"status='{NEW_STATUS}' ({errors} not changed/errored)")
    return changed


EMPTY_RETRY_WAIT = int(os.environ.get("EMPTY_RETRY_WAIT", "90"))


# ── broker_block ──────────────────────────────────────────────────────────────
# Triage rule (owner, 2026-11-11): a "Sign up to view" / VIP-access wall on financials = gated platform, not broker-direct -> broker_block (unbroker.com, flow.unbroker.com).
# V6 reads broker_block at startup (dealledger_scraper_v6.py RUNTIME_BLOCKED);
# this runner never did, so a domain blocked in the DB kept being crawled from
# data/wp_rest_brokers.csv (trufortebusinessgroup.com, 2026-11-11: blocked,
# still registered). Same bug class as V6's --broker path skipping the domain
# filter: a block that only some callers check is not a block.
def load_broker_block() -> set | None:
    """Bare domains on broker_block, or None if the table could not be read
    (no key, HTTP error). None is never treated as 'nothing is blocked'."""
    if not SUPABASE_SERVICE_KEY:
        return None
    h = {"apikey": SUPABASE_SERVICE_KEY, "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}"}
    try:
        r = http_requests.get(f"{SUPABASE_URL}/rest/v1/broker_block", headers=h, timeout=30,
                              params={"select": "broker_domain", "limit": "10000"})
        r.raise_for_status()
        rows = r.json()
    except Exception as e:
        log.error(f"broker_block: could not read table: {e}")
        return None
    out = set()
    for row in rows or []:
        d = (row.get("broker_domain") or "").strip().lower()
        if d:
            out.add(d[4:] if d.startswith("www.") else d)
    return out


def is_block_listed(domain: str | None, blocked: set) -> bool:
    d = (domain or "").strip().lower()
    d = d[4:] if d.startswith("www.") else d
    return bool(d) and any(d == b or d.endswith("." + b) for b in blocked)


# ── Main ──────────────────────────────────────────────────────────────────────
def run(broker_filter: list[str] | None, dry_run: bool):
    if not SUPABASE_SERVICE_KEY and not dry_run:
        log.error("Set SUPABASE_SERVICE_KEY env var")
        sys.exit(1)

    if not dry_run:
        n = expire_stale_runs()
        if n:
            log.info(f"crawl_run: marked {n} row(s) running > 6h as failed/timeout")

    to_run = broker_filter if broker_filter else [k for k, v in BROKERS.items()
                                                   if not v.get("standalone")]
    log.info(f"Running {len(to_run)} specialized scrapers: {', '.join(to_run)}")

    blocked = load_broker_block()
    if blocked is not None:
        log.info(f"broker_block: {len(blocked)} domains")
    elif dry_run:
        log.warning("broker_block NOT read (dry run / no key) — block list not "
                    "enforced for this dry run; nothing is written")
    else:
        log.error("broker_block NOT read — every CSV-registered (WP-REST) broker is "
                  "skipped this run and the job exits non-zero")
    unverified = []

    grand_total = 0
    results = {}
    domain_row_failures = []   # (broker, domain) whose crawl_run row was refused

    for name in to_run:
        if name not in BROKERS:
            log.warning(f"Unknown broker: {name}")
            continue

        broker_meta = BROKERS[name]
        if blocked is not None and is_block_listed(broker_meta.get("domain"), blocked):
            log.warning(f"[{name}] {broker_meta.get('domain')} is on broker_block — skipped")
            results[name] = "blocked"
            continue
        if blocked is None and not dry_run and broker_meta.get("wp_rest"):
            log.error(f"[{name}] skipped: broker_block unreadable, cannot prove "
                      f"{broker_meta.get('domain')} is not blocked")
            results[name] = "unverified"
            unverified.append(name)
            continue
        log.info(f"\n{'='*60}\nScraping: {name.upper()} ({broker_meta['display_name']})\n{'='*60}")

        # crawl_run (2026-09-24): every row this opens is closed, ok or
        # failed, with broker_domain set.
        #   - opened BEFORE the scrape, with the registry domain, so a crash
        #     or kill leaves a 'running' row the 6h sweep turns into
        #     failed/timeout rather than no row at all;
        #   - 0 listings closes as failed/EMPTY. The old code sent 'empty',
        #     which crawl_run_status_check rejects - the PATCH 400'd silently
        #     and the row stayed 'running' forever;
        #   - the finally: catches KeyboardInterrupt/SystemExit too, which
        #     `except Exception` did not.
        #   - dry runs open no row at all ('dry_run' is not a valid status
        #     either).
        run_id = None if dry_run else start_run("specialized", broker_meta.get("domain"))
        outcome = ("failed", 0, 0, "interrupted")
        dc_kw = {}
        status_by_domain = {}
        try:
            listings = broker_meta["fn"]()
            # 2026-11-04: Transworld, Sunbelt, routesforsale and Vested come
            # back EMPTY on one of the two daily runs and fine on the other.
            # Retry an empty result once after a pause before closing it as
            # failed/EMPTY. Never retried for dry runs.
            if not listings and not dry_run:
                log.warning(f"[{name}] 0 listings; retrying once in {EMPTY_RETRY_WAIT}s")
                time.sleep(EMPTY_RETRY_WAIT)
                listings = broker_meta["fn"]()
            log.info(f"[{name}] Got {len(listings)} listings")
            results[name] = len(listings)
            if listings:
                dc_kw = _displayed_count_for(name, broker_meta, listings)
                split, status_by_domain = status_breakdown(listings)
                dc_kw["active_seen"] = split["active"]
                dc_kw["sold_seen"] = split["sold"]
                log.info(f"[{name}] {'would record' if dry_run else 'recording'} "
                         f"active_seen={split['active']} sold_seen={split['sold']} "
                         f"other={split['other']} of {len(listings)}")

            if dry_run:
                if listings:
                    sample = listings[0]
                    log.info(
                        f"  Sample: {sample.get('title','?')[:80]} | "
                        f"${sample.get('price','?')} | "
                        f"{sample.get('city','?')}, {sample.get('state','?')}"
                    )
                    log.info(f"  Would write as broker_name='{broker_meta['display_name']}'")
                    extra = domain_counts_excluding(domain_breakdown(listings),
                                                    broker_meta.get("domain"))
                    log.info(f"  Would log crawl_run: {broker_meta.get('domain')} "
                             f"(run total) + {len(extra)} domain row(s)"
                             + "".join(f"\n    {d:<40} {n:>6}" for d, n in
                                       sorted(extra.items(), key=lambda x: -x[1])))
                continue

            if not listings:
                outcome = ("failed", 0, 0, "EMPTY: scraper returned 0 listings")
                continue

            written_by_domain = {}
            upserted = upsert_listings(listings, display_name=broker_meta["display_name"],
                                       domain_counts=written_by_domain,
                                       **({"sold_updates_only": True}
                                          if broker_meta.get("sold_updates_only") else {}))
            log.info(f"[{name}] Upserted {upserted} rows")
            grand_total += upserted

            # 'ok' is load-bearing: v_dom_direct filters status='ok' to find the
            # last successful crawl before a listing appeared.
            outcome = ("ok", len(listings), upserted, None)

            # The registry row above carries the whole run. Listings that land
            # on another host (Bodner -> execbb.com, VR -> ~30 office domains)
            # get one closed row per host with that host's count, because
            # v_dom_direct / absence_candidates join crawl_run on broker_domain.
            # The registry domain itself never gets a second row.
            ids, failed = record_domain_runs("specialized", broker_meta.get("domain"),
                                             written_by_domain,
                                             status_counts=status_by_domain)
            if ids:
                per = domain_counts_excluding(written_by_domain, broker_meta.get("domain"))
                log.info(f"[{name}] crawl_run domain rows: "
                         + ", ".join(f"{d}={per[d]}" for d in sorted(ids)))
            for d in failed:
                domain_row_failures.append((name, d))

            if broker_meta.get("after_write"):
                try:
                    n = broker_meta["after_write"]()
                    log.info(f"[{name}] after_write: {n} row(s)")
                except Exception as e:            # never fail the crawl over it
                    log.warning(f"[{name}] after_write failed: {e}")

            # Post-upsert cleanup of legacy index-page rows for We Sell Restaurants
            if name == "wesell":
                cleanup_stale_wesell_rows()

        except Exception as e:
            log.error(f"[{name}] Failed: {e}")
            results[name] = 0
            outcome = ("failed", 0, 0, f"{type(e).__name__}: {e}")
        finally:
            status, fetched, seen, err = outcome
            finish_run(run_id, status, urls_fetched=fetched,
                       listings_seen=seen, error=err, **dc_kw)

    log.info(f"\n{'='*60}")
    log.info(f"DONE — {grand_total} total listings upserted to listings_direct")
    for name, count in results.items():
        log.info(f"  {name:<15} {count:>5}")
    if domain_row_failures:
        log.error(f"crawl_run: {len(domain_row_failures)} per-domain row(s) NOT written "
                  f"(those domains have no 'ok' crawl for today): "
                  + ", ".join(f"{b}:{d}" for b, d in domain_row_failures))
    if unverified:
        log.error(f"{len(unverified)} WP-REST broker(s) skipped because broker_block "
                  f"could not be read: {', '.join(unverified)}")
        sys.exit(4)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", help="Comma-separated broker names (default: all)")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    broker_filter = [b.strip() for b in args.brokers.split(",")] if args.brokers else None
    run(broker_filter, args.dry_run)
