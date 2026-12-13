"""J9 2026-12-12: northeastbusinessbrokers.com one-page ALL-CAPS-heading cards, strict operating-business filter."""
import os, sys
HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
import northeast_bb_scraper as N

HTML = open(os.path.join(HERE, "fixtures", "northeastbb_home_20261212.html")).read()

IN_SCOPE = {
    "ID404TAVERNRESTAURANT": 279000, "ID348GYM": 199000, "ID403RESTWESTCH": 1999000, "ID334CONVDELI": 375000,
    "ID398BANQUETHALL": 995000, "dl-plaza-deli-sit-down": 295000, "ID391DELIMARKET": 249900, "ID393DELI": 219000,
    "ID281STEAKHOUSE": 1195000, "ID389PUB": 199000, "ID388RESTPIZZA": 249900, "ID387BARREST": 250000,
    "ID337AUTOPOK": 850000, "ID385WINEBAR": 29000, "ID296WINERYKEUKA": 395000, "dl-cafe-coffee-juice-smoothie-bar": 199000,
}


def run():
    rows = N.NortheastBBScraper().scrape("northeastbusinessbrokers", html=HTML)
    return rows, {r["listing_url"].split("#")[1]: r for r in rows}


def test_in_scope_set_prices_and_count():
    rows, by = run()
    active = {k: r["price"] for k, r in by.items() if r["status"] == "active"}
    assert active == IN_SCOPE
    assert N.NortheastBBScraper.last_displayed["count"] == 16
    assert all(r["listing_url"].startswith("https://northeastbusinessbrokers.com/#") for r in rows)


def test_every_card_has_one_verdict_with_reason():
    run()
    v = N.NortheastBBScraper.last_verdicts
    assert len(v) == 31 and all(x["reason"] for x in v)
    out = {x["id"]: x["reason"] for x in v if x["kind"] == "out"}
    assert out["ID347FIBEROPTIC"].startswith("asset-only")
    assert out["ID56SOLAR"].startswith("land") and out["ID14BOHALANDRT55"].startswith("land")
    assert out["ID57RT22DOVER"].startswith("multi-unit")
    assert out["dl-long-standing-bar-for-lease"].startswith("for lease")
    assert out["dl-3-300-sf-commercial-rental"].startswith("for lease")
    assert out["dl-two-3br-homes-full-basements-w-walkouts-bathrooms"].startswith("MLS#")
    assert sum(1 for r in out.values() if r.startswith("orphan")) == 3     # PRICE CHANGE note, NOW note, $1.25M plaza


def test_sold_and_leased_cards_are_status_sold_no_price():
    rows, by = run()
    sold = {k: r for k, r in by.items() if r["status"] == "sold"}
    assert set(sold) == {"ID332ICECREAMNEWPALTZ", "ID370RESTAURANT", "ID328SPA", "dl-2016-ford-e450-food-truck", "dl-lakeside-grill-full-kitchen-docks-w-property"}
    assert all(r["price"] is None for r in sold.values())
    assert sold["dl-lakeside-grill-full-kitchen-docks-w-property"]["broker_status_text"] == "Leased"


def test_states_and_titles():
    rows, by = run()
    assert by["ID388RESTPIZZA"]["state"] == "CT"
    assert by["ID337AUTOPOK"]["state"] == "NY"
    assert all(r["state"] for r in rows if r["status"] == "active")
    t = by["ID404TAVERNRESTAURANT"]["title"]
    assert t == "Long Established Restaurant/Bar - Central Dutchess County, NY"
    assert by["ID403RESTWESTCH"]["title"].startswith("Established Restaurant with Property")


def test_now_price_directly_under_heading_wins_and_space_tagger():
    html = ('<div class="entry-content"><p>WINE BAR   $29,000<br>NOW $19,000   PRICE CHANGE!</p>'
            '<p>GREENE COUNTY<br>Beautiful wine bar in a Catskill village with a long established following and loyal staff. ID1WINE</p>'
            '<p>CLOSED CAFE SPACE $45,000<br>HUDSON, NY<br>Second generation space, conversion only, FF&E in place, lease assignable for new owner. ID2CAFE</p></div>')
    cards = N.parse_page(html)
    assert cards[0]["price"] == 19000 and N.classify(cards[0])["kind"] == "active"
    k = N.classify(cards[1])
    assert k["kind"] == "out" and "space" in k["reason"]
