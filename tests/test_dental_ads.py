"""adstransitions.com parser (scrapers/dental_ads_scraper.py), offline.
Fixtures (verbatim from the live site, 11 Dec 2026): dental_ads_cards.html = 5
index cards (plain, associateship, UNDER CONTRACT, Sold, PENDING);
dental_ads_detail.html = the detail block of listing 8842 (Monterey)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import dental_ads_scraper as A  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def _r(n):
    return open(os.path.join(FIX, n), encoding="utf-8").read()


def test_cards():
    cards = A.parse_cards(_r("dental_ads_cards.html"))
    assert len(cards) == 5
    c = cards[0]
    assert c["url"].endswith("/dental-practices-for-sale/california/8842/") or c["id"].isdigit()
    assert all(x["office"] and x["region"] for x in cards)


def test_money():
    assert A.parse_money("$2.37M") == {"point": 2370000.0}
    assert A.parse_money("$1,200,000") == {"point": 1200000.0}
    assert A.parse_money("$1M - $1.5M") == {"low": 1e6, "high": 1.5e6}
    assert A.parse_money("Contact for Info") == {}
    assert A.title_collections("GP $800k collections")[0] == {"point": 800000.0}
    assert A.title_collections("$1.3M+ Collections in Stockton") == (None, None)


def test_status():
    assert A.title_status("Sold - North Central Montana") == ("sold", "Sold")
    assert A.title_status("UNDER CONTRACT- South Charlotte GP")[1] == "Under Contract"
    assert A.title_status("PENDING - 10 Op")[1] == "Pending"
    assert A.title_status("Price Reduced! NEW Listing!") == ("active", None)
    assert not A.is_sale_card("Associateship w/ Buy-In Opportunity")


def test_detail_and_row():
    cards = {c["id"]: c for c in A.parse_cards(_r("dental_ads_cards.html"))}
    card = next(c for c in cards.values() if "Monterey" in c["title"])
    det = A.parse_detail(_r("dental_ads_detail.html"))
    assert det["listing_code"].startswith("DH-1721")
    assert det["fields"]["Practice Type"] == "Prosthodontic"
    row = A.build_row(card, det)
    assert row["state"] == "CA"
    assert row["revenue"] == 2370000.0 and row["revenue_label"] == "Collections"
    assert row.get("price") is None                      # never an asking price
    assert "775" in row["asking_price_text"]
    assert "Listing Code: DH-1721" in row["financials_text"]
    assert "Office: Western Practice Sales" in row["financials_text"]
    assert row["status"] == "active" and row["broker_status_text"] is None
    # title is built from fields, never a bare region (addendum)
    assert row["title"].startswith("Prosthodontic Dental Practice - ")
    assert row["title"] != card["region"]


def test_dental_title_state_not_duplicated():
    card = {"url": "u/", "slug": "idaho", "id": "1", "title": "Weiser, Idaho",
            "region": "Southwest, Idaho", "practice_type": "General", "office": "X", "broker_name": "B"}
    assert A.build_row(card, None)["title"] == "General Dental Practice - Southwest, Idaho"


def test_sold_and_uc_rows():
    rows = [A.build_row(c, None) for c in A.parse_cards(_r("dental_ads_cards.html"))
            if A.is_sale_card(c["title"])]
    assert len(rows) == 4
    by = {r["broker_status_text"]: r for r in rows}
    assert by["Sold"]["status"] == "sold"
    assert by["Under Contract"]["status"] == "active" and by["Pending"]["status"] == "active"
