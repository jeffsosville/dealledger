"""choicetransitions.com parser (scrapers/dental_choice_scraper.py), offline.
Fixtures (verbatim, 11 Dec 2026): dental_choice_index_p4.html = last index page
(13 cards, footer "of 58 results"); dental_choice_detail_ny2038.html = detail of
NY2038 (headline $280,000; description quotes "$356k" which is NOT the price)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import dental_choice_scraper as C  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def _r(n):
    return open(os.path.join(FIX, n), encoding="utf-8").read()


def test_count_is_of_n_results_not_115():
    assert C.total_stated(_r("dental_choice_index_p4.html")) == 58
    assert C.total_stated("<span>1</span><span>15</span> of 58 results") == 58


def test_cards():
    cards = C.parse_cards(_r("dental_choice_index_p4.html"))
    assert len(cards) == 13
    assert all(c["practice_id"] and c["state_name"] and c["url"].endswith(c["number"]) for c in cards)
    assert all("Status" in c["fields"] for c in cards)


def test_detail_price_is_headline_not_description():
    d = C.parse_detail(_r("dental_choice_detail_ny2038.html"))
    assert d["price"] == 280000.0
    assert "$356k" in d["description"]
    assert d["status_text"] == "Available"


def test_money():
    assert C.parse_money("$280,000") == {"point": 280000.0}
    assert C.parse_money("$1.2M") == {"point": 1200000.0}
    assert C.parse_money("Confidential") == {}
    assert C.parse_money("$500,000 - $700,000") == {"low": 500000.0, "high": 700000.0}


def test_status_classes():
    for t in ("Available", "Price Reduced", "Practice Updated", "Re-Listed", "Sale Pending"):
        assert C.classify_status(t) == "active"
    assert C.classify_status("Off-Market") == "inactive"
    assert C.classify_status("Sold") == "sold"


def test_row_price_revenue_title():
    card = {"number": "2038", "practice_id": "NY2038", "state_name": "New York", "type_badge": "Traditional",
            "fields": {"Status": "Available", "Gross Revenue": "$1,431,000", "County": "New York",
                       "Practice Type": "General", "Operatories": "3"},
            "url": "https://choicetransitions.com/dental-practices-for-sale/2038"}
    det = C.parse_detail(_r("dental_choice_detail_ny2038.html"))
    row = C.to_row(card, det)
    assert row["price"] == 280000.0 and row["revenue"] == 1431000.0
    assert row["revenue_label"] == "Gross Revenue" and row["state"] == "NY"
    assert row["broker_status_text"] == "Available" and row["status"] == "active"
    assert row["title"] == "General Dental Practice - New York County, NY (NY2038)"
    card["fields"]["Gross Revenue"] = "Confidential"
    row = C.to_row(card, det)
    assert row["revenue"] is None and row["revenue_label"] is None
    assert row["price"] == 280000.0


def test_no_detail_means_no_price():
    card = C.parse_cards(_r("dental_choice_index_p4.html"))[0]
    assert C.to_row(card, None)["price"] is None
