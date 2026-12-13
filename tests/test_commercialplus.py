import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scrapers"))
import commercialplus_scraper as c  # noqa: E402

FX = os.path.join(os.path.dirname(__file__), "fixtures")


def rd(n):
    return open(os.path.join(FX, n), encoding="utf-8").read()


def test_index_cards_and_pages():
    i1, i2 = c.parse_index(rd("commercialplus_index1.html")), c.parse_index(rd("commercialplus_index2.html"))
    assert len(i1["cards"]) == 9 and len(i2["cards"]) == 5
    assert i1["pages"] == 2 or i1["pages"] is None  # fixture is trimmed to the card grid


def test_qualify_by_code_and_title():
    cards = c.parse_index(rd("commercialplus_index1.html"))["cards"] + c.parse_index(rd("commercialplus_index2.html"))["cards"]
    cl = [c.classify(x) for x in cards]
    ins = [x for x in cl if x["in_scope"]]
    assert len(ins) == 8                      # 6 for sale + 1 under contract + 1 closed
    assert sum(1 for x in cl if x["code"] == "cr") == 1
    assert sum(1 for x in cl if x["reason"] and "NNN" in x["reason"]) == 5
    assert [x["label"] for x in ins if x["label"]] == ["Under Contract", "Closed 2026"]


def test_price_shapes():
    assert c.parse_detail(rd("commercialplus_detail_tempe.html"))["price"] == 2200000.0
    d = c.parse_detail(rd("commercialplus_detail_dq.html"))
    # Jeff 2026-12-11: stated asking price only; the unlabelled "$1,250,000 | Click Here to Submit a
    # Non-Disclosure" line is not one. Never the $1.34M income / $188K EBITDA either.
    assert d["price"] is None and d["price_not_disclosed"] is False
    for n in ("hamptons", "layton"):
        d = c.parse_detail(rd(f"commercialplus_detail_{n}.html"))
        assert d["price"] is None and d["price_not_disclosed"] is True      # $2.43M site sales is not a price


def test_row_status_labels():
    cards = c.parse_index(rd("commercialplus_index1.html"))["cards"]
    rows = {c.classify(x)["title"]: c.to_row(x, c.classify(x), {}) for x in cards if c.classify(x)["in_scope"]}
    dq = rows["High-Volume Dairy Queen in Brownsville, Kentucky"]
    assert dq["status"] == "active" and dq["broker_status_text"] == "Under Contract"
    assert rows["Premium Express Car Wash in Saraland, Alabama"]["status"] == "sold"
