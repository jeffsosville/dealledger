"""Revenue-as-ask repair on its exact signature, and ADS out of the default run (2026-12-15)."""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scrapers"))
import dealledger_scraper_v6 as v6


def row(price, rev, text):
    return {"asking_price": price, "revenue": rev, "description": text}


def test_stated_ask_replaces_revenue():
    t = ("Location: Southern Massachusetts, Connecticut, Rhode Island Asking Price: $1,100,000 "
         "(Business + FF&E + Inventory) Cash Flow (SDE)")
    assert v6.stated_ask_over_revenue(row(1335813, 1335813, t)) == 1100000
    assert v6.stated_ask_over_revenue(row("1815000.0", "1815000.0", "Asking Price: $1,179,900 Revenue: $1,815,000")) == 1179900


def test_left_alone():
    f = v6.stated_ask_over_revenue
    assert f(row(1400000, 1400000, "Asking Price: $1,400,000 - Annual Revenue: $1,400,000")) is None   # really equal
    assert f(row(500000, 900000, "Asking Price: $400,000")) is None                                   # not the signature
    assert f(row(900000, 900000, "Gross Revenue: $900,000")) is None                                  # no stated ask
    assert f(row(900000, 900000, "Asking Price: $400,000 ... Asking Price: $450,000")) is None        # two asks
    assert f(row(900000, 900000, "Asking Price: $400,000 - $450,000")) is None                        # a range
    assert f(row(900000, 900000, "Asking Price: $50,000 down")) is None
    assert f(row(None, None, "Asking Price: $50,000")) is None


def test_ads_is_its_own_job():
    src = open(os.path.join(HERE, "..", "scrapers", "run_specialized.py"), encoding="utf-8").read()
    blk = src[src.index('BROKERS["ads"] = {'):]
    assert '"standalone": True' in blk[:blk.index("\n}\n")]
    wf = open(os.path.join(HERE, "..", ".github", "workflows", "specialized_scrape.yml"), encoding="utf-8").read()
    assert "run_specialized.py --brokers ads" in wf
