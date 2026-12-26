"""Synthetic models and UI. No licensed quotes, credentials or local filings needed."""

import hashlib
import json
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

import pytest
from streamlit.testing.v1 import AppTest

from stock_platform import config
from stock_platform.analytics.fundamentals import fair_value as fv
from stock_platform.analytics.fundamentals.disclosures import ISSUERS, YEARS, Company, Period
from stock_platform.analytics.fundamentals.valuation import Annual, Observation, Review


def sample(symbol):
    years = tuple(Period(k, Decimal(400 + i * 30), Decimal(80), "x") for i, k in enumerate(YEARS))
    c = Company(symbol, "Example", "", "", "", "", "", {}, years, (), Decimal(0))
    obs = Observation(Decimal(80), Decimal(10), Decimal(400), Decimal(10), Decimal(2))
    r = Review(
        (Annual(Decimal(14)),) * 5,
        obs,
        obs,
        None,
        Decimal(15),
        None,
        Decimal(16),
        Decimal(17),
        Decimal(10),
        "",
        "",
        "",
        {},
        "",
    )
    start = {"RELIANCE.NS": 4, "HDFCBANK.NS": 3}.get(symbol, 0)
    history = [[date, 40 if c.bank else 100000000, i + 1] for i, date in enumerate(fv.DATES[:-1])]
    history[7] = [fv.DATES[7], None, 2 if c.bank else 10]
    d = dict(
        start=start,
        history=history[start:],
        halves=[40, 41, 42, 43],
        equity=[200, 200, 200, 200, 200],
        sources={},
        note="Sample",
        caveat="Example",
    )
    return c, r, d


@pytest.mark.parametrize("symbol", ISSUERS)
def test_history_and_scenarios(symbol):
    c, r, d = sample(symbol)
    a = fv.assess(c, r, d)
    assert a.price == 80
    assert len(a.history) == {"RELIANCE.NS": 5, "HDFCBANK.NS": 6}.get(symbol, 9)
    assert all(p.date < a.current.date for p in a.history)
    assert a.lower_quartile <= a.median <= a.upper_quartile
    assert a.current.multiple == (2 if c.bank else 10)
    if c.bank:
        assert a.assumptions.roe == Decimal(".14")
        assert a.assumptions.base == 40
        assert a.assumptions.growth == Decimal(30) / 490
    else:
        assert a.assumptions.roe == Decimal(".4")
        assert a.assumptions.base == Decimal("6.4")
        assert a.assumptions.growth == Decimal(".08")
        assert a.assumptions.terminal_roe == Decimal(".2")
    low, mid, high = [fv.estimate(a.assumptions, k) for k in fv.RATES]
    assert low > mid > high > 0


def test_current_price_cannot_move_historical_quartiles_or_intrinsic_value():
    c, r, d = sample("TCS.NS")
    a = fv.assess(c, r, d)
    b = fv.assess(
        c, replace(r, current=replace(r.current, pe=Decimal(1000), other=Decimal(200))), d
    )
    assert a.price != b.price
    assert a.assumptions == b.assumptions
    for value in (a, b):
        assert (value.lower_quartile, value.median, value.upper_quartile) == (3, 5, 7)


def test_split_buyback_and_trailing_earnings():
    h = fv.assess(*sample("HDFCBANK.NS"))
    assert [o.per_share for o in h.history] == [80, 80, 80, 80, 40, 40]
    i = fv.assess(*sample("INFY.NS"))
    assert i.history[1].per_share == Decimal("8.1")
    assert i.history[3].per_share == Decimal("8.1")


def test_net_shares_are_used_once_and_must_reconcile_to_paise():
    c, r, d = sample("INFY.NS")
    # Synthetic 12 crore opening shares less 2 crore repurchased.
    d["history"][1][1] = 120_000_000 - 20_000_000
    assert fv.assess(c, r, d).history[1].per_share == Decimal("8.1")
    d["history"][1][1] -= 17_239_000
    with pytest.raises(ValueError, match="Share basis"):
        fv.assess(c, r, d)


@pytest.mark.parametrize("roe", [".08", ".12", ".18"])
def test_bank_constant_growth_reduces_to_justified_book(roe):
    g, k = Decimal(".04"), Decimal(".12")
    a = fv.Assumptions(True, Decimal(200), Decimal(roe), g, Decimal(roe), g)
    expected = 200 * (Decimal(roe) - g) / (k - g)
    assert abs(fv.estimate(a, k) - expected) < Decimal("1e-20")


def test_constant_growth_distribution_model():
    g, k, r = Decimal(".04"), Decimal(".12"), Decimal(".16")
    a = fv.Assumptions(False, Decimal(10), r, g, r, g)
    assert abs(fv.estimate(a, k) - Decimal("97.5")) < Decimal("1e-20")


@pytest.mark.parametrize("price,expected", [(75, 25), (100, 0), (125, -25), (310, -210)])
def test_safety_denominator_is_value(price, expected):
    assert fv.margin(Decimal(price), Decimal(100)) == expected


@pytest.mark.parametrize(
    "price,value",
    [("0", "1"), ("-1", "1"), ("1", "0"), ("1", "-2"), ("NaN", "1"), ("1", "Infinity")],
)
def test_reject_invalid_margin(price, value):
    with pytest.raises(ValueError):
        fv.margin(Decimal(price), Decimal(value))


@pytest.mark.parametrize("field", ["growth", "terminal_growth", "terminal_roe", "base"])
def test_unsustainable_case(field):
    a = fv.assess(*sample("TCS.NS")).assumptions
    with pytest.raises(ValueError):
        fv.estimate(replace(a, **{field: Decimal(".5" if "growth" in field else "0")}), fv.RATES[1])


@pytest.mark.parametrize(
    "fault", ["reordered", "equity", "earlier", "current", "share", "multiple", "merger", "half"]
)
def test_bad_evidence_fails_closed(fault):
    c, r, d = sample("TCS.NS")
    if fault == "reordered":
        d["history"].reverse()
    if fault == "equity":
        d["equity"][3] = 0
    if fault == "earlier":
        d["history"][7][2] = 11
    if fault == "current":
        r = replace(r, current=replace(r.current, other=Decimal(3)))
    if fault == "share":
        d["history"][0][1] = 0
    if fault == "multiple":
        d["history"][2][2] = -1
    if fault == "merger":
        d["start"] = 3
    if fault == "half":
        d["halves"][0] = 0
    with pytest.raises(ValueError):
        fv.assess(c, r, d)


def test_local_review_and_scenarios(monkeypatch, tmp_path):
    settings = SimpleNamespace(app_env="development")
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "get_settings", lambda: settings)
    monkeypatch.setattr(fv, "read_valuation", lambda _, c: sample(c.symbol)[1])
    page = AppTest.from_string(
        "import streamlit as st\nfrom stock_platform.ui.components.fair_value import render_fair_value\nrender_fair_value(st.session_state['co'])",
        default_timeout=40,
    )
    page.session_state["co"] = sample("TCS.NS")[0]
    page.run()
    assert page.info and not page.exception and not page.number_input
    directory = tmp_path / "processed"
    directory.mkdir()
    path = directory / fv.FILE
    snap = {"as_of": fv.DATES[-1], "companies": {s: sample(s)[2] for s in ISSUERS}}

    def install():
        data = json.dumps(snap).encode()
        monkeypatch.setattr(fv, "DIGEST", hashlib.sha256(data).hexdigest())
        path.write_bytes(data)

    install()
    page.run()
    assert not page.exception and page.number_input[0].value == 80
    before = page.get("html")[0].proto.body
    page.slider[0].set_value(14.0).run()
    page.number_input[0].set_value(123.0).run()
    assert before == page.get("html")[0].proto.body
    page.session_state["co"] = sample("HDFCBANK.NS")[0]
    page.run()
    assert not page.exception and page.slider[0].value == 12 and page.number_input[0].value == 80
    assert any("Book per share" in t.proto.body for t in page.get("html"))
    path.write_bytes(path.read_bytes() + b" ")
    page.run()
    assert page.warning and not page.slider
    snap["as_of"] = "2025-12-24"
    install()
    page.run()
    assert page.warning and not page.slider
    settings.app_env = "production"
    page.run()
    assert not page.warning and not page.get("html") and not page.exception
