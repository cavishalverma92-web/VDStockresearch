"""The private review and market data are not needed to run these checks."""

import json
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from types import SimpleNamespace

import pytest
from streamlit.testing.v1 import AppTest

from stock_platform import config
from stock_platform.analytics.fundamentals import valuation as v
from stock_platform.analytics.fundamentals.disclosures import (
    BANKS,
    ISSUERS,
    QUARTERS,
    YEARS,
    Company,
    Period,
)


def fixture(symbol):
    bank = symbol in BANKS

    def period(key):
        return Period(key, Decimal(100), Decimal(20), "report", Decimal(2) if bank else None)

    years = tuple(replace(period(key), income=Decimal(400), profit=Decimal(80)) for key in YEARS)
    quarters = tuple(period(key) for key in QUARTERS)
    company = Company(symbol, "Example", "", "", "", "", "", {}, years, quarters, Decimal(0))
    data = dict(
        shares=[100000000, 100000000],
        bridge=[80, 40, 40],
        pe=[20, 10],
        other=[4, 2],
        sources={"Source": "https://example.org"},
        quote="https://example.org",
        note="Note",
        watch="Watch",
        basis="Basis",
    )
    if bank:
        h = symbol == "HDFCBANK.NS"
        scale = [10000, 100, 100, 1, 1, 1] if h else [1] * 6
        data.update(
            scale=scale,
            annual=[[10 * k, 390 * k] if k != 1 else [10, 380, 10] for k in scale],
            net=[1] * 5,
            book=[[10, 380, 10], [10, 380, 10]],
            reported=[40, 40],
            par=1 if h else 2,
        )
    else:
        data.update(cash=[95, 80, 85, 100, 90], group=[90] * 5, minority=[10] * 5)
        if symbol == "INFY.NS":
            data.update(retired=100000000, shares=[200000000, 100000000])
    return company, data


@pytest.mark.parametrize("symbol", ISSUERS)
def test_ratios_and_scenarios(symbol):
    c, d = fixture(symbol)
    r = v.compare(c, d)
    assert r.prior.earnings == r.current.earnings == 8
    assert r.prior.per_share == r.current.per_share == 40
    assert r.current.at_price(Decimal("80")) == (10, 2)
    assert r.typical_pe == 10 and r.trailing == r.typical == 20
    assert r.current.pe == 10 and r.prior.pe == 20
    if c.bank:
        assert r.cumulative_conversion is None and r.annual[0].net_npa == 1
        assert r.annual[0].profitability == 20 and r.annual[0].conversion is None
    else:
        assert r.cumulative_conversion == 100
        assert r.annual[-1].conversion == 100 and r.annual[0].net_npa is None


def test_merger_excludes_transition_and_past_regime():
    c, d = fixture("HDFCBANK.NS")
    d["annual"][0][1] = 9000000
    r = v.compare(c, d)
    assert r.income_growth is r.profit_growth is r.annual[2].profitability is None
    assert r.annual[0].profitability != 20 and r.typical == 20


def test_four_intervals_and_aggregate_conversion():
    c, d = fixture("TCS.NS")
    c = replace(c, years=(replace(c.years[0], income=Decimal(25), profit=Decimal(5)), *c.years[1:]))
    d["group"][0] = 15
    r = v.compare(c, d)
    assert r.profit_growth == r.income_growth == 100
    assert r.cumulative_conversion == 120


def test_bank_return_uses_mean_equity():
    c, d = fixture("ICICIBANK.NS")
    d["book"][1] = [10, 580, 10]
    d["reported"][1] = 60
    d["other"][1] = Decimal("1.333333")
    r = v.compare(c, d)
    assert r.trailing == 16 and r.typical_pe == 8 and r.current.per_share == 60


def test_half_year_reconciliation():
    c, d = fixture("INFY.NS")
    c = replace(c, half_gap=Decimal(1))
    d["other"][1] = Decimal("2.005013")
    r = v.compare(c, d)
    assert r.prior.base == 400 and r.current.base == 399


def test_precision_of_bank_statements():
    c, d = fixture("ICICIBANK.NS")
    d["bridge"] = [Decimal("79.64"), Decimal("40.1"), Decimal("39.53")]
    d["other"][1] = Decimal("1.97675")
    assert v.compare(c, d).current.profit == Decimal("79.07")


@pytest.mark.parametrize(
    "symbol,key,value",
    [
        ("ICICIBANK.NS", "bridge", [79, 40, 40]),
        ("TCS.NS", "bridge", [80, 39, 39]),
        ("HDFCBANK.NS", "scale", [1] * 6),
        ("HDFCBANK.NS", "reported", [40, 80]),
        ("HDFCBANK.NS", "shares", [100000000, 200000000]),
        ("ICICIBANK.NS", "net", [1, 1, 3, 1, 1]),
        ("ICICIBANK.NS", "annual", [[10, 390, 0]] * 5),
        ("TCS.NS", "minority", [0] * 5),
        ("TCS.NS", "group", [0] * 5),
        ("INFY.NS", "retired", 0),
        ("TCS.NS", "shares", [0, 0]),
        ("TCS.NS", "pe", [20, 11]),
        ("TCS.NS", "other", [0, 2]),
    ],
)
def test_reject_unreconciled_data(symbol, key, value):
    c, d = fixture(symbol)
    d[key] = value
    with pytest.raises(ValueError):
        v.compare(c, d)


@pytest.mark.parametrize("price", ["0", "-2", "NaN", "Infinity"])
def test_invalid_hypothetical_price(price):
    with pytest.raises(ValueError):
        v.compare(*fixture("TCS.NS")).current.at_price(Decimal(price))


def test_ui_safe_states_and_scenario(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    settings = SimpleNamespace(app_env="development")
    monkeypatch.setattr(config, "get_settings", lambda: settings)
    app = AppTest.from_string(
        "import streamlit as st\nfrom stock_platform.ui.components.valuation import render_valuation\nrender_valuation(st.session_state['company'])",
        default_timeout=40,
    )
    app.session_state["company"] = fixture("TCS.NS")[0]
    app.run()
    assert app.info and not app.exception and not app.number_input
    root = tmp_path / "processed"
    root.mkdir()
    path = root / v.FILE
    snapshot = {"dates": list(v.DATES), "companies": {s: fixture(s)[1] for s in ISSUERS}}

    def save():
        raw = json.dumps(snapshot).encode()
        monkeypatch.setattr(v, "DIGEST", sha256(raw).hexdigest())
        path.write_bytes(raw)

    save()
    app.run()
    assert not app.exception and app.number_input[0].value is None
    app.number_input[0].set_value(160.0).run()
    assert any("20.00×" in t.value for t in app.markdown)
    app.session_state["company"] = fixture("HDFCBANK.NS")[0]
    app.run()
    assert not app.exception and app.number_input[0].value is None
    assert any("Price / book" in t.proto.body for t in app.get("html"))
    path.write_bytes(path.read_bytes() + b" ")
    app.run()
    assert app.warning and not app.number_input
    snapshot["dates"].reverse()
    save()
    app.run()
    assert app.warning and not app.number_input
    settings.app_env = "production"
    app.run()
    assert not app.warning and not app.get("html") and not app.exception
