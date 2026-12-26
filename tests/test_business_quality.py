"""Synthetic disclosure checks. No network, private statements or stock database."""

import hashlib
import json
from decimal import Decimal
from types import SimpleNamespace

import pytest
from streamlit.testing.v1 import AppTest

from stock_platform import config
from stock_platform.analytics.fundamentals import business_quality as q
from stock_platform.analytics.fundamentals.disclosures import (
    BANKS,
    ISSUERS,
    QUARTERS,
    YEARS,
    Company,
    Period,
)
from stock_platform.ui.components.business_quality import _movement


def company(symbol):
    bank = symbol in BANKS

    def point(key, income, profit):
        return Period(
            key, Decimal(income), Decimal(profit), "report", Decimal("1.30") if bank else None
        )

    years = tuple(point(k, 400, 80) for k in YEARS)
    quarters = tuple(point(k, 100, 20) for k in QUARTERS)
    return Company(symbol, "Example", "", "", "", "", "", {}, years, quarters, Decimal(0))


def example(symbol):
    common = dict(sources={"Report": "https://example.org/"}, notes="Basis", watch="Check")
    if symbol in BANKS:
        return dict(
            **common,
            periods=["Sep 2025", "Sep 2026"],
            earned=[170, 170],
            expended=[70, 70],
            other=[20, 20],
            cost=[60, 60],
            provisions=[30, 30],
            tax=[10, 10],
            profit=[20, 20],
            gross_bad=[12, 10],
            gross=[1.3, 1.3],
            net=[0.50, 0.35],
            car=[15, 16],
            cet1=[14, 15],
            nim=[3.5, 3.3],
            roa=[1, 1.2],
            roe=[14, 15],
            credit=[0.5, 0.4],
            funding=[4.1, 4],
            loans=[800, 880],
            deposits=[1000, 1200],
            reported_cost=[50, 50],
            reported_loan_growth=[10],
            reported_deposit_growth=[20],
        )
    data = dict(
        **common,
        periods=["FY25", "FY26", "H1 FY26", "H1 FY27"],
        sales=[400, 400, 200, 200],
        profit=[100, 100, 50, 50],
        minority=[20, 20, 10, 10],
        operating=[130, 110, 50, 45],
        investing=[-80, -70, -20, -18],
        financing=[-40, -30, -15, -19],
        cash_change=[10, 10, 15, 8],
        march_assets=[850, 900, 1200],
        march_current_liabilities=[250, 100, 200],
        pbt=[130, 120],
        finance=[10, 15],
        equity=[400, 500],
        lease_long=[30, 36],
        lease_short=[10, 14],
    )
    if symbol == "INFY.NS":
        data.update(net_asset_spend=[25, 20, 10, 9])
    else:
        data.update(asset_spend=[40, 30, 20, 12], asset_sale=[5, 4, 3, 2])
        if symbol == "TCS.NS":
            data.update(intangibles=[5, 4, 3, 2])
        else:
            data.update(borrow_short=[10, 20], borrow_long=[30, 80], deferred=[60, 70])
    return data


def processed(symbol):
    return json.loads(json.dumps(example(symbol)), parse_float=Decimal, parse_int=Decimal)


@pytest.mark.parametrize("symbol", ISSUERS)
def test_scope_and_arithmetic(symbol):
    c = company(symbol)
    result = q.assess(c, processed(symbol))
    assert result.growth_counts == (0, 0)
    rows = {m.label: m for sec in result.sections for m in sec.measures}
    if c.bank:
        assert "Cash conversion" not in rows and "Owners’ profit / sales" not in rows
        assert rows["Cost / income"].current == 50
        assert rows["Common equity tier 1"].current == 15
        assert rows["Net bad loans"].current == Decimal("0.35")
    else:
        assert "Net interest margin" not in rows
        annual = result.sections[1].measures
        assert annual[0].current == 15 and annual[0].prior == 20
        assert annual[1].current == 110  # Group profit, not the owner's 80.
        assert annual[2].current == 20
        assert result.sections[0].measures[0].current == 90
        assert (
            rows["Cash after asset spending"].current
            == {"INFY.NS": 90, "TCS.NS": 80, "RELIANCE.NS": 84}[symbol]
        )
        assert rows["Lease liabilities / equity"].current == 10
        if symbol == "RELIANCE.NS":
            assert rows["Borrowings and leases / equity"].current == 30
        else:
            assert "Borrowings / equity" not in rows


@pytest.mark.parametrize(
    "bank,field,bad",
    [
        (False, "periods", "FY26"),
        (False, "sales", 4),
        (False, "minority", 9),
        (False, "investing", 70),
        (False, "march_current_liabilities", 1000),
        (False, "equity", 0),
        (True, "periods", "Sep 2026"),
        (True, "earned", 100),
        (True, "cost", 30),
        (True, "tax", 11),
        (True, "gross", 2),
        (True, "net", 3),
        (True, "cet1", 20),
        (True, "reported_cost", 45),
        (True, "deposits", 900),
        (True, "reported_loan_growth", 9),
    ],
)
def test_disagreement_is_rejected(bank, field, bad):
    symbol = "HDFCBANK.NS" if bank else "RELIANCE.NS"
    data = processed(symbol)
    data[field][0] = bad
    with pytest.raises(ValueError):
        q.assess(company(symbol), data)


def test_only_summary_rounding_for_icici():
    for sym in sorted(BANKS):
        data = processed(sym)
        data["earned"][0] += Decimal("0.05")
        data["tax"][0] += Decimal("0.05")
        if sym == "ICICIBANK.NS":
            assert q.assess(company(sym), data).sections
        else:
            with pytest.raises(ValueError):
                q.assess(company(sym), data)


def test_basis_points_on_displayed_values():
    row = q.Measure("Example", Decimal("4.302"), Decimal("4.178"))
    assert _movement(row) == "-12 bp"


def test_missing_changed_and_production(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    settings = SimpleNamespace(app_env="development")
    monkeypatch.setattr(config, "get_settings", lambda: settings)
    app = AppTest.from_string(
        "import streamlit as st\nfrom stock_platform.ui.components.business_quality import render_quality\nrender_quality(st.session_state['company'])",
        default_timeout=45,
    )
    sym = "TCS.NS"
    app.session_state["company"] = company(sym)
    app.run()
    assert not app.exception and app.info and not app.get("html")
    folder = tmp_path / "processed"
    folder.mkdir()
    file = folder / q.QUALITY_FILE
    raw = json.dumps({sym: example(sym)}).encode()
    monkeypatch.setattr(q, "QUALITY_SHA256", hashlib.sha256(raw).hexdigest())
    file.write_bytes(raw)
    app.run()
    assert not app.exception and any("Cash conversion" in m.proto.body for m in app.get("html"))
    file.write_bytes(raw + b" ")
    app.run()
    assert not app.exception and app.warning and not app.get("html")
    settings.app_env = "production"
    app.run()
    assert not app.exception and not app.warning and not app.get("html")
