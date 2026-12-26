"""Independent synthetic examples. No market, account or private snapshot access."""

import hashlib
import json
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

import pytest
from streamlit.testing.v1 import AppTest

from stock_platform import config
from stock_platform.analytics.fundamentals import valuation_cases as vc
from stock_platform.analytics.fundamentals.disclosures import ISSUERS
from stock_platform.analytics.fundamentals.fair_value import margin
from stock_platform.analytics.fundamentals.valuation import Observation
from stock_platform.ui.components import valuation_cases as ui


@pytest.mark.parametrize("buffer", vc.BUFFERS)
@pytest.mark.parametrize("amount", ["100", "987.569", "481.999999"])
def test_highest_paise_that_preserves_buffer(amount, buffer):
    value = Decimal(amount)
    level = vc.threshold(value, buffer)
    assert margin(level, value) >= buffer > margin(level + Decimal(".01"), value)


@pytest.mark.parametrize(
    "value,buffer", [("NaN", 15), ("Infinity", 25), ("-2", 25), ("0", 15), ("40", 0), ("10", 100)]
)
def test_bad_watch_level(value, buffer):
    with pytest.raises(ValueError):
        vc.threshold(Decimal(value), buffer)


def test_constant_cash_perpetuity():
    assert abs(vc.cash_value(Decimal(12), Decimal(0), Decimal(0)) - 100) < Decimal("1e-20")
    assert abs(vc.cash_value(Decimal(10), Decimal(".02"), Decimal(".02")) - 102) < Decimal("1e-20")
    with pytest.raises(ValueError):
        vc.cash_value(Decimal(1), Decimal(".03"), vc.REQUIRED)


@pytest.mark.parametrize("values", [[1, 2, 3], [1, -1, 1], [3, 2], [3, 2, 1, 4]])
def test_trailing_period_boundaries(values):
    with pytest.raises(ValueError):
        vc.trailing(list(map(Decimal, values)))


def obs():
    return Observation(Decimal(80), Decimal(10), Decimal(1000), Decimal(10), Decimal(".8"))


def previous():
    return SimpleNamespace(
        price=Decimal(80),
        assumptions=SimpleNamespace(base=Decimal(100), growth=Decimal(".06"), roe=Decimal(".14")),
    )


@pytest.mark.parametrize("symbol,amount", [("TCS.NS", Decimal("8.2")), ("INFY.NS", Decimal("8.6"))])
def test_cash_uses_separate_spending_definitions(symbol, amount):
    same = [Decimal(0), Decimal(100), Decimal(40), Decimal(40)]
    q = dict(
        operating=same,
        asset_spend=[0, 8, 4, 4],
        asset_sale=[0, 1, 1, 1],
        intangibles=[0, 3, 2, 2],
        net_asset_spend=[0, 10, 5, 5],
    )
    d = dict(leases=[3, 1, 1], outside=[1, 0, 0], advances=[2, 0, 0], interest=[2, 0, 0])
    _, cases, *_ = vc._software(symbol, d, q, obs(), previous())
    assert cases[1].value == vc.cash_value(amount, Decimal(".06"), Decimal(".04"))
    assert cases[0].value < cases[1].value < cases[2].value
    d["leases"] = [100, 0, 0]
    with pytest.raises(ValueError):
        vc._software(symbol, d, q, obs(), previous())


def parts():
    d = dict(
        ebit={k: [Decimal(10), Decimal(5), Decimal(5)] for k in vc.MULTIPLES},
        total=[50, 25, 25],
        debt=Decimal(60),
        liquid=Decimal(20),
        net_debt=Decimal(40),
        outside_equity=Decimal(20),
        owners=Decimal(80),
        total_interest=[Decimal(7), Decimal(2), Decimal(2)],
        unallocated_interest=[Decimal(2), Decimal(1), Decimal(1)],
    )
    q = dict(
        borrow_long=[50],
        borrow_short=[10],
        lease_long=[3],
        lease_short=[2],
        deferred=[5],
        equity=[100],
    )
    return d, q


def test_segment_overlap_debt_and_minority_once():
    _, cases, *_ = vc._parts(*parts(), Decimal(10), Decimal(80))
    assert cases[1].value == (9 * (8 + 7 + 19 + 18 + 8) - 40 - 3 - 2 - 5) * Decimal(".8") / 10
    assert list(vc.LABELS) == [x.label for x in cases]


@pytest.mark.parametrize(
    "bad",
    ["debt", "liquid", "outside_equity", "owners", "net_debt", "total", "ebit", "total_interest"],
)
def test_reject_unreconciled_parts(bad):
    d, q = parts()
    d[bad] = {"ebit": {}, "total": [51, 25, 25], "total_interest": [1, 0, 0]}.get(bad, Decimal(1))
    with pytest.raises(ValueError):
        vc._parts(d, q, Decimal(10), Decimal(80))


def capital():
    return vc.Capital(Decimal(500), Decimal(".16"), Decimal(".18"), Decimal(".12"))


def test_bank_at_cost_of_equity_is_worth_book():
    value, retained = vc.bank_value(
        Decimal(100), capital(), Decimal(".12"), Decimal(".08"), Decimal(".12"), Decimal(".04")
    )
    assert retained > 0
    assert abs(value - 100) < Decimal("1e-20")


def test_bank_terminal_funding_is_covered():
    # Total capital includes debt. Opening book is lower than that total.
    cap = replace(capital(), cet1=Decimal(".18"), total=Decimal(".20"))
    _, retained = vc.bank_value(
        Decimal(90), cap, Decimal(".15"), Decimal(".10"), Decimal(".13"), Decimal(".04")
    )
    assert Decimal(90) + retained == Decimal(500) * Decimal("1.10") ** 5 * Decimal(".16")


@pytest.mark.parametrize(
    "common,total,expected_ratio,opening",
    [
        (".16", ".20", ".15", 80),
        (".16", ".16", ".16", 80),
    ],
)
def test_bank_binding_buffer(common, total, expected_ratio, opening):
    cap = replace(capital(), cet1=Decimal(common), total=Decimal(total))
    _, retained = vc.bank_value(
        Decimal(100), cap, Decimal(".15"), Decimal(".10"), Decimal(".13"), Decimal(".04")
    )
    assert Decimal(opening) + retained == Decimal(500) * Decimal("1.10") ** 5 * Decimal(
        expected_ratio
    )


@pytest.mark.parametrize(
    "change",
    [
        {"cet1": Decimal(".13")},
        {"total": Decimal(".14")},
        {"risk": Decimal(0)},
        {"minimum": Decimal(".19")},
    ],
)
def test_capital_floor(change):
    with pytest.raises(ValueError):
        vc.bank_value(
            Decimal(100),
            replace(capital(), **change),
            Decimal(".14"),
            Decimal(".08"),
            Decimal(".14"),
            Decimal(".04"),
        )


def test_unfunded_growth():
    with pytest.raises(ValueError, match="fresh equity"):
        vc.bank_value(
            Decimal(100), capital(), Decimal(".04"), Decimal(".50"), Decimal(".12"), Decimal(".04")
        )


def test_bank_uses_only_group_increment():
    d = dict(quarters=[45, 5], group_pat=[90, 50, 50], rwa=Decimal(5000), minimum_car=Decimal(12))
    q = dict(cet1=[Decimal(16)], car=[Decimal(18)])

    def base():
        return vc._bank(d, q, obs(), previous())[1][1].value

    with_group = base()
    d["group_pat"][0] = 80
    assert with_group - base() == 8
    d["quarters"][0] = 40
    with pytest.raises(ValueError):
        base()


@pytest.mark.parametrize("fault", ["digest", "as_of", "through", "units", "periods", "companies"])
def test_reject_modified_or_mixed_vintage(monkeypatch, tmp_path, fault):
    data = dict(
        as_of=vc.DATES[-1],
        through="2026-09-30",
        units="INR crore",
        periods=["FY26", "H1 FY26", "H1 FY27"],
        companies=dict.fromkeys(ISSUERS, {}),
    )
    data[fault] = {} if fault == "companies" else "changed"
    raw = json.dumps(data).encode()
    (tmp_path / vc.FILE).write_bytes(raw)
    if fault != "digest":
        monkeypatch.setattr(vc, "DIGEST", hashlib.sha256(raw).hexdigest())
    with pytest.raises(ValueError, match="Unreviewed|vintage"):
        vc.read_cases(tmp_path, SimpleNamespace(symbol=ISSUERS[0]))


def test_price_status_includes_equality():
    levels = (Decimal(85), Decimal(75), Decimal(65))
    assert "25%" in ui._status(Decimal(75), levels)
    assert "35%" in ui._status(Decimal(60), levels)
    assert "Above" in ui._status(Decimal("85.01"), levels)


def test_watchlist_filtered_and_private(monkeypatch):
    env = SimpleNamespace(app_env="development")
    monkeypatch.setattr(config, "get_settings", lambda: env)
    monkeypatch.setattr(ui, "read_review", lambda _: dict.fromkeys(ISSUERS, None))
    cases = tuple(
        vc._case(i, Decimal(80), Decimal(v), {"x": str(i)}) for i, v in enumerate([80, 100, 120])
    )
    result = vc.Comparison(
        "TCS.NS", Decimal(80), Decimal(90), "Sample", cases, "Details", "Caution", {}
    )
    monkeypatch.setattr(ui, "read_cases", lambda *args: result)
    page = AppTest.from_string(
        "from stock_platform.ui.components.valuation_cases import watch_prices\n"
        "watch_prices(['XYZ.NS','TCS.NS'])",
        default_timeout=30,
    ).run()
    html = page.get("html")[0].proto.body
    assert "TCS" in html and "XYZ" not in html and "INFY" not in html
    assert "₹75.00" in html and "₹90.00" not in html

    def broken(*args):
        raise ValueError("sensitive path")

    monkeypatch.setattr(ui, "read_cases", broken)
    page.run()
    assert page.info and not page.exception and not page.get("html")
    assert "sensitive" not in page.info[0].value
    env.app_env = "production"
    page.run()
    assert not page.expander and not page.exception
