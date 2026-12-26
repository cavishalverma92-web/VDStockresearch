"""Replay and UI tests use only synthetic public-stock fixtures."""

import json
from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from stock_platform.analytics.research import Review, Snapshot, review_score
from stock_platform.analytics.session_bars import SessionGrid, resolve_bars, score_evidence
from stock_platform.analytics.signals import scan_technical_signals
from stock_platform.analytics.technicals import add_technical_indicators
from stock_platform.analytics.thesis import TESTS, risk_flags, signal_changes, trend_test
from stock_platform.data.providers.private_eod import PILOT
from stock_platform.data.repositories.composite_scores import upsert_composite_score
from stock_platform.data.repositories.price_daily import fetch_price_daily, upsert_price_daily
from stock_platform.db.models import Base, CompositeScoreSnapshot, PriceDaily
from stock_platform.scoring.composite import score_stock, technical_components
from stock_platform.ui.components.research_brief import score_rows

SYMBOL = "TCS.NS"


def seed(session, grid):
    days = pd.DatetimeIndex(grid.sessions)
    close = pd.Series([100 + i * 0.1 for i in range(len(days))], index=days)
    volume = [1000] * len(close)
    volume[-1] = 2500
    bars = pd.DataFrame(
        dict(open=close, high=close + 1, low=close - 1, close=close, volume=volume), index=days
    )
    if grid.final in grid.actions[SYMBOL]:
        bars.iloc[-1, :4] /= 2
    upsert_price_daily(session, SYMBOL, bars, source="kite")
    session.flush()
    for d in grid.sessions[-2:]:
        frame = fetch_price_daily(session, SYMBOL, end=d)
        selected = resolve_bars(frame, SYMBOL, grid, end=d)
        assert not selected.reason, selected.reason
        enriched = add_technical_indicators(selected.bars)
        signals = scan_technical_signals(enriched)
        composite = score_stock(
            symbol=SYMBOL, fundamentals=None, technicals=enriched.iloc[-1], signals=signals
        )
        upsert_composite_score(
            session,
            symbol=SYMBOL,
            as_of_date=d,
            composite=composite,
            signals=signals,
            source="kite",
            evidence=score_evidence(enriched),
        )
    session.commit()


@pytest.fixture
def saved(request):
    n, split = getattr(request, "param", (210, False))
    sessions = tuple(pd.bdate_range("2025-04-01", periods=n).date)
    grid = SessionGrid(
        sessions,
        sessions[-1],
        {SYMBOL: {"kite": "raw"}},
        {SYMBOL: ({sessions[-1]: 2} if split else {})},
        "kite",
    )
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        seed(session, grid)
        yield session, grid
    engine.dispose()


@pytest.mark.parametrize(
    "saved", [(210, False), (200, False), (60, False), (210, True)], indirect=True
)
def test_replay_ties_out_and_handles_coverage_and_actions(saved):
    session, grid = saved
    review = review_score(session, SYMBOL, grid)
    assert review.prior and review.current and not review.reason
    assert abs(sum(d.points for d in review.drivers()) - review.change) <= 0.100001
    assert review.current.weight == pytest.approx(0.3)
    assert any(d.name == "Coverage" for d in review.drivers()) == (len(grid.sessions) == 200)
    if grid.actions[SYMBOL]:
        assert review.prior.close > 2 * review.current.close - 1
    if len(grid.sessions) == 60:
        assert trend_test(review.current)[0] == "Insufficient history"
    assert not session.new and not session.dirty


@pytest.mark.parametrize(
    "issue",
    [
        "prior",
        "legacy",
        "changed rules",
        "multiple",
        "source",
        "signal",
        "score",
        "component",
        "price",
        "action",
        "malformed",
        "missing",
    ],
)
def test_no_invented_changes(saved, issue):
    session, grid = saved
    old, new = session.scalars(
        select(CompositeScoreSnapshot).order_by(CompositeScoreSnapshot.as_of_date)
    ).all()
    if issue == "prior":
        session.delete(old)
    if issue == "legacy":
        new.reasons_json = "[]"
    if issue == "malformed":
        new.reasons_json = "Technical v3 inputs broken"
    if issue == "changed rules":
        old.reasons_json = json.dumps(["Technical v3 inputs different"])
    if issue == "source":
        old.source = "yfinance"
    if issue == "signal":
        new.active_signals_json = '["Different"]'
    if issue == "score":
        new.score += 0.1
    if issue == "component":
        new.flows_score += 1
    if issue == "price":
        session.scalar(select(PriceDaily)).volume += 1
    if issue == "action":
        grid.actions[SYMBOL][grid.final] = None
    if issue == "missing":
        grid = None
    if issue == "multiple":
        session.add(
            CompositeScoreSnapshot(
                symbol=SYMBOL,
                as_of_date=new.as_of_date,
                source="yfinance",
                score=new.score,
                reasons_json=new.reasons_json,
            )
        )
    session.commit()
    review = review_score(session, SYMBOL, grid)
    assert review.change is None and review.reason and not review.drivers()
    assert bool(review.current) == (issue in {"prior", "source", "changed rules"})
    visible = score_rows(pd.DataFrame({"symbol": [SYMBOL]}), {SYMBOL: review})
    assert visible.iloc[0]["Change (pts)"] == "—"


def test_counterweights_and_same_count_replacements():
    prior = Snapshot(
        date(2026, 1, 5),
        "kite",
        50,
        50,
        0.3,
        {"Signals": 52, "Momentum": 65, "Trend": 65, "Volume": 50},
        ("A",),
        False,
        101,
        102,
        100,
        66,
        1.25,
        201,
    )
    current = replace(
        prior,
        day=date(2026, 1, 6),
        parts={**prior.parts, "Momentum": 85, "Volume": 30},
        signals=("B",),
        rsi=65,
        volume=0.95,
    )
    result = Review(current, prior)
    assert result.change == 0
    assert [d.points for d in result.drivers()] == pytest.approx([1.5, -1.5, 0, 0])
    assert "no points" in signal_changes(result)[-1]
    assert "already failed" in trend_test(replace(current, close=100))[0]
    assert "future close" in trend_test(current)[1]
    assert risk_flags(replace(current, bearish=True))[0][0] == "Bearish crossover"


def test_components_match_actual_model_and_ignore_bearish_count():
    signals = [SimpleNamespace(active=True, strength="bearish", name="Cross")]
    row = {"close": 100, "ema_200": 100, "ema_50": 96, "rsi_14": 65, "relative_volume": 3}
    assert technical_components(row, signals, [], [], []) == {
        "Signals": 40,
        "Momentum": 85,
        "Trend": 35,
        "Volume": 100,
    }
    assert (
        score_stock(symbol=SYMBOL, fundamentals=None, technicals=row, signals=signals).score == 54.5
    )
    assert set(TESTS) == set(PILOT)


def test_flat_day_and_rsi_range_crossing(saved):
    from stock_platform.analytics.thesis import explain_driver

    session, grid = saved
    snapshot = review_score(session, SYMBOL, grid).current
    base = replace(snapshot, rsi=80.5, parts={**snapshot.parts, "Momentum": 35.0})
    new = replace(base, rsi=79.96, parts={**base.parts, "Momentum": 50.0})
    driver = Review(new, base).drivers()[0]
    assert driver.name == "Momentum" and driver.points == pytest.approx(1.125)
    assert "50/100" in explain_driver(driver) and "35/100" in explain_driver(driver)
    flat = replace(base, parts={**base.parts, "Volume": base.parts["Volume"] - 0.001})
    frame = score_rows(pd.DataFrame({"symbol": [SYMBOL]}), {SYMBOL: Review(flat, base)})
    assert frame.iloc[0]["Main driver"] == "Flat" and frame.iloc[0]["Change (pts)"] == "0.0"


def test_brief_points_reconcile_and_disclose_limits(saved, monkeypatch):
    from streamlit.testing.v1 import AppTest

    from stock_platform.ui.components import research_brief as ui

    session, grid = saved
    review = review_score(session, SYMBOL, grid)
    monkeypatch.setattr(ui, "load_grid", lambda: grid)
    monkeypatch.setattr(ui, "load_reviews", lambda names, g: {SYMBOL: review})
    monkeypatch.setattr(ui, "_saved_notes", lambda symbol: None)
    app = AppTest.from_string(
        "from stock_platform.ui.components.research_brief import render_brief\nrender_brief('TCS.NS')"
    ).run()
    assert not app.exception
    frame = app.dataframe[0].value
    assert frame.iloc[-2]["Measure"] == "Rounding"
    assert frame.iloc[:-1].Points.astype(float).sum() == pytest.approx(review.change)
    assert any("70%" in c.value for c in app.caption)
    assert any("unverified" in c.value for c in app.caption)
    assert any("operating margin" in m.value for m in app.markdown)


def test_notes_are_not_shown_in_demo(monkeypatch):
    from stock_platform.ui.components import research_brief as ui

    monkeypatch.setattr(ui, "get_settings", lambda: SimpleNamespace(app_env="production"))
    monkeypatch.setattr(ui, "get_engine", lambda: pytest.fail("No personal watchlist access"))
    assert ui._saved_notes(SYMBOL) is None


def test_repeated_ticker_switches_keep_the_selected_stock():
    from streamlit.testing.v1 import AppTest

    app = AppTest.from_string(
        "from stock_platform.ui.components.stock_context import render_stock_inputs\nrender_stock_inputs()",
        default_timeout=25,
    )
    app.session_state["research_symbol"] = "RELIANCE.NS"
    app.run()
    for name in ["TCS.NS", "HDFCBANK.NS", "ICICIBANK.NS"]:
        app.selectbox(key="stock_research_ticker").select(name).run()
        assert not app.exception
        assert app.session_state["research_symbol"] == name
        assert app.selectbox(key="stock_research_ticker").value == name
