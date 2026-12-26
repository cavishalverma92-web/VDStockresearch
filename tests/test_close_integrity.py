"""Regression checks for revised inputs across a saved close and subsequent reads."""

from dataclasses import replace
from unittest.mock import patch

import pandas as pd
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from stock_platform.analytics.fundamentals.importer import import_manual_fundamentals
from stock_platform.analytics.scanner import (
    compare_latest_universe_scans,
    save_universe_scan,
    scan_universe,
)
from stock_platform.analytics.scanner.daily_brief import build_daily_research_brief
from stock_platform.analytics.session_bars import resolve_bars
from stock_platform.analytics.signals import scan_technical_signals
from stock_platform.analytics.signals.audit import fetch_signal_event_export, save_signal_audit
from stock_platform.data.repositories import fetch_fundamentals_quarterly, fetch_price_daily
from stock_platform.db.models import Base, CorporateAction, StockUniverse
from stock_platform.jobs.refresh_eod_candles import refresh_eod_candles
from stock_platform.ops.market_today import _market_breadth, _score_movers, _top_attention
from tests.test_close_review import DAYS, GRID, NAMES, Router


@pytest.fixture
def engine():
    db = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(db)
    yield db
    db.dispose()


def test_corrected_prices_and_recovery(engine, monkeypatch):
    first = replace(GRID, sessions=DAYS[:-1], final=DAYS[-2])
    symbol = NAMES[0]
    raw = Router().get_ohlcv(symbol, DAYS[0], DAYS[-1])
    provider = Router()
    monkeypatch.setattr(provider, "get_ohlcv", lambda *a, **kw: raw.copy())

    def update(grid):
        with patch("stock_platform.jobs.refresh_eod_candles.load_grid", return_value=grid):
            return refresh_eod_candles(
                [symbol],
                engine=engine,
                market_data_provider=provider,
                splits_fetcher=None,
                end_date=DAYS[-1],
            )

    def visible(expected, movers):
        with Session(engine) as session:
            breadth, sources = _market_breadth(session, GRID)
            assert (
                len(_top_attention(session, limit=5, breadth=breadth, sources=sources)) == expected
            )
            assert len(_score_movers(session, limit=5, breadth=breadth, sources=sources)) == movers
            return breadth

    assert update(first).composite_scores_saved == 1
    assert visible(0, 0).compared_symbols == 0
    assert update(GRID).composite_scores_saved == 1
    assert visible(1, 1).advances == 1
    raw.loc[raw.index[-1], ["open", "high", "low", "close", "adj_close"]] = 92.0
    raw.loc[raw.index[-3], "volume"] = 0
    assert update(GRID).skipped_symbols == 1
    assert visible(0, 0).declines == 1
    raw.loc[raw.index[-3], "volume"] = 100000
    assert update(GRID).composite_scores_saved == 1
    assert visible(1, 1).declines == 1


def test_overlap_must_match_for_all_five(engine, monkeypatch):
    monkeypatch.setattr(
        "stock_platform.analytics.scanner.universe_scanner.MarketDataProvider", Router
    )
    for days in (DAYS[:-1], DAYS, DAYS):
        current = replace(GRID, sessions=days, final=days[-1])
        with patch(
            "stock_platform.analytics.scanner.universe_scanner.load_grid", return_value=current
        ):
            rows = scan_universe(NAMES, end_date=days[-1], engine=engine)
        assert all(not row.error for row in rows)
        run = save_universe_scan(
            universe_name="five", results=rows, lookback_days=365, engine=engine
        )
        brief = build_daily_research_brief("five", engine=engine)
        assert brief.comparable == (run == 2)
        if run == 2:
            comparison = compare_latest_universe_scans("five", engine=engine)[2]
            assert comparison.score_change.notna().sum() == 5
            print(
                comparison[
                    ["symbol", "session_date", "price_source", "score_change", "new_active_signals"]
                ].to_string(index=False)
            )


def test_saved_actions_block_direct_and_historical_paths(engine, monkeypatch):
    symbol = NAMES[0]
    monkeypatch.setattr(
        "stock_platform.analytics.scanner.universe_scanner.MarketDataProvider", Router
    )
    monkeypatch.setattr("stock_platform.analytics.scanner.universe_scanner.load_grid", lambda: GRID)
    with Session(engine) as session:
        session.add(
            StockUniverse(symbol=symbol, name="Alpha", delisting_date=DAYS[10], active=False)
        )
        session.add(
            CorporateAction(symbol=symbol, action_type="bonus", value=None, ex_date=DAYS[5])
        )
        session.commit()
    result = scan_universe([symbol], end_date=DAYS[-1], engine=engine)[0]
    assert result.error and "Unresolved" in result.error
    with patch("stock_platform.jobs.refresh_eod_candles.load_grid", return_value=GRID):
        assert (
            refresh_eod_candles(
                [symbol],
                engine=engine,
                market_data_provider=Router(),
                splits_fetcher=None,
                end_date=DAYS[-1],
            ).skipped_symbols
            == 1
        )
    with Session(engine) as session:
        saved = fetch_price_daily(session, symbol)
        assert resolve_bars(saved, symbol, GRID, end=DAYS[4]).bars.shape[0] == 5
        assert resolve_bars(saved, symbol, GRID, end=DAYS[5]).reason.startswith("Unresolved")
        assert resolve_bars(saved, symbol, GRID, start=DAYS[11]).reason.startswith("Unresolved")


def test_signal_capture_preserves_first_observation(engine):
    symbol = NAMES[0]
    raw = Router().get_ohlcv(symbol, DAYS[0], DAYS[-1])
    signals = scan_technical_signals(raw)
    options = dict(engine=engine, source="kite", count_repeat=False)
    assert save_signal_audit(symbol, raw, signals, **options) == len(signals)
    before = fetch_signal_event_export(engine=engine, active_only=False)
    assert save_signal_audit(symbol, raw, signals, **options) == 0
    revised = [*signals[:-1], replace(signals[-1], detail="changed input")]
    with pytest.raises(ValueError, match="first saved"):
        save_signal_audit(symbol, raw, revised, **options)
    pd.testing.assert_frame_equal(
        before, fetch_signal_event_export(engine=engine, active_only=False)
    )


@pytest.mark.parametrize("extension", ["csv", "xlsx"])
def test_quarterly_urls_and_bad_group_survive_round_trip(engine, tmp_path, extension):
    data = pd.DataFrame(
        dict(
            symbol=["A", "A"],
            fiscal_year=[2025, 2025],
            fiscal_quarter=[1, 2],
            revenue=[12, 23],
            source_url=["first", "second"],
        )
    )
    path = tmp_path / f"quarters.{extension}"

    def load(df):
        if extension == "csv":
            df.to_csv(path, index=False)
            payload = pd.read_csv(path, keep_default_na=False)
        else:
            df.to_excel(path, index=False, engine="openpyxl")
            payload = pd.read_excel(path, keep_default_na=False, engine="openpyxl")
        return import_manual_fundamentals(
            payload,
            statement_type="quarterly",
            source="fixture",
            values_in_crores=False,
            allow_partial=True,
            dry_run=False,
            engine=engine,
        )

    assert load(data).inserted == 2
    result = load(pd.concat([data.assign(revenue=["bad", 999]), data.assign(symbol="B")]))
    assert (result.inserted, result.updated, result.skipped) == (2, 0, 2)
    with Session(engine) as session:
        saved = fetch_fundamentals_quarterly(session, "A.NS").sort_values("fiscal_quarter")
        assert saved.revenue.tolist() == [12, 23]
        assert saved.source_url.tolist() == ["first", "second"]
