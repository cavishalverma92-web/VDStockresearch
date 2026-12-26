"""Repair boundaries for provider and historical updates."""

from datetime import date
from unittest.mock import patch

import pandas as pd
import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from stock_platform.analytics.session_bars import SessionGrid, resolve_bars
from stock_platform.data.providers.yahoo import YahooFinanceProvider
from stock_platform.data.repositories import fetch_price_daily, upsert_price_daily
from stock_platform.data.repositories.fundamentals import (
    upsert_fundamentals_annual,
    upsert_fundamentals_quarterly,
)
from stock_platform.db.models import StockUniverse
from stock_platform.db.session import create_all_tables, get_engine
from stock_platform.jobs.refresh_eod_candles import _without_reviewed_repeats


@pytest.fixture
def db():
    engine = get_engine("sqlite:///:memory:")
    create_all_tables(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


@pytest.mark.parametrize("annual_first", [True, False])
def test_foreign_keys_and_provider_parents(db, annual_first):
    assert db.scalar(text("PRAGMA foreign_keys")) == 1
    raw = pd.DataFrame([dict(fiscal_year=2025, fiscal_quarter=2, revenue=14)])
    writers = [upsert_fundamentals_annual, upsert_fundamentals_quarterly]
    for write in writers if annual_first else writers[::-1]:
        assert write(db, "example.ns", raw, source="provider").inserted == 1
    db.commit()
    row = db.scalars(select(StockUniverse)).one()
    assert row.symbol == "EXAMPLE.NS" and not row.active
    assert not db.execute(text("PRAGMA foreign_key_check")).all()
    with pytest.raises(IntegrityError):
        db.execute(text("DELETE FROM stock_universe WHERE symbol='EXAMPLE.NS'"))


def test_existing_parent_and_invalid_group(db):
    db.add(StockUniverse(symbol="X.NS", name="Original", active=True))
    raw = pd.DataFrame([dict(fiscal_year=2025, fiscal_quarter=5)])
    assert upsert_fundamentals_quarterly(db, "SKIP.NS", raw, source="provider").skipped == 1
    upsert_fundamentals_annual(db, "X.NS", raw, source="provider")
    db.commit()
    row = db.scalars(select(StockUniverse)).one()
    assert row.name == "Original" and row.active


def test_yahoo_inclusive_daily_end():
    with patch(
        "stock_platform.data.providers.yahoo.yf.download", return_value=pd.DataFrame()
    ) as get:
        YahooFinanceProvider().get_ohlcv("A.NS", date(2026, 12, 23), date(2026, 12, 24))
        assert get.call_args.kwargs["end"] == "2026-12-25"


@pytest.mark.parametrize(
    "price,volume,blocked",
    [(1430.800048828125, 100, False), (1430.81, 100, True), (1430.8, 101, True)],
)
def test_repeated_reviewed_close(db, price, volume, blocked):
    sym = "A.NS"
    day = date(2026, 12, 24)
    grid = SessionGrid(
        (day,),
        day,
        {sym: {"yfinance": "split_adjusted", "reviewed:yfinance": "split_adjusted"}},
        {sym: {}},
        "yfinance",
    )

    def frame(p, v):
        return pd.DataFrame(
            dict(open=1430, high=1431, low=1426, close=p, volume=v), index=pd.to_datetime([day])
        )

    upsert_price_daily(db, sym, frame(1430.8, 100), source="reviewed:yfinance")
    fresh = _without_reviewed_repeats(db, sym, frame(price, volume), grid)
    assert fresh.empty != blocked
    upsert_price_daily(db, sym, fresh, source="yfinance")
    selected = resolve_bars(fetch_price_daily(db, sym), sym, grid)
    assert bool(selected.conflicts) == blocked
    if not blocked:
        assert selected.bars.observation_source.tolist() == ["reviewed:yfinance"]
