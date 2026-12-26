"""Precision, exceptional sessions and corporate action regression cases."""

from datetime import date

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from stock_platform.analytics.nse_sessions import check_calendar, nse_eq_sessions
from stock_platform.analytics.session_bars import (
    SessionGrid,
    bar_signature,
    resolve_bars,
    score_source,
)
from stock_platform.data.repositories.corporate_actions import upsert_corporate_actions
from stock_platform.db.models import Base, CorporateAction

SYMBOL = "A.NS"
DAYS = (date(2025, 8, 25), date(2025, 8, 26))


def grid(bonus=False, reviewed=False):
    basis = {"kite": "raw", "yfinance": "split_adjusted"}
    if reviewed:
        basis["reviewed:yfinance"] = "split_adjusted"
    return SessionGrid(
        DAYS, DAYS[-1], {SYMBOL: basis}, {SYMBOL: {DAYS[-1]: 2} if bonus else {}}, "kite"
    )


def prices(source, first, volume=100):
    return pd.DataFrame(
        {
            **dict.fromkeys(("open", "high", "low", "close"), [first, 1400.0]),
            "source": source,
            "volume": [volume, 120],
        },
        index=pd.to_datetime(DAYS),
    )


@pytest.mark.parametrize("delta,shares", [(0, 0), (0.01, 0), (0, 1), (0.003, 0)])
def test_quoted_comparison(delta, shares):
    k = prices("kite", 1430.8)
    y = prices("yfinance", float(np.float32(1430.8)) + delta, 100 + shares)
    for rows in (pd.concat([k, y]), pd.concat([y, k])):
        result = resolve_bars(rows, SYMBOL, grid())
        if delta or shares:
            assert result.conflicts == (DAYS[0],)
        else:
            assert result.bars.close.iloc[0] == 1430.8
            assert bar_signature(resolve_bars(y, SYMBOL, grid()).bars) == bar_signature(
                resolve_bars(prices("yfinance", 1430.8), SYMBOL, grid()).bars
            )
    assert y.close.iloc[0] != 1430.8


def test_fractional_adjusted_price_keeps_half_paise():
    k = prices("kite", 2800.05)
    y = prices("yfinance", float(np.float32(1400.025)), 200)
    assert resolve_bars(pd.concat([k, y]), SYMBOL, grid(True)).bars.close.iloc[0] == 1400.025
    assert resolve_bars(
        pd.concat([k, prices("yfinance", 1400.03, 200)]), SYMBOL, grid(True)
    ).conflicts


def test_override_provenance_and_duplicate():
    raw = prices("yfinance", 1400)
    override = raw.copy()
    override.loc[override.index[0], "source"] = "reviewed:yfinance"
    assert resolve_bars(override, SYMBOL, grid()).reason
    g = grid(reviewed=True)
    accepted = resolve_bars(override, SYMBOL, g).bars
    assert score_source(accepted) == "reviewed:yfinance"
    assert accepted.observation_source.iloc[0] == "reviewed:yfinance"
    assert bar_signature(accepted) != bar_signature(resolve_bars(raw, SYMBOL, g).bars)
    assert resolve_bars(pd.concat([raw.head(1), override]), SYMBOL, g).conflicts
    assert resolve_bars(override.assign(series="T0"), SYMBOL, g).reason


def test_reviewed_sessions():
    days = nse_eq_sessions(date(2025, 4, 1), date(2026, 4, 30))
    assert len(days) == 267 and date(2025, 10, 21) in days
    assert date(2026, 11, 8) in nse_eq_sessions(date(2025, 11, 28), date(2026, 12, 24))
    check_calendar(days)
    with pytest.raises(ValueError):
        check_calendar(tuple(sorted((*days, date(2026, 1, 15)))))
    with pytest.raises(ValueError):
        check_calendar(tuple(d for d in days if d != date(2026, 2, 1)))


def test_bonus_is_not_duplicated_by_split_refresh():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        frame = pd.DataFrame([{"ex_date": DAYS[1], "value": 2}])
        upsert_corporate_actions(session, SYMBOL, frame, action_type="bonus", source="review")
        session.flush()
        result = upsert_corporate_actions(
            session, SYMBOL, frame, action_type="split", source="yfinance"
        )
        assert result.skipped == 1
        assert session.scalars(select(CorporateAction.action_type)).all() == ["bonus"]
