"""Kite market-data readiness, no real credentials or networking."""

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd
import pytest

from stock_platform.auth import kite_token_store as store
from stock_platform.data.providers.kite_provider import KiteProvider
from stock_platform.data.providers.market_data_provider import MarketDataProvider
from stock_platform.jobs import verify_kite_close as verification


def test_session_boundary_and_stale_token(tmp_path):
    ist = timezone(timedelta(hours=5, minutes=30))
    morning = datetime(2026, 12, 28, 6, tzinfo=ist)
    assert store.kite_session_expiry(morning) == morning + timedelta(days=1)
    assert store.kite_session_expiry(morning - timedelta(seconds=1)) == morning
    p = store.save_kite_access_token("synthetic", data_dir=tmp_path)
    for stamp in ("2001-02-01T16:30:00+05:30", "bad", None, "2099-01-01T00:00:00Z"):
        p.write_text(json.dumps(dict(access_token="synthetic", saved_at=stamp)))
        assert store.load_kite_access_token(data_dir=tmp_path) is None


def test_interrupted_session_save(tmp_path):
    p = store.save_kite_access_token("first", data_dir=tmp_path)
    with (
        patch.object(store.os, "replace", side_effect=PermissionError),
        pytest.raises(PermissionError),
    ):
        store.save_kite_access_token("second", data_dir=tmp_path)
    assert store.load_kite_access_token(data_dir=tmp_path) == "first"
    assert list(p.parent.iterdir()) == [p]


@pytest.mark.parametrize("kind", ["wrong segment", "duplicate", "future"])
def test_unverified_instrument(kind):
    k = KiteProvider("sample", "fake", "example")
    row = dict(
        tradingsymbol="TCS", exchange="NSE", instrument_type="EQ", segment="NSE", instrument_token=1
    )
    if kind == "future":
        row["instrument_type"] = "FUT"
    if kind == "wrong segment":
        row["segment"] = "NFO"
    with patch.object(
        k, "get_instruments", return_value=pd.DataFrame([row] * (2 if kind == "duplicate" else 1))
    ):
        assert k.find_instrument_token("TCS.NS") is None


@pytest.mark.parametrize("valid", [False, True])
def test_login_requires_history_and_quotes(monkeypatch, valid):
    from streamlit.testing.v1 import AppTest

    from stock_platform.config import get_settings

    settings = get_settings()
    monkeypatch.setattr(settings, "kite_api_key", "placeholder")
    monkeypatch.setattr(settings, "kite_api_secret", "placeholder")
    monkeypatch.setattr(
        KiteProvider, "get_login_url", lambda self: "https://kite.zerodha.com/connect/login"
    )
    monkeypatch.setattr(
        KiteProvider, "generate_session", lambda self, t: self.set_access_token("generated")
    )
    monkeypatch.setattr(KiteProvider, "connection_test", lambda self: {"ok": True})
    monkeypatch.setattr(
        KiteProvider,
        "get_historical_candles",
        lambda *a, **kw: pd.DataFrame({"close": [101] if valid else []}),
    )
    with patch("stock_platform.ui.components.common.save_kite_access_token_locally") as save:
        screen = AppTest.from_file(
            str(Path("src/stock_platform/ui/pages/90_settings.py")), default_timeout=35
        ).run()
        assert not screen.exception
        screen.text_input[0].input("synthetic")
        next(b for b in screen.button if b.label == "Verify and save Kite session").click().run()
        assert not screen.exception
        if valid:
            save.assert_called_once_with("generated")
        else:
            save.assert_not_called()


PAIR = (date(2026, 12, 24), date(2026, 12, 28))


def fake_frame(symbol, source="kite", days=PAIR):
    idx = pd.to_datetime(days)
    frame = pd.DataFrame(
        dict(
            symbol=symbol,
            source=source,
            exchange="NSE",
            open=100.0,
            high=103.0,
            low=99.0,
            close=102.0,
            adj_close=102.0,
            volume=100,
        ),
        index=idx,
    )
    frame.attrs["source"] = source
    return frame


def test_cutoff_holiday_and_missed_day():
    when = datetime(2026, 12, 28, 18, 30, tzinfo=verification.IST)
    assert verification._check_session(PAIR[1], when) == PAIR
    with pytest.raises(ValueError):
        verification._check_session(PAIR[1], when.replace(hour=15))
    with pytest.raises(ValueError):
        verification._check_session(PAIR[1], when.replace(day=29))
    with pytest.raises(ValueError):
        verification._check_session(date(2026, 12, 25), when.replace(day=25))


@pytest.mark.parametrize(
    "broken", ["empty", "stale", "wrong", "volume", "high", "duplicate", "nonfinite", "future"]
)
def test_bad_kite_never_passes_strict_or_becomes_a_false_kite_close(broken):
    sym = "TCS.NS"
    frame = fake_frame(sym)
    if broken == "empty":
        frame = frame.head(0)
    if broken == "stale":
        frame = frame.head(1)
    if broken == "wrong":
        frame["series"] = "T0"
    if broken == "volume":
        frame["volume"] = 0
    if broken == "high":
        frame["high"] = 100
    if broken == "nonfinite":
        frame["low"] = float("nan")
    if broken == "duplicate":
        frame.index = [frame.index[-1]] * 2
    if broken == "future":
        frame.index += pd.Timedelta(days=1)
    kite = Mock()
    kite.get_historical_candles.return_value = frame
    backup = Mock()
    backup.get_ohlcv.return_value = fake_frame(sym, "yfinance")
    router = MarketDataProvider("kite", kite, backup, True)
    with pytest.raises(RuntimeError):
        router.get_ohlcv(sym, *PAIR, required_session=PAIR[-1], require_kite=True)
    backup.get_ohlcv.assert_not_called()
    result = router.get_ohlcv(sym, *PAIR, required_session=PAIR[-1])
    assert result.attrs["source"] == "yfinance" and result.attrs["fallback_reason"]
    backup.get_ohlcv.return_value = fake_frame(sym, "yfinance").head(1)
    with pytest.raises(RuntimeError, match="MISSING_CONFIRMED_CLOSE"):
        router.get_ohlcv(sym, *PAIR, required_session=PAIR[-1])
    assert router.last_source == ""


@pytest.mark.parametrize("today", [28, 29])
def test_synthetic_two_session_comparison(today, monkeypatch):
    monkeypatch.setattr(verification, "sleep", lambda _: None)
    day = datetime(2026, 12, today, 18, 30, tzinfo=verification.IST)
    days = verification._check_session(day.date(), day)
    kite = Mock()
    kite.get_historical_candles.side_effect = lambda **kw: fake_frame(kw["symbol"], days=days)
    router = MarketDataProvider("kite", kite, Mock(), True)
    rows = {sym: {str(d): [100, 103, 99, 102, 100] for d in days} for sym in verification.SYMBOLS}
    reference = dict(source="EquityPandit", published=True, series="NSE EQ", rows=rows)
    results = verification.check_pair(router, days, reference)
    assert len(results) == 5 and all(row.get("close") == 102 for row in results.values())
    rows["TCS.NS"][str(days[1])][4] += 1
    rows["INFY.NS"][str(days[1])][3] -= 0.01
    mismatches = verification.check_pair(router, days, reference)
    assert mismatches["TCS.NS"] == {"mismatch": [str(days[1]) + " volume"]}
    assert mismatches["INFY.NS"] == {"mismatch": [str(days[1]) + " close"]}
    del rows["RELIANCE.NS"]
    with pytest.raises(ValueError):
        verification.check_pair(router, days, reference)


def test_fallback_run_is_labelled(monkeypatch):
    from sqlalchemy.orm import Session

    from stock_platform.db import get_engine
    from stock_platform.db.models import DailyRefreshRun
    from stock_platform.jobs.refresh_eod_candles import refresh_eod_candles
    from stock_platform.ops.market_today import _provider_health
    from tests.test_close_review import DAYS, GRID, NAMES, Router

    for source_map in GRID.basis.values():
        monkeypatch.setitem(source_map, "yfinance", "raw")
    provider = Router()
    f = provider.get_ohlcv(NAMES[0], DAYS[0], DAYS[-1]).assign(source="yfinance")
    f.attrs.update(source="yfinance", fallback_reason="mock failure")
    provider.get_ohlcv = lambda *args, **kwargs: f.copy()
    engine = get_engine("sqlite:///:memory:")
    with patch("stock_platform.jobs.refresh_eod_candles.load_grid", return_value=GRID):
        summary = refresh_eod_candles(
            [NAMES[0]],
            market_data_provider=provider,
            engine=engine,
            end_date=DAYS[-1],
            splits_fetcher=None,
        )
    with Session(engine) as session:
        run = session.query(DailyRefreshRun).one()
        assert run.status == "completed_with_fallback" and run.source == "yfinance"
        assert summary.successful_symbols == 1
        from types import SimpleNamespace

        assert (
            _provider_health(
                SimpleNamespace(status=run.status, run_id=run.id, source=run.source)
            ).color
            == "amber"
        )
