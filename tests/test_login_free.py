"""Synthetic NSE EQ pilot. No account, credentials, external traffic or real data."""

import csv
from datetime import date
from unittest.mock import Mock, patch

import pandas as pd
import pytest
from pydantic import SecretStr
from sqlalchemy.orm import Session

from stock_platform.analytics.nse_sessions import nse_eq_sessions
from stock_platform.analytics.session_bars import SessionGrid
from stock_platform.config import get_settings
from stock_platform.data.providers import market_data_provider as router
from stock_platform.data.providers import private_eod as private
from stock_platform.data.repositories.price_daily import fetch_price_daily, upsert_price_daily
from stock_platform.db import create_all_tables, get_engine
from stock_platform.jobs import refresh_eod_candles as job
from stock_platform.ops import nse_verification as nse

DAYS = nse_eq_sessions(date(2025, 4, 1), date(2025, 8, 1))[:65]
NAME = "TCS.NS"


@pytest.fixture
def pilot(monkeypatch, tmp_path):
    settings = get_settings()
    for key, val in dict(
        app_env="development",
        market_data_provider="kite",
        eod_provider="upstox",
        upstox_analytics_token=SecretStr(""),
        raw_dir=str(tmp_path),
        eod_csv_rights_confirmed=False,
    ).items():
        monkeypatch.setattr(settings, key, val)
    grid = SessionGrid(
        DAYS,
        DAYS[-1],
        {s: {"upstox": "raw", "csv:licensed": "raw", "kite": "raw"} for s in private.PILOT},
        {s: {} for s in private.PILOT},
        "upstox",
    )
    for module in (router, nse, job):
        monkeypatch.setattr(module, "load_grid", lambda: grid)
    engine = get_engine("sqlite:///:memory:")
    create_all_tables(engine)
    with (
        patch.object(router, "load_kite_access_token") as login,
        patch.object(router.YahooFinanceProvider, "get_ohlcv") as yahoo,
        patch.object(job, "default_splits_fetcher") as splits,
    ):
        yield settings, grid, engine
        login.assert_not_called()
        yahoo.assert_not_called()
        splits.assert_not_called()
    engine.dispose()


def candles():
    return [
        [f"{d}T00:00:00+05:30", 100 + i, 103 + i, 99 + i, 101 + i, 1000 + i, 0]
        for i, d in enumerate(DAYS)
    ]


def test_no_implicit_kite_or_external_fallback(pilot):
    settings, grid, engine = pilot
    assert settings.daily_setup and settings.daily_source == "upstox"
    with patch.object(private, "HTTPSConnection") as network:
        result = job.refresh_eod_candles("pilot_five", engine=engine, dry_run=True)
        assert result.failed_symbols == 5 and {r.error for r in result.outcomes} == {
            "UPSTOX_TOKEN_REQUIRED"
        }
        assert router.MarketDataProvider().get_ltp([NAME]).empty
        settings.eod_provider = "misspelled"
        with pytest.raises(private.EodError, match="INVALID_EOD_PROVIDER"):
            router.MarketDataProvider().get_ohlcv(NAME, DAYS[0], grid.final)
        network.assert_not_called()


def test_history_only_and_denied_redirect(pilot):
    settings, grid, _ = pilot
    settings.upstox_analytics_token = SecretStr("test-sensitive-value")
    assert "test-sensitive-value" not in repr(settings)
    with patch.object(private, "HTTPSConnection") as conn:
        client = conn.return_value
        client.getresponse.return_value.status = 302
        with pytest.raises(private.EodError, match="UPSTOX_UNAVAILABLE"):
            router.MarketDataProvider().get_ohlcv(NAME, DAYS[0], grid.final)
        conn.assert_called_once_with("api.upstox.com", timeout=20)
        client.request.assert_called_once_with(
            "GET",
            f"/v3/historical-candle/NSE_EQ%7CINE467B01029/days/1/{grid.final}/{DAYS[0]}",
            headers={"Accept": "application/json", "Authorization": "Bearer test-sensitive-value"},
        )
        client.close.assert_called_once()


@pytest.mark.parametrize(
    "bad", ["duplicate", "time", "short", "volume", "ohlc", "id", "bool", "nan", "timeout"]
)
def test_reject_bad_candle(pilot, bad):
    settings, grid, _ = pilot
    settings.upstox_analytics_token = SecretStr("test-sensitive-value")
    bars = candles()
    data = {"candles": bars}
    if bad == "duplicate":
        bars.append(bars[-1])
    if bad == "time":
        bars[0][0] = str(DAYS[0])
    if bad == "short":
        bars.pop()
    if bad == "volume":
        bars[0][5] = 1.2
    if bad == "ohlc":
        bars[0][2] = 90
    if bad == "id":
        data["instrument_key"] = "BSE_EQ|wrong"
    if bad == "bool":
        bars[0][5] = True
    if bad == "nan":
        bars[0][4] = float("nan")
    with patch.object(
        private, "_download", return_value={"status": "success", "data": data}
    ) as request:
        if bad == "timeout":
            request.side_effect = TimeoutError("test-sensitive-value")
        with pytest.raises(private.EodError) as error:
            router.MarketDataProvider().get_ohlcv(NAME, DAYS[0], grid.final)
        assert "test-sensitive-value" not in str(error.value)


def test_five_company_replay_and_verification(pilot):
    settings, _, engine = pilot
    settings.upstox_analytics_token = SecretStr("synthetic")
    reply = {"status": "success", "data": {"candles": candles()[::-1]}}
    with patch.object(private, "_download", return_value=reply):
        for attempt in range(2):
            preview = job.refresh_eod_candles("pilot_five", engine=engine, dry_run=True)
            assert preview.review_id, preview.outcomes[0].error
            run = job.refresh_eod_candles("pilot_five", engine=engine, review_id=preview.review_id)
            assert run.successful_symbols == 5 and run.failed_symbols == 0
            assert all(o.source == "upstox" and o.fetched_rows == 65 for o in run.outcomes)
            assert run.composite_scores_saved == (0 if attempt else 5)
            assert run.price_rows_upserted == (0 if attempt else 325)
    with Session(engine) as session:
        assert len(fetch_price_daily(session, NAME)) == 65
        with patch.object(nse, "_Reference") as client:
            client.return_value.query.side_effect = fake_nse
            rows = nse.verify_saved(session)
            assert len(rows) == 10 and all(item["status"] == "OHLCV match" for item in rows)
            assert client.return_value.query.call_count == 10
            assert not session.new and not session.dirty and not session.deleted


def fake_nse(tool, symbol, **kwargs):
    if tool == "get_corporate_actions":
        return {"from": kwargs["fromDate"], "to": kwargs["toDate"], "count": 0, "actions": []}
    return {
        "data": [
            dict(
                symbol=symbol[:-3],
                series="EQ",
                date=row[0][:10],
                **dict(zip(private.FIELDS, row[1:6], strict=True)),
            )
            for row in candles()[-2:]
        ]
    }


@pytest.mark.parametrize(
    "issue", ["holiday", "T0", "symbol", "duplicate", "disagree", "action", "error"]
)
def test_mcp_never_promotes_partial_or_conflicting_data(pilot, issue):
    _, grid, _ = pilot
    history = fake_nse("get_stock_history", NAME)
    rows = history["data"]
    actions = fake_nse(
        "get_corporate_actions", NAME, fromDate=str(DAYS[-2]), toDate=str(grid.final)
    )
    local = pd.DataFrame(rows).assign(observation_source="upstox", price_basis="raw")
    if issue == "holiday":
        rows.pop()
    if issue == "T0":
        rows[-1]["series"] = "T0"
    if issue == "symbol":
        rows[-1]["symbol"] = "INFY"
    if issue == "duplicate":
        rows.append(rows[-1])
    if issue == "disagree":
        rows[-1]["volume"] += 1
    if issue == "action":
        actions["actions"] = [{"purpose": "Split"}]
    if issue == "error":
        rows[-1]["volume"] = 0
    ref = Mock()
    ref.query.side_effect = [actions, history]
    results = nse._compare(ref, NAME, DAYS[-2:], local)
    assert results[-1]["status"] != "OHLCV match"


def test_csv_requires_rights_review_and_exact_identity(pilot, tmp_path):
    settings, grid, engine = pilot
    settings.eod_provider = "csv:licensed"

    def run():
        preview = job.refresh_eod_candles("pilot_five", engine=engine, dry_run=True)
        if preview.failed_symbols:
            return preview.outcomes[0]
        return job.refresh_eod_candles(
            "pilot_five", engine=engine, review_id=preview.review_id
        ).outcomes[0]

    assert run().error == "CSV_RIGHTS_REQUIRED"
    settings.eod_csv_rights_confirmed = True
    assert run().error == "CSV_REQUIRED"

    def write(isin, bars):
        with (tmp_path / "private_eod.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(private.HEADER)
            for name, code in private.PILOT.items():
                for bar in bars:
                    writer.writerow(
                        [
                            "licensed",
                            name,
                            isin if name == NAME else code,
                            "NSE",
                            "EQ",
                            bar[0][:10],
                            *bar[1:6],
                        ]
                    )

    write("INVALID", candles())
    assert run().error == "CSV_IDENTITY_MISMATCH"
    write(private.PILOT[NAME], candles()[1:])
    assert run().error == "INCOMPLETE_OR_UNEXPECTED_SESSIONS"
    write(private.PILOT[NAME], candles())
    del grid.basis[NAME]["csv:licensed"]
    assert run().error == "CHECK_SOURCE_BASIS_ACTIONS_AND_HISTORY"
    grid.basis[NAME]["csv:licensed"] = "raw"
    assert run().composite_score_saved
    with Session(engine) as session:
        saved = fetch_price_daily(session, NAME)
        assert saved.source.eq("csv:licensed").all()
        upsert_price_daily(session, NAME, saved.tail(1).assign(volume=42), source="kite")
        session.commit()
    revised = candles()
    revised[0][5] = 9999
    write(private.PILOT[NAME], revised)
    assert run().error == "CONFLICT_WITH_REVIEWED_HISTORY"
    with Session(engine) as session:
        assert fetch_price_daily(session, NAME, source="csv:licensed").volume.iloc[0] == 1000


def test_demo_never_uses_private_feed(pilot):
    settings, grid, engine = pilot
    settings.app_env = "production"
    assert settings.daily_source == "yfinance"
    with pytest.raises(private.EodError, match="PRIVATE_DATA_DISABLED"):
        private.daily_frame("upstox", NAME, DAYS[0], grid.final, "1d")
    with Session(engine) as session, pytest.raises(ValueError, match="Private verification"):
        nse.verify_saved(session)


def test_transport_rejects_wrong_request_or_symbol(pilot):
    import json

    def reply(data):
        response = Mock(status=200)
        response.getheader.return_value = None
        response.read.return_value = json.dumps(data).encode()
        return response

    with patch.object(nse, "HTTPSConnection") as conn:
        conn.return_value.getresponse.side_effect = [
            reply({"id": 1, "result": {"protocolVersion": "2025-06-18"}}),
            reply({}),
            reply({"id": 3, "result": {}}),
            reply({"id": 3, "result": {"content": [{"text": json.dumps({"symbol": "INFY"})}]}}),
        ]
        ref = nse._Reference()
        for _ in range(2):
            with pytest.raises(ValueError):
                ref.query("get_stock_history", NAME, months=1, endDate=str(DAYS[-1]))
        with pytest.raises(ValueError):
            ref.query("get_stock_history", "OTHER.NS")
        assert conn.call_count == 4
        for call in conn.return_value.request.call_args_list:
            assert call.args[:2] == ("POST", "/bhavcopy/cm/mcp")
            assert "Authorization" not in call.args[3]


def test_opt_in_kite_remains_strict(monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "eod_provider", "kite")
    monkeypatch.setattr(settings, "app_env", "development")
    monkeypatch.setattr(settings, "enable_kite_market_data", False)
    with patch.object(router.YahooFinanceProvider, "get_ohlcv") as yahoo:
        with pytest.raises(RuntimeError, match="KITE_SIGN_IN_OR_CONFIGURATION_REQUIRED"):
            router.MarketDataProvider().get_ohlcv(NAME, DAYS[0], DAYS[-1])
        yahoo.assert_not_called()
