"""Offline checks for the daily desk and private preview controls."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from streamlit.testing.v1 import AppTest

from stock_platform import config
from stock_platform.analytics.scanner.watchlist import add_symbols_to_watchlist
from stock_platform.db import create_all_tables, get_engine
from stock_platform.ops.market_today import MarketBreadth
from stock_platform.ui.components.close_summary import close_board


def test_partial_coverage_does_not_imply_current_prices():
    breadth = MarketBreadth(
        date(2026, 1, 6), 2, 1, 0, 1, None, expected=5, excluded=3, previous_date=date(2026, 1, 5)
    )
    coverage = SimpleNamespace(newest_trade_date=date(2026, 1, 8), distinct_symbols=8)
    html = close_board(breadth, coverage, 1, 0)
    assert "05 Jan 2026" in html and "06 Jan 2026" in html and "08 Jan 2026" in html
    assert "2 of 5 stocks compared" in html and "3 excluded" in html
    assert "1 up" in html and "1 flat" in html and "0 down" in html


def test_empty_dashboard_does_not_invent_movement():
    html = close_board(MarketBreadth(None, 0, 0, 0, 0, None), None, 0, 0)
    assert "No reviewed pair" in html and "No saved prices" in html
    assert "desk-band" not in html


@pytest.fixture
def desk(tmp_path, monkeypatch):
    settings = config.get_settings()
    monkeypatch.setattr(settings, "database_url", "sqlite:///" + (tmp_path / "desk.db").as_posix())
    monkeypatch.setattr(settings, "app_env", "development")
    monkeypatch.setattr(settings, "eod_provider", "csv:synthetic")
    monkeypatch.setattr(settings, "raw_dir", str(tmp_path))
    monkeypatch.setattr(settings, "eod_csv_rights_confirmed", True)
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    engine = get_engine()
    create_all_tables(engine)

    def page(name):
        app = AppTest.from_file(
            str(config.ROOT_DIR / "src" / "stock_platform" / "ui" / "pages" / (name + ".py")),
            default_timeout=25,
        ).run()
        assert not app.exception, [e.message for e in app.exception]
        return app

    yield page
    engine.dispose()


def test_watchlist_search_is_literal_and_does_not_write(desk):
    add_symbols_to_watchlist(["TCS.NS", "INFY.NS"], tags="review")
    app = desk("30_watchlist")
    app.text_input[0].set_value("tcs").run()
    assert not app.exception and app.dataframe[0].value.symbol.tolist() == ["TCS.NS"]
    assert next(b for b in app.button if b.label == "Save review edits").disabled
    app.text_input[0].set_value("[").run()
    assert not app.exception and any("No stocks match" in i.value for i in app.info)


def test_missing_source_blocks_refresh_and_save(desk):
    app = desk("80_data_health")
    buttons = {b.label: b.disabled for b in app.button}
    assert buttons["Preview five stocks"] and buttons["Save reviewed batch"]


@pytest.mark.parametrize(
    ("name", "action"),
    [
        ("20_top_opportunities", "Run universe scan"),
        ("25_strategy_scanner", "Scan saved EOD data"),
        ("40_backtests", "Run backtest"),
        ("80_data_health", "Check price availability"),
    ],
)
def test_hosted_demo_without_reviewed_sessions(desk, monkeypatch, name, action):
    monkeypatch.setattr(config.get_settings(), "app_env", "production")
    with patch("stock_platform.ui.components.common.is_hosted_demo_mode", return_value=True):
        app = desk(name)
    assert sum("no verified trading calendar" in i.value for i in app.info) == 1
    assert not app.error
    buttons = {b.label: b.disabled for b in app.button}
    if name == "80_data_health":
        assert not buttons[action] and "Run 5-symbol demo refresh" not in buttons
        assert not any(".ps1" in item.value for item in app.warning)
        dry_run = next(b for b in app.checkbox if b.label == "Dry run only")
        assert dry_run.disabled and dry_run.value
    else:
        assert buttons[action]
        if name != "40_backtests":
            assert len(app.slider) == 2 and app.number_input[0].label == "Batch size"


def test_save_requires_confirmation_and_id(desk, tmp_path):
    (tmp_path / "private_eod.csv").write_text("synthetic")
    with (
        patch(
            "stock_platform.analytics.session_bars.load_grid",
            return_value=SimpleNamespace(final=date(2026, 1, 6)),
        ),
        patch("stock_platform.jobs.refresh_eod_candles.refresh_eod_candles") as refresh,
    ):
        app = desk("80_data_health")
        save = next(b for b in app.button if b.label == "Save reviewed batch")
        assert not save.disabled
        save.click().run()
        assert not app.exception and any("confirm the review" in w.value for w in app.warning)
        refresh.assert_not_called()
