"""End-to-end, generated five-name close on file-backed SQLite."""

import sqlite3
import sys

import pandas as pd
import pytest
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from stock_platform.analytics.scanner import (
    compare_latest_universe_scans,
    save_universe_scan,
    scan_universe,
)
from stock_platform.analytics.session_bars import SessionGrid
from stock_platform.db.migrations import alembic_config
from stock_platform.db.models import DailyRefreshRun
from stock_platform.jobs.refresh_eod_candles import refresh_eod_candles
from stock_platform.ops.market_today import build_market_today_summary

NAMES = [f"{s}.NS" for s in "ABCDE"]
DATES = pd.bdate_range("2026-01-05", periods=60)
DAYS = tuple(DATES.date)
GRID = SessionGrid(
    DAYS, DAYS[-1], {s: {"kite": "raw"} for s in NAMES}, {s: {} for s in NAMES}, "kite"
)


class Router:
    provider_name = "kite"

    def get_ohlcv(self, symbol, start, end, **kwargs):
        close = [100.0] * 59 + [{"A": 102, "B": 99, "C": 100, "D": 104, "E": 98}[symbol[0]]]
        frame = pd.DataFrame(
            {
                "symbol": symbol,
                "source": "kite",
                "volume": 100000,
                **dict.fromkeys(("open", "high", "low", "close"), close),
            },
            index=DATES,
        )
        frame["adj_close"] = frame.close
        frame.attrs["source"] = "kite"
        return frame.loc[str(start) : str(end)]


def inventory(path):
    with sqlite3.connect(path) as db:
        assert db.execute("pragma integrity_check").fetchall() == [("ok",)]
        assert not db.execute("pragma foreign_key_check").fetchall()
        assert db.execute("select version_num from alembic_version").fetchone() == (
            ScriptDirectory.from_config(alembic_config()).get_current_head(),
        )
        return {
            table: db.execute(f'select count(*) from "{table}"').fetchone()[0]
            for (table,) in db.execute("select name from sqlite_master where type='table'")
        }


def test_private_close(tmp_path, monkeypatch):
    monkeypatch.setenv("ENABLE_NSE_MCP_VERIFY", "false")
    for mod in (
        "jobs.refresh_eod_candles",
        "analytics.scanner.universe_scanner",
        "ops.market_today",
    ):
        monkeypatch.setattr(f"stock_platform.{mod}.load_grid", lambda: GRID)
    monkeypatch.setattr(
        "stock_platform.analytics.scanner.universe_scanner.MarketDataProvider", Router
    )
    path = tmp_path / "close.db"
    url = "sqlite:///" + path.as_posix()
    engine = create_engine(url)
    opts = dict(
        engine=engine, market_data_provider=Router(), splits_fetcher=None, end_date=DAYS[-1]
    )

    def interrupt(done, *args):
        if done == 2:
            raise InterruptedError()

    refresh_eod_candles(NAMES, **opts, dry_run=True)
    assert not path.exists()
    with pytest.raises(InterruptedError):
        refresh_eod_candles(NAMES, **opts, progress_callback=interrupt)
    assert inventory(path)["price_daily"] == 120
    with Session(engine) as session:
        assert session.scalar(select(DailyRefreshRun.status)) == "started"
    retry = refresh_eod_candles(NAMES, **opts)
    assert retry.successful_symbols == 5
    counts = inventory(path)
    assert counts["price_daily"] == 300
    repeat = refresh_eod_candles(NAMES, **opts)
    assert repeat.composite_scores_saved == 5
    for table, n in inventory(path).items():
        assert n == counts[table] + int(table == "daily_refresh_runs")
    for batch in (NAMES[:2], NAMES[2:]):
        results = scan_universe(batch, lookback_days=365, max_workers=1, engine=engine)
        assert all(not r.error for r in results)
        save_universe_scan(universe_name="five", results=results, lookback_days=365, engine=engine)
    _, _, comparison = compare_latest_universe_scans("five", engine=engine)
    assert comparison.comparison_status.eq("withheld").all()
    engine.dispose()
    reopened = create_engine(url)
    summary = build_market_today_summary(engine=reopened, today=DAYS[-1])
    assert set(summary.top_attention.symbol) == set(NAMES)
    b = summary.breadth
    assert (b.expected, b.compared_symbols, b.advances, b.declines, b.unchanged) == (5, 5, 2, 2, 1)
    backup, restored = tmp_path / "backup.db", tmp_path / "restored.db"
    for src, dst in ((path, backup), (backup, restored)):
        with sqlite3.connect(src) as source, sqlite3.connect(dst) as dest:
            source.backup(dest)
    assert inventory(path) == inventory(backup) == inventory(restored)
    reopened.dispose()
    monkeypatch.delenv("ENABLE_NSE_MCP_VERIFY")
    assert build_market_today_summary(engine=reopened, today=DAYS[-1]).breadth == b
    reopened.dispose()
    assert not any("nse_mcp" in key for key in sys.modules)
