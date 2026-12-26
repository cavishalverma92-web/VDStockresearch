"""End-of-day OHLCV refresh job.

For each symbol in a universe, this job:

1. Use the reviewed calendar for private providers. Re-read the whole pilot
   window to detect gaps and revisions, including changes after a split.
2. Legacy providers use the incremental overlap.
3. Fetch and validate OHLCV without automatic private-source substitution.
4. Validates the frame.
5. Upserts ``price_daily``.
6. Verifies saved bars against the confirmed session grid before computing
   indicators or saving a technical-only legacy audit score.
7. Records start/finish in ``daily_refresh_runs`` for audit.

The job never raises on a single bad symbol — failures are isolated, logged,
and reported in the summary. Trading and portfolio paths are not touched.

CLI:
    python -m stock_platform.jobs.refresh_eod_candles --universe pilot_five
    python -m stock_platform.jobs.refresh_eod_candles --universe pilot_five --dry-run
    python -m stock_platform.jobs.refresh_eod_candles --universe pilot_five --max-symbols 5
"""

from __future__ import annotations

import argparse
import contextlib
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import date, timedelta

import pandas as pd
from sqlalchemy import Engine
from sqlalchemy.orm import Session

from stock_platform.analytics.scanner.universe_scanner import load_universe
from stock_platform.analytics.session_bars import (
    load_grid,
    resolve_bars,
    score_evidence,
    score_source,
)
from stock_platform.analytics.signals import scan_technical_signals
from stock_platform.analytics.technicals import add_technical_indicators
from stock_platform.config import private_source
from stock_platform.data.providers.corporate_actions import get_splits as default_splits_fetcher
from stock_platform.data.providers.market_data_provider import MarketDataProvider
from stock_platform.data.providers.private_eod import PILOT, EodError
from stock_platform.data.repositories import (
    complete_refresh_run,
    fetch_price_daily,
    latest_trade_date,
    start_refresh_run,
    upsert_composite_score,
    upsert_corporate_actions,
    upsert_price_daily,
    upsert_technical_snapshots,
)
from stock_platform.data.validators import validate_ohlcv
from stock_platform.db import create_all_tables, get_engine, get_session
from stock_platform.jobs import controlled_eod as control
from stock_platform.scoring import score_stock
from stock_platform.utils.logging import get_logger

log = get_logger(__name__)


# ---------------------------------------------------------------------------
# Result types
# ---------------------------------------------------------------------------


_MIN_BARS_FOR_COMPOSITE_SCORE = 30


@dataclass(frozen=True)
class SymbolRefreshOutcome:
    """One symbol's result inside :func:`refresh_eod_candles`."""

    symbol: str
    source: str | None
    provider_fallback_reason: str
    start_date: date | None
    end_date: date | None
    fetched_rows: int
    price_rows_inserted: int
    price_rows_updated: int
    technical_rows_inserted: int
    technical_rows_updated: int
    splits_upserted: int
    composite_score_saved: bool
    composite_score: float | None
    duration_seconds: float
    error: str | None = None
    skipped_reason: str | None = None


@dataclass(frozen=True)
class RefreshSummary:
    """Top-level result of :func:`refresh_eod_candles`."""

    run_id: int | None
    universe_name: str
    requested_symbols: int
    successful_symbols: int
    failed_symbols: int
    skipped_symbols: int
    price_rows_upserted: int
    technical_rows_upserted: int
    composite_scores_saved: int
    duration_seconds: float
    dry_run: bool
    outcomes: list[SymbolRefreshOutcome] = field(default_factory=list)
    review_id: str | None = None


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


_USE_DEFAULT_SPLITS_FETCHER = object()


def refresh_eod_candles(
    universe: str | list[str],
    *,
    market_data_provider: MarketDataProvider | None = None,
    end_date: date | None = None,
    initial_history_days: int = 365 * 5,
    incremental_overlap_days: int = 5,
    max_symbols: int | None = None,
    engine: Engine | None = None,
    progress_callback: Callable[[int, int, str, SymbolRefreshOutcome], None] | None = None,
    dry_run: bool = False,
    review_id: str | None = None,
    note: str | None = None,
    splits_fetcher: Callable[[str], pd.DataFrame] | None = _USE_DEFAULT_SPLITS_FETCHER,  # type: ignore[assignment]
) -> RefreshSummary:
    """Refresh persisted OHLCV + indicators for a universe.

    Args:
        universe: name from ``config/universes.yaml`` or an explicit symbol list.
        market_data_provider: injected for testing; defaults to a fresh
            ``MarketDataProvider`` configured via EOD_PROVIDER.
        end_date: window end; defaults to today.
        initial_history_days: backfill window for symbols with no persisted history.
        incremental_overlap_days: how many trailing days to re-fetch on top of the
            persisted history so corrected bars (e.g. late delivery numbers) flow
            through.
        max_symbols: cap symbols processed per run; useful for smoke tests.
        engine: SQLAlchemy engine override; defaults to settings-derived engine.
        progress_callback: ``fn(done, total, symbol, outcome)`` for UI / CLI bars.
        dry_run: when ``True`` the provider is still called for an estimate. Indicators are not
            computed, but no writes hit the database. Useful for "what would this
            run touch?" diagnostics.
        note: free-text annotation persisted in ``daily_refresh_runs.note``.
        splits_fetcher: callable ``symbol -> DataFrame[ex_date, ratio]`` used to
            sync stock splits before computing indicators. Private refreshes use only reviewed
            action evidence. Legacy adapters can use yfinance.

    Returns:
        A ``RefreshSummary`` with per-symbol outcomes; never raises on a single
        bad symbol.
    """
    started_perf = time.perf_counter()
    universe_name = universe if isinstance(universe, str) else "custom"
    symbols = (
        list(PILOT)
        if universe_name == "pilot_five"
        else (load_universe(universe) if isinstance(universe, str) else [str(s) for s in universe])
    )
    if max_symbols is not None and max_symbols > 0:
        symbols = symbols[: int(max_symbols)]

    active_engine = engine or get_engine()
    provider = market_data_provider or MarketDataProvider()
    grid = load_grid()
    end = end_date or date.today()
    if private_source(provider.provider_name):
        summary = _private_batch(
            active_engine,
            provider,
            grid,
            symbols,
            end_date or (grid.final if grid else end),
            dry_run,
            review_id,
            note,
        )
        if progress_callback:
            for i, row in enumerate(summary.outcomes, 1):
                progress_callback(i, len(symbols), row.symbol, row)
        return summary
    if review_id:
        raise ValueError("Review ID applies only to a private pilot")
    if not dry_run:
        create_all_tables(active_engine)
    if splits_fetcher is _USE_DEFAULT_SPLITS_FETCHER:
        splits_fetcher = None if getattr(provider, "strict_kite", False) else default_splits_fetcher

    log.info(
        "refresh_eod_candles started universe={} symbols={} dry_run={}",
        universe_name,
        len(symbols),
        dry_run,
    )

    run_id: int | None = None
    if not dry_run:
        with get_session(active_engine) as session:
            run_id = start_refresh_run(
                session,
                universe_name=universe_name,
                requested_symbols=len(symbols),
                source=provider.provider_name,
                note=note,
            )

    outcomes: list[SymbolRefreshOutcome] = []
    successful = 0
    failed = 0
    skipped = 0
    total_price = 0
    total_tech = 0
    total_scores = 0

    for index, symbol in enumerate(symbols, start=1):
        outcome = _refresh_one(
            symbol=symbol,
            provider=provider,
            engine=active_engine,
            end_date=end,
            initial_history_days=initial_history_days,
            incremental_overlap_days=incremental_overlap_days,
            dry_run=dry_run,
            splits_fetcher=splits_fetcher,
            grid=grid,
        )
        outcomes.append(outcome)
        if outcome.error is not None:
            failed += 1
        elif outcome.skipped_reason is not None:
            skipped += 1
        else:
            successful += 1
        total_price += outcome.price_rows_inserted + outcome.price_rows_updated
        total_tech += outcome.technical_rows_inserted + outcome.technical_rows_updated
        if outcome.composite_score_saved:
            total_scores += 1
        if progress_callback:
            progress_callback(index, len(symbols), symbol, outcome)

    duration = time.perf_counter() - started_perf

    status = "completed"
    if failed and successful == 0:
        status = "failed"
    elif failed or skipped:
        status = "completed_with_errors" if failed else "incomplete"

    sources = {
        row.source
        for row in outcomes
        if (row.source in ("kite", "yfinance") or private_source(row.source)) and row.fetched_rows
    }
    delivered = next(iter(sources)) if len(sources) == 1 else "mixed" if sources else "unavailable"
    if status == "completed" and any(row.provider_fallback_reason for row in outcomes):
        status = "completed_with_fallback"
    if run_id is not None:
        with get_session(active_engine) as session:
            complete_refresh_run(
                session,
                run_id,
                successful_symbols=successful,
                failed_symbols=failed,
                price_rows_upserted=total_price,
                technical_rows_upserted=total_tech,
                status=status,
                source=delivered,
                duration_seconds=round(duration, 3),
            )

    log.info(
        "refresh_eod_candles done universe={} successful={} failed={} skipped={} "
        "price_rows={} tech_rows={} composite_scores={} duration_s={:.2f}",
        universe_name,
        successful,
        failed,
        skipped,
        total_price,
        total_tech,
        total_scores,
        duration,
    )

    return RefreshSummary(
        run_id=run_id,
        universe_name=universe_name,
        requested_symbols=len(symbols),
        successful_symbols=successful,
        failed_symbols=failed,
        skipped_symbols=skipped,
        price_rows_upserted=total_price,
        technical_rows_upserted=total_tech,
        composite_scores_saved=total_scores,
        duration_seconds=round(duration, 3),
        dry_run=dry_run,
        outcomes=outcomes,
    )


# ---------------------------------------------------------------------------
# Internals
# ---------------------------------------------------------------------------


def _private_batch(engine, provider, grid, symbols, day, dry_run, review_id, note):
    """Preview and apply exactly the same five-name batch. No per-symbol commits."""
    started = time.perf_counter()
    source = provider.provider_name

    def outcome(name):
        return SymbolRefreshOutcome(
            symbol=name,
            source=source,
            provider_fallback_reason="",
            start_date=grid.sessions[0] if grid else None,
            end_date=day,
            fetched_rows=0,
            price_rows_inserted=0,
            price_rows_updated=0,
            technical_rows_inserted=0,
            technical_rows_updated=0,
            splits_upserted=0,
            composite_score_saved=False,
            composite_score=None,
            duration_seconds=0,
        )

    rows = []
    run_id = None
    receipt = None
    try:
        if len(symbols) != len(PILOT) or set(symbols) != set(PILOT):
            raise EodError("FULL_PILOT_REQUIRED")
        control.check_window(grid, day)
        if not dry_run and not review_id:
            raise EodError("PREVIEW_REQUIRED")
        frames, file_digest = control.collect(provider, grid)
        with get_session(engine) as session:
            if engine.dialect.name == "sqlite":
                session.connection().exec_driver_sql("BEGIN" if dry_run else "BEGIN IMMEDIATE")
            elif not dry_run:
                raise EodError("PRIVATE_IMPORT_REQUIRES_SQLITE")
            plans, receipt = control.prepare(session, source, grid, frames, file_digest)
            if not dry_run and receipt != review_id:
                raise EodError("PREVIEW_CHANGED")
            if not dry_run and any(len(p.additions) for p in plans):
                run_id = start_refresh_run(
                    session,
                    universe_name="pilot_five",
                    requested_symbols=len(plans),
                    source=source,
                    note=f"Reviewed {day} {receipt} | {(note or '')[:150]}",
                )
            for p in plans:
                row = replace(outcome(p.symbol), fetched_rows=len(p.bars))
                if dry_run or p.additions.empty:
                    rows.append(
                        replace(
                            row,
                            skipped_reason=f"preview: {len(p.additions)} new" if dry_run else None,
                        )
                    )
                    continue
                prices = upsert_price_daily(session, p.symbol, p.additions, source=source)
                if prices.inserted != len(p.additions) or prices.updated or prices.skipped:
                    raise EodError("PRICE_WRITE_MISMATCH")
                session.flush()
                actual = resolve_bars(
                    fetch_price_daily(session, p.symbol, start=grid.sessions[0], end=day),
                    p.symbol,
                    grid,
                    start=grid.sessions[0],
                )
                if actual.reason or score_evidence(actual.bars) != p.evidence:
                    raise EodError("STORED_HISTORY_MISMATCH")
                enriched = add_technical_indicators(actual.bars)
                tech = upsert_technical_snapshots(
                    session,
                    p.symbol,
                    enriched,
                    source=source,
                    only_after=p.additions.index[0].date(),
                )
                value, saved = _persist_latest_composite_score(
                    session=session, symbol=p.symbol, enriched=enriched, source=source
                )
                rows.append(
                    replace(
                        row,
                        price_rows_inserted=prices.inserted,
                        technical_rows_inserted=tech.inserted,
                        technical_rows_updated=tech.updated,
                        composite_score_saved=saved,
                        composite_score=value,
                    )
                )
            if load_grid() != grid or control.csv_digest(source) != file_digest:
                raise EodError("REVIEW_INPUT_CHANGED")
            if run_id is not None:
                complete_refresh_run(
                    session,
                    run_id,
                    successful_symbols=len(rows),
                    failed_symbols=0,
                    price_rows_upserted=sum(r.price_rows_inserted for r in rows),
                    technical_rows_upserted=sum(
                        r.technical_rows_inserted + r.technical_rows_updated for r in rows
                    ),
                    duration_seconds=time.perf_counter() - started,
                    status="completed",
                )
    except Exception as exc:
        error = str(exc) if isinstance(exc, EodError) else "BATCH_VALIDATION_OR_WRITE_FAILED"
        rows = [replace(outcome(s), error=error) for s in symbols or ["pilot_five"]]
        run_id = receipt = None
    failed = sum(r.error is not None for r in rows)
    skipped = sum(r.skipped_reason is not None for r in rows)
    return RefreshSummary(
        run_id=run_id,
        universe_name="pilot_five",
        requested_symbols=len(rows),
        successful_symbols=len(rows) - failed - skipped,
        failed_symbols=failed,
        skipped_symbols=skipped,
        price_rows_upserted=sum(r.price_rows_inserted for r in rows),
        technical_rows_upserted=sum(
            r.technical_rows_inserted + r.technical_rows_updated for r in rows
        ),
        composite_scores_saved=sum(r.composite_score_saved for r in rows),
        duration_seconds=time.perf_counter() - started,
        dry_run=dry_run,
        outcomes=rows,
        review_id=receipt if dry_run else None,
    )


def _without_reviewed_repeats(session, symbol, frame, grid):
    """A later Yahoo overlap must not duplicate a matching reviewed session.

    A disagreement stays visible to the conflict check. Never replace the
    reviewed row or clear an existing conflict just because a job was rerun.
    """
    if grid is None or frame.empty:
        return frame
    prior = fetch_price_daily(
        session,
        symbol,
        source="reviewed:yfinance",
        start=frame.index.min().date(),
        end=frame.index.max().date(),
    )
    if prior.empty:
        return frame
    incoming = frame.assign(source="yfinance")
    fields = ["open", "high", "low", "close", "volume"]
    same = []
    for day in prior.index.intersection(incoming.index.normalize()):
        current = incoming.loc[incoming.index.normalize() == day]
        pair = [
            resolve_bars(part, symbol, grid, start=day.date(), end=day.date())
            for part in (prior.loc[[day]], current)
        ]
        if (
            all(not result.reason for result in pair)
            and (pair[0].bars[fields].to_numpy() == pair[1].bars[fields].to_numpy()).all()
        ):
            same.append(day)
    return frame.loc[~frame.index.normalize().isin(same)]


def _refresh_one(
    *,
    symbol: str,
    provider: MarketDataProvider,
    engine: Engine,
    end_date: date,
    initial_history_days: int,
    incremental_overlap_days: int,
    dry_run: bool,
    splits_fetcher: Callable[[str], pd.DataFrame] | None,
    grid,
) -> SymbolRefreshOutcome:
    started = time.perf_counter()
    cleaned = symbol.strip().upper()

    try:
        latest = None
        if not dry_run:
            with Session(engine) as session:
                latest = latest_trade_date(session, cleaned)
        start = (
            end_date - timedelta(days=max(1, initial_history_days))
            if latest is None
            else latest - timedelta(days=max(0, incremental_overlap_days))
        )

        if start > end_date:
            return SymbolRefreshOutcome(
                symbol=cleaned,
                source=None,
                provider_fallback_reason="",
                start_date=start,
                end_date=end_date,
                fetched_rows=0,
                price_rows_inserted=0,
                price_rows_updated=0,
                technical_rows_inserted=0,
                technical_rows_updated=0,
                splits_upserted=0,
                composite_score_saved=False,
                composite_score=None,
                duration_seconds=round(time.perf_counter() - started, 3),
                skipped_reason="already up to date",
            )

        frame = provider.get_ohlcv(cleaned, start=start, end=end_date)
        fallback_reason = _provider_fallback_reason(provider, frame)
        source = "unknown" if frame is None else str(frame.attrs.get("source") or "unknown")

        if frame is None or frame.empty:
            return SymbolRefreshOutcome(
                symbol=cleaned,
                source=source,
                provider_fallback_reason=fallback_reason,
                start_date=start,
                end_date=end_date,
                fetched_rows=0,
                price_rows_inserted=0,
                price_rows_updated=0,
                technical_rows_inserted=0,
                technical_rows_updated=0,
                splits_upserted=0,
                composite_score_saved=False,
                composite_score=None,
                duration_seconds=round(time.perf_counter() - started, 3),
                error="provider returned no rows",
            )

        if (
            cleaned.endswith(".BO")
            or source not in ("kite", "yfinance")
            or any(
                col in frame and not frame[col].eq(expected).fillna(False).all()
                for col, expected in (
                    ("source", source),
                    ("symbol", cleaned),
                    ("exchange", "NSE"),
                    ("series", "EQ"),
                )
            )
        ):
            raise ValueError("Unverified identity")
        validate_ohlcv(frame, symbol=cleaned, raise_on_error=True)
        if dry_run:
            return SymbolRefreshOutcome(
                symbol=cleaned,
                source=source,
                provider_fallback_reason=fallback_reason,
                start_date=start,
                end_date=end_date,
                fetched_rows=len(frame),
                price_rows_inserted=0,
                price_rows_updated=0,
                technical_rows_inserted=0,
                technical_rows_updated=0,
                splits_upserted=0,
                composite_score_saved=False,
                composite_score=None,
                duration_seconds=round(time.perf_counter() - started, 3),
                skipped_reason="dry-run",
            )

        splits_upserted = 0
        composite_score_saved = False
        composite_score_value: float | None = None
        with get_session(engine) as session:
            # Keep provisional rows available for inspection, outside analytical reads
            # and the incremental cursor. Advancing the grid cannot promote them.
            dates = pd.DatetimeIndex(frame.index)
            if dates.tz is not None:
                dates = dates.tz_convert("Asia/Kolkata").tz_localize(None)
            frame = frame.set_axis(dates)
            confirmed = pd.Index(dates.date).isin(grid.sessions) if grid else [False] * len(frame)
            confirmed = pd.Series(confirmed, index=dates)
            eligible = frame.loc[confirmed]
            if source == "yfinance":
                eligible = _without_reviewed_repeats(session, cleaned, eligible, grid)
            price_summary = upsert_price_daily(session, cleaned, eligible, source=source)
            pending = upsert_price_daily(
                session, cleaned, frame.loc[~confirmed], source=f"unconfirmed:{source}"
            )
            splits_upserted = _sync_splits(session, cleaned, splits_fetcher)
            session.flush()
            full_history = fetch_price_daily(session, cleaned)
            selection = resolve_bars(full_history, cleaned, grid)
            excluded = selection.reason
            if price_summary.skipped:
                excluded = "Invalid price or unknown volume"
            elif not excluded and (
                selection.bars.source.iloc[-1] != source or grid.final not in frame.index.date
            ):
                excluded = "Response does not confirm selected final bar"
            if not excluded:
                enriched = add_technical_indicators(selection.bars)
                derived_source = score_source(enriched)
                tech_summary = upsert_technical_snapshots(
                    session, cleaned, enriched, source=derived_source, only_after=start
                )
                composite_score_value, composite_score_saved = _persist_latest_composite_score(
                    session=session, symbol=cleaned, enriched=enriched, source=derived_source
                )

        return SymbolRefreshOutcome(
            symbol=cleaned,
            source=source,
            provider_fallback_reason=fallback_reason,
            start_date=start,
            end_date=end_date,
            fetched_rows=len(frame),
            price_rows_inserted=price_summary.inserted + pending.inserted,
            price_rows_updated=price_summary.updated + pending.updated,
            technical_rows_inserted=0 if excluded else tech_summary.inserted,
            skipped_reason=excluded or None,
            technical_rows_updated=0 if excluded else tech_summary.updated,
            splits_upserted=splits_upserted,
            composite_score_saved=composite_score_saved,
            composite_score=composite_score_value,
            duration_seconds=round(time.perf_counter() - started, 3),
        )

    except Exception as exc:
        fallback_reason = _provider_fallback_reason(provider)
        log.warning("refresh_eod_candles failed for {}: {}", cleaned, "PROVIDER_OR_STORAGE_ERROR")
        return SymbolRefreshOutcome(
            symbol=cleaned,
            source=None,
            provider_fallback_reason=fallback_reason,
            start_date=None,
            end_date=end_date,
            fetched_rows=0,
            price_rows_inserted=0,
            price_rows_updated=0,
            technical_rows_inserted=0,
            technical_rows_updated=0,
            splits_upserted=0,
            composite_score_saved=False,
            composite_score=None,
            duration_seconds=round(time.perf_counter() - started, 3),
            error=str(exc) if isinstance(exc, EodError) else "REFRESH_FAILED",
        )


def _provider_fallback_reason(
    provider: MarketDataProvider,
    frame: pd.DataFrame | None = None,
) -> str:
    """Return a safe provider fallback/warning message for a refresh outcome."""
    if frame is not None:
        frame_reason = str(frame.attrs.get("fallback_reason") or "").strip()
        if frame_reason:
            return "PROVIDER_FALLBACK"
    return "PROVIDER_FALLBACK" if getattr(provider, "last_warning", "") else ""


def _persist_latest_composite_score(
    *,
    session,
    symbol: str,
    enriched: pd.DataFrame,
    source: str,
) -> tuple[float | None, bool]:
    """Compute and persist the composite score for the latest indicator bar.

    Returns ``(score_value, saved_flag)``. Skips silently if not enough bars
    exist for stable indicators or if scoring raises.
    """
    if enriched is None or enriched.empty or len(enriched) < _MIN_BARS_FOR_COMPOSITE_SCORE:
        return None, False

    try:
        signals = scan_technical_signals(enriched)
        latest_row = enriched.iloc[-1]
        as_of_date = enriched.index[-1]
        with contextlib.suppress(AttributeError):
            as_of_date = as_of_date.date()

        composite = score_stock(
            symbol=symbol,
            fundamentals=None,  # No approval evidence in the current schema.
            technicals=latest_row,
            signals=signals,
            delivery=None,
            result_volatility=None,
        )
        upsert_composite_score(
            session,
            symbol=symbol,
            as_of_date=as_of_date,
            composite=composite,
            signals=signals,
            source=source,
            evidence=score_evidence(enriched),
        )
        return float(composite.score), True
    except Exception:
        raise RuntimeError("SCORE_WRITE_FAILED") from None


def _sync_splits(
    session,
    symbol: str,
    splits_fetcher: Callable[[str], pd.DataFrame] | None,
) -> int:
    """Best-effort sync of yfinance split history into ``corporate_actions``.

    A failure here never breaks the refresh — splits are rare and a stale
    snapshot is better than aborting the whole symbol's price ingest.
    """
    if splits_fetcher is None:
        return 0
    try:
        frame = splits_fetcher(symbol)
    except Exception:
        log.warning("splits fetch failed for {}: {}", symbol, "PROVIDER_OR_STORAGE_ERROR")
        return 0
    if frame is None or frame.empty:
        return 0
    if "ex_date" not in frame.columns:
        return 0
    if "value" in frame.columns:
        prepared = frame[["ex_date", "value"]].copy()
    elif "ratio" in frame.columns:
        prepared = frame[["ex_date", "ratio"]].rename(columns={"ratio": "value"})
    else:
        return 0
    summary = upsert_corporate_actions(
        session,
        symbol,
        prepared,
        action_type="split",
        source="yfinance",
    )
    return summary.inserted + summary.updated


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _print_progress(done: int, total: int, symbol: str, outcome: SymbolRefreshOutcome) -> None:
    if outcome.error:
        status = f"FAIL {outcome.error}"
    elif outcome.skipped_reason:
        status = f"SKIP ({outcome.skipped_reason})"
    else:
        score_part = (
            f" score={outcome.composite_score:.1f}" if outcome.composite_score is not None else ""
        )
        status = (
            f"OK   src={outcome.source} "
            f"+{outcome.price_rows_inserted}p/{outcome.price_rows_updated}u "
            f"+{outcome.technical_rows_inserted}t/{outcome.technical_rows_updated}u"
            f"{score_part}"
        )
        if outcome.provider_fallback_reason:
            status += " fallback=Y"
    print(f"[{done:>4}/{total}] {symbol:<20} {status}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="refresh_eod_candles",
        description="Refresh persisted OHLCV and indicators for a configured universe.",
    )
    parser.add_argument(
        "--universe",
        required=True,
        help="Use pilot_five for private daily history, or a configured universe.",
    )
    parser.add_argument(
        "--max-symbols",
        type=int,
        default=None,
        help="Cap how many symbols to process this run.",
    )
    parser.add_argument(
        "--initial-history-days",
        type=int,
        default=365 * 5,
        help="Backfill window (days) for symbols with no persisted history.",
    )
    parser.add_argument(
        "--incremental-overlap-days",
        type=int,
        default=5,
        help="Trailing days to re-fetch on top of persisted history.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and validate but do not write to the database.",
    )
    parser.add_argument(
        "--note",
        type=str,
        default=None,
        help="Free-text note saved to daily_refresh_runs.note.",
    )
    parser.add_argument("--review-id", help="ID from the complete private dry run")
    args = parser.parse_args(argv)

    summary = refresh_eod_candles(
        universe=args.universe,
        initial_history_days=args.initial_history_days,
        incremental_overlap_days=args.incremental_overlap_days,
        max_symbols=args.max_symbols,
        dry_run=args.dry_run,
        review_id=args.review_id,
        note=args.note,
        progress_callback=_print_progress,
    )

    print()
    if summary.review_id:
        print("Review ID", summary.review_id)
    print(f"Universe: {summary.universe_name}")
    if summary.outcomes:
        print(f"Requested through: {summary.outcomes[0].end_date}")
    print(f"Run id  : {summary.run_id if summary.run_id is not None else '(no writes)'}")
    print(f"Symbols : {summary.requested_symbols} requested")
    print(f"          {summary.successful_symbols} ok")
    print(f"          {summary.skipped_symbols} skipped")
    print(f"          {summary.failed_symbols} failed")
    print(
        f"Rows    : price {summary.price_rows_upserted}, "
        f"technicals {summary.technical_rows_upserted}, "
        f"scores {summary.composite_scores_saved}"
    )
    print(f"Duration: {summary.duration_seconds:.2f} s")

    return 2 if summary.failed_symbols or (summary.skipped_symbols and not summary.dry_run) else 0


if __name__ == "__main__":
    raise SystemExit(main())
