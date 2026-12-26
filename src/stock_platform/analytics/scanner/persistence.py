"""SQLite persistence for Phase 8 universe scan results."""

from __future__ import annotations

import json
from datetime import date

import pandas as pd
from sqlalchemy import Engine, desc, select
from sqlalchemy.orm import selectinload

from stock_platform.analytics.scanner.universe_scanner import ScanResult
from stock_platform.config import get_scoring_weights, get_thresholds_config, private_source
from stock_platform.db import create_all_tables, get_engine, get_session
from stock_platform.db.models import UniverseScanResult, UniverseScanRun


def save_universe_scan(
    *,
    universe_name: str,
    results: list[ScanResult],
    lookback_days: int,
    min_score_filter: float | None = None,
    min_signals_filter: int | None = None,
    source: str = "unknown",
    note: str | None = None,
    engine: Engine | None = None,
) -> int:
    """Persist one universe scan run and all symbol-level results.

    Returns the saved ``universe_scan_runs.id`` value. The scan is append-only:
    each button click creates a new auditable run instead of overwriting the
    previous one.
    """
    active_engine = engine or get_engine()
    create_all_tables(active_engine)

    successful = sum(1 for row in results if row.error is None)
    failed = len(results) - successful

    # Retain append-only run provenance in the existing text column.
    sources = {r.price_source for r in results if not r.error}
    if len(sources) == 1 and None not in sources:
        source = next(iter(sources))
    metadata = {
        "version": "technical-2",
        "coverage": {
            r.symbol.upper(): {
                "date": r.session_date,
                "prior": r.prior_session,
                "source": r.price_source,
                "rows": r.confirmed_rows,
                "history": r.history_signatures,
            }
            for r in results
        },
        "rules": [get_scoring_weights(), get_thresholds_config()],
        "note": note,
    }
    note = json.dumps(metadata, sort_keys=True, default=str)
    with get_session(active_engine) as session:
        run = UniverseScanRun(
            universe_name=universe_name,
            requested_symbols=len(results),
            successful_symbols=successful,
            failed_symbols=failed,
            lookback_days=lookback_days,
            min_score_filter=min_score_filter,
            min_signals_filter=min_signals_filter,
            source=source,
            note=note,
        )
        session.add(run)
        session.flush()

        for row in results:
            session.add(_result_to_model(run.id, row))

        return int(run.id)


def fetch_latest_universe_scan(
    universe_name: str | None = None,
    *,
    engine: Engine | None = None,
) -> UniverseScanRun | None:
    """Return the latest saved universe scan, optionally filtered by universe."""
    active_engine = engine or get_engine()
    create_all_tables(active_engine)

    statement = (
        select(UniverseScanRun)
        .options(selectinload(UniverseScanRun.results))
        .order_by(desc(UniverseScanRun.created_at), desc(UniverseScanRun.id))
        .limit(1)
    )
    if universe_name:
        statement = statement.where(UniverseScanRun.universe_name == universe_name)

    with get_session(active_engine) as session:
        run = session.scalar(statement)
        if run is None:
            return None
        _ = list(run.results)
        session.expunge_all()
        return run


def fetch_recent_universe_scans(
    universe_name: str,
    *,
    limit: int = 2,
    engine: Engine | None = None,
) -> list[UniverseScanRun]:
    """Return recent saved scans for one universe, newest first."""
    active_engine = engine or get_engine()
    create_all_tables(active_engine)

    statement = (
        select(UniverseScanRun)
        .where(UniverseScanRun.universe_name == universe_name)
        .options(selectinload(UniverseScanRun.results))
        .order_by(desc(UniverseScanRun.created_at), desc(UniverseScanRun.id))
        .limit(max(1, int(limit)))
    )

    with get_session(active_engine) as session:
        runs = list(session.scalars(statement).all())
        for run in runs:
            _ = list(run.results)
        session.expunge_all()
        return runs


def compare_latest_universe_scans(
    universe_name: str,
    *,
    engine: Engine | None = None,
) -> tuple[UniverseScanRun | None, UniverseScanRun | None, pd.DataFrame]:
    """Compare the latest saved scan with the previous scan for a universe."""
    recent = fetch_recent_universe_scans(universe_name, limit=2, engine=engine)
    latest = recent[0] if recent else None
    previous = recent[1] if len(recent) > 1 else None
    return latest, previous, compare_universe_scan_runs(latest, previous)


def _metadata(run):
    if run is None:
        return {}
    try:
        meta = json.loads(run.note or "{}")
        if not isinstance(meta, dict) or not isinstance(meta.get("coverage"), dict):
            return {}
        if meta.get("version") == "technical-1":
            # Still show legacy provenance. Counts alone cannot establish comparability.
            return {
                s: {"date": meta.get("date"), "source": v[0]}
                for s, v in meta["coverage"].items()
                if isinstance(v, list) and v
            }
        if meta.get("version") == "technical-2":
            return {s: v for s, v in meta["coverage"].items() if isinstance(v, dict)}
    except (ValueError, TypeError):
        pass
    return {}


def _verified_run(run):
    if not run or run.failed_symbols or run.requested_symbols != run.successful_symbols:
        return None
    try:
        meta = json.loads(run.note or "{}")
        if (
            not isinstance(meta, dict)
            or meta.get("version") != "technical-2"
            or not meta.get("rules")
        ):
            return None
        rows = _metadata(run)
        if len(rows) != len(run.results) or len(rows) != run.requested_symbols or not rows:
            return None
        sessions = set()
        for r in run.results:
            row = rows[r.symbol]
            if (
                r.error
                or r.composite_score is None
                or r.technicals_score is None
                or (row["source"] not in ("kite", "yfinance") and not private_source(row["source"]))
                or type(row["rows"]) is not int
                or row["rows"] < 2
                or not isinstance(row["history"], list)
                or len(row["history"]) != 3
                or not all(isinstance(v, str) and len(v) == 64 for v in row["history"])
            ):
                return None
            prior, last = date.fromisoformat(row["prior"]), date.fromisoformat(row["date"])
            if prior >= last:
                return None
            sessions.add((prior, last))
        if len(sessions) == 1:
            return (sessions.pop(), meta["rules"], rows)
    except (ValueError, TypeError, KeyError):
        pass
    return None


def _comparable(latest, previous):
    new, old = _verified_run(latest), _verified_run(previous)
    if (
        not new
        or not old
        or latest.universe_name != previous.universe_name
        or latest.lookback_days != previous.lookback_days
    ):
        return False
    (prior, _), rules, rows = new
    (_, last), old_rules, prev = old
    if prior != last or rules != old_rules or rows.keys() != prev.keys():
        return False
    for symbol, curr in rows.items():
        before = prev[symbol]
        growth = curr["rows"] - before["rows"]
        if curr["source"] != before["source"] or growth not in (0, 1):
            return False
        # Expanding windows share all prior rows. Rolling windows drop the oldest.
        if curr["history"][1] != before["history"][0 if growth else 2]:
            return False
    return True


def compare_universe_scan_runs(
    latest: UniverseScanRun | None,
    previous: UniverseScanRun | None,
) -> pd.DataFrame:
    """Return latest saved scan rows enriched with previous-score changes."""
    latest_frame = scan_storage_to_frame(latest)
    if latest_frame.empty:
        return latest_frame.assign(
            previous_score=pd.NA,
            score_change=pd.NA,
            signal_count_change=pd.NA,
            new_active_signals="",
            dropped_active_signals="",
            comparison_status="no latest scan",
        )

    previous_frame = scan_storage_to_frame(previous)
    if previous_frame.empty or not _comparable(latest, previous):
        comparison = latest_frame.copy()
        comparison["previous_score"] = pd.NA
        comparison["score_change"] = pd.NA
        comparison["signal_count_change"] = pd.NA
        comparison["new_active_signals"] = ""
        comparison["dropped_active_signals"] = ""
        comparison["comparison_status"] = "withheld"
        return comparison

    previous_lookup = previous_frame.set_index("symbol")
    rows: list[dict[str, object]] = []
    for row in latest_frame.to_dict(orient="records"):
        symbol = str(row["symbol"])
        previous_row = (
            previous_lookup.loc[symbol].to_dict() if symbol in previous_lookup.index else None
        )
        current_signals = _split_signals(row.get("active_signals"))
        previous_signals = (
            _split_signals(previous_row.get("active_signals")) if previous_row else set()
        )
        previous_score = previous_row.get("composite_score") if previous_row else pd.NA
        score_change = _score_change(row.get("composite_score"), previous_score)
        signal_count_change = _score_change(
            row.get("active_signal_count"),
            previous_row.get("active_signal_count") if previous_row else pd.NA,
        )
        enriched = dict(row)
        enriched["previous_score"] = previous_score
        enriched["score_change"] = score_change
        enriched["signal_count_change"] = signal_count_change
        enriched["new_active_signals"] = ", ".join(sorted(current_signals - previous_signals))
        enriched["dropped_active_signals"] = ", ".join(sorted(previous_signals - current_signals))
        enriched["comparison_status"] = _comparison_status(previous_row, score_change)
        rows.append(enriched)

    comparison = pd.DataFrame(rows)
    return comparison.sort_values(
        by=["score_change", "composite_score", "symbol"],
        ascending=[False, False, True],
        na_position="last",
    ).reset_index(drop=True)


def scan_storage_to_frame(run: UniverseScanRun | None) -> pd.DataFrame:
    """Convert a saved scan run into a UI-ready DataFrame."""
    columns = [
        "symbol",
        "composite_score",
        "band",
        "fundamentals",
        "technicals",
        "flows",
        "events_quality",
        "macro_sector",
        "active_signal_count",
        "active_signals",
        "last_close",
        "rsi_14",
        "ma_stack",
        "data_quality_warnings",
        "error",
    ]
    if run is None or not run.results:
        return pd.DataFrame(columns=columns)

    rows = [_model_to_row(row) for row in run.results]
    frame = pd.DataFrame(rows, columns=columns)
    meta = _metadata(run)
    frame["session_date"] = frame.symbol.map(lambda s: meta.get(s, {}).get("date"))
    frame["price_source"] = frame.symbol.map(lambda s: meta.get(s, {}).get("source"))
    return frame.sort_values(
        by=["composite_score", "symbol"],
        ascending=[False, True],
        na_position="last",
    ).reset_index(drop=True)


def _result_to_model(run_id: int, row: ScanResult) -> UniverseScanResult:
    return UniverseScanResult(
        run_id=run_id,
        symbol=row.symbol.upper(),
        composite_score=row.composite_score,
        band=row.band,
        fundamentals_score=row.sub_scores.get("fundamentals"),
        technicals_score=row.sub_scores.get("technicals"),
        flows_score=row.sub_scores.get("flows"),
        events_quality_score=row.sub_scores.get("events_quality"),
        macro_sector_score=row.sub_scores.get("macro_sector"),
        active_signal_count=row.active_signal_count,
        active_signals_json=json.dumps(row.active_signals),
        last_close=row.last_close,
        rsi_14=row.rsi_14,
        ma_stack=row.ma_stack,
        data_quality_warnings_json=json.dumps(row.data_quality_warnings),
        error=row.error,
    )


def _model_to_row(row: UniverseScanResult) -> dict[str, object]:
    return {
        "symbol": row.symbol,
        "composite_score": row.composite_score,
        "band": row.band,
        "fundamentals": row.fundamentals_score,
        "technicals": row.technicals_score,
        "flows": row.flows_score,
        "events_quality": row.events_quality_score,
        "macro_sector": row.macro_sector_score,
        "active_signal_count": row.active_signal_count,
        "active_signals": ", ".join(_json_list(row.active_signals_json)),
        "last_close": row.last_close,
        "rsi_14": row.rsi_14,
        "ma_stack": row.ma_stack,
        "data_quality_warnings": "; ".join(_json_list(row.data_quality_warnings_json)),
        "error": row.error,
    }


def _json_list(value: str | None) -> list[str]:
    if not value:
        return []
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError:
        return []
    if not isinstance(parsed, list):
        return []
    return [str(item) for item in parsed]


def _split_signals(value: object) -> set[str]:
    if value is None or pd.isna(value):
        return set()
    return {part.strip() for part in str(value).split(",") if part.strip()}


def _score_change(current: object, previous: object) -> float | None:
    if current is None or previous is None or pd.isna(current) or pd.isna(previous):
        return None
    return round(float(current) - float(previous), 2)


def _comparison_status(previous_row: dict[str, object] | None, score_change: float | None) -> str:
    if previous_row is None:
        return "new symbol"
    if score_change is None:
        return "not comparable"
    if score_change >= 5:
        return "improved"
    if score_change <= -5:
        return "weakened"
    return "stable"
