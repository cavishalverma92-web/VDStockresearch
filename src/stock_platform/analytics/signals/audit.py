"""Persistence helpers for technical signal observations."""

from __future__ import annotations

from datetime import date

import pandas as pd
from sqlalchemy import Engine, desc, inspect, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from stock_platform.analytics.signals import SignalResult
from stock_platform.analytics.technicals import add_technical_indicators
from stock_platform.db import create_all_tables, get_engine, get_session
from stock_platform.db.models import SignalAudit


def save_signal_audit(
    symbol: str,
    price_frame: pd.DataFrame,
    signals: list[SignalResult],
    *,
    source: str = "yfinance",
    engine: Engine | None = None,
    count_repeat: bool = True,
) -> int:
    """Persist one audit row per signal result for the latest price bar."""
    if price_frame.empty or not signals:
        return 0

    active_engine = engine or get_engine()
    create_all_tables(active_engine)
    _ensure_signal_audit_schema(active_engine)
    technical_frame = add_technical_indicators(price_frame)
    latest = technical_frame.iloc[-1]
    as_of = _index_to_date(technical_frame.index[-1])

    saved = 0
    with get_session(active_engine) as session:
        for signal in signals:
            fields = {
                name: getattr(signal, name)
                for name in (
                    "active",
                    "strength",
                    "detail",
                    "trigger_price",
                    "entry_zone_low",
                    "entry_zone_high",
                    "stop_loss",
                    "target_price",
                    "risk_reward",
                    "confidence",
                )
            }
            fields.update(
                {
                    k: _optional_float(latest.get(k))
                    for k in ("close", "rsi_14", "ema_20", "ema_50", "ema_200", "relative_volume")
                }
            )
            key = dict(
                symbol=symbol.upper(), as_of_date=as_of, signal_name=signal.name, source=source
            )
            existing = session.scalar(select(SignalAudit).filter_by(**key))
            if existing is None:
                session.add(SignalAudit(**key, **fields, scan_count=1))
                saved += 1
            elif any(getattr(existing, k) != v for k, v in fields.items()):
                # The unique key supports one observation. Never backdate a revised signal.
                raise ValueError("Signal evidence differs from the first saved observation")
            elif count_repeat:
                # Explicit captures can count repeats without triggering the timestamp default.
                session.execute(
                    update(SignalAudit)
                    .where(SignalAudit.id == existing.id)
                    .values(
                        scan_count=SignalAudit.scan_count + 1, updated_at=SignalAudit.updated_at
                    )
                )
                saved += 1
    return saved


def fetch_recent_signal_audits(
    symbol: str,
    *,
    limit: int = 50,
    engine: Engine | None = None,
) -> list[SignalAudit]:
    """Return recent signal audit rows for one symbol."""
    active_engine = engine or get_engine()
    create_all_tables(active_engine)
    _ensure_signal_audit_schema(active_engine)
    with Session(active_engine) as session:
        statement = (
            select(SignalAudit)
            .where(SignalAudit.symbol == symbol.upper())
            .order_by(desc(SignalAudit.created_at), desc(SignalAudit.id))
            .limit(limit)
        )
        return list(session.scalars(statement).all())


def fetch_signal_event_export(
    symbol: str | None = None,
    *,
    active_only: bool = True,
    limit: int | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Return saved signal observations in a backtest-ready event table."""
    active_engine = engine or get_engine()
    create_all_tables(active_engine)
    _ensure_signal_audit_schema(active_engine)

    statement = select(SignalAudit).order_by(
        desc(SignalAudit.as_of_date),
        SignalAudit.symbol,
        SignalAudit.signal_name,
    )
    if symbol:
        statement = statement.where(SignalAudit.symbol == symbol.upper())
    if active_only:
        statement = statement.where(SignalAudit.active.is_(True))
    if limit is not None:
        statement = statement.limit(limit)

    with Session(active_engine) as session:
        return signal_events_to_frame(list(session.scalars(statement).all()))


def audits_to_frame(rows: list[SignalAudit]) -> pd.DataFrame:
    """Convert audit rows to a UI-friendly DataFrame."""
    return pd.DataFrame(
        [
            {
                "created_at": row.created_at,
                "updated_at": row.updated_at,
                "scan_count": row.scan_count,
                "as_of_date": row.as_of_date,
                "symbol": row.symbol,
                "signal": "Death Cross (bearish)" if row.strength == "bearish" else row.signal_name,
                "status": "Active" if row.active else "Inactive",
                "type": row.strength,
                "close": row.close,
                "trigger_price": row.trigger_price,
                "entry_zone_low": row.entry_zone_low,
                "entry_zone_high": row.entry_zone_high,
                "stop_loss": row.stop_loss,
                "target_price": row.target_price,
                "risk_reward": row.risk_reward,
                "confidence": row.confidence,
                "rsi_14": row.rsi_14,
                "relative_volume": row.relative_volume,
                "detail": row.detail,
                "source": row.source,
            }
            for row in rows
        ]
    )


def signal_events_to_frame(rows: list[SignalAudit]) -> pd.DataFrame:
    """Convert audit rows to a stable CSV shape for later backtesting."""
    columns = [
        "event_date",
        "symbol",
        "signal",
        "active",
        "strength",
        "close",
        "trigger_price",
        "entry_zone_low",
        "entry_zone_high",
        "stop_loss",
        "target_price",
        "risk_reward",
        "confidence",
        "rsi_14",
        "ema_20",
        "ema_50",
        "ema_200",
        "relative_volume",
        "source",
        "scan_count",
        "observed_at",
        "detail",
    ]
    if not rows:
        return pd.DataFrame(columns=columns)

    frame = pd.DataFrame(
        [
            {
                "event_date": row.as_of_date,
                "symbol": row.symbol,
                "signal": "Death Cross (bearish)" if row.strength == "bearish" else row.signal_name,
                "active": row.active,
                "strength": row.strength,
                "close": row.close,
                "trigger_price": row.trigger_price,
                "entry_zone_low": row.entry_zone_low,
                "entry_zone_high": row.entry_zone_high,
                "stop_loss": row.stop_loss,
                "target_price": row.target_price,
                "risk_reward": row.risk_reward,
                "confidence": row.confidence,
                "rsi_14": row.rsi_14,
                "ema_20": row.ema_20,
                "ema_50": row.ema_50,
                "ema_200": row.ema_200,
                "relative_volume": row.relative_volume,
                "source": row.source,
                "scan_count": row.scan_count,
                "observed_at": row.updated_at or row.created_at,
                "detail": row.detail,
            }
            for row in rows
        ],
        columns=columns,
    )
    return frame.sort_values(["event_date", "symbol", "signal"]).reset_index(drop=True)


def _index_to_date(value: object) -> date:
    if isinstance(value, pd.Timestamp):
        return value.date()
    if hasattr(value, "date"):
        return value.date()
    raise TypeError(f"Unsupported index value for signal audit date: {value!r}")


def _optional_float(value: object) -> float | None:
    if value is None or pd.isna(value):
        return None
    return float(value)


def _ensure_signal_audit_schema(engine: Engine) -> None:
    """Apply lightweight SQLite-compatible migrations for local MVP use."""
    inspector = inspect(engine)
    if not inspector.has_table("signal_audit"):
        return

    columns = {column["name"] for column in inspector.get_columns("signal_audit")}
    with engine.begin() as connection:
        if "updated_at" not in columns:
            connection.execute(text("ALTER TABLE signal_audit ADD COLUMN updated_at DATETIME"))
            connection.execute(text("UPDATE signal_audit SET updated_at = created_at"))
        if "scan_count" not in columns:
            connection.execute(
                text("ALTER TABLE signal_audit ADD COLUMN scan_count INTEGER NOT NULL DEFAULT 1")
            )
        for column in (
            "trigger_price",
            "entry_zone_low",
            "entry_zone_high",
            "stop_loss",
            "target_price",
            "risk_reward",
            "confidence",
        ):
            if column not in columns:
                connection.execute(text(f"ALTER TABLE signal_audit ADD COLUMN {column} FLOAT"))
        _collapse_duplicate_signal_rows(connection)
    indexes = {index["name"] for index in inspect(engine).get_indexes("signal_audit")}
    if "uq_signal_audit_observation" not in indexes:
        try:
            with engine.begin() as connection:
                connection.execute(
                    text(
                        "CREATE UNIQUE INDEX IF NOT EXISTS uq_signal_audit_observation "
                        "ON signal_audit (symbol, as_of_date, signal_name, source)"
                    )
                )
        except IntegrityError:
            # Existing local MVP databases may contain legacy duplicate rows with
            # SQLite typing quirks. The app-level upsert still prevents new
            # duplicates; a future Alembic migration can rebuild the table if needed.
            return


def _collapse_duplicate_signal_rows(connection) -> None:
    rows = connection.execute(
        text(
            """
            SELECT id, symbol, as_of_date, signal_name, source, COALESCE(scan_count, 1) AS scan_count
            FROM signal_audit
            ORDER BY id
            """
        )
    ).mappings()

    groups: dict[tuple[object, object, object, object], list[dict[str, object]]] = {}
    for row in rows:
        key = (row["symbol"], row["as_of_date"], row["signal_name"], row["source"])
        groups.setdefault(key, []).append(dict(row))

    for duplicate_rows in groups.values():
        if len(duplicate_rows) <= 1:
            continue
        keep = duplicate_rows[-1]
        total_scan_count = sum(int(row["scan_count"] or 1) for row in duplicate_rows)
        connection.execute(
            text("UPDATE signal_audit SET scan_count = :scan_count WHERE id = :id"),
            {"scan_count": total_scan_count, "id": keep["id"]},
        )
        for row in duplicate_rows[:-1]:
            connection.execute(text("DELETE FROM signal_audit WHERE id = :id"), {"id": row["id"]})
