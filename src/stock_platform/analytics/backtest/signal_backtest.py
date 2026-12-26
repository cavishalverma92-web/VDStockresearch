"""Descriptive gross same-close returns on selected legacy events."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from math import isfinite

import pandas as pd
from sqlalchemy.orm import Session

from stock_platform.analytics.session_bars import SessionGrid, quoted_price, resolve_bars
from stock_platform.data.repositories import was_index_member_on


@dataclass
class TradeResult:
    """Forward-return outcome for one signal observation."""

    symbol: str
    signal: str
    entry_date: date
    entry_price: float | None
    exit_date: date | None
    exit_price: float | None
    return_pct: float | None
    mfe_pct: float | None
    mae_pct: float | None
    holding_days: int
    status: str = "completed"
    reason: str = ""
    known_at: date | None = None
    source: str | None = None


@dataclass
class BacktestSummary:
    """Aggregate statistics for one signal type."""

    signal: str
    total_trades: int
    win_count: int
    loss_count: int
    win_rate_pct: float | None
    avg_return_pct: float | None
    avg_win_pct: float | None
    avg_loss_pct: float | None
    profit_factor: float | None
    best_trade_pct: float | None
    worst_trade_pct: float | None


def _ist_date(value):
    stamp = pd.to_datetime(value, utc=True, errors="coerce")
    return None if pd.isna(stamp) else stamp.tz_convert("Asia/Kolkata").date()


def run_signal_backtest(
    events: pd.DataFrame,
    prices: Mapping[str, pd.DataFrame] | None = None,
    holding_days: int = 20,
    membership_session: Session | None = None,
    index_name: str | None = None,
    *,
    grid: SessionGrid | None = None,
) -> tuple[list[TradeResult], list[BacktestSummary]]:
    """Require a timely signal and an uninterrupted, confirmed saved price window."""
    if events is None or events.empty:
        return [], []
    if holding_days <= 0:
        raise ValueError("A positive horizon is required")
    events = filter_events_by_index_membership(events, membership_session, index_name)
    trades = []
    for _, row in events.iterrows():
        symbol = str(row["symbol"])
        entry = _as_date(row["event_date"])
        price = _optional_float(row.get("close"))
        trade = TradeResult(
            symbol,
            str(row["signal"]),
            entry,
            price,
            None,
            None,
            None,
            None,
            None,
            holding_days,
            "unavailable",
        )
        trades.append(trade)
        if grid is None or entry not in grid.sessions:
            trade.reason = "No confirmed calendar for entry"
            continue
        if price is None or price <= 0 or _ist_date(row.get("observed_at")) != entry:
            trade.reason = "Invalid entry or observation unavailable on entry date"
            continue
        saved = prices.get(symbol) if prices is not None else None
        if saved is None:
            trade.reason = "Saved prices inaccessible"
            continue
        first = grid.sessions.index(entry)
        horizon = grid.sessions[first : first + holding_days + 1]
        result = resolve_bars(saved, symbol, grid, start=entry, end=horizon[-1])
        if result.reason:
            trade.reason = result.reason
            if result.reason.startswith("Unresolved"):
                trade.status = "unresolved"
            continue
        bars = result.bars
        trade.source = bars.source.iloc[0]
        if trade.source != str(row.get("source")) or (
            quoted_price(price, bars.quote_factor.iloc[0]) != bars.original_close.iloc[0]
        ):
            trade.reason = "Entry source or close cannot be reconciled"
            continue
        trade.entry_price = float(bars.close.iloc[0])
        if len(horizon) <= holding_days:
            trade.status = "pending"
            trade.reason = f"{len(horizon) - 1} of {holding_days} later sessions confirmed"
            continue
        window = bars.iloc[1:]
        knowledge = [_ist_date(v) for v in bars.get("fetched_at", [])]
        if len(knowledge) != len(bars) or None in knowledge:
            trade.reason = "Price availability unknown"
            continue
        trade.known_at = max(horizon[-1], *knowledge)
        trade.exit_date = horizon[-1]
        trade.exit_price = float(window.close.iloc[-1])
        trade.return_pct = (trade.exit_price / trade.entry_price - 1) * 100
        trade.mfe_pct = (float(window.high.max()) / trade.entry_price - 1) * 100
        trade.mae_pct = (float(window.low.min()) / trade.entry_price - 1) * 100
        trade.status = "completed"
    return trades, _compute_summaries(trades)


def trades_to_frame(trades: list[TradeResult]) -> pd.DataFrame:
    """Convert trade results to a display-friendly DataFrame."""
    columns = [
        "symbol",
        "signal",
        "entry_date",
        "entry_price",
        "exit_date",
        "exit_price",
        "return_pct",
        "mfe_pct",
        "mae_pct",
        "holding_days",
        "status",
        "reason",
        "known_at",
        "source",
    ]
    if not trades:
        return pd.DataFrame(columns=columns)

    return pd.DataFrame(
        [
            {
                "symbol": t.symbol,
                "signal": t.signal,
                "entry_date": t.entry_date,
                "entry_price": t.entry_price,
                "exit_date": t.exit_date,
                "exit_price": t.exit_price,
                "return_pct": _round2(t.return_pct),
                "mfe_pct": _round2(t.mfe_pct),
                "mae_pct": _round2(t.mae_pct),
                "holding_days": t.holding_days,
                "status": t.status,
                "reason": t.reason,
                "known_at": t.known_at,
                "source": t.source,
            }
            for t in trades
        ]
    )


def summaries_to_frame(summaries: list[BacktestSummary]) -> pd.DataFrame:
    """Convert backtest summaries to a display-friendly DataFrame."""
    columns = [
        "signal",
        "total_trades",
        "win_count",
        "loss_count",
        "win_rate_pct",
        "avg_return_pct",
        "avg_win_pct",
        "avg_loss_pct",
        "profit_factor",
        "best_trade_pct",
        "worst_trade_pct",
    ]
    if not summaries:
        return pd.DataFrame(columns=columns)

    return pd.DataFrame(
        [
            {
                "signal": s.signal,
                "total_trades": s.total_trades,
                "win_count": s.win_count,
                "loss_count": s.loss_count,
                "win_rate_pct": _round2(s.win_rate_pct),
                "avg_return_pct": _round2(s.avg_return_pct),
                "avg_win_pct": _round2(s.avg_win_pct),
                "avg_loss_pct": _round2(s.avg_loss_pct),
                "profit_factor": _round2(s.profit_factor),
                "best_trade_pct": _round2(s.best_trade_pct),
                "worst_trade_pct": _round2(s.worst_trade_pct),
            }
            for s in summaries
        ]
    )


def filter_events_by_index_membership(
    events: pd.DataFrame,
    membership_session: Session | None,
    index_name: str | None,
) -> pd.DataFrame:
    """Return only events whose symbol belonged to ``index_name`` on event date."""
    if membership_session is None or not index_name:
        return events

    keep: list[bool] = []
    for _, row in events.iterrows():
        keep.append(
            was_index_member_on(
                membership_session,
                index_name=index_name,
                symbol=str(row["symbol"]),
                on_date=_as_date(row["event_date"]),
            )
        )
    return events.loc[keep].reset_index(drop=True)


def run_walk_forward_validation(
    trades: list[TradeResult],
    *,
    train_years: int = 3,
    validate_years: int = 1,
) -> pd.DataFrame:
    """Compare train-window and next-window performance by signal type."""
    if train_years < 1 or validate_years < 1:
        raise ValueError("Positive window sizes required")
    completed = sorted(
        [
            trade
            for trade in trades
            if trade.status == "completed"
            and trade.return_pct is not None
            and trade.exit_date
            and trade.known_at
        ],
        key=lambda trade: trade.entry_date,
    )
    columns = [
        "signal",
        "train_start",
        "train_end",
        "validate_start",
        "validate_end",
        "train_trades",
        "train_avg_return_pct",
        "train_win_rate_pct",
        "validate_trades",
        "validate_avg_return_pct",
        "validate_win_rate_pct",
        "performance_drift_pct",
        "evidence",
    ]
    if not completed:
        return pd.DataFrame(columns=columns)

    min_date = min(trade.entry_date for trade in completed)
    max_date = max(trade.entry_date for trade in completed)
    rows: list[dict[str, object]] = []
    train_days = train_years * 365
    validate_days = validate_years * 365
    window_start = min_date

    while window_start + timedelta(days=train_days) < max_date:
        train_start = window_start
        train_end = train_start + timedelta(days=train_days)
        validate_start = train_end + timedelta(days=1)
        validate_end = validate_start + timedelta(days=validate_days - 1)
        train_trades = [
            trade
            for trade in completed
            if train_start <= trade.entry_date <= train_end
            and max(trade.exit_date, trade.known_at) <= train_end
        ]
        validate_trades = [
            trade
            for trade in completed
            if validate_start <= trade.entry_date <= validate_end
            and max(trade.exit_date, trade.known_at) <= validate_end
        ]

        for signal in sorted({trade.signal for trade in [*train_trades, *validate_trades]}):
            train_signal = [trade for trade in train_trades if trade.signal == signal]
            validate_signal = [trade for trade in validate_trades if trade.signal == signal]
            train_avg = _avg_return(train_signal)
            validate_avg = _avg_return(validate_signal)
            drift = None if train_avg is None or validate_avg is None else validate_avg - train_avg
            rows.append(
                {
                    "signal": signal,
                    "train_start": train_start,
                    "train_end": train_end,
                    "validate_start": validate_start,
                    "validate_end": validate_end,
                    "train_trades": len(train_signal),
                    "train_avg_return_pct": _round2(train_avg),
                    "train_win_rate_pct": _round2(_win_rate(train_signal)),
                    "validate_trades": len(validate_signal),
                    "validate_avg_return_pct": _round2(validate_avg),
                    "validate_win_rate_pct": _round2(_win_rate(validate_signal)),
                    "performance_drift_pct": _round2(drift),
                    "evidence": "insufficient" if drift is None else "descriptive only",
                }
            )

        window_start = window_start + timedelta(days=validate_days)

    return pd.DataFrame(rows, columns=columns)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _compute_summaries(trades: list[TradeResult]) -> list[BacktestSummary]:
    signal_names = sorted({t.signal for t in trades})
    summaries: list[BacktestSummary] = []

    for signal in signal_names:
        completed = [t for t in trades if t.signal == signal and t.return_pct is not None]
        if not completed:
            summaries.append(
                BacktestSummary(
                    signal=signal,
                    total_trades=0,
                    win_count=0,
                    loss_count=0,
                    win_rate_pct=None,
                    avg_return_pct=None,
                    avg_win_pct=None,
                    avg_loss_pct=None,
                    profit_factor=None,
                    best_trade_pct=None,
                    worst_trade_pct=None,
                )
            )
            continue

        returns = [t.return_pct for t in completed]  # type: ignore[misc]
        wins = [r for r in returns if r > 0]
        losses = [r for r in returns if r <= 0]

        win_rate = len(wins) / len(returns) * 100 if returns else None
        avg_win = sum(wins) / len(wins) if wins else None
        avg_loss = sum(losses) / len(losses) if losses else None

        profit_factor: float | None = None
        if wins and losses:
            total_loss_abs = abs(sum(losses))
            if total_loss_abs > 0:
                profit_factor = sum(wins) / total_loss_abs

        summaries.append(
            BacktestSummary(
                signal=signal,
                total_trades=len(completed),
                win_count=len(wins),
                loss_count=len(losses),
                win_rate_pct=win_rate,
                avg_return_pct=sum(returns) / len(returns),
                avg_win_pct=avg_win,
                avg_loss_pct=avg_loss,
                profit_factor=profit_factor,
                best_trade_pct=max(returns),
                worst_trade_pct=min(returns),
            )
        )

    return summaries


def _as_date(value: object) -> date:
    if isinstance(value, date) and not isinstance(value, pd.Timestamp):
        return value
    return pd.Timestamp(value).date()


def _optional_float(value: object) -> float | None:
    if value is None:
        return None
    try:
        f = float(value)
        return None if not isfinite(f) else f
    except (TypeError, ValueError):
        return None


def _round2(value: float | None) -> float | None:
    return None if value is None else round(value, 2)


def _avg_return(trades: list[TradeResult]) -> float | None:
    returns = [trade.return_pct for trade in trades if trade.return_pct is not None]
    return None if not returns else float(sum(returns) / len(returns))


def _win_rate(trades: list[TradeResult]) -> float | None:
    returns = [trade.return_pct for trade in trades if trade.return_pct is not None]
    return (
        None
        if not returns
        else float(sum(1 for value in returns if value > 0) / len(returns) * 100)
    )
