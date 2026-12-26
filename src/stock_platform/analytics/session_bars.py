"""Confirmed NSE EQ sessions. No clock, weekday or provider-based inference."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from math import isfinite

import numpy as np
import pandas as pd

from stock_platform.analytics.adjustments import (
    apply_split_adjustment,
    compute_split_adjustment_factors,
)
from stock_platform.analytics.nse_sessions import LAST, check_calendar
from stock_platform.config import private_source


@dataclass(frozen=True)
class SessionGrid:
    sessions: tuple[date, ...]
    final: date
    basis: dict[str, dict[str, str]]
    # Explicit empty mapping means reviewed through final. None marks an unresolved event.
    actions: dict[str, dict[date, float | None]]
    preferred: str
    max_move_pct: float = 40.0

    def __post_init__(self):
        if (
            not self.sessions
            or self.sessions[-1] != self.final
            or tuple(sorted(set(self.sessions))) != self.sessions
        ):
            raise ValueError(
                "Expected a complete ordered calendar through the confirmed final session"
            )


def _unique_keys(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("Duplicate evidence key")
    return data


def load_grid() -> SessionGrid | None:
    """Read optional private evidence afresh. No implicit trust for legacy rows."""
    from stock_platform.config import DATA_DIR, get_settings, get_thresholds_config

    try:
        data = json.loads(
            (DATA_DIR / "raw" / "session_evidence.json").read_text(encoding="utf-8"),
            object_pairs_hook=_unique_keys,
        )
        actions = {
            s: _unique_keys([(date.fromisoformat(d), v) for d, v in items.items()])
            for s, items in data["actions"].items()
        }
        if not isinstance(data["basis"], dict) or not all(
            isinstance(v, dict) for v in data["basis"].values()
        ):
            return None
        if (
            date.fromisoformat(data["final_ist"])
            > datetime.now(timezone(timedelta(hours=5, minutes=30))).date()
        ):
            return None
        sessions = tuple(map(date.fromisoformat, data["sessions"]))
        check_calendar(sessions)
        if sessions[-1] > LAST:
            return None
        return SessionGrid(
            sessions,
            date.fromisoformat(data["final_ist"]),
            data["basis"],
            actions,
            get_settings().daily_source,
            float(
                get_thresholds_config()
                .get("data_quality", {})
                .get("max_single_day_price_move_pct", 40.0)
            ),
        )
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None


@dataclass
class Selection:
    reason: str = ""
    conflicts: tuple[date, ...] = ()
    bars: pd.DataFrame = field(default_factory=pd.DataFrame)


def bar_signature(bars: pd.DataFrame) -> str:
    """Compare the same confirmed sessions and values, ignoring fetch timestamps."""
    columns = [
        "source",
        "price_basis",
        "session_action",
        "adjustment_factor",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "original_close",
    ]
    if "observation_source" in bars:
        columns.insert(0, "observation_source")
    # Canonical numeric values make provider ints and SQLite floats comparable.
    part = bars[columns].copy()
    numeric = columns[columns.index("session_action") :]
    part[numeric] = part[numeric].astype(float)
    return sha256(part.to_csv(date_format="%Y-%m-%d", lineterminator="\n").encode()).hexdigest()


def score_source(bars: pd.DataFrame) -> str:
    """Label a reconstruction even if its last session came from the parent feed."""
    if bars.observation_source.eq("reviewed:yfinance").any():
        return "reviewed:yfinance"
    return str(bars.source.iloc[-1])


def score_evidence(bars: pd.DataFrame) -> str:
    from stock_platform.config import get_scoring_weights, get_thresholds_config

    rules = json.dumps(
        [get_scoring_weights(), get_thresholds_config()], sort_keys=True, default=str
    )
    digest = sha256((bar_signature(bars) + rules).encode()).hexdigest()
    return f"Technical v3 inputs {digest}"


def quoted_price(values, factor=1.0):
    """Remove sub-paise storage noise only on the original quoted basis.

    Never round an already-adjusted fractional price directly to paise.
    Off-grid inputs beyond float32 representation noise stay distinct.
    """
    quoted = np.asarray(values, dtype=float) * factor
    nearest = np.rint(quoted * 100) / 100
    tolerance = np.minimum(0.002, np.maximum(1e-8, np.abs(quoted) * 6e-8))
    return np.where(np.abs(quoted - nearest) <= tolerance, nearest, quoted) / factor


def resolve_bars(
    frame: pd.DataFrame,
    symbol: str,
    grid: SessionGrid | None,
    *,
    start: date | None = None,
    end: date | None = None,
) -> Selection:
    """Require one continuous source, checking overlapping sources on the same basis."""
    if grid is None:
        return Selection("Final session or calendar unverified")
    if not symbol.endswith(".NS") or symbol not in grid.actions:
        return Selection("Instrument or action history unverified")
    if frame is None or frame.empty or "source" not in frame:
        return Selection("Missing observations or source")
    rows = frame.copy()
    index = pd.DatetimeIndex(pd.to_datetime(rows.index, errors="coerce"))
    if index.tz is not None:
        index = index.tz_convert("Asia/Kolkata").tz_localize(None)
    rows.index = index.normalize()
    if rows.index.hasnans:
        return Selection("Invalid dates")
    end = end or grid.final
    start = start or max(grid.sessions[0], rows.index.min().date())
    if start not in grid.sessions or end not in grid.sessions or end < start:
        return Selection("Unknown session")
    required = pd.DatetimeIndex([d for d in grid.sessions if start <= d <= end])
    rows = rows.loc[(rows.index >= required[0]) & (rows.index <= required[-1])].sort_index()
    if not rows.index.isin(required).all():
        return Selection("Non-session observation")
    for column, key in (("symbol", symbol), ("exchange", "NSE"), ("series", "EQ")):
        if column in rows and not rows[column].eq(key).fillna(False).all():
            return Selection("Instrument mismatch")
    unresolved = "Unresolved corporate action or delisting"
    if any(d <= end for d in frame.attrs.get("delistings", ())):
        return Selection(unresolved)
    reviewed = grid.actions[symbol]
    seen = set()
    for ex, value in frame.attrs.get("recorded_actions", []):
        if start <= ex <= end:
            if ex in seen or ex not in reviewed or value is None or reviewed[ex] != value:
                return Selection(unresolved)
            seen.add(ex)
    splits = []
    for ex, factor in reviewed.items():
        if not start <= ex <= end:
            continue
        if (
            ex not in grid.sessions
            or type(factor) not in (int, float)
            or not isfinite(factor)
            or factor <= 0
        ):
            return Selection(unresolved)
        # The entry close is already on the entry day's basis.
        if ex > start:
            splits.append({"ex_date": ex, "value": factor})
    columns = ["open", "high", "low", "close", "volume"]
    if not set(columns) <= set(rows.columns) or rows.source.isna().any():
        return Selection("Missing OHLCV or source")
    rows[columns] = rows[columns].apply(pd.to_numeric, errors="coerce")
    if (
        not np.isfinite(rows[columns].to_numpy(dtype=float)).all()
        or (rows[columns] <= 0).any().any()
        or (rows.high < rows[["open", "close"]].max(axis=1)).any()
        or (rows.low > rows[["open", "close"]].min(axis=1)).any()
    ):
        return Selection("Invalid OHLCV or unknown volume")
    rows["observation_source"] = rows.source
    # The manual override is confined to its reviewed parent stream. It
    # cannot bridge a provider switch, and its origin survives in the signature.
    manual = rows.source.eq("reviewed:yfinance")
    if manual.any():
        bases = grid.basis.get(symbol, {})
        if not bases.get("yfinance") or bases.get("reviewed:yfinance") != bases["yfinance"]:
            return Selection("Manual correction basis unverified")
        rows.loc[manual, "source"] = "yfinance"
    sources = {}
    for source, group in rows.groupby("source"):
        if group.index.has_duplicates:
            return Selection(
                "Duplicate source session", tuple(group.index[group.index.duplicated()].date)
            )
        basis = grid.basis.get(symbol, {}).get(source)
        if source not in ("kite", "yfinance", "manual_review") and not private_source(source):
            return Selection("Unverified source")
        if basis not in ("raw", "split_adjusted"):
            return Selection("Unverified price basis")
        group = group.copy()
        factors = 1.0
        if basis == "split_adjusted":
            # Only translate to the original quote unit for precision handling.
            # A post-horizon action must not restate a raw study's prices.
            events = [
                {"ex_date": ex, "value": v}
                for ex, v in reviewed.items()
                if start < ex <= grid.final and type(v) in (int, float) and isfinite(v) and v > 0
            ]
            factors = compute_split_adjustment_factors(group.index, pd.DataFrame(events)).to_numpy()
            if not np.isfinite(factors).all() or (factors <= 0).any():
                return Selection("Invalid adjustment basis")
        for column in columns[:-1]:
            group[column] = quoted_price(group[column], factors)
        adjusted = apply_split_adjustment(group, pd.DataFrame(splits) if basis == "raw" else None)
        adjusted["original_close"] = group.close
        adjusted["quote_factor"] = factors
        adjusted["price_basis"] = basis
        adjusted["session_action"] = [reviewed.get(d) for d in adjusted.index.date]
        if (
            not np.isfinite(adjusted[columns].to_numpy(dtype=float)).all()
            or (adjusted[columns] <= 0).any().any()
        ):
            return Selection("Invalid adjusted observations")
        sources[source] = adjusted
    if not sources:
        return Selection("Missing sessions")
    if len(sources) > 1:
        differences = (
            pd.concat([g[columns] for g in sources.values()])
            .groupby(level=0)
            .nunique()
            .gt(1)
            .any(axis=1)
        )
        if differences.any():
            return Selection(
                "Conflicting source observations", tuple(differences[differences].index.date)
            )
    complete = [s for s, g in sources.items() if g.index.equals(required)]
    if not complete:
        return Selection("Missing session or source switch")
    if len(complete) > 1 and grid.preferred not in complete:
        return Selection("Ambiguous source")
    selected = sources[grid.preferred if grid.preferred in complete else complete[0]]
    if (selected.close.pct_change().abs() * 100 > grid.max_move_pct).any():
        return Selection("Unexplained price discontinuity after adjustment")
    return Selection(bars=selected)
