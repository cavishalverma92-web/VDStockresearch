"""Read-only reconstruction of the last two reviewed end-of-day scores."""

import json
from dataclasses import dataclass
from datetime import date
from math import isclose, isfinite

import pandas as pd
from sqlalchemy import select
from sqlalchemy.orm import Session

from stock_platform.analytics.session_bars import (
    SessionGrid,
    resolve_bars,
    score_evidence,
    score_source,
)
from stock_platform.analytics.signals import scan_technical_signals
from stock_platform.analytics.technicals import add_technical_indicators
from stock_platform.data.repositories.price_daily import fetch_price_daily
from stock_platform.db.models import CompositeScoreSnapshot
from stock_platform.scoring.composite import score_stock, technical_components, technical_weight


@dataclass(frozen=True)
class Snapshot:
    day: date
    source: str
    score: float
    technical: float
    weight: float
    parts: dict[str, float]
    signals: tuple[str, ...]
    bearish: bool
    close: float
    ema50: float | None
    ema200: float | None
    rsi: float | None
    volume: float | None
    sessions: int

    def readings(self) -> dict[str, str]:
        return {
            "Signals": f"{len(self.signals)} positive",
            "Momentum": f"RSI {self.rsi:.2f}" if self.rsi is not None else "Unavailable",
            "Trend": {
                85: "Above both, in order",
                65: "Above 200-day average",
                35: "At or below 200-day average",
            }.get(self.parts.get("Trend"), "Unavailable"),
            "Volume": f"{self.volume:.2f}× average" if self.volume is not None else "Unavailable",
        }


@dataclass(frozen=True)
class Driver:
    name: str
    before: str
    after: str
    points: float
    old_value: float | None = None
    new_value: float | None = None


@dataclass(frozen=True)
class Review:
    current: Snapshot | None = None
    prior: Snapshot | None = None
    reason: str = ""

    @property
    def change(self):
        if self.prior is None or self.current is None:
            return None
        return round(self.current.score - self.prior.score, 1)

    def drivers(self) -> list[Driver]:
        old, new = self.prior, self.current
        if old is None or new is None:
            return []
        # Compare like-for-like components. Separately show the effect of
        # adding or losing inputs, which changes the denominator of the mean.
        shared = [k for k in old.parts if k in new.parts]
        before, after = old.readings(), new.readings()
        rows = [
            Driver(
                k,
                before[k],
                after[k],
                (new.parts[k] - old.parts[k]) * new.weight / len(shared),
                old.parts[k],
                new.parts[k],
            )
            for k in shared
        ]
        if old.parts.keys() != new.parts.keys():

            def shift(p):
                return sum(p.parts.values()) / len(p.parts) - sum(p.parts[k] for k in shared) / len(
                    shared
                )

            def extra(p):
                return ", ".join(k for k in p.parts if k not in shared) or "No extra inputs"

            rows.append(
                Driver("Coverage", extra(old), extra(new), new.weight * (shift(new) - shift(old)))
            )
        return sorted(rows, key=lambda x: -abs(x.points))


class UnverifiedError(ValueError):
    """Displayable explanation for a withheld comparison."""


def _list(text):
    try:
        values = json.loads(text or "null")
    except (TypeError, ValueError):
        return None
    if isinstance(values, list) and all(isinstance(v, str) for v in values):
        return values
    return None


def _replay(frame, grid, row):
    day = row.as_of_date
    if frame.empty:
        raise UnverifiedError("No saved prices are available for this score.")
    # Rebuild each horizon independently. A later split must not change a
    # prior close's raw-basis indicators or signature.
    selected = resolve_bars(frame.loc[: pd.Timestamp(day)], row.symbol, grid, end=day)
    if selected.reason:
        raise UnverifiedError(selected.reason)
    bars = selected.bars
    evidence = [v for v in (_list(row.reasons_json) or []) if v.startswith("Technical v3 inputs ")]
    if score_source(bars) != row.source or evidence != [score_evidence(bars)]:
        raise UnverifiedError(
            "The saved prices, source or scoring rules no longer match this score."
        )
    indicators = add_technical_indicators(bars)
    last = indicators.iloc[-1]
    signals = scan_technical_signals(indicators)
    active = tuple(s.name for s in signals if s.bullish)
    score = score_stock(symbol=row.symbol, fundamentals=None, technicals=last, signals=signals)
    if (
        row.score != score.score
        or any(getattr(row, key + "_score") != value for key, value in score.sub_scores.items())
        or row.active_signal_count != len(active)
        or _list(row.active_signals_json) != list(active)
    ):
        raise UnverifiedError(
            "The saved score or signal list could not be reproduced from the reviewed prices."
        )
    weight = technical_weight()
    parts = technical_components(last, signals, [], [], [])
    modeled = (1 - weight) * 50 + weight * sum(parts.values()) / len(parts)
    if not (0 <= weight <= 1 and isclose(modeled, score.score, abs_tol=0.050001)):
        raise UnverifiedError("The current breakdown does not explain the stored score.")

    def number(key):
        value = last.get(key)
        return float(value) if pd.notna(value) and isfinite(value) else None

    return Snapshot(
        day,
        row.source,
        score.score,
        score.sub_scores["technicals"],
        weight,
        parts,
        active,
        any(s.active and s.strength == "bearish" for s in signals),
        float(last.close),
        number("ema_50"),
        number("ema_200"),
        number("rsi_14"),
        number("relative_volume"),
        len(bars),
    )


def review_score(session: Session, symbol: str, grid: SessionGrid | None) -> Review:
    """Never substitute a scan, a live quote or the last available older score."""
    if grid is None or symbol not in grid.basis or symbol not in grid.actions:
        return Review(
            reason="No reviewed history for this stock. Check coverage and corporate actions in Data Health."
        )
    rows = session.scalars(
        select(CompositeScoreSnapshot).where(
            CompositeScoreSnapshot.symbol == symbol,
            CompositeScoreSnapshot.as_of_date.in_(grid.sessions[-2:]),
            CompositeScoreSnapshot.reasons_json.contains("Technical v3 inputs "),
        )
    ).all()

    def unique(day):
        matches = [r for r in rows if r.as_of_date == day]
        if len(matches) != 1:
            raise UnverifiedError(
                "Multiple saved scores need reconciliation."
                if matches
                else "No evidence-backed score was saved."
            )
        return matches[0]

    current = None
    day = grid.final
    try:
        latest = unique(day)
        frame = fetch_price_daily(session, symbol, start=grid.sessions[0], end=day)
        current = _replay(frame, grid, latest)
        if len(grid.sessions) < 2:
            return Review(current, reason="A second reviewed trading session is required.")
        day = grid.sessions[-2]
        prior = unique(day)
        if prior.source != latest.source:
            raise UnverifiedError("The two scores use different sources.")
        return Review(current, _replay(frame, grid, prior))
    except UnverifiedError as exc:
        return Review(current, reason=f"{day:%d %b %Y} · {exc}")
