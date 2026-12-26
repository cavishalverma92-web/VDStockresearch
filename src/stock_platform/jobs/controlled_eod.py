"""Prepare immutable five-name private imports, with no provider writes or fallback."""

import csv
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path

import pandas as pd

from stock_platform.analytics.nse_sessions import FIRST, LAST, check_calendar
from stock_platform.analytics.session_bars import resolve_bars, score_evidence
from stock_platform.config import get_settings, is_csv_source
from stock_platform.data.providers.market_data_provider import _checked_frame
from stock_platform.data.providers.private_eod import FIELDS, HEADER, PILOT, EodError
from stock_platform.data.repositories.price_daily import fetch_price_daily


@dataclass(frozen=True)
class Proposal:
    symbol: str
    bars: pd.DataFrame
    additions: pd.DataFrame
    evidence: str


def check_window(grid, day):
    now = datetime.now(timezone(timedelta(hours=5, minutes=30)))
    if (
        not grid
        or grid.final != day
        or not FIRST <= grid.sessions[0] <= day <= LAST
        or day > now.date()
        or (day == now.date() and now.hour < 16)
    ):
        raise EodError("CONFIRMED_CALENDAR_REQUIRED")
    try:
        check_calendar(grid.sessions)
    except ValueError:
        raise EodError("CONFIRMED_CALENDAR_REQUIRED") from None


def csv_digest(source):
    if not is_csv_source(source):
        return ""
    cfg = get_settings()
    if not cfg.eod_csv_rights_confirmed:
        raise EodError("CSV_RIGHTS_REQUIRED")
    try:
        return sha256((Path(cfg.raw_dir) / "private_eod.csv").read_bytes()).hexdigest()
    except OSError:
        raise EodError("CSV_REQUIRED") from None


def collect(provider, grid):
    """No database lock is held over network requests."""
    cfg = get_settings()
    source = provider.provider_name
    if cfg.app_env.lower() == "production" or source != cfg.daily_source:
        raise EodError("PRIVATE_SOURCE_NOT_SELECTED")
    initial = csv_digest(source)
    if initial:
        with (Path(cfg.raw_dir) / "private_eod.csv").open(
            encoding="utf-8-sig", newline=""
        ) as stream:
            rows = csv.DictReader(stream, strict=True)
            if rows.fieldnames != HEADER:
                raise EodError("INVALID_CSV_COLUMNS")
            sessions = {str(day) for day in grid.sessions}
            for row in rows:
                if row["date"] not in sessions:
                    raise EodError("UNREVIEWED_CSV_DATE")
    frames = {}
    for name in PILOT:
        frame = provider.get_ohlcv(name, start=grid.sessions[0], end=grid.final)
        if (
            frame.attrs.get("source") != source
            or frame.attrs.get("fallback_reason")
            or not {"source", "exchange", "symbol", "series"} <= set(frame.columns)
        ):
            raise EodError("UNVERIFIED_SOURCE_OR_INSTRUMENT")
        frame = _checked_frame(
            frame.copy(), name, source, grid.sessions[0], grid.final, "1d", grid.final
        )
        if tuple(frame.index.date) != grid.sessions:
            raise EodError("INCOMPLETE_OR_UNEXPECTED_SESSIONS")
        if resolve_bars(frame, name, grid).reason:
            raise EodError("CHECK_SOURCE_BASIS_ACTIONS_AND_HISTORY")
        frames[name] = frame
    if csv_digest(source) != initial:
        raise EodError("CSV_CHANGED_DURING_PREVIEW")
    return frames, initial


def prepare(session, source, grid, frames, file_digest):
    proposals = []
    for name, frame in frames.items():
        saved = fetch_price_daily(session, name, start=grid.sessions[0], end=grid.final)
        same = saved.loc[saved.source == source]
        if same.index.has_duplicates or not same.index.isin(frame.index).all():
            raise EodError("CONFLICT_WITH_REVIEWED_HISTORY")
        if (
            len(same)
            and not (frame.loc[same.index, FIELDS].to_numpy() == same[FIELDS].to_numpy()).all()
        ):
            raise EodError("CONFLICT_WITH_REVIEWED_HISTORY")
        additions = frame.loc[~frame.index.isin(same.index)]
        # collect() already checked NSE/EQ on every incoming bar. Match the
        # persisted schema so concat cannot introduce null exchange/series
        # fields for existing rows that never stored these optional columns.
        combined = (
            pd.concat([saved, additions], join="inner")
            if len(saved) and len(additions)
            else (saved if len(saved) else frame).copy()
        )
        combined.attrs = dict(saved.attrs)
        selection = resolve_bars(combined, name, grid, start=grid.sessions[0])
        if selection.reason or not selection.bars.source.eq(source).all():
            raise EodError("CONFLICT_WITH_REVIEWED_HISTORY")
        proposals.append(Proposal(name, selection.bars, additions, score_evidence(selection.bars)))
    # Include raw observations, reviewed actions/basis, rules, source and proposed
    # changes. Never include credentials or DB connection information.
    data = [source, file_digest, str(grid.final), grid.max_move_pct]
    for p in proposals:
        data.append(
            [
                p.symbol,
                PILOT[p.symbol],
                p.evidence,
                frames[p.symbol][FIELDS].to_csv(),
                list(map(str, p.additions.index.date)),
                sorted(grid.basis[p.symbol].items()),
                sorted((str(d), v) for d, v in grid.actions[p.symbol].items()),
            ]
        )
    return proposals, sha256(json.dumps(data, allow_nan=False).encode()).hexdigest()
