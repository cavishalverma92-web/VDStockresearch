"""Shared stock input, fetch, validation, and scoring context."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import pandas as pd
import streamlit as st
from sqlalchemy.exc import SQLAlchemyError

from stock_platform.analytics import session_bars
from stock_platform.analytics.session_bars import resolve_bars, score_source
from stock_platform.analytics.signals import scan_technical_signals
from stock_platform.analytics.signals.audit import save_signal_audit
from stock_platform.analytics.technicals import add_technical_indicators
from stock_platform.config import get_settings, get_universe_config
from stock_platform.data.providers import MarketDataProvider
from stock_platform.data.providers.private_eod import EodError
from stock_platform.data.repositories.price_daily import fetch_price_daily, resolve_direct_bars
from stock_platform.data.validators import OHLCVValidationError, validate_ohlcv
from stock_platform.data.validators.ohlcv_validator import ValidationReport
from stock_platform.db import get_session
from stock_platform.ui.components.common import (
    DEMO_HISTORY_DAYS,
    desk_link,
    hosted_demo_requires_review,
    normalize_user_symbol,
    research_universe_options,
)
from stock_platform.utils.logging import get_logger

log = get_logger(__name__)


def load_grid() -> session_bars.SessionGrid | None:
    """Resolve the current evidence reader when a page runs, including on reruns."""
    return session_bars.load_grid()


@dataclass(frozen=True)
class StockInputs:
    symbol: str
    start: date
    end: date
    portfolio_value: float


@dataclass(frozen=True)
class StockContext:
    inputs: StockInputs
    df: pd.DataFrame
    report: ValidationReport
    technical_df: pd.DataFrame
    latest_technical: pd.Series
    signals: list[Any]
    price_source: str
    price_provider_label: str
    fallback_reason: str
    saved_signal_count: int


def render_stock_inputs() -> StockInputs:
    settings = get_settings()
    universe = get_universe_config()
    starter = universe.get("starter_watchlist", ["RELIANCE.NS"])
    jumped = st.session_state.get("research_symbol")
    options = research_universe_options(extra=[jumped] if jumped else None) or list(starter)
    if jumped in options:
        default_index = options.index(jumped)
    elif starter and starter[0] in options:
        default_index = options.index(starter[0])
    else:
        default_index = 0

    ticker, controls = st.columns([2, 1], vertical_alignment="bottom")
    raw = ticker.selectbox(
        "Stock ticker",
        key="stock_research_ticker",
        options=options,
        index=default_index,
        accept_new_options=True,
        placeholder="Search or enter a ticker",
        help="Enter an NSE symbol such as TCS or TCS.NS.",
    )
    symbol, note = normalize_user_symbol(raw or "")
    if not symbol:
        st.info("Choose a stock to begin.")
        st.stop()
    if note:
        st.caption(note)
    st.session_state["research_symbol"] = symbol
    today = date.today()
    history_days = DEMO_HISTORY_DAYS if hosted_demo_requires_review() else 5 * 365
    with controls.popover("Dates & sizing", icon=":material/tune:", width="stretch"):
        start = st.date_input(
            "Start date",
            value=today - timedelta(days=history_days),
            max_value=today - timedelta(days=1),
        )
        end = st.date_input(
            "End date", value=today, min_value=start + timedelta(days=1), max_value=today
        )
        portfolio_value = st.number_input(
            "Example capital (₹)",
            min_value=0.0,
            value=1_000_000.0,
            step=50_000.0,
            help="Used only for educational position sizing.",
        )
        st.caption(
            f"Price source · {settings.daily_source}   /   Accounts · {settings.provider_fundamentals}"
        )

    return StockInputs(symbol=symbol, start=start, end=end, portfolio_value=portfolio_value)


def load_stock_context(inputs: StockInputs) -> StockContext:
    provider = MarketDataProvider()
    saved_history = False
    with st.spinner(f"Loading {inputs.symbol}..."):
        try:
            df = provider.get_ohlcv(symbol=inputs.symbol, start=inputs.start, end=inputs.end)
        except EodError as exc:
            st.warning(
                get_settings().daily_setup
                or f"Daily provider unavailable ({exc}). Checking saved prices."
            )
            try:
                with get_session() as session:
                    df = fetch_price_daily(
                        session, inputs.symbol, start=inputs.start, end=inputs.end
                    )
            except SQLAlchemyError:
                st.error("No price data available. Check local database setup in Data Health.")
                st.stop()
            saved_history = True
        except RuntimeError as exc:
            if hosted_demo_requires_review():
                st.warning(
                    f"No usable price history for **{inputs.symbol}** in this range. "
                    "Try a shorter period under Dates & sizing or check availability in Data Health."
                )
            elif str(exc) == "YAHOO_MISSING_CONFIRMED_CLOSE":
                st.error(
                    "No price data for the confirmed close. The Yahoo reply ended early or lacked a complete bar."
                )
                st.info("Check the saved session on Market Today or source setup in Data Health.")
            else:
                st.error(f"No price data passed provider checks for **{inputs.symbol}**.")
            st.stop()
        except Exception:  # noqa: BLE001
            log.warning("Download failed for {}: {}", inputs.symbol, "FAILED")
            st.error(f"Could not fetch data for **{inputs.symbol}**")
            st.stop()

    if df.empty:
        st.info(
            f"No prices for **{inputs.symbol}** in this range. Try another ticker, widen the dates or check the saved coverage."
        )
        desk_link("80_data_health", "Check price coverage", "health_and_safety")
        st.stop()

    if saved_history:
        saved_selection = resolve_bars(df, inputs.symbol, load_grid())
        if saved_selection.reason:
            st.warning(saved_selection.reason)
            st.dataframe(df.tail(60))
            st.stop()
        df = saved_selection.bars
    try:
        report = validate_ohlcv(df, symbol=inputs.symbol, raise_on_error=False)
    except OHLCVValidationError:
        st.error("Data quality failure")
        st.stop()

    if saved_history:
        st.caption(
            f"Showing saved history through {df.index[-1].date()}. No new observation will be recorded."
        )
        selection = saved_selection
    else:
        st.caption("Direct provider history, separate from saved close snapshots")
        selection = resolve_direct_bars(df, inputs.symbol, load_grid())
    if selection.reason or not report.ok:
        if report.ok and hosted_demo_requires_review():
            st.info(
                "Provider preview only. The public demo cannot verify final closing prices "
                "or corporate actions, so the chart and signals are unavailable."
            )
            preview = df.tail(60)[["open", "high", "low", "close", "volume"]].copy()
            preview.index = preview.index.strftime("%d %b %Y")
            st.caption(f"{inputs.symbol} · yfinance · Last {len(preview)} rows · Prices in INR")
            st.table(preview.rename_axis("Date").rename(columns=str.title))
            st.stop()
        st.warning(selection.reason or "Invalid prices. Technical analysis withheld.")
        st.dataframe(df.tail(60))
        st.stop()
    df = selection.bars
    technical_df = add_technical_indicators(df)
    latest = technical_df.iloc[-1]
    signals = scan_technical_signals(df)
    price_source = score_source(df)
    label = str(df.attrs.get("provider_label") or price_source)
    if saved_history:
        label = f"Saved history ({price_source})"
    warning = (
        "Provider fallback used" if df.attrs.get("fallback_reason") or provider.last_warning else ""
    )

    try:
        saved = (
            0
            if saved_history
            else save_signal_audit(
                inputs.symbol, technical_df, signals, source=price_source, count_repeat=False
            )
        )
    except ValueError:
        saved = 0
        st.warning(
            "Revised signal evidence. Showing the current calculation. The first observation was preserved and this revision was not saved."
        )
    except Exception:  # noqa: BLE001
        saved = 0
        st.warning("Could not save this signal observation.")
        log.warning("Could not save signal audit for {}: {}", inputs.symbol, "FAILED")

    return StockContext(
        inputs=inputs,
        df=df,
        report=report,
        technical_df=technical_df,
        latest_technical=latest,
        signals=signals,
        price_source=price_source,
        price_provider_label=label,
        fallback_reason=warning,
        saved_signal_count=saved,
    )
