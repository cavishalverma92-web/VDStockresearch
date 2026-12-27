"""Backtests page."""

from __future__ import annotations

import streamlit as st
from sqlalchemy.exc import SQLAlchemyError

from stock_platform.analytics.backtest import (
    filter_events_by_index_membership,
    run_signal_backtest,
    run_walk_forward_validation,
    summaries_to_frame,
    trades_to_frame,
)
from stock_platform.analytics.session_bars import load_grid
from stock_platform.analytics.signals.audit import fetch_signal_event_export
from stock_platform.data.repositories.price_daily import fetch_price_daily
from stock_platform.db import get_engine, get_session
from stock_platform.ops import build_data_health_report
from stock_platform.ui.components.common import HOSTED_REVIEW_NOTE, is_hosted_demo_mode
from stock_platform.ui.components.layout import render_page_shell

render_page_shell(
    "Backtests",
    "Explore what happened after saved signals. Returns use the same close and exclude costs and dividends. Strategy scans are outside this study.",
)

left, right = st.columns(2)
symbol = left.text_input("Stock (optional)", placeholder="Leave blank for all or enter TCS.NS")
holding_days = right.select_slider(
    "Trading sessions after signal", options=[5, 10, 20, 60], value=20
)
grid = load_grid()
needs_review = grid is None and is_hosted_demo_mode()
if needs_review:
    st.info(HOSTED_REVIEW_NOTE)
elif grid is None:
    st.warning("Outcomes unavailable without confirmed sessions, price basis and action history.")
else:
    st.caption(f"Confirmed through {grid.final} IST • comparable saved closes only")
membership_filter = st.checkbox(
    "Filter by Nifty 50 membership on signal date",
    value=False,
    disabled=needs_review,
    help=(
        "Use the index_membership_history table so signals are tested only when the stock "
        "belonged to Nifty 50 on that signal date."
    ),
)
scope_symbol = symbol.strip().upper() or None
health_report = build_data_health_report()
membership = health_report.index_membership_coverage

if membership_filter:
    if membership is None or membership.active_members == 0:
        st.error(
            "No active Nifty 50 membership snapshot is available yet. Run "
            "`scripts\\refresh_index_membership.ps1 -Universe nifty_50` first."
        )
    elif membership.warning:
        st.warning(membership.warning)
    st.caption(
        "Membership-aware backtests reduce survivorship bias. Full historical accuracy still "
        "depends on importing archived index constituent files."
    )

if st.button("Run backtest", type="primary", disabled=needs_review):
    events = fetch_signal_event_export(symbol=scope_symbol, active_only=True)
    if events.empty:
        st.info("No active signal events saved yet. Open Stock Research for a few symbols first.")
        st.stop()
    original_event_count = len(events)
    st.caption(
        f"All {original_event_count:,} saved active observations in this selection before membership filtering. Raw prices adjusted through each exit only. Provider-adjusted history retains its supplied basis."
    )
    excluded_event_count = 0
    if membership_filter:
        if membership is None or membership.active_members == 0:
            st.stop()
        engine = get_engine()
        with get_session(engine) as session:
            events = filter_events_by_index_membership(events, session, "Nifty 50")
        excluded_event_count = original_event_count - len(events)
        st.info(
            f"Nifty 50 membership filter excluded {excluded_event_count} of "
            f"{original_event_count} active signal event(s)."
        )
        if events.empty:
            st.warning("No signal events remain after the Nifty 50 membership filter.")
            st.stop()
    prices = {}
    if grid:
        for name in events.symbol.unique():
            try:
                with get_session(get_engine()) as session:
                    prices[name] = fetch_price_daily(
                        session, name, start=grid.sessions[0], end=grid.final
                    )
            except SQLAlchemyError:
                continue
    trades, summaries = run_signal_backtest(events, prices, holding_days, grid=grid)
    frame = trades_to_frame(trades)
    for column, status in zip(
        st.columns(4), ("completed", "pending", "unavailable", "unresolved"), strict=True
    ):
        column.metric(status.title(), int(frame.status.eq(status).sum()))
    st.caption(
        "Pending observations need more sessions. Unavailable or unresolved observations are excluded from the return summary."
    )
    if frame.status.eq("completed").any():
        st.subheader("Completed observations by signal")
        st.dataframe(summaries_to_frame(summaries), hide_index=True)
        windows = run_walk_forward_validation(trades)
        if windows.empty:
            st.info("Insufficient evidence for walk-forward comparison.")
        else:
            st.dataframe(windows, hide_index=True)
    st.subheader("Observations and exclusions")
    st.dataframe(frame, hide_index=True)
    st.download_button(
        "Download observations", frame.to_csv(index=False), file_name="observations.csv"
    )
