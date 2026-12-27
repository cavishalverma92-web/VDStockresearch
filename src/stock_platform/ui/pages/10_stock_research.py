"""Stock Research page."""

from __future__ import annotations

import streamlit as st
from sqlalchemy import inspect

from stock_platform.analytics.scanner.watchlist import add_symbols_to_watchlist
from stock_platform.data.repositories.fundamentals import (
    fetch_fundamentals_annual,
    fetch_fundamentals_quarterly,
)
from stock_platform.db import get_engine, get_session
from stock_platform.ui.components.common import (
    active_signal_names,
    desk_link,
    format_currency,
    format_number,
    help_text,
    hosted_demo_requires_review,
    position_size,
    render_sparkline,
    risk_per_share,
)
from stock_platform.ui.components.layout import render_page_shell
from stock_platform.ui.components.price_chart import build_price_chart
from stock_platform.ui.components.research_brief import render_brief
from stock_platform.ui.components.stock_context import load_stock_context, render_stock_inputs

render_page_shell(
    "Stock Research",
    "Start with the saved closes. Chart dates and provider quotes are separate from the research brief.",
)
inputs = render_stock_inputs()
brief, prices, tab_tech, accounts = st.tabs(
    ["Research brief", "Price chart", "Signals & indicators", "Financial statements"]
)
with brief:
    render_brief(inputs.symbol)
with accounts:
    desk_link("15_financial_research", "Open reviewed company results", "account_balance")
    st.subheader("Saved accounts · unverified")
    if inputs.symbol == "INFY.NS":
        st.warning(
            "Some older Infosys rows labelled INR match reported US dollar figures. Do not use them for rupee comparisons."
        )
    elif inputs.symbol == "RELIANCE.NS":
        st.warning(
            "Older Reliance revenue may exclude excise duty. Use Financial Research for revenue from operations on the reported basis."
        )
    elif inputs.symbol in {"HDFCBANK.NS", "ICICIBANK.NS"}:
        st.warning(
            "A bank’s generic revenue field cannot stand in for net interest income. Check the reporting scope before comparing profits."
        )
    st.caption(
        "These are separate provider rows. Units, currency and scope may be wrong. They are excluded from scoring. A fiscal period end is not an announcement date. The legacy leverage measure is total liabilities / book equity."
    )
    with get_session() as session:
        for label, reader in (
            ("Annual", fetch_fundamentals_annual),
            ("Quarterly", fetch_fundamentals_quarterly),
        ):
            if not inspect(get_engine()).has_table("fundamentals_" + label.lower()):
                st.info(f"No saved {label.lower()} statements.")
                continue
            frame = reader(session, inputs.symbol)
            st.markdown(f"**{label}**")
            if frame.empty:
                st.info("No saved statements.")
            else:
                if frame.source.nunique() != 1:
                    st.warning("Multiple sources. Reconcile before comparison.")
                st.dataframe(frame, hide_index=True)
if hosted_demo_requires_review():
    with tab_tech:
        st.info(
            "Signals need verified closing prices and corporate actions. "
            "This public demo can only show a provider preview under Price chart."
        )
with prices:
    ctx = load_stock_context(inputs)
    symbol = inputs.symbol
    df = ctx.df
    latest = df.iloc[-1]
    prev = df.iloc[-2] if len(df) > 1 else latest
    pct = ((latest["close"] - prev["close"]) / prev["close"]) * 100 if prev["close"] else 0.0

    c1, c2, c3 = st.columns([1, 1, 1])
    with c1:
        st.metric(
            symbol, f"₹{latest['close']:,.2f}", f"{pct:+.2f}% vs prior bar" if len(df) > 1 else None
        )
    with c2:
        spark_color = "#10B981" if pct >= 0 else "#EF4444"
        render_sparkline(df["close"].tail(60), color=spark_color, height=64)
        st.caption("Close · last 60 bars")
    with c3:
        st.metric(
            "Price date · IST",
            df.index[-1].strftime("%Y-%m-%d"),
            help=f"{len(df):,} rows · {ctx.price_provider_label}",
        )

    if ctx.fallback_reason:
        st.warning(ctx.fallback_reason)

    active = active_signal_names(ctx.signals)
    if ctx.report.errors or ctx.report.warnings:
        dq_label = (
            f"Data quality · {len(ctx.report.errors)} errors · {len(ctx.report.warnings)} warnings"
        )
        with st.expander(dq_label, expanded=bool(ctx.report.errors)):
            for warning in ctx.report.warnings:
                st.warning(warning)
            for error in ctx.report.errors:
                st.error(error)

    st.caption(f"{ctx.price_source} · {len(active)} active signals")
    watch_col, watch_note_col, chart_options = st.columns([1, 1, 1])
    with watch_col:
        if st.button(
            "Add to Watchlist",
            type="primary",
            key="stock_research_add_watchlist",
            width="stretch",
            icon=":material/bookmark_add:",
        ):
            reason = f"Technical review {df.index[-1].date()} ({ctx.price_source})"
            tags = ["stock-research", *active[:3]]
            notes = "Verify accounts and announcement dates independently."
            added = add_symbols_to_watchlist(
                [symbol],
                source_universe="stock_research",
                reason=reason,
                review_status="watch",
                tags=", ".join(tags),
                notes=notes,
            )
            st.success(f"Saved {added} research candidate to Watchlist.")
    with watch_note_col:
        desk_link("30_watchlist", "Open watchlist", "bookmark")

    available_signals = {signal.name: signal for signal in ctx.signals if signal.bullish}
    with chart_options.popover(
        "Chart options", icon=":material/candlestick_chart:", width="stretch"
    ):
        st.caption("Candlesticks and the 50-day moving average are always shown.")
        show_volume = st.checkbox("Volume", value=True)
        show_20 = st.checkbox("20 EMA", value=False)
        show_200 = st.checkbox("200 EMA", value=False)
        show_bb = st.checkbox("Bollinger Bands", value=False)
        show_52w = st.checkbox("52W levels", value=False)
        level = st.selectbox(
            "Signal levels",
            ["None", *available_signals],
            help="Choose one signal at a time to keep chart labels readable.",
            disabled=not available_signals,
        )
    active_signals = [available_signals[level]] if level in available_signals else []
    fig = build_price_chart(
        df,
        ctx.technical_df,
        symbol=symbol,
        source_label=ctx.price_provider_label,
        show_20_ema=show_20,
        show_200_ema=show_200,
        show_bollinger=show_bb,
        show_52w=show_52w,
        show_volume=show_volume,
        active_signals=active_signals,
        event_markers=[],
        freshness_note="fallback used" if ctx.fallback_reason else None,
    )
    # The header already shows the ticker, source and date. Reserve the chart
    # header for the time-range controls, including on narrow screens.
    fig.update_layout(title_text="", margin_t=52)
    st.plotly_chart(fig, width="stretch")

with tab_tech:
    st.caption(f"{symbol} · {df.index[-1].date()} IST · {ctx.price_source}")
    latest_t = ctx.latest_technical
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("RSI 14", format_number(latest_t.get("rsi_14")), help=help_text("RSI 14"))
    m2.metric("MACD", format_number(latest_t.get("macd")), help=help_text("MACD"))
    m3.metric("ATR 14", format_currency(latest_t.get("atr_14")), help=help_text("ATR 14"))
    m4.metric(
        "Relative volume",
        format_number(latest_t.get("relative_volume")),
        help=help_text("Relative volume"),
    )
    if "rsi_14" in ctx.technical_df.columns:
        rsi_series = ctx.technical_df["rsi_14"].tail(60)
        latest_rsi = rsi_series.dropna().iloc[-1] if not rsi_series.dropna().empty else None
        rsi_color = (
            "#EF4444"
            if latest_rsi is not None and (latest_rsi >= 70 or latest_rsi <= 30)
            else "#2563EB"
        )
        render_sparkline(rsi_series, color=rsi_color, height=56)
        st.caption("RSI 14 · last 60 bars (red zones: <30 oversold, >70 stretched)")
    signal_rows = [
        {
            "Signal": signal.name,
            "Status": "Bearish"
            if signal.strength == "bearish"
            else "Active"
            if signal.active
            else "Inactive",
            "Trigger": signal.trigger_price,
            "Entry low": signal.entry_zone_low,
            "Entry high": signal.entry_zone_high,
            "Stop-loss": signal.stop_loss,
            "Target": signal.target_price,
            "R/R": signal.risk_reward,
            "Risk / share": risk_per_share(signal),
            "Position size": position_size(signal, inputs.portfolio_value),
            "Detail": signal.detail,
        }
        for signal in ctx.signals
    ]
    st.dataframe(signal_rows, width="stretch", hide_index=True)
    st.caption(f"Saved {ctx.saved_signal_count} signal observations from this run.")
