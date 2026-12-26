"""Market Today dashboard."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from stock_platform.analytics.flows import compute_institutional_flow_snapshots
from stock_platform.analytics.scanner import fetch_latest_strategy_scan, top_clean_strategy_hits
from stock_platform.config import get_settings
from stock_platform.data.providers import MarketDataProvider
from stock_platform.data.repositories import fetch_market_flows
from stock_platform.db import get_session
from stock_platform.ops import build_market_today_summary
from stock_platform.ui.components.close_summary import close_board
from stock_platform.ui.components.common import (
    desk_link,
    render_hosted_demo_empty_state,
    research_pick_button,
    research_search,
)
from stock_platform.ui.components.layout import render_page_shell
from stock_platform.ui.components.research_brief import load_reviews, score_rows

render_page_shell("Market Today", "Compare saved closes and see which stocks need a closer look.")

summary = build_market_today_summary()
health = summary.health
latest_run = health.recent_refresh_runs[0] if health.recent_refresh_runs else None
breadth = summary.breadth
settings = get_settings()
price_coverage = health.price_coverage
latest_strategy_run = fetch_latest_strategy_scan()
top_strategy_hits = top_clean_strategy_hits(latest_strategy_run, limit=5)

st.html(close_board(breadth, price_coverage, health.stale_total, len(summary.upcoming_events)))
if not price_coverage or not price_coverage.total_rows:
    render_hosted_demo_empty_state(page="Market Today")

if breadth.exclusions:
    with st.expander(f"Why {breadth.excluded} stocks were excluded"):
        st.caption(f"{breadth.stale} stale · {breadth.conflicted} conflicting. Counts can overlap.")
        st.dataframe(pd.DataFrame(breadth.exclusions, columns=["Stock", "Reason"]), hide_index=True)

if summary.provider_health.color == "red":
    st.error(summary.provider_health.detail)
elif latest_run and summary.provider_health.color != "green":
    st.warning(summary.provider_health.detail)
if settings.daily_setup:
    st.caption(f"New prices on hold · {settings.daily_setup}")
elif breadth.latest_trade_date is None:
    st.caption("Open Data Health to check coverage and confirm the trading dates.")

research_search()
check, saved, scan = st.columns(3)
with check:
    desk_link("80_data_health", "Check data", "health_and_safety")
with saved:
    desk_link("30_watchlist", "View watchlist", "bookmark")
with scan:
    desk_link("25_strategy_scanner", "Scan saved prices", "filter_alt")

st.subheader("Research queue")
st.caption(
    "Up to five scores and five changes. The main driver is the largest contribution, before offsets and rounding. Select a stock to see the full explanation."
)
reviews = load_reviews([*summary.top_attention.symbol, *summary.score_movers.symbol], breadth.grid)
if summary.score_movers.empty:
    improving = weakening = pd.DataFrame()
else:
    changes = summary.score_movers.symbol.map(lambda s: reviews[s].change)
    improving = summary.score_movers[changes.fillna(0) > 0]
    weakening = summary.score_movers[changes.fillna(0) < 0]

tab_top, tab_up, tab_down, tab_events, tab_strategy = st.tabs(
    ["Scores", f"Rising ({len(improving)})", f"Falling ({len(weakening)})", "Events", "Strategies"]
)
with tab_top:
    if summary.top_attention.empty:
        st.info(
            "No scores match the reviewed close and current rules. Check the dates and exclusions in Data Health."
        )
    else:
        research_pick_button(score_rows(summary.top_attention, reviews), key="market_attention")
with tab_up:
    if improving.empty:
        st.info("No score increases in the available comparisons.")
    else:
        research_pick_button(score_rows(improving, reviews), key="market_score_up")
with tab_down:
    if weakening.empty:
        st.info("No score decreases in the available comparisons.")
    else:
        research_pick_button(score_rows(weakening, reviews), key="market_score_down")
with tab_events:
    st.caption("Upcoming events are unverified. Check company filings before relying on a date.")
    if summary.upcoming_events.empty:
        st.info("No saved events in the next five weekdays.")
    else:
        research_pick_button(summary.upcoming_events, key="market_events")

with tab_strategy:
    st.caption(
        "Historical matches from the latest strategy scan. Check the scan date before using them."
    )
    if latest_strategy_run is None:
        st.info("No saved scan yet. Check the price dates, then choose Scan saved prices.")
    elif top_strategy_hits.empty:
        st.warning(
            "Latest strategy scan has no clean, liquid setups after default trust filters. "
            "Open Strategy Scanner to review warnings manually."
        )
    else:
        st.caption(
            f"From strategy scan #{latest_strategy_run.id} on {latest_strategy_run.created_at}. "
            "Only Good data + Pass liquidity rows are shown here."
        )
        research_pick_button(top_strategy_hits, key="market_strategy_setups")


with st.expander("Data sources and refresh history"):
    st.write(f"Selected daily source · {settings.daily_source}")
    st.write(summary.provider_health.detail)
    st.caption("A completed job alone cannot confirm a final close.")
    if latest_run:
        st.caption(
            f"Run #{latest_run.run_id} · {latest_run.status} · {latest_run.successful_symbols} successful · {latest_run.failed_symbols} failed"
        )
    if price_coverage and price_coverage.total_rows:
        st.dataframe(
            pd.DataFrame(
                [
                    {"Source": src, "Rows": n, "Share": f"{n / price_coverage.total_rows:.1%}"}
                    for src, n in sorted(
                        price_coverage.by_source.items(), key=lambda pair: pair[1], reverse=True
                    )
                ]
            ),
            hide_index=True,
        )
    if health.composite_score_coverage:
        st.caption(
            f"{health.composite_score_coverage.total_rows:,} historical score rows across dates and sources."
        )

with st.expander("Stale stocks and live index check"):
    left, right = st.columns([2, 1])

    with left:
        if summary.stale_symbols.empty:
            st.success("No stale persisted symbols at the current threshold.")
        else:
            st.warning(f"{summary.health.stale_total} stale symbol(s) need refresh.")
            st.dataframe(summary.stale_symbols, width="stretch", hide_index=True)

    with right:
        st.caption("Optional: live index check via provider router.")
        if st.button(
            "Refresh live index snapshot",
            disabled=settings.daily_source not in ("kite", "yfinance"),
        ):
            provider = MarketDataProvider()
            try:
                snapshot = provider.get_ltp(["NIFTY 50", "NIFTY BANK", "NIFTY MIDCAP 100"])
            except Exception as exc:  # noqa: BLE001
                snapshot = pd.DataFrame()
                st.warning(f"Live index snapshot unavailable: {type(exc).__name__}")
            if snapshot.empty:
                st.info("No live index rows returned.")
            else:
                safe_cols = [
                    c
                    for c in [
                        "symbol",
                        "exchange",
                        "ltp",
                        "kind",
                        "prior_close",
                        "effective_date",
                        "source",
                    ]
                    if c in snapshot
                ]
                st.dataframe(snapshot[safe_cols], width="stretch", hide_index=True)


with st.expander("Institutional flows"):
    st.caption("Provisional NSE cash market activity in crore rupees.")
    try:
        with get_session() as _flow_session:
            flows_frame = fetch_market_flows(_flow_session, source="nse")
    except Exception as _exc:  # noqa: BLE001
        flows_frame = pd.DataFrame()
        st.warning(f"Could not load institutional flows: {type(_exc).__name__}")

    if flows_frame.empty:
        st.info(
            "No institutional flows saved yet. Run "
            "`python -m stock_platform.jobs.refresh_market_flows` to fetch the latest."
        )
    else:
        snapshots = compute_institutional_flow_snapshots(flows_frame)
        fii = snapshots.get("FII")
        dii = snapshots.get("DII")
        f1, f2, f3, f4 = st.columns(4)
        f1.metric(
            "FII latest net (Cr)",
            "N/A" if fii is None or fii.latest_net_cr is None else f"{fii.latest_net_cr:+,.0f}",
            help=f"As of {fii.latest_date.date() if fii and fii.latest_date is not None else 'N/A'}",
        )
        f2.metric(
            "FII 5d net (Cr)",
            "N/A"
            if fii is None or fii.rolling_5d_net_cr is None
            else f"{fii.rolling_5d_net_cr:+,.0f}",
            delta=None if fii is None else fii.trend.title(),
        )
        f3.metric(
            "DII latest net (Cr)",
            "N/A" if dii is None or dii.latest_net_cr is None else f"{dii.latest_net_cr:+,.0f}",
            help=f"As of {dii.latest_date.date() if dii and dii.latest_date is not None else 'N/A'}",
        )
        f4.metric(
            "DII 5d net (Cr)",
            "N/A"
            if dii is None or dii.rolling_5d_net_cr is None
            else f"{dii.rolling_5d_net_cr:+,.0f}",
            delta=None if dii is None else dii.trend.title(),
        )

        with st.expander("Recent FII/DII rows"):
            st.dataframe(
                flows_frame.tail(20).sort_values(
                    ["trade_date", "participant"], ascending=[False, True]
                ),
                width="stretch",
                hide_index=True,
            )
