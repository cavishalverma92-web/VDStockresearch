"""Strategy Scanner page."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from stock_platform.analytics.scanner.result_schema import (
    DEFAULT_STRATEGY_SCAN_COLUMNS,
    summarize_strategy_scan_frame,
)
from stock_platform.analytics.scanner.strategy_persistence import (
    fetch_latest_strategy_scan,
    save_strategy_scan,
    strategy_scan_errors,
    strategy_scan_storage_to_frame,
)
from stock_platform.analytics.scanner.strategy_scanner import (
    prepare_persisted_price_frame,
    scan_persisted_strategy_universe,
)
from stock_platform.analytics.scanner.universe_scanner import (
    list_available_universes,
    load_universe,
)
from stock_platform.analytics.scanner.watchlist import add_symbols_to_watchlist
from stock_platform.analytics.session_bars import load_grid
from stock_platform.analytics.technicals import add_technical_indicators
from stock_platform.config import get_settings
from stock_platform.data.repositories import fetch_price_daily
from stock_platform.db import get_session
from stock_platform.ui.components.common import (
    HOSTED_REVIEW_NOTE,
    hosted_demo_requires_review,
    render_hosted_demo_empty_state,
    research_pick_button,
    universe_label,
)
from stock_platform.ui.components.layout import render_page_shell
from stock_platform.ui.components.price_chart import build_price_chart


def _batch_defaults(universe_name: str, total: int, fallback: int) -> int:
    if universe_name == "all_nse_listed" or total > 500:
        return min(100, max(1, total))
    return min(fallback, max(1, total))


def _batch_range(symbols: list[str], start_at: int, batch_size: int) -> tuple[list[str], int, int]:
    start_idx = max(0, int(start_at) - 1)
    end_idx = min(len(symbols), start_idx + int(batch_size))
    return symbols[start_idx:end_idx], start_idx + 1, end_idx


def _result_key(symbol: object, strategy: object, signal_date: object) -> str:
    parsed_date = pd.to_datetime(signal_date, errors="coerce")
    date_label = str(signal_date) if pd.isna(parsed_date) else parsed_date.date().isoformat()
    return f"{str(symbol).upper()}|{strategy}|{date_label}"


def _result_option_label(row: pd.Series) -> str:
    confidence = pd.to_numeric(row.get("confidence_score"), errors="coerce")
    confidence_label = "N/A" if pd.isna(confidence) else f"{confidence:.0f}"
    return (
        f"{row.get('symbol')} | {row.get('strategy')} | {row.get('signal_date')} | "
        f"confidence {confidence_label}"
    )


def _has_text(frame: pd.DataFrame, column: str) -> pd.Series:
    if column not in frame.columns:
        return pd.Series(False, index=frame.index)
    return frame[column].fillna("").astype(str).str.strip().ne("")


def _quality_views(frame: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Split scanner rows into practical review buckets."""
    if frame.empty:
        return {
            "Passed at scan": frame,
            "Needs review": frame,
            "Do not trust": frame,
            "All rows": frame,
        }

    trust = frame.get("data_trust", pd.Series("", index=frame.index)).fillna("").astype(str)
    liquidity = (
        frame.get("liquidity_status", pd.Series("", index=frame.index)).fillna("").astype(str)
    )
    has_fallback = _has_text(frame, "provider_fallback_reason")
    is_untrusted = trust.eq("Do not trust signal") | liquidity.eq("Low")
    is_clean = trust.eq("Good data") & liquidity.eq("Pass") & ~has_fallback
    needs_review = ~is_clean & ~is_untrusted

    return {
        "Passed at scan": frame[is_clean].copy(),
        "Needs review": frame[needs_review].copy(),
        "Do not trust": frame[is_untrusted].copy(),
        "All rows": frame.copy(),
    }


def _source_counts(frame: pd.DataFrame) -> tuple[int, int, int]:
    sources = frame.get("data_source", pd.Series("", index=frame.index)).fillna("").astype(str)
    selected_rows = int(sources.str.lower().eq(get_settings().daily_source).sum())
    fallback_rows = int(_has_text(frame, "provider_fallback_reason").sum())
    freshness = frame.get("data_freshness", pd.Series("", index=frame.index))
    stale_rows = int(freshness.fillna("").astype(str).str.strip().eq("").sum())
    return selected_rows, fallback_rows, stale_rows


def _render_result_tab(frame: pd.DataFrame, columns: list[str], *, key: str) -> None:
    if frame.empty:
        st.info("No rows in this review bucket after the current filters.")
        return
    research_pick_button(frame[columns], key=key)


def _fmt_level(value: float | None) -> str:
    return "N/A" if value is None or pd.isna(value) else f"INR {value:.2f}"


def _fmt_number(value: float | None, suffix: str = "") -> str:
    return "N/A" if value is None or pd.isna(value) else f"{value:.2f}{suffix}"


def _strategy_confirmations(result) -> list[str]:
    confirmations = [
        f"Data source is labelled as {result.data_source or 'unknown'}.",
        f"Data trust is {result.data_trust}.",
        f"Liquidity status is {result.liquidity_status}.",
    ]
    if result.trend_status:
        confirmations.append(f"Trend filter: {result.trend_status}.")
    if result.rsi is not None:
        confirmations.append(f"RSI is {_fmt_number(result.rsi)}.")
    if result.relative_volume is not None:
        confirmations.append(f"Relative volume is {_fmt_number(result.relative_volume, 'x')}.")
    if result.risk_reward is not None:
        confirmations.append(f"Planned risk/reward is {_fmt_number(result.risk_reward)}.")
    return confirmations[:6]


def _strategy_invalidations(result) -> list[str]:
    invalidations = []
    if result.stop_loss is not None:
        invalidations.append(
            f"Setup weakens below the mapped stop area near {_fmt_level(result.stop_loss)}."
        )
    if result.breakout_level is not None:
        invalidations.append(
            f"Failed acceptance above breakout level {_fmt_level(result.breakout_level)} needs review."
        )
    if result.entry_zone_low is not None and result.entry_zone_high is not None:
        invalidations.append(
            "If price runs far beyond the entry zone before review, risk/reward may no longer be acceptable."
        )
    if result.data_trust != "Good data":
        invalidations.append(
            "Data trust is not clean; verify source freshness before using this signal."
        )
    if result.provider_fallback_reason:
        invalidations.append("Check the source change and verify the latest candle in Data Health.")
    return invalidations[:5] or [
        "No rule-level invalidation is mapped yet; verify chart structure manually."
    ]


def _strategy_manual_checks(result) -> list[str]:
    checks = [
        "Check upcoming results, news, and corporate actions before relying on the setup.",
        "Compare the stock with its sector and the broader Nifty trend.",
        "Avoid treating one indicator as a complete decision.",
    ]
    if result.atr_pct is not None and result.atr_pct >= 8:
        checks.insert(
            0,
            f"ATR is high at {_fmt_number(result.atr_pct, '%')}; size and gap risk need extra review.",
        )
    if result.key_risk:
        checks.insert(0, result.key_risk)
    return checks[:5]


def _render_strategy_explanation(result) -> None:
    with st.expander("Strategy explanation panel", expanded=True):
        st.caption("This explains why the row appeared in the scanner. It is not a buy/sell call.")
        st.markdown(f"**Why this appeared:** {result.why_this_appeared}")
        confirm_col, invalidate_col, check_col = st.columns(3)
        with confirm_col:
            st.markdown("##### Confirms")
            for item in _strategy_confirmations(result):
                st.markdown(f"- {item}")
        with invalidate_col:
            st.markdown("##### Invalidates")
            for item in _strategy_invalidations(result):
                st.markdown(f"- {item}")
        with check_col:
            st.markdown("##### Manual checks")
            for item in _strategy_manual_checks(result):
                st.markdown(f"- {item}")


def _watchlist_tags_for_result(result) -> str:
    tags = ["strategy-scan", result.setup_type, result.strategy]
    if result.data_trust == "Good data":
        tags.append("clean-data")
    else:
        tags.append("needs-review")
    if result.provider_fallback_reason:
        tags.append("provider-fallback")
    if result.liquidity_status:
        tags.append(f"liquidity-{result.liquidity_status.lower()}")
    return ", ".join(tags)


def _load_strategy_chart_data(symbol: str) -> tuple[pd.DataFrame, pd.DataFrame, str, str]:
    with get_session() as session:
        raw_frame = fetch_price_daily(session, symbol)
    price_frame, source_label, source_warning = prepare_persisted_price_frame(
        raw_frame, grid=load_grid()
    )
    if price_frame.empty:
        return price_frame, pd.DataFrame(), source_label, source_warning
    technical_frame = add_technical_indicators(price_frame)
    return price_frame.tail(360), technical_frame.tail(360), source_label, source_warning


render_page_shell(
    "Strategy Scanner",
    "Search saved daily prices for historical setups. Confidence measures a rule match, not the probability of a gain.",
)
needs_review = hosted_demo_requires_review()
if not needs_review:
    st.caption(
        "Check the saved dates in Data Health first. A scan saves its results locally and does not place orders."
    )
universes = list_available_universes()
if not universes:
    st.warning("No universes configured. Add lists to config/universes.yaml.")
    st.stop()

top = st.columns([2, 1, 1, 1])
with top[0]:
    universe = st.selectbox("Universe", universes, format_func=universe_label)

try:
    symbols = load_universe(universe)
    universe_error = None
except (FileNotFoundError, KeyError) as exc:
    symbols = []
    universe_error = str(exc)

with top[1]:
    large_universe = universe == "all_nse_listed" or len(symbols) > 500
    batch_size = st.number_input(
        "Batch size",
        min_value=1,
        max_value=max(1, len(symbols)),
        value=_batch_defaults(universe, len(symbols), 50),
        step=25 if large_universe else 5,
        disabled=not symbols,
    )
with top[2]:
    min_confidence = st.slider("Min confidence", 0, 90, 60, 5)
with top[3]:
    min_rr = st.slider(
        "Min reward / risk",
        0.0,
        5.0,
        1.5,
        0.5,
        help="1.5 means ₹1.50 of potential reward per ₹1 of risk.",
    )

if universe_error:
    st.warning(universe_error)
    st.stop()

batch_start = 1
if large_universe:
    start_col, hint_col = st.columns([1, 3])
    with start_col:
        batch_start = st.number_input(
            "Start at symbol #",
            min_value=1,
            max_value=max(1, len(symbols)),
            value=1,
            step=int(batch_size),
            disabled=not symbols,
            key="strategy_scanner_batch_start",
        )
    if not needs_review:
        hint_col.warning(
            "Large universe mode scans saved EOD data in batches. Refresh the same batch in "
            "Data Health first, then scan here."
        )

scan_symbols, batch_from, batch_to = _batch_range(symbols, int(batch_start), int(batch_size))
st.caption(
    f"{universe_label(universe)} contains {len(symbols):,} symbol(s). "
    f"Current batch: {batch_from:,}-{batch_to:,} ({len(scan_symbols):,} symbol(s))."
)

if needs_review:
    st.info(HOSTED_REVIEW_NOTE)
run_scan = st.button(
    "Scan saved EOD data", type="primary", disabled=not scan_symbols or needs_review
)
if run_scan:
    with st.spinner("Scanning saved OHLCV strategy setups..."):
        summary = scan_persisted_strategy_universe(
            scan_symbols,
        )
    run_id = save_strategy_scan(
        universe_name=universe,
        summary=summary,
        min_confidence_filter=float(min_confidence),
        min_rr_filter=float(min_rr),
        note=(
            f"UI strategy batch scan for {universe}: rows {batch_from}-{batch_to}; "
            f"{len(scan_symbols)} symbol(s)."
        ),
    )
    notify = st.success if summary.scanned_symbols else st.warning
    notify(
        f"Saved strategy scan #{run_id}: {len(summary.results)} setup(s), "
        f"{summary.failed_symbols} data action(s)."
    )

latest_run = fetch_latest_strategy_scan(universe)

if latest_run is None:
    if needs_review:
        st.stop()
    render_hosted_demo_empty_state(page="Strategy Scanner")
    st.info(
        "Run a scan to see EMA stack, RSI momentum, and EMA pullback setups from "
        "your saved EOD database."
    )
    st.stop()

metrics = st.columns(4)
metrics[0].metric("Latest run", f"#{latest_run.id}")
metrics[1].metric("Scanned", latest_run.scanned_symbols)
metrics[2].metric("Setups found", latest_run.result_count)
metrics[3].metric("Data actions", latest_run.failed_symbols)

st.caption(
    f"Latest saved scan: {latest_run.created_at} | "
    f"source: {latest_run.source} | requested: {latest_run.requested_symbols}"
)

frame = strategy_scan_storage_to_frame(latest_run)
st.caption(
    "Saved strategy results are historical. Confidence and quality describe the original rules, without current coverage verification."
)
if not latest_run.scanned_symbols:
    st.warning(
        "No symbols could be evaluated. Check the data actions below and refresh eligible history."
    )
elif frame.empty:
    st.info("No strategy setups matched the selected rules in this saved data.")
else:
    summary_cards = summarize_strategy_scan_frame(frame)
    st.subheader("Scan Summary")
    card_row_1 = st.columns(4)
    card_row_1[0].metric("Total setups", summary_cards.total_setups)
    card_row_1[1].metric("Unique symbols", summary_cards.unique_symbols)
    card_row_1[2].metric("Passed at scan", summary_cards.clean_setups)
    card_row_1[3].metric("Needs review", summary_cards.warning_setups)

    card_row_2 = st.columns(4)
    card_row_2[0].metric("Do not trust", summary_cards.untrusted_setups)
    card_row_2[1].metric("Breakouts", summary_cards.breakout_setups)
    card_row_2[2].metric("Top strategy", summary_cards.top_strategy)
    card_row_2[3].metric("Top strategy rows", summary_cards.top_strategy_count)

    source_card_row = st.columns(4)
    all_selected, all_fallback, all_stale = _source_counts(frame)
    source_card_row[0].metric(f"From {get_settings().daily_source}", all_selected)
    source_card_row[1].metric("Fallback warnings", all_fallback)
    source_card_row[2].metric("Missing freshness", all_stale)
    source_types = frame.get("data_source", pd.Series(dtype="object")).dropna().nunique()
    source_card_row[3].metric("Source types", source_types)

    filters = st.columns([2, 1, 1, 1])
    with filters[0]:
        selected_strategies = st.multiselect(
            "Strategy",
            sorted(frame["strategy"].dropna().unique()),
            default=sorted(frame["strategy"].dropna().unique()),
        )
    with filters[1]:
        liquidity_options = sorted(frame["liquidity_status"].dropna().unique())
        default_liquidity = [
            value for value in liquidity_options if value in {"Pass", "Watch", "Unknown"}
        ]
        selected_liquidity = st.multiselect(
            "Liquidity",
            liquidity_options,
            default=default_liquidity or liquidity_options,
        )
    with filters[2]:
        min_rsi, max_rsi = st.slider("RSI range", 0, 100, (35, 80), 5)
    with filters[3]:
        selected_sources = st.multiselect(
            "Data source",
            sorted(frame["data_source"].dropna().unique()),
            default=sorted(frame["data_source"].dropna().unique()),
        )

    risk_filters = st.columns([1, 1, 1])
    with risk_filters[0]:
        trust_options = sorted(frame["data_trust"].dropna().unique())
        default_trust = [value for value in trust_options if value != "Do not trust signal"]
        selected_trust = st.multiselect(
            "Data trust",
            trust_options,
            default=default_trust or trust_options,
        )
    with risk_filters[1]:
        min_traded_value = st.number_input(
            "Min traded value (INR cr)",
            min_value=0.0,
            max_value=500.0,
            value=5.0,
            step=1.0,
        )
    with risk_filters[2]:
        max_atr_pct = st.number_input(
            "Max ATR %",
            min_value=0.0,
            max_value=50.0,
            value=12.0,
            step=1.0,
        )

    filtered = frame.copy()
    if selected_strategies:
        filtered = filtered[filtered["strategy"].isin(selected_strategies)]
    if selected_liquidity:
        filtered = filtered[filtered["liquidity_status"].isin(selected_liquidity)]
    if selected_sources:
        filtered = filtered[filtered["data_source"].isin(selected_sources)]
    if selected_trust:
        filtered = filtered[filtered["data_trust"].isin(selected_trust)]
    filtered = filtered[
        (filtered["confidence_score"].fillna(0) >= float(min_confidence))
        & (filtered["risk_reward"].fillna(0) >= float(min_rr))
    ]
    if "avg_traded_value_cr" in filtered.columns:
        traded_values = pd.to_numeric(filtered["avg_traded_value_cr"], errors="coerce")
        filtered = filtered[(traded_values.isna()) | (traded_values >= float(min_traded_value))]
    if "atr_pct" in filtered.columns:
        atr_values = pd.to_numeric(filtered["atr_pct"], errors="coerce")
        filtered = filtered[(atr_values.isna()) | (atr_values <= float(max_atr_pct))]
    if "rsi" in filtered.columns:
        rsi_values = pd.to_numeric(filtered["rsi"], errors="coerce")
        filtered = filtered[(rsi_values.isna()) | (rsi_values.between(min_rsi, max_rsi))]
    filtered = filtered.copy()
    filtered["_result_key"] = filtered.apply(
        lambda row: _result_key(row["symbol"], row["strategy"], row["signal_date"]),
        axis=1,
    )

    default_cols = [column for column in DEFAULT_STRATEGY_SCAN_COLUMNS if column in filtered]
    st.subheader("Strategy Results")
    st.caption(
        "Passed at scan require Good data, liquidity Pass, and no provider fallback warning. "
        "Other rows stay visible for audit, but should be reviewed more cautiously."
    )
    quality_views = _quality_views(filtered)
    clean_view = quality_views["Passed at scan"]
    review_view = quality_views["Needs review"]
    untrusted_view = quality_views["Do not trust"]
    all_view = quality_views["All rows"]

    quality_cards = st.columns(4)
    quality_cards[0].metric("Passed at scan after filters", len(clean_view))
    quality_cards[1].metric("Needs review", len(review_view))
    quality_cards[2].metric("Do not trust", len(untrusted_view))
    quality_cards[3].metric("All filtered rows", len(all_view))

    tab_clean, tab_review, tab_untrusted, tab_all = st.tabs(
        [
            f"Passed at scan ({len(clean_view)})",
            f"Needs review ({len(review_view)})",
            f"Do not trust ({len(untrusted_view)})",
            f"All rows ({len(all_view)})",
        ]
    )
    with tab_clean:
        _render_result_tab(clean_view, default_cols, key="strategy_clean_results")
    with tab_review:
        _render_result_tab(review_view, default_cols, key="strategy_review_results")
    with tab_untrusted:
        _render_result_tab(untrusted_view, default_cols, key="strategy_untrusted_results")
    with tab_all:
        _render_result_tab(all_view, default_cols, key="strategy_all_results")

    result_lookup = {
        _result_key(result.symbol, result.strategy, result.signal_date): result
        for result in latest_run.results
    }
    chart_options = [
        key for key in filtered["_result_key"].dropna().astype(str).tolist() if key in result_lookup
    ]
    if chart_options:
        st.subheader("Strategy Chart")
        option_labels = {
            str(row["_result_key"]): _result_option_label(row)
            for _, row in filtered.iterrows()
            if str(row["_result_key"]) in result_lookup
        }
        selected_key = st.selectbox(
            "Chart setup",
            chart_options,
            format_func=lambda key: option_labels.get(key, key),
        )
        selected_result = result_lookup[selected_key]

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Symbol", selected_result.symbol)
        c2.metric("Strategy", selected_result.strategy)
        c3.metric("Signal date", selected_result.signal_date.isoformat())
        c4.metric("Data trust", selected_result.data_trust)

        _render_strategy_explanation(selected_result)

        watch_col, watch_note_col = st.columns([1, 3])
        with watch_col:
            if st.button("Add setup to Watchlist", type="primary", key="add_strategy_watchlist"):
                reason = (
                    f"Strategy Scanner: {selected_result.strategy} on "
                    f"{selected_result.signal_date.isoformat()}. "
                    f"{selected_result.why_this_appeared}"
                )
                notes = (
                    f"Key risk: {selected_result.key_risk}\n"
                    f"Data trust: {selected_result.data_trust}; "
                    f"liquidity: {selected_result.liquidity_status}; "
                    f"source: {selected_result.data_source}."
                )
                added = add_symbols_to_watchlist(
                    [selected_result.symbol],
                    source_universe=f"strategy_scan:{universe}",
                    reason=reason,
                    review_status="deep_dive"
                    if selected_result.data_trust == "Good data"
                    else "watch",
                    tags=_watchlist_tags_for_result(selected_result),
                    notes=notes,
                )
                st.success(f"Saved {added} research candidate to Watchlist.")
        with watch_note_col:
            st.caption(
                "Watchlist saves the research reason and review tags only. "
                "It does not create orders, positions, or portfolio actions."
            )

        chart_controls = st.columns(4)
        show_volume = chart_controls[0].checkbox("Volume", value=True, key="strategy_chart_volume")
        show_20 = chart_controls[1].checkbox("20 EMA", value=True, key="strategy_chart_20")
        show_200 = chart_controls[2].checkbox("200 EMA", value=True, key="strategy_chart_200")
        show_52w = chart_controls[3].checkbox("52W levels", value=False, key="strategy_chart_52w")

        price_frame, technical_frame, chart_source, source_warning = _load_strategy_chart_data(
            selected_result.symbol
        )
        if price_frame.empty:
            if source_warning:
                st.warning(source_warning)
            st.info("No persisted OHLCV is available for this setup yet. Run EOD refresh first.")
        else:
            if source_warning:
                st.warning(source_warning)
            chart_signal = {
                "name": selected_result.strategy,
                "entry_zone_low": selected_result.entry_zone_low,
                "entry_zone_high": selected_result.entry_zone_high,
                "stop_loss": selected_result.stop_loss,
                "target_price": selected_result.target_price,
                "breakout_level": selected_result.breakout_level,
            }
            fig = build_price_chart(
                price_frame,
                technical_frame,
                symbol=selected_result.symbol,
                source_label=chart_source,
                show_20_ema=show_20,
                show_200_ema=show_200,
                show_52w=show_52w,
                show_volume=show_volume,
                active_signals=[chart_signal],
                freshness_note=selected_result.data_freshness,
            )
            st.plotly_chart(fig, width="stretch")

    with st.expander("Advanced scanner columns"):
        advanced_cols = [
            column
            for column in filtered.columns
            if column not in default_cols and column not in {"company_name", "_result_key"}
        ]
        st.dataframe(
            filtered[[*default_cols[:1], *advanced_cols]], width="stretch", hide_index=True
        )

    st.download_button(
        "Download strategy scan CSV",
        data=filtered.to_csv(index=False),
        file_name=f"{universe}_strategy_scan.csv",
        mime="text/csv",
    )

errors = strategy_scan_errors(latest_run)
if errors:
    with st.expander("Data actions and skipped symbols", expanded=not latest_run.scanned_symbols):
        error_frame = pd.DataFrame(
            [{"symbol": symbol, "note": note} for symbol, note in errors.items()]
        )
        st.dataframe(error_frame, width="stretch", hide_index=True)
