"""Data Health page."""

from __future__ import annotations

import pandas as pd
import streamlit as st
from sqlalchemy import func, select

from stock_platform.analytics.fundamentals.importer import import_manual_fundamentals
from stock_platform.analytics.scanner import list_available_universes, load_universe
from stock_platform.analytics.session_bars import load_grid
from stock_platform.config import get_settings, private_source
from stock_platform.data.providers.private_eod import PILOT
from stock_platform.db import get_session
from stock_platform.db.models import FundamentalsAnnual, FundamentalsQuarterly
from stock_platform.jobs.refresh_eod_candles import RefreshSummary, refresh_eod_candles
from stock_platform.ops import build_data_health_report
from stock_platform.ops.nse_verification import verify_saved
from stock_platform.ui.components.common import (
    DEMO_HISTORY_DAYS,
    HOSTED_REVIEW_NOTE,
    is_hosted_demo_mode,
    render_hosted_demo_empty_state,
)
from stock_platform.ui.components.layout import render_page_shell

render_page_shell(
    "Data Health",
    "Freshness, coverage, provider status, and refresh-run audit trail.",
)


def _batch_defaults(universe_name: str, total: int, fallback: int) -> int:
    if universe_name == "all_nse_listed" or total > 500:
        return min(100, max(1, total))
    return min(fallback, max(1, total))


def _batch_range(symbols: list[str], start_at: int, batch_size: int) -> tuple[list[str], int, int]:
    start_idx = max(0, int(start_at) - 1)
    end_idx = min(len(symbols), start_idx + int(batch_size))
    return symbols[start_idx:end_idx], start_idx + 1, end_idx


report = build_data_health_report()
latest_run = report.recent_refresh_runs[0] if report.recent_refresh_runs else None

grid = load_grid()
preview_only = grid is None and is_hosted_demo_mode()
if preview_only:
    st.info(HOSTED_REVIEW_NOTE)
elif (
    latest_run is None
    and report.price_coverage is not None
    and report.price_coverage.total_rows == 0
):
    render_hosted_demo_empty_state(page="Data Health", show_data_health_link=False)


def _summary_frame(summary: RefreshSummary) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "symbol": outcome.symbol,
                "status": (
                    "failed"
                    if outcome.error
                    else "preview"
                    if summary.dry_run
                    else ("skipped" if outcome.skipped_reason else "completed")
                ),
                "source": outcome.source,
                "fallback_reason": outcome.provider_fallback_reason,
                "fetched_rows": outcome.fetched_rows,
                "price_rows": outcome.price_rows_inserted + outcome.price_rows_updated,
                "indicator_rows": outcome.technical_rows_inserted + outcome.technical_rows_updated,
                "legacy audit": outcome.composite_score,
                "note": outcome.error or outcome.skipped_reason or "",
            }
            for outcome in summary.outcomes
        ]
    )


def _render_refresh_summary(summary: RefreshSummary) -> None:
    if preview_only and summary.dry_run:
        available = sum(o.fetched_rows > 0 and not o.error for o in summary.outcomes)
        st.info(
            f"Provider returned usable rows for {available} of {summary.requested_symbols} stocks. "
            "No prices saved or scores calculated. Final closes remain unverified."
        )
        if available < summary.requested_symbols:
            st.warning(
                "Some requests returned no usable history. Check the symbols, "
                "try a shorter period or retry later."
            )
        if summary.outcomes:
            rows = []
            for outcome in summary.outcomes:
                result = "Available for preview"
                if outcome.error == "provider returned no rows":
                    result = "No rows returned"
                elif outcome.error or not outcome.fetched_rows:
                    result = "Unavailable or failed checks"
                rows.append(
                    {
                        "Stock": outcome.symbol,
                        "Rows checked": outcome.fetched_rows,
                        "Result": result,
                    }
                )
            st.table(pd.DataFrame(rows).set_index("Stock"))
        return
    evidence = load_grid()
    if not summary.dry_run:
        st.caption(
            f"Reviewed final session {evidence.final} IST"
            if evidence
            else "Final session unknown. History only."
        )
    if summary.dry_run and summary.failed_symbols:
        st.warning("Preview failed. Check the reasons in the results below.")
    if summary.dry_run:
        st.info("Preview only. No database rows written or indicators computed.")
        if summary.review_id:
            st.caption("Review all five results. Copy this review ID to apply just this batch.")
            st.code(summary.review_id)
    elif summary.run_id is None:
        if summary.failed_symbols:
            st.error("Batch rejected. No prices or scores were written.")
        else:
            st.success("All rows already present. Nothing changed.")
    elif summary.failed_symbols or summary.skipped_symbols:
        st.warning(
            f"Run #{summary.run_id} incomplete · {summary.failed_symbols} failed, {summary.skipped_symbols} skipped or history only."
        )
    else:
        st.success(f"Refresh #{summary.run_id} completed.")
    run_cols = st.columns(5)
    run_cols[0].metric("Requested", summary.requested_symbols)
    run_cols[1].metric("Responses with rows", sum(o.fetched_rows > 0 for o in summary.outcomes))
    run_cols[2].metric("Failed", summary.failed_symbols)
    run_cols[3].metric("Price rows", summary.price_rows_upserted)
    run_cols[4].metric("Scores", summary.composite_scores_saved)
    source_counts: dict[str, int] = {}
    for outcome in summary.outcomes:
        source = outcome.source or "not returned"
        source_counts[source] = source_counts.get(source, 0) + 1
    if source_counts:
        source_text = " | ".join(
            f"{source}: {count}" for source, count in sorted(source_counts.items())
        )
        st.caption(f"Provider source mix for this run: {source_text}")
    fallback_count = sum(1 for outcome in summary.outcomes if outcome.provider_fallback_reason)
    if fallback_count:
        st.warning(
            f"{fallback_count} symbol(s) used provider fallback or had a provider warning. "
            "Review the fallback_reason column before trusting scanner output."
        )
    st.dataframe(
        _summary_frame(summary),
        width="stretch",
        hide_index=True,
        column_order=[
            "symbol",
            "status",
            "note",
            "source",
            "fetched_rows",
            "price_rows",
            "indicator_rows",
            "legacy audit",
            "fallback_reason",
        ],
        column_config={
            "symbol": "Stock",
            "status": "Status",
            "note": "Details",
            "source": "Source",
            "fetched_rows": "Rows checked",
            "price_rows": "Prices saved",
            "indicator_rows": "Indicators saved",
            "legacy audit": "Audit score",
            "fallback_reason": "Fallback",
        },
    )


def _read_uploaded_fundamentals(uploaded_file) -> pd.DataFrame:
    name = str(uploaded_file.name).lower()
    if name.endswith(".xlsx"):
        return pd.read_excel(uploaded_file, keep_default_na=False)
    if not name.endswith(".csv"):
        raise ValueError("Use CSV or XLSX")
    return pd.read_csv(uploaded_file, keep_default_na=False)


def _fundamentals_source_mix() -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    with get_session() as session:
        annual_rows = session.execute(
            select(
                FundamentalsAnnual.source,
                func.count(FundamentalsAnnual.id),
                func.count(func.distinct(FundamentalsAnnual.symbol)),
                func.max(FundamentalsAnnual.fiscal_year),
            ).group_by(FundamentalsAnnual.source)
        ).all()
        quarterly_rows = session.execute(
            select(
                FundamentalsQuarterly.source,
                func.count(FundamentalsQuarterly.id),
                func.count(func.distinct(FundamentalsQuarterly.symbol)),
                func.max(FundamentalsQuarterly.fiscal_year),
            ).group_by(FundamentalsQuarterly.source)
        ).all()
    for source, count, symbols, latest_year in annual_rows:
        rows.append(
            {
                "statement": "annual",
                "source": source,
                "rows": count,
                "symbols": symbols,
                "latest_fiscal_year": latest_year,
            }
        )
    for source, count, symbols, latest_year in quarterly_rows:
        rows.append(
            {
                "statement": "quarterly",
                "source": source,
                "rows": count,
                "symbols": symbols,
                "latest_fiscal_year": latest_year,
            }
        )
    return pd.DataFrame(rows)


if is_hosted_demo_mode() and not preview_only:
    st.subheader("Hosted Demo Quick Start")
    st.caption(
        "Use this on Render Free to seed a small temporary database. It refreshes only the "
        "first 5 Nifty 50 symbols with yfinance market data. No Kite, portfolio, holdings, "
        "funds, orders, or trading APIs are used."
    )
    if st.button("Run 5-symbol demo refresh", type="primary"):
        with st.spinner("Running a small hosted demo refresh..."):
            demo_summary = refresh_eod_candles(
                universe="nifty_50",
                max_symbols=5,
                initial_history_days=450,
                incremental_overlap_days=5,
                dry_run=False,
                note="hosted demo refresh from Data Health",
            )
        _render_refresh_summary(demo_summary)
    st.divider()


settings = get_settings()
private = private_source(settings.daily_source)
labels = ["Overview", "Refresh prices", "Import accounts"]
if settings.app_env.lower() != "production":
    labels.insert(1, "Verify with NSE")
sections = dict(zip(labels, st.tabs(labels), strict=True))
if "Verify with NSE" in sections:
    with sections["Verify with NSE"]:
        st.subheader("Compare saved prices with NSE MCP")
        st.caption(
            "On demand for RELIANCE, TCS, INFY, HDFCBANK and ICICIBANK. Two reviewed sessions. Only public symbols and dates leave this device. No changes to prices or scores."
        )
        if st.button("Compare five companies with NSE MCP"):
            with (
                st.spinner("Checking NSE EQ history and corporate actions..."),
                get_session() as session,
            ):
                comparison = verify_saved(session)
            if len(comparison) == 10 and all(
                item["status"] == "OHLCV match" for item in comparison
            ):
                st.success(
                    "All ten OHLCV observations agree. NSE returned no corporate actions for the pair."
                )
            else:
                st.warning(
                    "Verification incomplete. Review dates, price basis, actions and provider differences."
                )
            st.caption(
                "NSE Bhavcopy, unadjusted INR and shares. Check time is local retrieval time. Publication time and delay are unavailable. Private viewing only."
            )
            # Static tables avoid offering a download of the reference feed.
            fields = ["open", "high", "low", "close", "volume"]
            st.table(
                pd.DataFrame(
                    [
                        {k: v for k, v in item.items() if not k.startswith(("NSE ", "Saved "))}
                        for item in comparison
                    ]
                )
            )
            with st.expander("Compare individual observations"):
                details = [
                    {
                        "symbol": item["symbol"],
                        "session": item["session"],
                        "source": key,
                        **{field: item[f"{key} {field}"] for field in fields},
                    }
                    for item in comparison
                    if "NSE close" in item
                    for key in ("Saved", "NSE")
                ]
                if details:
                    st.table(pd.DataFrame(details))


with sections["Refresh prices"]:
    st.subheader("Daily prices")
    st.caption(
        f"Source · {settings.daily_source}   /   Last reviewed session · {grid.final if grid else 'Unconfirmed'}"
    )
    if settings.daily_setup:
        st.info(settings.daily_setup + " Check Settings for source access.")
    if private:
        st.write("**Five stocks, one batch**")
        st.caption(" · ".join(symbol.removesuffix(".NS") for symbol in PILOT))
        if not grid:
            st.warning(
                "Preview needs a reviewed calendar, final close, source basis and action history. See docs/DAILY_REFRESH.md."
            )
        blocked = bool(settings.daily_setup) or not grid
        st.markdown("**1. Preview changes**")
        st.caption(
            "Check dates, coverage and proposed additions. This step leaves the database unchanged."
        )
        if st.button(
            "Preview five stocks", type="primary", disabled=blocked, icon=":material/visibility:"
        ):
            with st.spinner("Checking all five stocks…"):
                preview = refresh_eod_candles(universe="pilot_five", dry_run=True)
            _render_refresh_summary(preview)
        with st.expander("2. Save a reviewed batch"):
            st.caption(
                "Confirm storage rights, the price basis, corporate actions and a restorable backup. A changed input requires a new preview."
            )
            with st.form("private_eod_confirmation", clear_on_submit=True):
                receipt = st.text_input("Review ID", placeholder="Paste the ID from the preview")
                note = st.text_input("Run note", value="Reviewed private batch")
                confirmed = st.checkbox("I reviewed all five results and want to save this batch.")
                apply = st.form_submit_button("Save reviewed batch", disabled=blocked)
            if apply:
                if not confirmed or not receipt.strip():
                    st.warning("Enter the preview ID and confirm the review before saving.")
                else:
                    with st.spinner("Rechecking the preview before saving…"):
                        result = refresh_eod_candles(
                            universe="pilot_five",
                            dry_run=False,
                            review_id=receipt.strip(),
                            note=note,
                        )
                    _render_refresh_summary(result)
    else:
        universes = list_available_universes()
        if not universes:
            st.info("No configured universe list found yet.")
        else:
            with st.form("manual_eod_refresh_form"):
                left, middle, right = st.columns(3)
                with left:
                    refresh_universe = st.selectbox("Universe", universes, index=0)
                    try:
                        refresh_symbols = load_universe(refresh_universe)
                        refresh_universe_error = None
                    except (FileNotFoundError, KeyError) as exc:
                        refresh_symbols = []
                        refresh_universe_error = str(exc)
                    large_universe = (
                        refresh_universe == "all_nse_listed" or len(refresh_symbols) > 500
                    )
                    dry_run = st.checkbox(
                        "Dry run only",
                        value=True,
                        disabled=preview_only,
                        help="Fetch and validate data without writing rows to the database.",
                    )
                with middle:
                    batch_size = st.number_input(
                        "Batch size",
                        min_value=1,
                        max_value=max(1, len(refresh_symbols)),
                        value=_batch_defaults(refresh_universe, len(refresh_symbols), 5),
                        step=25 if large_universe else 1,
                        disabled=not refresh_symbols,
                        help="Use small batches first. Increase after a successful dry run.",
                    )
                    batch_start = st.number_input(
                        "Start at symbol #",
                        min_value=1,
                        max_value=max(1, len(refresh_symbols)),
                        value=1,
                        step=int(batch_size),
                        disabled=not refresh_symbols,
                    )
                    initial_history_days = st.number_input(
                        "Days to check" if preview_only else "Initial backfill days",
                        min_value=30,
                        max_value=3650,
                        value=DEMO_HISTORY_DAYS if preview_only else 365 * 5,
                        step=30,
                    )
                with right:
                    overlap_days = st.number_input(
                        "Overlap days",
                        min_value=0,
                        max_value=30,
                        value=5,
                        step=1,
                        help="Recent days to re-fetch so corrected bars can update.",
                    )
                    note = st.text_input("Run note", value="manual Streamlit refresh")
                run_refresh = st.form_submit_button(
                    "Check price availability" if preview_only else "Run EOD Refresh",
                    disabled=bool(settings.daily_setup),
                    type="primary",
                    help=(
                        "Check provider availability without saving prices."
                        if preview_only
                        else "Start with Dry run only. Uncheck dry run when the result looks sensible."
                    ),
                )

            if run_refresh:
                dry_run = preview_only or dry_run
                if refresh_universe_error:
                    st.warning(refresh_universe_error)
                else:
                    batch_symbols, batch_from, batch_to = _batch_range(
                        refresh_symbols,
                        int(batch_start),
                        int(batch_size),
                    )
                    if large_universe:
                        st.warning(
                            f"Running large-universe batch {batch_from:,}-{batch_to:,}. "
                            "Keep dry run enabled until the provider/source mix looks sensible."
                        )
                    message = (
                        "Checking price availability..."
                        if dry_run
                        else "Refreshing saved market data..."
                    )
                    with st.spinner(message):
                        summary = refresh_eod_candles(
                            universe=batch_symbols,
                            initial_history_days=int(initial_history_days),
                            incremental_overlap_days=int(overlap_days),
                            dry_run=bool(dry_run),
                            note=(
                                f"{note} | universe={refresh_universe} batch={batch_from}-{batch_to}"
                            ),
                        )
                    _render_refresh_summary(summary)


with sections["Import accounts"]:
    st.subheader("Import financial statements")
    st.caption(
        "Upload your own CSV/Excel export, preview validation warnings, then import source-labelled "
        "annual or quarterly fundamentals. This does not scrape Screener or call trading APIs."
    )
    with st.expander("Import CSV or Excel fundamentals", expanded=False):
        uploaded_fundamentals = st.file_uploader(
            "Fundamentals file",
            type=["csv", "xlsx"],
            help=(
                "Expected columns include symbol, fiscal_year, and financial fields such as "
                "revenue/sales, net_income/net_profit/PAT, total_assets, total_liabilities, "
                "shares_outstanding, and market_cap. Quarterly imports also need fiscal_quarter."
            ),
        )
        import_cols = st.columns(4)
        with import_cols[0]:
            statement_type = st.selectbox("Statement type", ["annual", "quarterly"])
        with import_cols[1]:
            source_label = st.text_input("Source label", value="manual_screener_export")
        with import_cols[2]:
            amounts = st.selectbox("Amounts excluding EPS", ["INR", "INR crore"], index=None)
            values_in_crores = None if amounts is None else amounts == "INR crore"
            share_unit = st.selectbox("Shares outstanding", ["shares", "crore shares"], index=None)
        with import_cols[3]:
            allow_partial = st.checkbox(
                "Allow partial import",
                value=False,
                help="Off by default. When off, rows with validation errors block the import.",
            )

        if uploaded_fundamentals is not None:
            try:
                uploaded_frame = _read_uploaded_fundamentals(uploaded_fundamentals)
            except Exception:  # noqa: BLE001
                uploaded_frame = pd.DataFrame()
                st.error("Cannot read file. Use CSV or XLSX with openpyxl installed.")

            if not uploaded_frame.empty:
                preview = import_manual_fundamentals(
                    uploaded_frame,
                    statement_type=statement_type,
                    source=source_label,
                    values_in_crores=values_in_crores,
                    share_unit=share_unit,
                    allow_partial=allow_partial,
                    dry_run=True,
                ).preview
                metric_cols = st.columns(4)
                metric_cols[0].metric("Rows", preview.rows)
                metric_cols[1].metric("Symbols", preview.symbols)
                metric_cols[2].metric("Symbols with errors", len(preview.errors))
                metric_cols[3].metric("Symbols with warnings", len(preview.warnings))

                if preview.errors:
                    st.error(
                        "Partial mode skips all rows for each rejected symbol. File errors block the upload."
                    )
                    st.dataframe(
                        pd.DataFrame(
                            [
                                {"symbol": symbol, "errors": "; ".join(errors)}
                                for symbol, errors in preview.errors.items()
                            ]
                        ),
                        width="stretch",
                        hide_index=True,
                    )
                if preview.warnings:
                    with st.expander("Validation warnings", expanded=False):
                        st.dataframe(
                            pd.DataFrame(
                                [
                                    {"symbol": symbol, "warnings": "; ".join(warnings)}
                                    for symbol, warnings in preview.warnings.items()
                                ]
                            ),
                            width="stretch",
                            hide_index=True,
                        )

                st.caption("Normalized preview, first 25 rows")
                st.dataframe(preview.normalized_frame.head(25), width="stretch", hide_index=True)

                import_disabled = "file" in preview.errors or (
                    bool(preview.errors) and not allow_partial
                )
                if st.button(
                    "Import fundamentals to database",
                    type="primary",
                    disabled=import_disabled,
                ):
                    result = import_manual_fundamentals(
                        uploaded_frame,
                        statement_type=statement_type,
                        source=source_label,
                        values_in_crores=values_in_crores,
                        share_unit=share_unit,
                        allow_partial=allow_partial,
                        dry_run=False,
                    )
                    st.success(
                        f"Import complete: {result.inserted} inserted, "
                        f"{result.updated} updated, {result.skipped} skipped."
                    )
                    st.info(
                        "Open Stock Research > Financial statements to inspect imported rows. "
                        "These rows stay separate from Financial Research."
                    )

        mix = _fundamentals_source_mix()
        if mix.empty:
            st.info("No persisted fundamentals rows yet.")
        else:
            st.caption("Persisted fundamentals source mix")
            st.dataframe(mix, width="stretch", hide_index=True)


with sections["Overview"]:
    report = build_data_health_report()
    latest_run = report.recent_refresh_runs[0] if report.recent_refresh_runs else None
    if latest_run and latest_run.status != "completed":
        st.warning(
            "Latest job incomplete or failed. Verify each symbol before relying on this run."
        )
    cols = st.columns(4)
    cols[0].metric("Last refresh", f"#{latest_run.run_id}" if latest_run else "None")
    cols[1].metric("Refresh status", latest_run.status.title() if latest_run else "No refresh")
    cols[2].metric("Latest source", latest_run.source if latest_run else "N/A")
    cols[3].metric("EOD source", settings.daily_source)

    st.caption(f"Data Health generated at {report.generated_at.strftime('%H:%M:%S')}")

    coverage_cols = st.columns(3)
    price = report.price_coverage
    score = report.composite_score_coverage
    inst = report.instrument_coverage
    coverage_cols[0].metric("Price rows", f"{price.total_rows:,}" if price else "0")
    coverage_cols[1].metric("Composite rows", f"{score.total_rows:,}" if score else "0")
    coverage_cols[2].metric("Instrument rows", f"{inst.total:,}" if inst else "0")

    st.subheader("Recent Refresh Runs")
    if not report.recent_refresh_runs:
        st.info("No refresh runs recorded yet.")
    else:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "run_id": run.run_id,
                        "universe": run.universe,
                        "source": run.source,
                        "status": run.status,
                        "successful": run.successful_symbols,
                        "failed": run.failed_symbols,
                        "price_rows": run.price_rows_upserted,
                        "indicator_rows": run.technical_rows_upserted,
                        "finished_at": run.finished_at,
                    }
                    for run in report.recent_refresh_runs
                ]
            ),
            width="stretch",
            hide_index=True,
        )

    st.subheader("Stale Symbols")
    st.caption(
        f"{report.stale_total} stale by age, showing up to {len(report.stale_symbols)}. This does not confirm session coverage."
    )
    if not report.stale_total:
        st.info(
            "No saved names exceeded the age threshold. Missing names are not covered by this check."
        )
    else:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "symbol": row.symbol,
                        "latest_trade_date": row.latest_trade_date,
                        "days_stale": row.days_stale,
                    }
                    for row in report.stale_symbols
                ]
            ),
            width="stretch",
            hide_index=True,
        )

    st.subheader("Index Membership History")
    membership = report.index_membership_coverage
    if preview_only and (membership is None or membership.active_members == 0):
        st.caption("Historical Nifty 50 membership is unavailable in this demo.")
    elif membership is None or membership.active_members == 0:
        st.warning(
            "No active Nifty 50 membership snapshot is recorded yet. Run "
            "`scripts\\refresh_index_membership.ps1 -Universe nifty_50`."
        )
    else:
        member_cols = st.columns(4)
        member_cols[0].metric("Index", membership.index_name)
        member_cols[1].metric("Active members", membership.active_members)
        member_cols[2].metric("Total periods", membership.total_periods)
        member_cols[3].metric(
            "Historical backfill",
            "Ready" if membership.historical_backfill_ready else "Pending",
        )
        st.caption(
            "This guards backtests against using today's index list for old dates. "
            "Current snapshots are useful, but archived historical constituent files are still needed "
            "for fully survivorship-safe long-range backtests."
        )
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "index": membership.index_name,
                        "active_members": membership.active_members,
                        "total_periods": membership.total_periods,
                        "earliest_from_date": membership.earliest_from_date,
                        "latest_from_date": membership.latest_from_date,
                        "latest_observed_at": membership.latest_observed_at,
                        "source_url": membership.source_url,
                    }
                ]
            ),
            width="stretch",
            hide_index=True,
        )
        if membership.warning:
            st.warning(membership.warning)

    st.subheader("Source Mix")
    st.caption(
        "Unconfirmed rows are retained separately. Refresh them after confirming final publication to include them in calculations."
    )
    if price and price.by_source:
        total_rows = max(1, int(price.total_rows))
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "source": source,
                        "rows": rows,
                        "share_pct": round((int(rows) / total_rows) * 100, 1),
                        "preferred": "Excluded"
                        if str(source).startswith("unconfirmed:")
                        else "Yes"
                        if str(source).lower() == settings.daily_source
                        else "Other",
                    }
                    for source, rows in sorted(
                        price.by_source.items(), key=lambda item: item[1], reverse=True
                    )
                ]
            ),
            width="stretch",
            hide_index=True,
        )
    else:
        st.info("No persisted price rows yet.")
