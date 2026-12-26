"""Streamlit entrypoint for the multi-page Indian Stock Research Platform.

Run with:
    streamlit run src/stock_platform/ui/streamlit_app.py

This file intentionally stays small. Page-level code lives in
``src/stock_platform/ui/pages`` and shared UI helpers live in
``src/stock_platform/ui/components``.
"""

from __future__ import annotations

import sys
from pathlib import Path

import streamlit as st

# Keep direct `streamlit run <file>` working without PYTHONPATH tweaks.
SRC_DIR = Path(__file__).resolve().parents[2]
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from stock_platform.ui.components.layout import apply_page_config, apply_theme  # noqa: E402


def register_navigation():
    """Build the same sidebar for regular and bookmarked visits."""
    apply_page_config()
    apply_theme()

    st.session_state["desk_navigation"] = True
    pages_dir = Path(__file__).resolve().parent / "pages"
    pages = {
        "Daily review": [
            st.Page(
                str(pages_dir / "00_market_today.py"),
                title="Market Today",
                icon=":material/dashboard:",
                default=True,
            ),
            st.Page(
                str(pages_dir / "10_stock_research.py"),
                title="Stock Research",
                icon=":material/query_stats:",
            ),
            st.Page(
                str(pages_dir / "15_financial_research.py"),
                title="Financial Research",
                icon=":material/account_balance:",
            ),
            st.Page(
                str(pages_dir / "30_watchlist.py"),
                title="Watchlist",
                icon=":material/bookmark:",
            ),
        ],
        "Analysis": [
            st.Page(
                str(pages_dir / "20_top_opportunities.py"),
                title="Technical Screen",
                icon=":material/travel_explore:",
            ),
            st.Page(
                str(pages_dir / "25_strategy_scanner.py"),
                title="Strategy Scanner",
                icon=":material/filter_alt:",
            ),
            st.Page(
                str(pages_dir / "40_backtests.py"),
                title="Backtests",
                icon=":material/history:",
            ),
        ],
        "Data & settings": [
            st.Page(
                str(pages_dir / "80_data_health.py"),
                title="Data Health",
                icon=":material/health_and_safety:",
            ),
            st.Page(
                str(pages_dir / "90_settings.py"),
                title="Settings",
                icon=":material/settings:",
            ),
        ],
    }

    return st.navigation(pages, position="sidebar")


def main() -> None:
    register_navigation().run()


if __name__ == "__main__":
    main()
