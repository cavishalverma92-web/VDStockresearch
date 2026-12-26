"""Shared page layout for the Streamlit app."""

from __future__ import annotations

import sys
from html import escape
from pathlib import Path

import streamlit as st


def bootstrap_path() -> None:
    src = Path(__file__).resolve().parents[3]
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))


def apply_page_config() -> None:
    st.set_page_config(
        page_title="Stock Tracker",
        page_icon=":material/monitoring:",
        layout="wide",
        initial_sidebar_state="auto",
    )


def apply_theme() -> None:
    st.logo(
        """<svg xmlns="http://www.w3.org/2000/svg" width="206" height="36" viewBox="0 0 206 36">
        <rect width="36" height="36" rx="10" fill="#087568"/>
        <path d="M8 25V18M15 25V11M22 25V16M29 25V7" stroke="white" stroke-width="3.5" stroke-linecap="round"/>
        <text x="47" y="25" font-family="Segoe UI,Arial,sans-serif" font-weight="700" font-size="22" fill="#152f43">Stock Tracker</text></svg>""",
        size="large",
    )
    st.html("""
        <style>
        :root { --ink:#152f43; --muted:#53687b; --border:#dbe4ea; --accent:#087568; }
        [data-testid="stMainBlockContainer"] {max-width:1220px; padding:3.6rem clamp(1rem,4vw,3.25rem) 5rem}
        [data-testid="stSidebar"] {border-right:1px solid var(--border);background:#f5f8fa}
        [data-testid="stSidebarNav"] a {padding:.55rem .8rem;border-radius:.55rem}
        [data-testid="stSidebarNav"] a[aria-current="page"] {background:#dcefea;color:#075e53;font-weight:650}
        [data-testid="stSidebarNav"] a[aria-current="page"] span {color:#075e53}
        [data-testid="stSidebarNavSeparator"] {margin-top:1rem}
        [data-testid="stMain"] h1 {font-size:1.95rem;letter-spacing:-.04em;line-height:1.2;padding:.1rem 0 .25rem;color:var(--ink)}
        [data-testid="stMain"] h2 {font-size:1.3rem;letter-spacing:-.02em}
        [data-testid="stMain"] h3 {font-size:1.13rem;letter-spacing:-.015em;padding:.5rem 0 .2rem}
        [data-testid="stCaptionContainer"] p,.sidebar-footer {color:var(--muted);font-size:.875rem;line-height:1.48}
        .desk-subtitle {color:var(--muted);font-size:.95rem;line-height:1.5;padding-top:.45rem}
        [data-testid="stCaptionContainer"] {opacity:1}
        [data-testid="stCaptionContainer"] p {color:#4d6275 !important}
        .sidebar-footer {font-size:.79rem;padding:.6rem .3rem}
        [data-testid="stMetric"] {padding:.8rem 1rem;border:1px solid var(--border);border-radius:12px;background:#fff;height:100%}
        [data-testid="stMetricLabel"] p {font-size:.82rem;color:var(--muted)}
        [data-testid="stMetricValue"] > div {font-size:1.32rem;font-weight:650;white-space:normal;overflow-wrap:anywhere;font-variant-numeric:tabular-nums}
        [data-testid="stPageLink"] a {border:1px solid var(--border);padding:.55rem .8rem;background:#fff;border-radius:9px;color:#075e53}
        [data-testid="stPageLink"] a:hover {background:#edf8f5;border-color:#76ad9e}
        div[data-baseweb="tab-list"] {gap:1.3rem}
        div[data-baseweb="tab-panel"] {padding-top:.8rem}
        .desk-label {font-size:.73rem;line-height:1.3;font-weight:700;letter-spacing:.09em;text-transform:uppercase;color:#126b60}
        .desk-board {display:grid;grid-template-columns:1.25fr 1fr;border:1px solid var(--border);border-radius:16px;overflow:hidden;background:white}
        .desk-board section {padding:1.35rem 1.5rem;min-width:0}
        .desk-board section:first-child {background:#14354a;color:#fff}
        .desk-board section:first-child .desk-label {color:#a0e7d8}
        .desk-board strong {display:block;font-size:1.37rem;letter-spacing:-.02em;margin:.35rem 0;line-height:1.35}
        .desk-board small {display:block;line-height:1.5;color:var(--muted);font-size:.86rem;overflow-wrap:anywhere}
        .desk-board section:first-child small {color:#dbe6ec}
        .desk-band {display:flex;gap:3px;height:8px;border-radius:4px;overflow:hidden;margin:1rem 0 .6rem}
        .desk-key {display:flex;gap:.5rem 1.25rem;flex-wrap:wrap;font-size:.89rem}
        .desk-key i {display:inline-block;height:9px;width:9px;border-radius:50%;margin-right:.35rem}
        .desk-summary {display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:.7rem;margin-top:1rem}
        .desk-summary b {display:block;font-weight:650;font-size:1.2rem;color:var(--ink);line-height:1.2}
        .desk-summary span {color:var(--muted);font-size:.8rem}
        @media(max-width:960px) {
          .desk-board {grid-template-columns:1fr}
          .desk-board section {padding:1rem}
          [data-testid="stMain"] h1 {font-size:1.65rem}
        }
        </style>
    """)


def render_sidebar_footer() -> None:
    """Keep the research disclaimer visible in the sidebar."""
    st.sidebar.markdown(
        """
        <div class="sidebar-footer">
          <strong>Research aid only.</strong> Not investment advice, not a SEBI-registered
          RA/RIA service. Verify source data before any decision.
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_page_shell(title: str, caption: str | None = None) -> None:
    """Render a lightweight page header. Disclaimer is shown once in the sidebar."""
    # On a cold server Streamlit can dispatch a bookmarked pages/ script
    # before running the entry point. Register the shell without rerunning it.
    if not st.session_state.get("desk_navigation") and st.context.url:
        from stock_platform.ui.streamlit_app import register_navigation

        register_navigation()
        # Bind all widgets to the registered page before the first interaction.
        st.rerun()
    with st.container(gap=None):
        st.title(title)
        if caption:
            st.html(f'<div class="desk-subtitle">{escape(caption)}</div>')
    render_sidebar_footer()
