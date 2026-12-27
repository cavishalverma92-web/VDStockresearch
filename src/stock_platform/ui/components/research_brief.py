"""Render the saved evidence separately from any live or custom chart."""

from html import escape

import pandas as pd
import streamlit as st
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from stock_platform.analytics.research import Review, review_score
from stock_platform.analytics.scanner.watchlist import DEFAULT_USER_ID, DEFAULT_WATCHLIST
from stock_platform.analytics.session_bars import load_grid
from stock_platform.analytics.thesis import (
    GENERIC,
    TESTS,
    explain_driver,
    risk_flags,
    signal_changes,
    trend_test,
)
from stock_platform.config import get_settings
from stock_platform.db import get_engine
from stock_platform.db.models import ResearchWatchlistItem
from stock_platform.ui.components.common import desk_link


def load_reviews(symbols, grid):
    unique = list(dict.fromkeys(symbols))
    results = {}
    for symbol in unique:
        try:
            with Session(get_engine(), autoflush=False) as session:
                results[symbol] = review_score(session, symbol, grid)
        except (SQLAlchemyError, ValueError, TypeError, KeyError, ArithmeticError):
            results[symbol] = Review(
                reason="Could not verify the saved evidence. Check Data Health."
            )
    return results


def _points(value):
    return f"{value:+.2f}" if abs(value) >= 0.005 else "0.00"


def _main_effect(review):
    if review.change is None:
        return "No pair"
    driver = review.drivers()[0]
    if abs(driver.points) < 0.005:
        return "Flat" if not review.change else "Rounding"
    return f"{driver.name} {_points(driver.points)}"


def score_rows(frame, reviews):
    """Use the same replay for the table and detail, even on unchanged dates."""
    rows = []
    for symbol in frame.symbol:
        review = reviews[symbol]
        current = review.current
        rows.append(
            {
                "symbol": symbol,
                "score": current.score if current else None,
                "Change (pts)": f"{review.change:+.1f}"
                if review.change
                else ("0.0" if review.change == 0 else "—"),
                "Main driver": _main_effect(review),
                "risk_callout": risk_flags(current)[0][0] if current else "Check saved evidence",
            }
        )
    return pd.DataFrame(rows)


def _score_card(review):
    p = review.current
    old = review.prior
    move = f"{review.change:+.1f} pts" if review.change else ("Flat" if old else "No comparison")
    date_text = f"{old.day:%d %b %Y} → {p.day:%d %b %Y}" if old else f"{p.day:%d %b %Y}"
    value = f"{old.score:.1f} → {p.score:.1f}" if old else f"{p.score:.1f} / 100"
    drivers = [d for d in review.drivers() if abs(d.points) >= 0.005]
    if drivers:
        lead = drivers[0]
        title = f"{lead.name} · {_points(lead.points)} pts"
        detail = explain_driver(lead)
    elif old:
        title = "Rounding effect" if review.change else "No material change"
        detail = "Individual effects were below 0.005 points. The saved score is rounded to one decimal place."
    else:
        title = "Change withheld"
        detail = review.reason
    st.html(f"""
    <div class="desk-board">
        <section><div class="desk-label">Saved audit score · {date_text}</div>
        <strong>{value} &nbsp; {move}</strong>
        <small>{escape(p.source)} · {p.sessions} sessions through the latest reviewed close</small></section>
        <section><div class="desk-label">{"Largest effect" if drivers else "Score comparison"}</div>
        <strong>{escape(title)}</strong><small>{escape(detail)}</small></section>
    </div>""")
    if len(drivers) > 1:
        st.write(
            "Other effects · "
            + "  ·  ".join(f"{d.name} {_points(d.points)} pts" for d in drivers[1:])
        )
    for note in signal_changes(review):
        st.write(note)
    st.caption(
        f"Technical score {p.technical:.1f}/100 · {p.weight:.0%} of the audit score. The other {1 - p.weight:.0%} uses 50/100 for missing business, flow, event and sector inputs. A point change is not a return."
    )
    with st.expander("How the points add up"):
        if old:
            drivers = review.drivers()
            rows = [
                {
                    "Measure": d.name,
                    "Prior": d.before,
                    "Latest": d.after,
                    "Points": _points(d.points),
                }
                for d in drivers
            ]
            residual = review.change - sum(float(r["Points"]) for r in rows)
            rows.append(
                {"Measure": "Rounding", "Prior": "", "Latest": "", "Points": _points(residual)}
            )
            rows.append(
                {
                    "Measure": "Total",
                    "Prior": f"{old.score:.1f}",
                    "Latest": f"{p.score:.1f}",
                    "Points": _points(review.change),
                }
            )
            st.dataframe(rows, hide_index=True, width="stretch")
            for effect in drivers[1:]:
                if abs(effect.points) >= 0.005:
                    st.write(f"{effect.name} · {explain_driver(effect)}")
            st.caption(
                "Each shared measure has equal weight inside the technical score. Coverage isolates the effect of adding or removing measures. Rounding reconciles the displayed contributions to the difference between the two saved scores."
            )
            if old.weight == p.weight and "Trend" in old.parts and "Trend" in p.parts:
                st.caption(
                    f"50-day exponential average ₹{old.ema50:,.2f} → ₹{p.ema50:,.2f} · 200-day average ₹{old.ema200:,.2f} → ₹{p.ema200:,.2f}. Each uses the adjustment basis on its own date."
                )
        else:
            st.write("Latest readings · " + " · ".join(p.readings().values()))
        st.write("Active positive patterns · " + (", ".join(p.signals) or "None"))
        st.caption(
            "RSI earns the most points from 45 through 65. Relative volume earns no points at or below 0.5× and full points at 2× or above. The signal count adds 12 technical component points per positive pattern to a base of 40, capped at 100. Relative volume is measured against the latest 20 sessions. Technical inputs can overlap."
        )
        st.caption(
            "This explanation replays the saved prices and rules. It cannot tell us why investors traded or whether this business is fairly valued."
        )


def _saved_notes(symbol):
    if get_settings().app_env.lower() == "production":
        return None
    try:
        with Session(get_engine(), autoflush=False) as session:
            return session.execute(
                select(ResearchWatchlistItem.reason, ResearchWatchlistItem.notes).where(
                    ResearchWatchlistItem.symbol == symbol,
                    ResearchWatchlistItem.active.is_(True),
                    ResearchWatchlistItem.watchlist_name == DEFAULT_WATCHLIST,
                    ResearchWatchlistItem.user_id == DEFAULT_USER_ID,
                )
            ).one_or_none()
    except SQLAlchemyError:
        return None


def render_brief(symbol):
    review = load_reviews([symbol], load_grid())[symbol]
    p = review.current
    if p:
        _score_card(review)
    else:
        st.info(f"Score explanation unavailable. {review.reason}")
        desk_link("80_data_health", "Review saved data", "health_and_safety")
    left, right = st.columns(2)
    with left:
        st.subheader("Risks to check")
        if p:
            for label, detail in risk_flags(p):
                st.markdown(f"**{label}**  \n{detail}")
            with st.container(border=True):
                label, detail = trend_test(p)
                st.markdown(f"**{label}**")
                st.write(detail)
                st.caption(
                    "This checks price strength only. A business case needs separate evidence."
                )
        else:
            st.write("Without a verified close, the trend and momentum checks are unavailable.")
    with right:
        st.subheader("What would change the case?")
        test = TESTS.get(symbol, GENERIC)
        st.caption("Example business thesis · unverified")
        st.markdown(f"**{test.case}**")
        st.write(test.risk)
        st.markdown("**What would challenge it**")
        st.write(test.challenge)
        if symbol in TESTS:
            desk_link("15_financial_research", "Review reported results", "account_balance")
        if test.filings:
            st.link_button("Check company results", test.filings, icon=":material/open_in_new:")
        st.caption(
            "This is a suggested review test. The financial review does not automatically decide whether the thesis holds."
        )
    if get_settings().app_env.lower() == "production":
        st.caption("Keep your personal thesis and watchlist notes in the private local app.")
        return
    notes = _saved_notes(symbol)
    if notes:
        with st.expander("Your saved thesis and review notes"):
            st.text(notes.reason or "No thesis recorded.")
            st.text(notes.notes or "No risk notes recorded.")
    else:
        st.caption(
            "To keep your own thesis, add the stock from Price chart, then record the assumption and the evidence that would change it in Watchlist."
        )
    desk_link("30_watchlist", "Review watchlist notes", "bookmark")
