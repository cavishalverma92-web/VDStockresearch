"""Scenario and watch prices for the private research view."""

from decimal import Decimal
from html import escape

import streamlit as st

from stock_platform import config
from stock_platform.analytics.fundamentals.disclosures import ISSUERS, Company, read_review
from stock_platform.analytics.fundamentals.fair_value import Assessment
from stock_platform.analytics.fundamentals.valuation_cases import (
    BUFFERS,
    LABELS,
    Comparison,
    read_cases,
)
from stock_platform.ui.components.valuation import _table

REVIEW_ERRORS = (OSError, ValueError, KeyError, IndexError, TypeError, ArithmeticError)
NOTICE = "24 Dec 2026 close · September accounts · Fixed review, no live prices or alerts"
EXPLAIN = {
    "RELIANCE.NS": "Each segment gets its own multiple of operating profit. The earlier model valued the whole group at one return on equity.",
    "TCS.NS": "The new estimate starts with cash left after investment and financing costs. The earlier estimate inferred how much profit was available to owners.",
    "INFY.NS": "The new estimate uses cash left after asset spending, leases and minority dividends. The earlier estimate inferred reinvestment from earnings growth.",
    "HDFCBANK.NS": "The new estimate allows for capital needed to fund growth and earnings beyond the standalone bank. Watch deposit costs as lending expands.",
    "ICICIBANK.NS": "The new estimate adds earnings beyond the standalone bank and reserves capital for growth. Watch credit losses as lending expands.",
}


def _rupees(amount: Decimal) -> str:
    return f"₹{amount:,.2f}"


def _status(price: Decimal, levels: tuple[Decimal, ...]) -> str:
    reached = [b for b, p in zip(BUFFERS, levels, strict=True) if price <= p]
    return f"Met the {max(reached)}% buffer" if reached else "Above all three watch prices"


def _summary(review: Comparison) -> None:
    base = review.cases[1]
    st.caption(f"{review.method} · {NOTICE}")
    st.html(f"""<div class="desk-board">
      <section><div class="desk-label">Base value per share</div>
        <strong>{_rupees(base.value)}</strong><small>Closing price {_rupees(review.price)}</small></section>
      <section><div class="desk-label">Base margin of safety</div>
        <strong>{base.safety:+.1f}%</strong>
        <small>{escape(_status(review.price, base.levels))}</small></section></div>""")
    st.markdown("#### What would change the valuation?")
    if review.symbol == "RELIANCE.NS":
        st.write(
            "The cases vary what each rupee of segment operating profit is worth. Digital and retail receive higher multiples than the cyclical businesses."
        )
    elif review.symbol in {"TCS.NS", "INFY.NS"}:
        st.write(
            "The bear case assumes weaker cash generation and slower growth. The bull case assumes both improve. All three use a 12% annual required return."
        )
    else:
        st.write(
            "The cases vary profitability and how much capital growth absorbs. All three use a 12% annual required return."
        )
    _table(
        "Operating scenarios",
        ["Case", "Value", "Margin of safety"],
        [[row.label, _rupees(row.value), f"{row.safety:+.1f}%"] for row in review.cases],
    )
    st.caption(
        "Margin = (estimated value − close) ÷ estimated value. A negative margin means a premium. These cases have no assigned probabilities."
    )
    st.write(review.caution)
    st.markdown("#### Watch prices")
    _table(
        "Review prices by margin",
        ["Case", *[f"{p}%" for p in BUFFERS]],
        [[row.label, *map(_rupees, row.levels)] for row in review.cases],
    )
    st.caption(
        "Each column sets a margin of safety. A 25% buffer means paying at most ₹75 for ₹100 of estimated value. Prices use unrounded estimates and round down to the paise. Use them to revisit the thesis."
    )
    with st.expander("Compare assumptions and check the arithmetic"):
        _table(
            "Case assumptions",
            ["Assumption", *LABELS],
            [[key, *[row.drivers[key] for row in review.cases]] for key in base.drivers],
        )
        st.write(review.evidence)
        st.caption(
            "Trailing amounts use FY26 plus April–September 2026 less April–September 2025. Multiples, required returns and growth paths are modelling choices."
        )
        st.markdown(" · ".join(f"[{label}]({url})" for label, url in review.sources.items()))
    st.markdown("#### Why the estimate changed")
    st.write(
        f"Earlier estimate {_rupees(review.previous)} → base {_rupees(base.value)} at the same close. {EXPLAIN[review.symbol]}"
    )


def render_cases(c: Company, prior: Assessment) -> bool:
    if config.get_settings().app_env.lower() == "production":
        return False
    try:
        result = read_cases(config.DATA_DIR / "processed", c, prior)
    except REVIEW_ERRORS:
        st.info(
            "Operating cases and watch prices are unavailable. Check the private inputs. Only the earlier reference model is shown."
        )
        return False
    _summary(result)
    return True


def watch_prices(symbols: list[str]) -> None:
    """Display covered rows from the filtered list. Never edit the saved shortlist."""
    covered = [s for s in ISSUERS if s in symbols]
    if not covered or config.get_settings().app_env.lower() == "production":
        return
    root = config.DATA_DIR / "processed"
    with st.expander("Watch prices · covered companies"):
        st.caption(NOTICE)
        try:
            companies = read_review(root)
        except REVIEW_ERRORS:
            st.info("Watch prices are unavailable. Check the private disclosure files.")
            return
        rows = []
        for symbol in covered:
            try:
                review = read_cases(root, companies[symbol])
            except REVIEW_ERRORS:
                st.info(f"{symbol} · Watch prices withheld. Check the local valuation files.")
                continue
            levels = review.cases[1].levels
            rows.append([symbol.removesuffix(".NS"), _rupees(review.price), *map(_rupees, levels)])
        if rows:
            _table("Base watch prices", ["Stock", "Close", *[f"{p}%" for p in BUFFERS]], rows)
            st.caption(
                "Only covered stocks in the filtered list appear. These prices use a discount to the base estimate. Open Financial Research → Fair value for bear and bull cases."
            )
