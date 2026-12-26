"""Local educational scenarios. Historical multiples never set the intrinsic estimate."""

from decimal import Decimal

import streamlit as st

from stock_platform import config
from stock_platform.analytics.fundamentals.disclosures import Company
from stock_platform.analytics.fundamentals.fair_value import (
    RATES,
    Assessment,
    estimate,
    margin,
    read_fair_value,
)
from stock_platform.ui.components.valuation import _table
from stock_platform.ui.components.valuation_cases import render_cases


def _summary(r: Assessment) -> None:
    value = estimate(r.assumptions, RATES[1])
    safety = margin(r.price, value)
    position = "above" if safety < 0 else "below"
    explanation = (
        f"The close was {abs(safety):.1f}% {position} the model value."
        if safety
        else "The close matched the model value."
    )
    model = (
        "Standalone bank · Residual income"
        if r.assumptions.bank
        else "Consolidated · Earnings available to owners"
    )
    st.caption(f"{model} · September 2026 accounts · 24 Dec 2026 NSE close")
    st.html(f"""<div class="desk-board">
      <section><div class="desk-label">Estimated fair value · 12% required return</div>
        <strong>₹{value:,.2f} per share</strong><small>Closing price ₹{r.price:,.2f}</small></section>
      <section><div class="desk-label">Margin of safety</div>
        <strong style="color:{"#92400e" if safety < 0 else "#075e53"}">{safety:+.1f}%</strong>
        <small>{explanation}</small></section></div>""")
    st.caption(
        "Margin of safety = (value − price) ÷ value. A negative margin measures a premium. It can exceed 100% in magnitude and does not predict a price fall."
    )
    st.write(r.caveat)


def _range(r: Assessment) -> None:
    label = "price to book" if r.assumptions.bank else "price to earnings"
    x = r.current.multiple
    samples = [p.multiple for p in r.history]
    low, high = min(samples), max(samples)
    start = min(low, x)
    span = max(high, x) - start or Decimal(1)

    def pct(value):
        return 4 + 92 * (value - start) / span

    position = "below" if x < low else "above" if x > high else "within"
    st.markdown(f"#### Historical {label}")
    st.write(
        f"The latest {x:.2f}× is {position} the {low:.2f}×–{high:.2f}× range of {len(samples)} earlier observations. Their median was {r.median:.2f}×."
    )
    a, b = pct(r.lower_quartile), pct(r.upper_quartile)
    st.html(f"""
    <div style="padding:.85rem 1rem;border-radius:12px;border:1px solid #d4e3e6;background:white;color:#17384a">
      <div style="display:flex;gap:.4rem 1rem;flex-wrap:wrap;justify-content:space-between;font-size:.88rem">
        <b style="color:#92400e">● Latest {x:.2f}×</b>
        <span style="color:#075e53">Middle half {r.lower_quartile:.2f}× to {r.upper_quartile:.2f}×</span>
      </div>
      <div aria-hidden="true" style="position:relative;margin:1.1rem 0;height:8px;border-radius:5px;background:#e5ebef">
        <span style="position:absolute;left:{a:.3f}%;width:{b - a:.3f}%;height:100%;background:#40ab99;border-radius:4px"></span>
        <span style="position:absolute;left:{pct(r.median):.3f}%;top:-6px;height:20px;width:2px;background:#14354a"></span>
        <span style="position:absolute;left:{pct(x):.3f}%;transform:translateX(-50%);top:-5px;width:18px;height:18px;border:2px solid white;background:#b45309;border-radius:50%"></span>
      </div>
      <div style="display:flex;justify-content:space-between;font-size:.8rem">
        <span>{start:.2f}×</span><span>│ Median {r.median:.2f}×</span><span>{max(high, x):.2f}×</span>
      </div>
    </div>""")
    st.caption(
        "June and December samples only. The latest observation is excluded from the historical range. Past trading multiples do not determine fair value."
    )
    with st.expander("See the observations and corporate actions"):
        st.write(r.note)
        bank = r.assumptions.bank
        _table(
            "Dates and per-share inputs",
            ["Close date", "Book per share" if bank else "Trailing EPS", "P/B" if bank else "P/E"],
            [
                [v.date, f"₹{v.per_share:,.2f}", f"{v.multiple:.2f}×"]
                for v in (*r.history, r.current)
            ],
        )
        st.caption(
            "Each price uses the preceding March or September accounts. Share counts are estimates. Interim issues can affect per-share values."
        )


def _sensitivity(c: Company, r: Assessment) -> None:
    a = r.assumptions
    st.markdown("#### How much depends on the required return?")
    rows = []
    for rate in RATES:
        fair = estimate(a, rate)
        rows.append([f"{rate:.0%}", f"₹{fair:,.2f}", f"{margin(r.price, fair):+.1f}%"])
    _table(
        "Required return sensitivity", ["Required return", "Fair value", "Margin of safety"], rows
    )
    st.caption(
        "The 12% annual return is a modelling choice in rupees. Only the required return changes across these rows."
    )
    with st.expander("Try your own assumptions"):
        rate = st.slider(
            "Required annual return (%)", 9.0, 16.0, 12.0, 0.5, key=f"fair_rate_{c.symbol}"
        )
        price = st.number_input(
            "Scenario price per share in ₹",
            value=float(r.price),
            min_value=0.01,
            step=1.0,
            format="%.2f",
            key=f"fair_price_{c.symbol}",
        )
        value = estimate(a, Decimal(str(rate)) / 100)
        st.write(
            f"Scenario value ₹{value:,.2f} · Margin of safety {margin(Decimal(str(price)), value):+.1f}%"
        )
        st.caption("Changes stay in this scenario. The reviewed figures above remain fixed.")
    with st.expander("Model assumptions and official sources"):
        if a.bank:
            st.write(
                f"Start with ₹{a.base:,.2f} of standalone book value per share. Add the present value of profits above the required return on opening equity. Returns below that hurdle reduce value."
            )
            st.write(
                "Return on equity uses the lowest of trailing, FY26 and historical median returns. HDFC Bank uses FY25 and FY26 for its median. Book growth is limited by the latest annual growth in net interest income."
            )
        else:
            st.write(
                f"Start with ₹{a.base:,.2f} of earnings per share, the lower of trailing earnings and earnings at the historical median margin. Growth is limited by FY22–26 annualised profit growth."
            )
            st.write(
                "Return on equity uses the lower of the trailing rate and the FY25–26 average. Estimated cash available to owners equals earnings less the share needed to fund growth, calculated as growth divided by return on equity. Actual free cash flow can differ."
            )
        st.write(
            f"Years 1–5 use {a.roe:.2%} return on equity and {a.growth:.2%} growth. Growth cannot exceed 8% or 60% of the return on equity. Beyond year five, assumed return on equity is {a.terminal_roe:.2%} and growth is {a.terminal_growth:.2%}."
        )
        st.write(
            "Long-run growth is capped at 4%. Long-run return on equity is capped at 15% for banks and 20% for other companies. These assumptions are judgments. The model discounts year-end amounts and a continuing value."
        )
        st.markdown(" · ".join(f"[{name}]({url})" for name, url in r.sources.items()))
        st.markdown(
            f"[Historical closes](https://finance.yahoo.com/quote/{c.symbol}/history/) · [NSE verification](https://www.nseindia.in/nse-mcp)"
        )
        st.caption(
            "Private review only. The estimates are separate from scores, backtests and the stock price feed."
        )


def render_fair_value(c: Company) -> None:
    if config.get_settings().app_env.lower() == "production":
        return
    try:
        result = read_fair_value(config.DATA_DIR / "processed", c)
    except FileNotFoundError:
        st.info(
            "This view requires the private valuation and fair value files. Reported results remain available."
        )
        return
    except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError):
        st.warning("Fair value is withheld because the reviewed data or calculation checks failed.")
        return
    refined = render_cases(c, result)
    if not refined:
        _summary(result)
    _range(result)
    if refined:
        with st.expander("Earlier model · compare required returns and try a price"):
            st.caption(
                "These controls apply only to the earlier model. Operating cases and watch prices above stay fixed."
            )
            _summary(result)
            _sensitivity(c, result)
    else:
        _sensitivity(c, result)
