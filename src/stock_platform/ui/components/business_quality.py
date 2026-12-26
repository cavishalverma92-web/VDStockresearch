"""Business quality is a separate issuer review, independent of the price score."""

from decimal import Decimal
from html import escape

import streamlit as st

from stock_platform import config
from stock_platform.analytics.fundamentals.business_quality import Comparison, Measure, read_quality
from stock_platform.analytics.fundamentals.disclosures import Company


def _format(v: Decimal, unit: str) -> str:
    if unit == "%":
        return f"{v:.2f}%"
    return f"₹{v:,.0f}" if v == v.to_integral() else f"₹{v:,.2f}"


def _movement(row: Measure) -> str:
    if row.unit == "%":
        # Reconcile to the displayed values, including derived ratios.
        bp = (round(row.current, 2) - round(row.prior, 2)) * 100
        return f"{bp:+.0f} bp" if bp else "Flat"
    diff = row.current - row.prior
    if not diff:
        return "Flat"
    return ("+" if diff > 0 else "−") + _format(abs(diff), row.unit)


def _table(section: Comparison) -> str:
    rows = "".join(
        f"""<tr><th scope="row">{escape(m.label)}</th>
        <td>{_format(m.prior, m.unit)}</td><td><b>{_format(m.current, m.unit)}</b></td>
        <td>{_movement(m)}</td></tr>"""
        for m in section.measures
    )
    return f"""<div class="quality-pane" tabindex="0" role="region" aria-label="{section.title}">
    <table><thead><tr><th scope="col">{section.title}</th>
    <th scope="col">{section.prior}</th><th scope="col">{section.current}</th>
    <th scope="col">Change</th></tr></thead><tbody>{rows}</tbody></table></div>"""


def render_quality(company: Company) -> None:
    if config.get_settings().app_env.lower() == "production":
        return
    try:
        result = read_quality(config.DATA_DIR / "processed", company)
    except FileNotFoundError:
        st.info("The private business quality file is missing. Reported results remain available.")
        return
    except (OSError, ValueError, KeyError, IndexError, TypeError, ArithmeticError):
        st.warning(
            "Business quality is withheld. The file or its statement checks did not match this review."
        )
        return

    income, profit = result.growth_counts
    label = "Net interest income" if company.bank else "Revenue"
    earnings = "Bank profit" if company.bank else "Owners’ profit"
    scope = (
        "Standalone bank · September quarters"
        if company.bank
        else "Consolidated group · Half years and fiscal years"
    )
    st.caption(f"{scope} · Compared with the same period a year earlier")
    st.html(f"""
    <style>
      .quality-strip {{display:flex;align-items:center;justify-content:space-between;
        flex-wrap:wrap;gap:.55rem;padding:.8rem 1rem;background:#edf7f4;border-radius:.7rem;
        font-size:.88rem;color:#133b43}}
      .quality-strip b {{font-variant-numeric:tabular-nums;color:#075e53}}
      .quality-pane {{overflow-x:auto;margin-top:.75rem;border-radius:12px;
        border:1px solid #dbe4ea;background:white}}
      .quality-pane table {{width:100%;border-collapse:collapse;table-layout:fixed;
        font-size:.91rem;color:#152f43;font-variant-numeric:tabular-nums}}
      .quality-pane th,.quality-pane td {{width:20%;padding:.64rem .9rem;
        border:0;text-align:right;vertical-align:middle}}
      .quality-pane th:first-child {{width:40%;text-align:left}}
      .quality-pane thead th {{color:#235061;background:#edf3f6;font-size:.85rem}}
      .quality-pane tbody th {{font-weight:500}}
      .quality-pane td {{white-space:nowrap}}
      .quality-pane td:last-child {{color:#4c6070}}
      .quality-pane tbody tr+tr {{border-top:1px solid #e6edf1}}
      .quality-pane tbody tr:hover {{background:#f5faf9}}
      @media (max-width:800px) {{
        .quality-pane table {{table-layout:auto;font-size:.77rem}}
        .quality-pane thead th {{font-size:.75rem;white-space:normal}}
        .quality-pane th,.quality-pane td {{width:auto;padding:.5rem .25rem}}
        .quality-pane th:first-child {{width:auto;min-width:4.6rem;overflow-wrap:anywhere}}
        .quality-strip {{font-size:.8rem}}
      }}
    </style>
    <div class="desk-board">
      <section><div class="desk-label">What the numbers show</div>
        <strong>{escape(result.headline)}</strong><small>{escape(result.explanation)}</small></section>
      <section><div class="desk-label">What to watch</div>
        <strong style="font-size:1.08rem">{escape(result.watch)}</strong></section>
    </div>""")
    st.html(f"""<div class="quality-strip">
       <span>Quarters with year-on-year growth · Dec 2025 to Sep 2026</span>
       <span>{label} <b>{income} of 4</b></span><span>{earnings} <b>{profit} of 4</b></span>
       </div>""")
    if company.bank:
        st.caption(
            "₹ crore · 100 bp = 1 percentage point. Bank definitions differ. Compare each bank with its own history."
        )
    else:
        st.caption(
            "₹ crore · 100 bp = 1 percentage point. Cash conversion is operating cash divided by group profit."
        )
    st.html("".join(_table(section) for section in result.sections))
    st.markdown("**Reading the comparison**")
    st.write(result.notes)
    with st.expander("Calculations and official filings"):
        if company.bank:
            st.write(
                "Net interest income is interest earned less interest paid. Cost / income is operating expenses divided by net interest income plus other income. The expense, provision and tax lines reconcile to bank profit."
            )
            st.write(
                "The September loans and deposits are closing balances. Bad loan ratios use the bank’s gross and net definitions. Credit cost and provisions relative to advances measure different things. Both capital ratios are percentages of risk-weighted assets."
            )
            st.write(
                "For HDFC Bank, check the standalone results, both releases and the profitability slides. For ICICI Bank, see the standalone statement and presentation slides 9 and 35."
            )
        else:
            st.write(
                "Cash conversion compares group cash with profit including minority interests. The profit margin uses earnings attributable to owners. Cash after asset spending deducts purchases of fixed and intangible assets net of disposals from operating cash. It excludes acquisitions, financing and dividends."
            )
            st.write(
                "Return on capital employed uses profit before tax plus finance costs divided by average opening and closing assets less current liabilities. Other income and exceptional items remain included. It is a calculated ratio and may differ from management’s definition."
            )
            st.write(
                "Balance sheet ratios use current and non-current balances divided by total group equity. Where the filing has no separate borrowings line, only lease liabilities are shown. This does not establish zero debt."
            )
            st.write(
                "Use the consolidated profit and loss, balance sheet and cash flow tables. The March 2025 results also supply the March 2024 comparison."
            )
        st.markdown(" · ".join(f"[{label}]({url})" for label, url in result.sources.items()))
        st.caption(
            "Reported growth counts use four same-quarter comparisons, with no adjustments for one-off gains or charges. These measures do not change rankings."
        )
