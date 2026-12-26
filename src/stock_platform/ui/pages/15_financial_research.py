"""Private, offline issuer review. No broker, price or statement provider calls."""

from decimal import Decimal
from html import escape

import streamlit as st

from stock_platform import config
from stock_platform.analytics.fundamentals.disclosures import Company, Period, growth, read_review
from stock_platform.ui.components.business_quality import render_quality
from stock_platform.ui.components.common import desk_link
from stock_platform.ui.components.fair_value import render_fair_value
from stock_platform.ui.components.layout import render_page_shell
from stock_platform.ui.components.valuation import render_valuation


def amount(value: Decimal) -> str:
    return f"{value:,.0f}" if value == value.to_integral() else f"{value:,.2f}"


def change(value: Decimal, prior: Decimal) -> str:
    rate = growth(value, prior)
    return f"{rate:+.1f}%" if rate is not None else "—"


def evidence(company: Company, source: str, text: str) -> str:
    url = escape(company.sources[source])
    return f'<a href="{url}" target="_blank" rel="noopener noreferrer" title="{escape(source)}">{escape(text)} ↗</a>'


def snapshot(company: Company) -> None:
    current = company.quarters[-1]
    prior = company.prior(current)
    left, middle, right = st.columns(3)
    left.metric(
        "Net interest income" if company.bank else "Revenue from operations",
        f"₹{amount(current.income)} cr",
        change(current.income, prior.income) + " YoY",
    )
    middle.metric(
        "Standalone profit" if company.bank else "Owners’ profit",
        f"₹{amount(current.profit)} cr",
        change(current.profit, prior.profit) + " YoY",
    )
    right.metric(
        "Gross bad loans" if company.bank else "Owners’ profit / sales",
        f"{current.ratio:.2f}%",
        f"{(current.ratio - prior.ratio) * 100:+.0f} bp YoY",
        delta_color="inverse" if company.bank else "normal",
    )
    sources = [evidence(company, current.source, "Sep 2026 results")]
    sources += [
        evidence(company, k, k) for k in company.sources if k.endswith(("release", "fact sheet"))
    ]
    st.html(f"""
    <div class="desk-board">
      <section><div class="desk-label">What changed · Sep 2026</div>
        <strong>{escape(company.headline)}</strong><small>{escape(company.fact)}</small></section>
      <section><div class="desk-label">What to investigate</div>
        <strong>{escape(company.watch)}</strong><small>{"  ·  ".join(sources)}</small></section>
    </div>""")
    if company.half_gap:
        st.warning(
            "Infosys reports ₹97,454 crore of first-half revenue. June and September add to "
            "₹97,455 crore. The ₹1 crore difference may reflect rounding. Both quarters are shown as filed."
        )


def history(company: Company, rows: tuple[Period, ...]) -> None:
    # Keep exact text alongside the scaled bars. Each series has its own zero-based scale.
    def cell(value: Decimal, prior: Decimal | None, peak: Decimal, color: str) -> str:
        delta = change(value, prior) if prior is not None else "—"
        width = max(0, value) * 100 / peak if peak > 0 else 0
        return f"""<td>{amount(value)} <span>{delta}</span>
            <div class="fin-track"><div style="width:{width:.2f}%;background:{color}"></div></div></td>"""

    peak_income = max(r.income for r in rows)
    peak_profit = max(r.profit for r in rows)
    body = []
    for r in reversed(rows):
        prior = company.prior(r)
        link = evidence(company, r.source, r.label)
        ratio = f"{r.ratio:.2f}%"
        if r.gnpa_source:
            ratio = evidence(company, r.gnpa_source, ratio)
        body.append(f"""<tr><th scope="row">{link}</th>
            {cell(r.income, prior.income if prior else None, peak_income, "#0a8575")}
            {cell(r.profit, prior.profit if prior else None, peak_profit, "#42699b")}
            <td>{ratio}</td></tr>""")
    st.html(f"""
    <style>
    .fin-wrap {{overflow-x:auto;border:1px solid #dbe4ea;border-radius:12px}}
    table.fin-history {{width:100%;color:#152f43;border-collapse:collapse;font-size:.92rem;
      font-variant-numeric:tabular-nums;white-space:nowrap;background:#fff}}
    .fin-history th,.fin-history td {{border:0;border-bottom:1px solid #e6edf1;text-align:right;padding:.55rem 1.1rem}}
    .fin-history th:first-child {{text-align:left}}
    .fin-history thead th {{font-size:.82rem;background:#f2f7f9;color:#41596c}}
    .fin-history a,.desk-board section:nth-child(2) a {{color:#076959;text-underline-offset:3px}}
    .fin-history tr:hover {{background:#f6fbfa}}
    .fin-history span {{display:inline-block;min-width:4.4rem;font-size:.8rem;color:#53687b}}
    .fin-track {{height:4px;background:#eaf0f4;margin-top:4px;border-radius:5px;overflow:hidden}}
    .fin-track div {{height:100%}}
    @media(max-width:650px) {{
       .fin-history th,.fin-history td {{padding:.55rem .2rem}}
       table.fin-history,.fin-history thead th {{font-size:.77rem}}
       .fin-history span {{display:block;font-size:.72rem;min-width:0}}
       .fin-history thead th {{white-space:normal}}
    }}
    </style>
    <div class="fin-wrap" role="region" aria-label="Financial history" tabindex="0">
    <table class="fin-history"><thead><tr><th scope="col">Filing</th>
    <th scope="col">{"Net interest income" if company.bank else "Revenue"} · YoY</th>
    <th scope="col">{"Profit" if company.bank else "Owners’ profit"} · YoY</th>
    <th scope="col">{"Gross NPA" if company.bank else "Profit / sales"}</th>
    </tr></thead><tbody>{"".join(body)}</tbody></table></div>""")
    st.caption(
        "₹ crore · Select a period to open its source. Each bar compares that column only. "
        "YoY compares the same period a year earlier. A dash means no comparable base. "
        "FY26 ends in March 2026."
    )


def main() -> None:
    render_page_shell(
        "Financial Research",
        "Five companies · Statements through September 2026 · Reviewed 26 December 2026 · Excluded from scoring",
    )
    if config.get_settings().app_env.lower() == "production":
        st.info("Issuer reviews are available only in the private local app.")
        return
    try:
        companies = read_review(config.DATA_DIR / "processed")
    except FileNotFoundError:
        st.info(
            "No reviewed snapshot on this device. See the Financial Research section of the README for local setup."
        )
        return
    except (OSError, ValueError, KeyError, TypeError, ArithmeticError):
        st.warning(
            "The local disclosure review failed its checks. Restore the reviewed copy before comparing results."
        )
        return
    symbol = st.session_state.get("research_symbol")
    options = list(companies)
    if symbol and symbol not in companies:
        st.info(f"No reviewed accounts for {symbol}. Select one of the five covered companies.")
    chosen = st.selectbox(
        "Company",
        options,
        index=options.index(symbol) if symbol in companies else (None if symbol else 0),
        format_func=lambda key: companies[key].name + "   ·   " + key.removesuffix(".NS"),
        key="financial_company",
    )
    if chosen is None:
        return
    st.session_state["research_symbol"] = chosen
    company = companies[chosen]
    overview, quality, valuation, fair_value = st.tabs(
        ["Reported results", "Business quality", "Trends & valuation", "Fair value"]
    )
    with fair_value:
        render_fair_value(company)
    with valuation:
        render_valuation(company)
    with quality:
        render_quality(company)
    with overview:
        render_results(company)
    desk_link("10_stock_research", "Open stock research", "query_stats")


def render_results(company: Company) -> None:
    scope = (
        "Standalone bank · Gross NPA is the share of gross advances classified as non-performing"
        if company.bank
        else "Consolidated · Owners’ profit excludes the share belonging to other investors in subsidiaries"
    )
    st.caption(f"Sep 2026 vs Sep 2025  /  {scope}  /  100 bp = 1 percentage point")
    snapshot(company)
    label, controls = st.columns([1, 1], vertical_alignment="center")
    label.subheader("Financial history")
    view = controls.radio(
        "History period",
        ["8 quarters", "5 years"],
        horizontal=True,
        label_visibility="collapsed",
        key="financial_window",
    )
    if company.symbol == "HDFCBANK.NS" and view == "5 years":
        st.info(
            "HDFC merged into the bank in July 2023. FY24 spans the merger, so FY24 and FY25 growth comparisons are withheld."
        )
    history(company, company.years if view == "5 years" else company.quarters)
    with st.expander("How to verify the numbers"):
        st.write(company.basis)
        st.write("Where to look · " + company.locator)
        if company.bank:
            st.write(
                "Net interest income is interest earned less interest expended. Gross NPA is a period-end ratio. Annual ratios use the March observation."
            )
        else:
            st.write(
                "Profit / sales divides owners’ profit by revenue from operations. This derived ratio can include exceptional items and other income."
            )
        st.write(
            "All four FY26 quarters add to the reported year for both income and profit. "
            "This fixed review does not update automatically. A period label is not a release date."
        )
        st.markdown(" · ".join(f"[{k}]({v})" for k, v in company.sources.items()))


main()
