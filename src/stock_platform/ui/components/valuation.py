"""A dated valuation comparison and an optional, session-only price scenario."""

from decimal import Decimal
from html import escape

import streamlit as st

from stock_platform import config
from stock_platform.analytics.fundamentals.disclosures import Company
from stock_platform.analytics.fundamentals.valuation import Review, read_valuation


def _table(title: str, labels: list[str], rows: list[list[str]]) -> None:
    columns = "".join(f'<th scope="col">{escape(s)}</th>' for s in labels)
    body = "".join(
        f'<tr><th scope="row">{escape(first)}</th>'
        + "".join(f"<td>{escape(value)}</td>" for value in values)
        + "</tr>"
        for first, *values in rows
    )
    st.html(f"""
    <style>
    .valuation-table {{overflow-x:auto;border:1px solid #d4e3e6;border-radius:12px;background:white}}
    .valuation-table table {{width:100%;border-collapse:collapse;font-size:.91rem;color:#133a42;
       font-variant-numeric:tabular-nums}}
    .valuation-table th,.valuation-table td {{border:0;padding:.57rem .8rem;text-align:right;white-space:nowrap}}
    .valuation-table th:first-child {{text-align:left;white-space:normal}}
    .valuation-table thead th {{background:#edf3f6;font-size:.84rem;white-space:normal}}
    .valuation-table tbody tr+tr {{border-top:1px solid #e6edf1}}
    .valuation-table tr:last-child td:last-child,.valuation-table tbody td:last-child {{color:#086458;font-weight:600}}
    .valuation-table tbody tr:hover {{background:#f3f9fa}}
    @media(max-width:700px){{
      .valuation-table th,.valuation-table td {{padding:.48rem .31rem;font-size:.78rem}}
      .valuation-table thead th {{font-size:.75rem}}
    }}
    </style>
    <div class="valuation-table" tabindex="0" role="region" aria-label="{escape(title)}">
    <table><thead><tr>{columns}</tr></thead><tbody>{body}</tbody></table></div>""")


def _history(c: Company, r: Review) -> None:
    st.markdown("#### Five-year record")
    if r.income_growth is None:
        st.info(
            "HDFC merged into the bank in July 2023. FY24 return and growth across the merger are withheld. Use FY25 and FY26 for the combined bank."
        )
    else:
        label = "Net interest income" if c.bank else "Revenue"
        owner = "profit" if c.bank else "owners’ profit"
        st.write(
            f"From FY22 to FY26, {label.lower()} grew {r.income_growth:.1f}% a year and {owner} grew {r.profit_growth:.1f}% a year, compounded."
        )
    rows = []
    for y, a in zip(c.years, r.annual, strict=True):
        if c.bank:
            rows.append(
                [
                    y.label,
                    "—" if a.profitability is None else f"{a.profitability:.2f}%",
                    f"{y.gnpa:.2f}%",
                    f"{a.net_npa:.2f}%",
                ]
            )
        else:
            rows.append([y.label, f"{a.profitability:.2f}%", f"{a.conversion:.2f}%"])
    headers = (
        ["Year", "Return on equity", "Gross bad loans", "Net bad loans"]
        if c.bank
        else ["Year", "Owners’ profit margin", "Cash conversion"]
    )
    _table("Annual business quality", headers, rows)
    if c.bank:
        st.caption(
            "Return on equity uses average opening and closing equity. Bad loans are March ratios. Compare each bank with its own history."
        )
    else:
        st.caption(
            f"Across all five years, each ₹100 of group profit produced ₹{r.cumulative_conversion:.2f} of operating cash before investment spending."
        )


def _market(c: Company, r: Review) -> None:
    a, b = r.prior, r.current
    key = "P/B" if c.bank else "P/E"
    old, now = (a.other, b.other) if c.bank else (a.pe, b.pe)
    basis = "book value" if c.bank else "trailing earnings"
    moved = "more" if now > old else "less" if now < old else "the same"
    st.html(f"""<div class="desk-board">
    <section><div class="desk-label">{key} · December 2025 to December 2026</div>
    <strong>{old:.2f}× → {now:.2f}×</strong>
    <small>Investors paid {moved} for each rupee of {basis}.</small></section>
    <section><div class="desk-label">What to watch</div>
    <strong style="font-size:1.03rem">{escape(r.watch)}</strong></section></div>""")
    st.write(r.note)
    label = "Book value per share" if c.bank else "Sales per share"
    metric = "Price / book" if c.bank else "Price / sales"
    rows = [
        ["Price / earnings", f"{a.pe:.2f}×", f"{b.pe:.2f}×"],
        [metric, f"{a.other:.2f}×", f"{b.other:.2f}×"],
        ["Earnings yield", f"{100 / a.pe:.2f}%", f"{100 / b.pe:.2f}%"],
        ["Earnings per share¹", f"₹{a.earnings:.2f}", f"₹{b.earnings:.2f}"],
        [label, f"₹{a.per_share:.2f}", f"₹{b.per_share:.2f}"],
    ]
    if c.bank:
        rows[0], rows[1] = rows[1], rows[0]
    _table("Valuation on two closing dates", ["Measure", "24 Dec 2025", "24 Dec 2026"], rows)
    st.caption(
        "¹ Estimated using September share counts with the Infosys buyback adjustment where applicable. Earnings yield is the inverse of P/E. It is neither a dividend nor an expected return."
    )
    name = "return on equity" if c.bank else "owners’ margin"
    reference = "FY25–26" if r.income_growth is None else "FY22–26"
    fixed = "average equity" if c.bank else "sales"
    st.markdown("**How much does profitability matter?**")
    st.write(
        f"Trailing {name} was {r.trailing:.2f}%. At the {reference} median of {r.typical:.2f}%, P/E would be {r.typical_pe:.2f}× instead of {b.pe:.2f}×, holding the December 2026 price, shares and {fixed} fixed."
    )
    st.caption(
        "This is a sensitivity check. Two dates cannot establish a normal market multiple or fair value."
    )
    with st.expander("Try a different share price"):
        price = st.number_input(
            "Hypothetical price in ₹",
            min_value=0.01,
            max_value=10000000.0,
            value=None,
            step=1.0,
            format="%.2f",
            key=f"price_scenario_{c.symbol}",
        )
        if price is not None:
            pe, other = b.at_price(Decimal(str(price)))
            st.write(
                f"At ₹{price:,.2f}, price / earnings is {pe:.2f}× and {metric.lower()} is {other:.2f}×."
            )
        st.caption("Only this scenario changes. The September 2026 financial data stay fixed.")


def _evidence(c: Company, r: Review) -> None:
    with st.expander("How to check the calculations"):
        st.write(
            "Each as-traded NSE close is paired with the previous September accounts. The two sets of four quarters end in September 2025 and September 2026. The later total also reconciles to FY26 less April–September 2025 plus April–September 2026."
        )
        for label, item in (("2025", r.prior), ("2026", r.current)):
            base = "September equity" if c.bank else "trailing sales"
            st.write(
                f"{label} · Trailing profit ₹{item.profit:,.2f} crore · {base} ₹{item.base:,.2f} crore · estimated shares {item.shares:,.4f} crore."
            )
        st.write(
            "Divide the closing price by earnings, sales or book value per share. Per-share figures use estimated shares outstanding, so they can differ from weighted-average or diluted earnings per share. Interim changes in share counts can affect these estimates."
        )
        if c.bank:
            st.write(
                "Standalone equity includes paid-up capital, reserves and separately disclosed employee options. Trailing return uses the average of both September equity balances. Both book values per share reconcile to the bank presentation at its displayed precision."
            )
        else:
            st.write(
                "The margin uses profit attributable to owners divided by revenue from operations. Cash conversion uses operating cash divided by total group profit including non-controlling interests. Exceptional items remain included."
            )
        st.write(r.basis)
        st.markdown(" · ".join(f"[{label}]({url})" for label, url in r.sources.items()))
        st.markdown(
            f"[Historical closes]({r.quote}) · [NSE verification](https://www.nseindia.in/nse-mcp)"
        )
        st.caption(
            "Private research snapshot. No live feed, price import, backtest input or score change."
        )


def render_valuation(c: Company) -> None:
    if config.get_settings().app_env.lower() == "production":
        return
    try:
        review = read_valuation(config.DATA_DIR / "processed", c)
    except FileNotFoundError:
        st.info("The private valuation file is missing. Reported results remain available.")
        return
    except (OSError, ValueError, KeyError, IndexError, TypeError, ArithmeticError):
        st.warning("Valuation is withheld because the snapshot or its calculations failed review.")
        return
    scope = "Standalone bank" if c.bank else "Consolidated group"
    st.caption(
        f"{scope} · Accounts through September 2026 · Fixed NSE closes on 24 December 2025 and 2026"
    )
    _market(c, review)
    _history(c, review)
    _evidence(c, review)
