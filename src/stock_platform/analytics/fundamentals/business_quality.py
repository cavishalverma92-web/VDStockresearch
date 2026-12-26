"""Descriptive comparisons for the private Sep 2026 review. Never a score input."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from stock_platform.analytics.fundamentals.disclosures import Company, growth

QUALITY_FILE = "Quality_2026_09.json"
QUALITY_SHA256 = "a52c93ca042d7b3898132ea5ad51491a8db34fe3a9813f4a6ec2ff57a284d25a"


@dataclass(frozen=True)
class Measure:
    label: str
    prior: Decimal
    current: Decimal
    unit: str = "%"


@dataclass(frozen=True)
class Comparison:
    title: str
    prior: str
    current: str
    measures: tuple[Measure, ...]


@dataclass(frozen=True)
class Assessment:
    headline: str
    explanation: str
    watch: str
    notes: str
    sections: tuple[Comparison, ...]
    growth_counts: tuple[int, int]
    sources: dict[str, str]


def _check(condition: bool, reason: str) -> None:
    if not condition:
        raise ValueError(reason)


def _pct(numerator: Decimal, denominator: Decimal) -> Decimal:
    _check(denominator > 0, "No positive base")
    return 100 * Decimal(numerator) / denominator


def _corporate(c: Company, data: dict) -> tuple[str, str, tuple[Comparison, ...]]:
    _check(data["periods"] == ["FY25", "FY26", "H1 FY26", "H1 FY27"], "Wrong period")
    halves = (c.quarters[2:4], c.quarters[6:8])
    sales = [p.income for p in c.years[-2:]] + [sum(q.income for q in h) for h in halves]
    sales[-1] -= c.half_gap
    owners = [p.profit for p in c.years[-2:]] + [sum(q.profit for q in h) for h in halves]
    _check(sales == data["sales"], "Revenue mismatch")
    cash, conversion, margin, remaining, net_spend = data["operating"], [], [], [], []
    for i, value in enumerate(owners):
        profit = data["profit"][i]
        _check(value + data["minority"][i] == profit, "Profit attribution mismatch")
        _check(
            cash[i] + data["investing"][i] + data["financing"][i] == data["cash_change"][i],
            "Cash movement mismatch",
        )
        if c.symbol == "INFY.NS":
            spend = data["net_asset_spend"][i]
        else:
            spend = data["asset_spend"][i] - data["asset_sale"][i]
            if c.symbol == "TCS.NS":
                spend += data["intangibles"][i]
        net_spend.append(spend)
        remaining.append(cash[i] - spend)
        conversion.append(_pct(cash[i], profit))
        margin.append(_pct(value, sales[i]))

    capital = [
        a - b for a, b in zip(data["march_assets"], data["march_current_liabilities"], strict=True)
    ]
    _check(len(capital) == 3 and min(capital) > 0, "Invalid capital employed")
    roce, leases = [], []
    for i in range(2):
        roce.append(_pct(2 * (data["pbt"][i] + data["finance"][i]), capital[i] + capital[i + 1]))
        leases.append(data["lease_short"][i] + data["lease_long"][i])
    leverage = [
        Measure(
            "Lease liabilities / equity", *(_pct(leases[i], data["equity"][i]) for i in range(2))
        )
    ]
    if c.symbol == "RELIANCE.NS":
        loans = [data["borrow_long"][i] + data["borrow_short"][i] for i in range(2)]
        leverage.extend(
            [
                Measure(
                    "Borrowings / equity", *(_pct(loans[i], data["equity"][i]) for i in range(2))
                ),
                Measure(
                    "Borrowings and leases / equity",
                    *(_pct(loans[i] + leases[i], data["equity"][i]) for i in range(2)),
                ),
                Measure("Deferred payments", *data["deferred"], "cr"),
            ]
        )
    else:
        leverage.append(Measure("Lease liabilities", *leases, "cr"))

    def flows(start: int) -> tuple[Measure, ...]:
        pair = slice(start, start + 2)
        return (
            Measure("Cash conversion", *conversion[pair]),
            Measure("Owners’ profit / sales", *margin[pair]),
            Measure("Operating cash", *cash[pair], "cr"),
            Measure("Group profit", *data["profit"][pair], "cr"),
            Measure("Net asset spending", *net_spend[pair], "cr"),
            Measure("Cash after asset spending", *remaining[pair], "cr"),
        )

    sections = (
        Comparison("April to September", "2025", "2026", flows(2)),
        Comparison(
            "Full year to March",
            "FY25",
            "FY26",
            (Measure("Return on capital employed", *roce), *flows(0)),
        ),
        Comparison("September balance sheet", "2025", "2026", tuple(leverage)),
    )
    headline = {
        "RELIANCE.NS": "Cash generation weakened as sales grew",
        "TCS.NS": "Profit grew faster than operating cash",
        "INFY.NS": "Cash still covers profit, with a narrower margin",
    }[c.symbol]
    explanation = (
        f"April–September operating cash moved {growth(cash[3], cash[2]):+.1f}% "
        f"against {growth(sales[3], sales[2]):+.1f}% for sales. "
        f"Every ₹100 of group profit generated ₹{conversion[3]:.1f} of operating cash, "
        f"compared with ₹{conversion[2]:.1f} a year earlier."
    )
    return headline, explanation, sections


def _bank(c: Company, data: dict) -> tuple[str, str, tuple[Comparison, ...]]:
    _check(data["periods"] == ["Sep 2025", "Sep 2026"], "Wrong period")
    hdfc = c.symbol == "HDFCBANK.NS"
    tolerance = Decimal(0) if hdfc else Decimal("0.5")  # ICICI summary rounds to crores.
    cost, funding = [], []
    for i, quarter in enumerate((c.quarters[3], c.quarters[7])):
        nii = data["earned"][i] - data["expended"][i]
        income = nii + data["other"][i]
        profit = income - data["cost"][i] - data["provisions"][i] - data["tax"][i]
        _check(
            abs(nii - quarter.income) <= tolerance
            and abs(profit - quarter.profit) <= tolerance
            and profit == data["profit"][i],
            "Bank profit bridge mismatch",
        )
        _check(0 <= data["net"][i] <= data["gross"][i] == quarter.gnpa, "Bad loan ratio mismatch")
        _check(0 < data["cet1"][i] <= data["car"][i], "Capital ratio mismatch")
        cost.append(_pct(data["cost"][i], income))
        _check(round(cost[i], 1) == data["reported_cost"][i], "Efficiency mismatch")
        funding.append(_pct(data["loans"][i], data["deposits"][i]))
    loan_growth = growth(data["loans"][1], data["loans"][0])
    deposit_growth = growth(data["deposits"][1], data["deposits"][0])
    _check(
        round(loan_growth, 1) == data["reported_loan_growth"][0]
        and round(deposit_growth, 1) == data["reported_deposit_growth"][0],
        "Funding mismatch",
    )

    def section(label: str, *rows: Measure) -> Comparison:
        return Comparison(label, "Sep 2025", "Sep 2026", rows)

    sections = (
        section(
            "Funding and profitability",
            Measure("Net interest margin", *data["nim"]),
            Measure("Cost of funds incl. equity" if hdfc else "Deposit cost", *data["funding"]),
            Measure("Cost / income", *cost),
            Measure("Return on assets", *data["roa"]),
            Measure("Return on equity", *data["roe"]),
            Measure("Gross advances / deposits" if hdfc else "Advances / deposits", *funding),
        ),
        section(
            "Credit quality",
            Measure("Gross bad loans", *data["gross"]),
            Measure("Net bad loans", *data["net"]),
            Measure("Gross bad loans in ₹ crore", *data["gross_bad"], "cr"),
            Measure("Credit cost" if hdfc else "Provisions / average advances", *data["credit"]),
        ),
        section(
            "Capital",
            Measure("Common equity tier 1", *data["cet1"]),
            Measure("Total capital adequacy", *data["car"]),
        ),
    )
    headline = (
        "Deposits grew faster, but lending margins narrowed"
        if hdfc
        else "Bad loans fell as lending outpaced deposits"
    )
    explanation = (
        f"Year on year, advances grew {loan_growth:.1f}% and deposits grew {deposit_growth:.1f}%. "
        f"The gross bad loan balance changed {growth(data['gross_bad'][1], data['gross_bad'][0]):+.1f}%, "
        f"while its share fell from {data['gross'][0]:.2f}% to {data['gross'][1]:.2f}%."
    )
    return headline, explanation, sections


def assess(c: Company, data: dict) -> Assessment:
    headline, explanation, sections = (_bank if c.bank else _corporate)(c, data)
    pairs = list(zip(c.quarters[:4], c.quarters[4:], strict=True))
    _check(len(pairs) == 4, "Missing comparison quarter")
    counts = (
        sum(b.income > a.income for a, b in pairs),
        sum(b.profit > a.profit for a, b in pairs),
    )
    return Assessment(
        headline, explanation, data["watch"], data["notes"], sections, counts, data["sources"]
    )


def quality_inputs(directory: Path, company: Company) -> dict:
    """The raw statement lines are shared by quality and valuation calculations."""
    raw = (directory / QUALITY_FILE).read_bytes()
    _check(hashlib.sha256(raw).hexdigest() == QUALITY_SHA256, "Unreviewed quality inputs")
    data = json.loads(raw, parse_float=Decimal, parse_int=Decimal)
    return data[company.symbol]


def read_quality(directory: Path, company: Company) -> Assessment:
    """Only render the narrative with the precise, reviewed vintage it describes."""
    return assess(company, quality_inputs(directory, company))
