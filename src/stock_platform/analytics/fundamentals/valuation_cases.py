"""Private operating cases. Monetary inputs are INR crore unless explicitly per share."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from decimal import ROUND_FLOOR, Decimal
from pathlib import Path

from stock_platform.analytics.fundamentals import business_quality as quality
from stock_platform.analytics.fundamentals.disclosures import ISSUERS, Company
from stock_platform.analytics.fundamentals.fair_value import (
    DATES,
    RATES,
    YEARS,
    Assessment,
    estimate,
    margin,
    read_fair_value,
)
from stock_platform.analytics.fundamentals.valuation import Observation, read_valuation

FILE = "Scenarios_2026_12.json"
DIGEST = "692682cef8d55e7e9e28cdedfd2d3774c4ebe2f33bf67d0be8c9ac0aa87fb04e"
LABELS = ("Bear", "Base", "Bull")
BUFFERS = (15, 25, 35)
REQUIRED = RATES[1]
ZERO = Decimal(0)
# Illustrative EV / operating profit, not observed market multiples.
MULTIPLES = {
    "Oil to chemicals": (6, 8, 10),
    "Oil and gas": (5, 7, 9),
    "Retail": (14, 19, 24),
    "Digital services": (14, 18, 22),
    "Other": (5, 8, 11),
}


def check(ok: bool, reason: str) -> None:
    if not ok:
        raise ValueError(reason)


def trailing(values: list[Decimal]) -> Decimal:
    full, old, new = values
    check(min(values) >= 0 and full >= old, "Invalid annual to half-year bridge")
    return full - old + new


def threshold(value: Decimal, buffer: int) -> Decimal:
    """Highest whole paise no greater than the unrounded margin threshold."""
    check(value.is_finite() and value > 0 and 0 < buffer < 100, "Invalid watch level")
    return (value * (100 - buffer) / 100).quantize(Decimal("0.01"), rounding=ROUND_FLOOR)


@dataclass(frozen=True)
class Case:
    label: str
    value: Decimal
    safety: Decimal
    levels: tuple[Decimal, ...]
    drivers: dict[str, str]


@dataclass(frozen=True)
class Comparison:
    symbol: str
    price: Decimal
    previous: Decimal
    method: str
    cases: tuple[Case, ...]
    evidence: str
    caution: str
    sources: dict[str, str]


def _case(index: int, price: Decimal, value: Decimal, drivers: dict[str, str]) -> Case:
    return Case(
        LABELS[index],
        value,
        margin(price, value),
        tuple(threshold(value, p) for p in BUFFERS),
        drivers,
    )


def _parts(d: dict, q: dict, shares: Decimal, price: Decimal):
    segments = d["ebit"]
    check(set(segments) == set(MULTIPLES), "Segment coverage")
    sums = [sum(items) for items in zip(*segments.values(), strict=True)]
    check(sums == d["total"], "EBIT mismatch")
    debt = q["borrow_long"][-1] + q["borrow_short"][-1]
    check(debt == d["debt"] and debt - d["liquid"] == d["net_debt"] > 0, "Net debt mismatch")
    claims = d["net_debt"] + q["lease_long"][-1] + q["lease_short"][-1] + q["deferred"][-1]
    equity = q["equity"][-1]
    check(
        0 < d["outside_equity"] < equity == d["outside_equity"] + d["owners"], "Ownership mismatch"
    )
    # Interest within reported segments may also be reflected in the net debt credit.
    # Remove the estimated overlap proportionally, as the issuer does not split it by business.
    embedded = trailing(d["total_interest"]) - trailing(d["unallocated_interest"])
    total = trailing(sums)
    check(0 <= embedded < total, "Interest overlap")
    operating = {name: trailing(rows) * (1 - embedded / total) for name, rows in segments.items()}
    cases = []
    for i in range(3):
        drivers = {}
        enterprise = ZERO
        for name, multiples in MULTIPLES.items():
            enterprise += operating[name] * multiples[i]
            drivers[name] = f"{multiples[i]}×"
        gross_equity = enterprise - claims
        # No separate Jio quote or subsidiary stake added to consolidated enterprise value.
        outside = max(d["outside_equity"], gross_equity * d["outside_equity"] / equity)
        drivers["Enterprise value · ₹ cr"] = f"{enterprise:,.0f}"
        drivers["Outside owners · ₹ cr"] = f"{outside:,.0f}"
        cases.append(_case(i, price, (gross_equity - outside) / shares, drivers))
    return (
        "Sum of the parts",
        tuple(cases),
        f"Trailing segment operating profit was ₹{total:,.0f} crore. Remove ₹{embedded:,.0f} crore of estimated interest already reflected in cash, spread across segments in proportion to profit. "
        + "Adjusted profit in ₹ crore · "
        + " · ".join(f"{k} {v:,.0f}" for k, v in operating.items())
        + f". Deduct ₹{claims:,.0f} crore for net debt, leases and deferred payments. Outside investors receive the higher of reported book or their {d['outside_equity'] / equity:.1%} share of group book applied to estimated equity. Divide the rest by {shares:,.2f} crore shares.",
        "These multiples are assumptions. A reversal in refining profits or higher digital investment could lower value. September balances predate Jio’s October listing. The group ownership proxy misses differences between subsidiaries.",
    )


def cash_value(cash: Decimal, growth: Decimal, stable: Decimal) -> Decimal:
    check(cash > 0 and 0 <= stable < REQUIRED and 0 <= growth < 1, "Invalid cash assumptions")
    factor = (1 + growth) / (1 + REQUIRED)
    explicit = sum(cash * factor**year for year in range(1, YEARS + 1))
    return explicit + cash * factor**YEARS * (1 + stable) / (REQUIRED - stable)


def _software(symbol: str, d: dict, q: dict, obs: Observation, review: Assessment):
    tcs = symbol == "TCS.NS"
    operating = trailing(q["operating"][1:])
    capex = (
        trailing(q["net_asset_spend"][1:])
        if not tcs
        else (
            trailing(q["asset_spend"][1:])
            + trailing(q["intangibles"][1:])
            - trailing(q["asset_sale"][1:])
        )
    )
    extra = trailing(d["advances"]) + trailing(d["interest"]) if tcs else ZERO
    leases = trailing(d["leases"])
    outside = trailing(d["outside"])
    remaining = operating - capex - leases - extra - outside
    check(min(remaining, capex, leases) > 0, "Cash bridge")
    cash = remaining / obs.shares
    cases = []
    for i in range(3):
        start = cash * (90 + 10 * i) / 100
        rate = max(ZERO, review.assumptions.growth + Decimal(i - 1) * Decimal(".03"))
        stable = Decimal(3 + i) / 100
        cases.append(
            _case(
                i,
                review.price,
                cash_value(start, rate, stable),
                {
                    "Starting cash / share": f"₹{start:,.2f}",
                    "Growth · years 1–5": f"{rate:.2%}",
                    "Long-run growth": f"{stable:.0%}",
                },
            )
        )
    additional = f", ₹{extra:,.0f} crore for interest paid and right-of-use advances" if tcs else ""
    return (
        "Discounted cash flow",
        tuple(cases),
        f"Trailing operating cash of ₹{operating:,.0f} crore less ₹{capex:,.0f} crore of net asset spending leaves ₹{operating - capex:,.0f} crore. Deduct ₹{leases:,.0f} crore of lease payments{additional} and ₹{outside:,.0f} crore of minority dividends. "
        f"That leaves ₹{remaining:,.0f} crore across {obs.shares:,.2f} crore shares, or {remaining / obs.profit:.1%} of owners’ earnings. "
        "Discount five annual flows and a continuing value at 12%. Base growth uses the earlier earnings growth limit. Bear and bull vary starting cash by 10% and annual growth by three percentage points.",
        (
            "Check collections and restructuring costs if operating cash continues to lag earnings. "
            if tcs
            else "Check whether recent acquisitions sustain growth and how much additional cash they demand. "
        )
        + "This cash proxy excludes acquisitions, net borrowing and a separate cash balance premium. A year of strong collections may not repeat.",
    )


@dataclass(frozen=True)
class Capital:
    risk: Decimal  # risk-weighted assets per share
    cet1: Decimal  # capital ratios as fractions
    total: Decimal
    minimum: Decimal


def bank_value(
    book: Decimal,
    capital: Capital,
    roe: Decimal,
    expansion: Decimal,
    stable_roe: Decimal,
    stable_growth: Decimal,
) -> tuple[Decimal, Decimal]:
    """Keep both buffers funded. Retentions increase book and both capital measures once."""
    risk = capital.risk
    target = capital.minimum + Decimal(".04")
    common = Decimal(".15")
    check(
        book > 0
        and risk > 0
        and 0 < capital.minimum < target <= capital.total < 1
        and common <= capital.cet1 <= capital.total
        and 0 <= expansion < 1
        and 0 < roe < 1
        and 0 <= stable_growth < min(REQUIRED, stable_roe),
        "Unsupported bank assumptions",
    )
    core = capital.cet1 * risk
    total = capital.total * risk
    value = retained = ZERO
    for year in range(1, YEARS + 1):
        profit = roe * book
        risk *= 1 + expansion
        # Keep enough common book to fund steady growth without issuing new
        # subordinated debt. Count the most restrictive shortfall only once.
        need = max(ZERO, common * risk - core, target * risk - total, target * risk - book)
        check(need <= profit, "Growth requires fresh equity")
        value += (profit - need) / (1 + REQUIRED) ** year
        core += need
        total += need
        book += need
        retained += need
    # In perpetuity book and risk grow together. Retaining g * book must fund both floors.
    check(book >= risk * max(common, target), "Unsupported continuing capital")
    continuing = book * (stable_roe - stable_growth) / (REQUIRED - stable_growth)
    return value + continuing / (1 + REQUIRED) ** YEARS, retained


def _bank(d: dict, q: dict, obs: Observation, review: Assessment):
    check(
        len(d["quarters"]) == 2 and sum(d["quarters"]) == d["group_pat"][-1],
        "Group profit mismatch",
    )
    group = trailing(d["group_pat"])
    increment = group - obs.profit
    check(increment >= 0 and obs.per_share == review.assumptions.base, "Unsupported group bridge")
    capital = Capital(
        d["rwa"] / obs.shares, q["cet1"][-1] / 100, q["car"][-1] / 100, d["minimum_car"] / 100
    )
    cases = []
    for i in range(3):
        roe = review.assumptions.roe + Decimal(i - 1) * Decimal(".02")
        expansion = Decimal(6 + 4 * i) / 100
        stable = Decimal(3 + i) / 100
        stable_roe = min(roe, Decimal(14 + i) / 100)
        standalone, retained = bank_value(
            obs.per_share, capital, roe, expansion, stable_roe, stable
        )
        multiple = 6 + 2 * i
        addition = increment * multiple / obs.shares
        cases.append(
            _case(
                i,
                review.price,
                standalone + addition,
                {
                    "Return on equity": f"{roe:.2%}",
                    "Risk-weighted asset growth": f"{expansion:.0%}",
                    "Long-run return / growth": f"{stable_roe:.2%} / {stable:.0%}",
                    "Retained over 5 years": f"₹{retained:,.2f}",
                    "Standalone value": f"₹{standalone:,.2f}",
                    "Group increment": f"{multiple}× · ₹{addition:,.2f}",
                },
            )
        )
    return (
        "Bank distributions and group earnings",
        tuple(cases),
        f"Start with ₹{obs.per_share:,.2f} of standalone book per share. Common equity tier 1 was {capital.cet1:.2%} and total capital was {capital.total:.2%} of ₹{d['rwa']:,.0f} crore of risk-weighted assets. "
        f"Retain enough each year to keep common equity tier 1 at least 15% and total capital at least {capital.minimum + Decimal('.04'):.1%} (reported minimum {capital.minimum:.1%} plus four points). "
        "Apply the total capital target to book equity too, so continuing growth needs no additional subordinated funding. Discount remaining profit and continuing distributions at 12%. "
        f"Trailing consolidated owners’ profit of ₹{group:,.2f} crore less standalone profit of ₹{obs.profit:,.2f} crore leaves ₹{increment:,.2f} crore. Only this difference receives a separate multiple, across {obs.shares:,.2f} crore shares.",
        "Check funding costs, credit losses and capital needs. Buffers and multiples are assumptions. The group difference includes associates and consolidation adjustments. It is an estimate of incremental earnings power, not a market appraisal of individual stakes.",
    )


def read_cases(directory: Path, c: Company, review: Assessment | None = None) -> Comparison:
    raw = (directory / FILE).read_bytes()
    check(hashlib.sha256(raw).hexdigest() == DIGEST, "Unreviewed scenario file")
    data = json.loads(raw, parse_float=Decimal, parse_int=Decimal)
    check(
        data["as_of"] == DATES[-1]
        and data["through"] == "2026-09-30"
        and data["units"] == "INR crore"
        and data["periods"] == ["FY26", "H1 FY26", "H1 FY27"]
        and set(data["companies"]) == set(ISSUERS),
        "Scenario coverage or vintage",
    )
    d = data["companies"][c.symbol]
    q = quality.quality_inputs(directory, c)
    quality.assess(c, q)
    r = review or read_fair_value(directory, c)
    obs = read_valuation(directory, c).current
    check(
        r.current.date == DATES[-1]
        and r.assumptions.bank == c.bank
        and r.price == round(obs.pe * obs.earnings, 2)
        and obs.shares > 0,
        "Incompatible reviews",
    )
    if c.bank:
        result = _bank(d, q, obs, r)
    elif c.symbol == "RELIANCE.NS":
        result = _parts(d, q, obs.shares, r.price)
    else:
        result = _software(c.symbol, d, q, obs, r)
    method, cases, evidence, caution = result
    check(cases[0].value < cases[1].value < cases[2].value, "Unordered scenarios")
    return Comparison(
        c.symbol,
        r.price,
        estimate(r.assumptions, REQUIRED),
        method,
        cases,
        evidence,
        caution,
        d["sources"],
    )
