"""Two equity valuation models, separate from observed prices and trading scores."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from statistics import quantiles

from stock_platform.analytics.fundamentals.disclosures import ISSUERS, Company, growth
from stock_platform.analytics.fundamentals.valuation import CRORE, Review, read_valuation

FILE = "Fair_value_2026_12.json"
DIGEST = "ce4ce5c44ac5ea316143a461c43e812f4bc628f3382a2ced9cd19ee64e33ea76"
DATES = (
    "2022-06-24",
    "2022-12-23",
    "2023-06-23",
    "2023-12-22",
    "2024-06-24",
    "2024-12-24",
    "2025-06-24",
    "2025-12-24",
    "2026-06-24",
    "2026-12-24",
)
RATES = (Decimal(".10"), Decimal(".12"), Decimal(".14"))
YEARS = 5


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


@dataclass(frozen=True)
class Sample:
    date: str
    per_share: Decimal
    multiple: Decimal


@dataclass(frozen=True)
class Assumptions:
    """All rates here are fractions, unlike percentage points in the disclosure view."""

    bank: bool
    base: Decimal  # book per share for banks, normalised earnings per share otherwise
    roe: Decimal
    growth: Decimal
    terminal_roe: Decimal
    terminal_growth: Decimal


@dataclass(frozen=True)
class Assessment:
    history: tuple[Sample, ...]
    current: Sample
    price: Decimal
    lower_quartile: Decimal
    median: Decimal
    upper_quartile: Decimal
    assumptions: Assumptions
    note: str
    caveat: str
    sources: dict[str, str]


def margin(price: Decimal, fair_value: Decimal) -> Decimal:
    """Percentage of estimated value left after paying the price. Negative for a premium."""
    _require(
        price.is_finite() and fair_value.is_finite() and min(price, fair_value) > 0,
        "Invalid price or value",
    )
    return 100 * (fair_value - price) / fair_value


def estimate(a: Assumptions, required: Decimal) -> Decimal:
    """End-of-year equity flows, followed by a continuing value at the end of year five."""
    _require(
        a.base > 0
        and 0 <= a.growth < a.roe
        and 0 <= a.terminal_growth < min(a.terminal_roe, required),
        "Unsustainable assumptions",
    )
    discount = 1 + required
    scale = a.base
    if a.bank:
        # Book value plus present value of earnings above the required equity return.
        value = scale
        for t in range(1, YEARS + 1):
            value += scale * (a.roe - required) / discount**t
            scale *= 1 + a.growth
        continuing = scale * (a.terminal_roe - required) / (required - a.terminal_growth)
    else:
        # Earnings retained for growth cannot also be distributed to owners.
        payout = 1 - a.growth / a.roe
        value = Decimal(0)
        for t in range(1, YEARS + 1):
            scale *= 1 + a.growth
            value += scale * payout / discount**t
        continuing = (
            scale
            * (1 + a.terminal_growth)
            * (1 - a.terminal_growth / a.terminal_roe)
            / (required - a.terminal_growth)
        )
    return value + continuing / discount**YEARS


def assumptions(c: Company, r: Review, data: dict) -> Assumptions:
    terminal_growth = Decimal(".04")
    if c.bank:
        base = r.current.per_share
        roe = min(r.trailing, r.typical, r.annual[-1].profitability) / 100
        observed = growth(c.years[-1].income, c.years[-2].income)
        terminal_cap = Decimal(".15")
    else:
        base = min(r.current.earnings, r.current.per_share * r.typical / 100)
        equity = data["equity"]
        _require(len(equity) == 5 and min(equity) > 0, "Invalid owners' equity")
        fy25, fy26 = (c.years[-2 + i].profit * 2 / (equity[i] + equity[i + 1]) for i in range(2))
        latest = r.current.profit * 2 / (equity[3] + equity[4])
        roe = min(latest, (fy25 + fy26) / 2)
        observed = r.profit_growth
        terminal_cap = Decimal(".20")
    _require(
        observed is not None and observed > 0 and roe > terminal_growth,
        "Insufficient growth history",
    )
    rate = min(Decimal(".08"), observed / 100, roe * Decimal(".60"))
    return Assumptions(c.bank, base, roe, rate, min(roe, terminal_cap), min(rate, terminal_growth))


def _historical_base(c: Company, d: dict, i: int, raw: Decimal) -> Decimal:
    _require(raw is not None and raw > 0, "Invalid history input")
    if c.bank:
        # HDFC's presentation restates earlier book values for the August 2025 bonus.
        return raw * 2 if c.symbol == "HDFCBANK.NS" and i < 7 else raw
    # Share counts already reflect known buybacks and bonuses through the close.
    year = i // 2
    profit = c.years[year].profit
    if i % 2:
        prior, current = d["halves"][year : year + 2]
        _require(min(prior, current) > 0, "Invalid half-year earnings")
        profit += current - prior
    _require(raw > 0 and profit > 0, "Invalid share basis")
    return profit * CRORE / raw


def assess(c: Company, r: Review, data: dict) -> Assessment:
    start = {"RELIANCE.NS": 4, "HDFCBANK.NS": 3}.get(c.symbol, 0)
    rows = data["history"]
    _require(
        data["start"] == start and tuple(row[0] for row in rows) == DATES[start:-1],
        "Unexpected comparison dates",
    )
    history = []
    for i, (date, raw, multiple) in enumerate(rows, start):
        _require(multiple > 0, "Nonpositive multiple")
        if i == 7:
            # The same September 2025 basis was independently reviewed in Sprint 2.2.
            per_share = r.prior.per_share if c.bank else r.prior.earnings
            _require(
                raw is None and multiple == (r.prior.other if c.bank else r.prior.pe),
                "Earlier review mismatch",
            )
        else:
            per_share = _historical_base(c, data, i, raw)
        # Six-decimal multiples must recover a close in whole paise to rounding precision.
        implied = per_share * multiple
        _require(
            abs(implied - round(implied, 2)) <= per_share * Decimal("0.0000005"),
            "Share basis and multiple disagree",
        )
        history.append(Sample(date, per_share, multiple))
    values = [x.multiple for x in history]
    lo, mid, hi = quantiles(values, n=4, method="inclusive")
    obs = r.current
    current = Sample(
        DATES[-1], obs.per_share if c.bank else obs.earnings, obs.other if c.bank else obs.pe
    )
    # Reconstruct paise from the two six-decimal ratios. Do not ingest or store prices.
    price = round(obs.pe * obs.earnings, 2)
    _require(
        price == round(obs.other * obs.per_share, 2) and price > 0, "Price reconciliation failed"
    )
    return Assessment(
        tuple(history),
        current,
        price,
        lo,
        mid,
        hi,
        assumptions(c, r, data),
        data["note"],
        data["caveat"],
        data["sources"],
    )


def read_fair_value(directory: Path, c: Company) -> Assessment:
    raw = (directory / FILE).read_bytes()
    _require(hashlib.sha256(raw).hexdigest() == DIGEST, "Unreviewed comparison file")
    snapshot = json.loads(raw, parse_float=Decimal, parse_int=Decimal)
    _require(
        snapshot["as_of"] == DATES[-1] and set(snapshot["companies"]) == set(ISSUERS),
        "Wrong vintage or coverage",
    )
    return assess(c, read_valuation(directory, c), snapshot["companies"][c.symbol])
