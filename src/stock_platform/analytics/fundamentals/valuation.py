"""Private historical comparisons of filed accounts and two dated market observations."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from statistics import median

from stock_platform.analytics.fundamentals.disclosures import ISSUERS, QUARTERS, YEARS, Company

FILE = "Valuation_2026_12.json"
DIGEST = "c39cf5de81be0ca17785390b459eb42433d57c262b8374cb2815810c1b6fdb68"
DATES = ("2025-12-24", "2026-12-24")
CRORE = Decimal(10_000_000)


@dataclass(frozen=True)
class Annual:
    profitability: Decimal | None  # Owners' margin or return on average equity
    conversion: Decimal | None = None
    net_npa: Decimal | None = None


@dataclass(frozen=True)
class Observation:
    profit: Decimal
    shares: Decimal  # crore
    base: Decimal  # sales or September equity, in crore
    pe: Decimal
    other: Decimal  # price / sales or price / book

    @property
    def earnings(self) -> Decimal:
        return self.profit / self.shares

    @property
    def per_share(self) -> Decimal:
        return self.base / self.shares

    def at_price(self, price: Decimal) -> tuple[Decimal, Decimal]:
        _check(price.is_finite() and price > 0, "Invalid scenario price")
        return price / self.earnings, price / self.per_share


@dataclass(frozen=True)
class Review:
    annual: tuple[Annual, ...]
    prior: Observation
    current: Observation
    income_growth: Decimal | None
    profit_growth: Decimal | None
    cumulative_conversion: Decimal | None
    typical: Decimal
    trailing: Decimal
    typical_pe: Decimal
    note: str
    watch: str
    basis: str
    sources: dict[str, str]
    quote: str


def _check(ok: bool, reason: str) -> None:
    if not ok:
        raise ValueError(reason)


def _growth(first: Decimal, last: Decimal) -> Decimal:
    _check(min(first, last) > 0, "Nonpositive growth endpoint")
    # Five annual observations span four compounding periods.
    return ((last / first).sqrt().sqrt() - 1) * 100


def _annual(c: Company, d: dict) -> tuple[tuple[Annual, ...], Decimal | None]:
    rows = []
    if c.bank:
        scale = [10000, 100, 100, 1, 1, 1] if c.symbol == "HDFCBANK.NS" else [1] * 6
        _check(d["scale"] == scale, "Balance sheet units")
        books = []
        for i, (parts, divisor) in enumerate(zip(d["annual"], scale, strict=True)):
            expected = 2 if c.symbol == "HDFCBANK.NS" and i < 3 else 3
            _check(len(parts) == expected and min(parts) >= 0 and sum(parts) > 0, "Annual equity")
            books.append(Decimal(sum(parts)) / divisor)
        for i, (y, net) in enumerate(zip(c.years, d["net"], strict=True)):
            _check(y.gnpa is not None and 0 <= net <= y.gnpa, "Bad loan ratios")
            transition = c.symbol == "HDFCBANK.NS" and y.key == "FY24"
            roe = None if transition else 200 * y.profit / (books[i] + books[i + 1])
            rows.append(Annual(roe, net_npa=net))
        return tuple(rows), None

    for y, cash, group, minority in zip(c.years, d["cash"], d["group"], d["minority"], strict=True):
        _check(group > 0 and group == y.profit + minority, "Consolidated profit")
        rows.append(Annual(y.ratio, Decimal(cash) * 100 / group))
    return tuple(rows), Decimal(sum(d["cash"])) * 100 / sum(d["group"])


def _observation(c: Company, d: dict, i: int) -> Observation:
    period = c.quarters[i * 4 : i * 4 + 4]
    profit = sum(q.profit for q in period)
    if i:
        full, old, new = d["bridge"]
        tolerance = Decimal("0.50") if c.symbol == "ICICIBANK.NS" else Decimal(0)
        for exact, summary in zip(
            (full, old, new),
            (
                c.years[-1].profit,
                sum(q.profit for q in c.quarters[2:4]),
                sum(q.profit for q in period[-2:]),
            ),
            strict=True,
        ):
            _check(abs(exact - summary) <= tolerance, "Trailing profit bridge")
        profit = full - old + new
    retired = d.get("retired", 0)
    _check((retired == 100_000_000 if c.symbol == "INFY.NS" else retired == 0), "Buyback mismatch")
    shares = (d["shares"][i] - (0 if i else retired)) / CRORE
    pe, other = Decimal(d["pe"][i]), Decimal(d["other"][i])
    _check(min(profit, shares, pe, other) > 0, "Invalid valuation base")
    if c.bank:
        capital, reserves, options = d["book"][i]
        _check(min(capital, reserves, options) >= 0, "Negative equity component")
        base = Decimal(capital + reserves + options)
        if c.symbol == "HDFCBANK.NS":
            _check(d["par"] == 1 and shares == capital, "Incorrect bonus basis")
        digits = 0 if c.symbol == "HDFCBANK.NS" else 1
        _check(round(base / shares, digits) == d["reported"][i], "Bank book value")
    else:
        base = sum(p.income for p in period) - (c.half_gap if i else 0)
    # The private review holds two independently rounded multiples, no quote history.
    _check(
        base > 0 and abs(pe * profit / base - other) <= Decimal("0.000001"),
        "Inconsistent multiples",
    )
    return Observation(profit, shares, base, pe, other)


def compare(c: Company, d: dict) -> Review:
    _check(
        tuple(y.key for y in c.years) == YEARS and tuple(q.key for q in c.quarters) == QUARTERS,
        "Wrong periods",
    )
    annual, conversion = _annual(c, d)
    prior, current = (_observation(c, d, i) for i in (0, 1))
    merged = c.symbol == "HDFCBANK.NS"
    eligible = annual[-2:] if merged else annual
    typical = median(row.profitability for row in eligible if row.profitability is not None)
    _check(typical > 0, "Invalid historical basis")
    denominator = (prior.base + current.base) / 2 if c.bank else current.base
    trailing = current.profit * 100 / denominator
    return Review(
        annual,
        prior,
        current,
        None if merged else _growth(c.years[0].income, c.years[-1].income),
        None if merged else _growth(c.years[0].profit, c.years[-1].profit),
        conversion,
        typical,
        trailing,
        current.pe * trailing / typical,
        d["note"],
        d["watch"],
        d["basis"],
        d["sources"],
        d["quote"],
    )


def read_valuation(directory: Path, company: Company) -> Review:
    raw = (directory / FILE).read_bytes()
    _check(hashlib.sha256(raw).hexdigest() == DIGEST, "Unreviewed valuation file")
    snapshot = json.loads(raw, parse_float=Decimal, parse_int=Decimal)
    _check(
        tuple(snapshot["dates"]) == DATES and set(snapshot["companies"]) == set(ISSUERS),
        "Wrong vintage or company list",
    )
    return compare(company, snapshot["companies"][company.symbol])
