"""Read-only private disclosure review. No score, provider or database dependencies."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path

FILE_NAME = "Financials_2026_09.json"
# Pin the manually reviewed file including dates, units, explanations and source URLs.
# A new vintage requires a fresh filing review and reconciliation.
REVIEW_SHA256 = "0edf7315360e9562121c477217a2a5e579c7c363cfb5bd75f6e40a2beaf3a469"
ISSUERS = ("RELIANCE.NS", "TCS.NS", "INFY.NS", "HDFCBANK.NS", "ICICIBANK.NS")
BANKS = {"HDFCBANK.NS", "ICICIBANK.NS"}
YEARS = ("FY22", "FY23", "FY24", "FY25", "FY26")
QUARTERS = (
    "2024-12",
    "2025-03",
    "2025-06",
    "2025-09",
    "2025-12",
    "2026-03",
    "2026-06",
    "2026-09",
)


@dataclass(frozen=True)
class Period:
    key: str
    income: Decimal  # Revenue from operations or standalone net interest income
    profit: Decimal
    source: str
    gnpa: Decimal | None = None
    gnpa_source: str | None = None

    @property
    def label(self) -> str:
        if self.key in YEARS:
            return self.key
        return datetime.strptime(self.key, "%Y-%m").strftime("%b %Y")

    @property
    def ratio(self) -> Decimal:
        if self.gnpa is not None:
            return self.gnpa
        return 100 * self.profit / self.income


def _period(symbol: str, row: dict) -> Period:
    profit = Decimal(row["profit"])
    if symbol == "HDFCBANK.NS":
        scale = {"lakh": 100, "crore": 1}[row["unit"]]
        income = (Decimal(row["interest_earned"]) - Decimal(row["interest_expended"])) / scale
        profit /= scale
    else:
        income = Decimal(row["nii" if symbol in BANKS else "revenue"])
    gnpa = Decimal(row["gnpa"]) if symbol in BANKS else None
    if income <= 0 or (gnpa is not None and not 0 <= gnpa <= 100):
        raise ValueError("Invalid income or gross NPA ratio")
    return Period(row["period"], income, profit, row["source"], gnpa, row.get("gnpa_source"))


def growth(current: Decimal, prior: Decimal) -> Decimal | None:
    return 100 * (current - prior) / prior if prior > 0 else None


@dataclass(frozen=True)
class Company:
    symbol: str
    name: str
    headline: str
    fact: str
    watch: str
    basis: str
    locator: str
    sources: dict[str, str]
    years: tuple[Period, ...]
    quarters: tuple[Period, ...]
    half_gap: Decimal

    @property
    def bank(self) -> bool:
        return self.symbol in BANKS

    def prior(self, period: Period) -> Period | None:
        if period.key in YEARS:
            # FY24 spans both sides of the HDFC merger.
            if self.symbol == "HDFCBANK.NS" and period.key in {"FY24", "FY25"}:
                return None
            rows, step = self.years, 1
        else:
            rows, step = self.quarters, 4
        index = rows.index(period)
        return rows[index - step] if index >= step else None


def _company(symbol: str, raw: dict) -> Company:
    rows = tuple(_period(symbol, r) for r in raw["records"])
    if tuple(p.key for p in rows) != YEARS + QUARTERS:
        raise ValueError("Unexpected reporting periods")
    years, quarters = rows[: len(YEARS)], rows[len(YEARS) :]
    for p in rows:
        if p.source not in raw["sources"] or (
            p.gnpa_source and p.gnpa_source not in raw["sources"]
        ):
            raise ValueError("Missing filing")
    # Reconcile both flows. Gross NPA is a point-in-time ratio, never a sum.
    fy = quarters[2:6]
    if any(
        sum(getattr(q, field) for q in fy) != getattr(years[-1], field)
        for field in ("income", "profit")
    ) or any(q.gnpa != y.gnpa for q, y in zip(quarters[1::4], years[-2:], strict=True)):
        raise ValueError("Fiscal year check failed")
    half_income, half_profit = map(Decimal, raw["half"])
    gap = sum(q.income for q in quarters[-2:]) - half_income
    if (
        gap != (1 if symbol == "INFY.NS" else 0)
        or sum(q.profit for q in quarters[-2:]) != half_profit
    ):
        raise ValueError("Half-year check failed")
    return Company(
        symbol,
        raw["name"],
        raw["headline"],
        raw["fact"],
        raw["watch"],
        raw["basis"],
        raw["locator"],
        raw["sources"],
        years,
        quarters,
        gap,
    )


def read_review(directory: Path) -> dict[str, Company]:
    data = (directory / FILE_NAME).read_bytes()
    if hashlib.sha256(data).hexdigest() != REVIEW_SHA256:
        raise ValueError("This copy differs from the reviewed snapshot")
    raw = json.loads(data, parse_float=Decimal)
    return {symbol: _company(symbol, raw[symbol]) for symbol in ISSUERS}
