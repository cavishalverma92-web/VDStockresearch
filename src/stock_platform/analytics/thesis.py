"""Plain-language prompts. No forecast, target price or automated filing assessment."""

from dataclasses import dataclass

from stock_platform.analytics.research import Driver, Review, Snapshot


@dataclass(frozen=True)
class BusinessTest:
    case: str
    risk: str
    challenge: str
    filings: str | None = None


# Illustrative two-quarter tests, not management guidance or findings.
TESTS = {
    "RELIANCE.NS": BusinessTest(
        "Retail and digital services can grow operating earnings together.",
        "One business could mask weakness in the other or in refining and chemicals.",
        "Compare each segment’s earnings before interest, tax, depreciation and amortisation (EBITDA) with the same quarter last year. If either retail or digital services declines in both of the next two reports, the broad growth case fails this test.",
        "https://www.ril.com/investors/financial-reporting",
    ),
    "TCS.NS": BusinessTest(
        "Revenue can grow without sacrificing operating margin.",
        "New contracts may convert to revenue slowly or earn less per rupee of sales.",
        "Check like-for-like currency revenue growth and operating margin against a year earlier. Two consecutive quarters of shrinking revenue or two of falling margin would challenge profitable growth.",
        "https://www.tcs.com/investor-relations/financial-statements",
    ),
    "INFY.NS": BusinessTest(
        "Reported profits translate into cash.",
        "Slower collections or higher capital spending can absorb earnings.",
        "Compare free cash flow with net profit over the same period. If profit grows year on year while free cash flow falls in two consecutive quarters, revisit cash conversion and check receivables.",
        "https://www.infosys.com/investors/reports-filings/quarterly-results.html",
    ),
    "HDFCBANK.NS": BusinessTest(
        "The bank can fund loan growth without squeezing its lending margin.",
        "Deposits may grow too slowly, forcing the bank to pay more for funding.",
        "Compare annual growth in deposits and advances on the same basis. If deposits lag advances and net interest margin falls from the prior quarter in two successive reports, reassess the funding case.",
        "https://www.hdfc.bank.in/about-us/investor-relations/financial-results",
    ),
    "ICICIBANK.NS": BusinessTest(
        "Loan growth can continue while credit quality holds up.",
        "Write-offs and recoveries can obscure new problem loans.",
        "Check new gross non-performing loans and provisions relative to average loans. If both ratios rise quarter on quarter twice in a row, reassess credit quality.",
        "https://www.icici.bank.in/about-us/qfr",
    ),
}

GENERIC = BusinessTest(
    "Identify the business measure your case depends on.",
    "An improving chart can coexist with deteriorating operating performance.",
    "Write down the metric, its minimum acceptable value and a review date. Revisit the case if the next comparable filing misses that threshold. Check one-off items and changes in reporting basis first.",
)


def explain_driver(driver: Driver) -> str:
    if driver.name == "Momentum":
        return (
            f"{driver.before} → {driver.after}. The 14-day relative strength index crossed into a different range. "
            f"The model scored it {driver.new_value:.0f}/100, previously {driver.old_value:.0f}/100."
        )
    context = {
        "Signals": "The model rewards more active positive patterns, up to its cap.",
        "Trend": "The strongest trend requires the close above the 50-day exponential average, with that average above the 200-day one.",
        "Volume": "The model rewards higher volume relative to its 20-session average, even on a down day.",
        "Coverage": "The set of available inputs changed, so the model averaged a different set of measures.",
    }
    return f"{driver.before} → {driver.after}. {context[driver.name]}"


def signal_changes(review: Review) -> list[str]:
    if not review.prior or not review.current:
        return []
    old, new = review.prior.signals, review.current.signals
    changes = []
    for label, first, second in (("New", new, old), ("No longer active", old, new)):
        names = [name for name in first if name not in second]
        if names:
            changes.append(label + " · " + ", ".join(names))
    if changes and len(old) == len(new):
        changes.append("The count stayed the same, so this swap added no points.")
    return changes


def risk_flags(p: Snapshot) -> list[tuple[str, str]]:
    flags = []
    if p.bearish:
        flags.append(
            (
                "Bearish crossover",
                "The 50-day simple average crossed below the 200-day average. It earns no positive signal points.",
            )
        )
    if p.ema200 is None or p.ema50 is None:
        flags.append(
            (
                "Short history",
                "The 200-day trend cannot be tested. Its weight is shared by the available inputs.",
            )
        )
    elif p.close <= p.ema200:
        flags.append(
            (
                "Weak long-term trend",
                f"The close is at or below the 200-day exponential average of ₹{p.ema200:,.2f}.",
            )
        )
    elif p.close <= p.ema50:
        flags.append(
            (
                "Short-term weakness",
                f"The close is at or below the 50-day exponential average of ₹{p.ema50:,.2f}.",
            )
        )
    elif p.ema50 <= p.ema200:
        flags.append(
            ("Mixed trend", "The 50-day exponential average is at or below the 200-day average.")
        )
    if p.rsi is not None and p.rsi > 65:
        flags.append(
            (
                "Elevated momentum",
                f"RSI is {p.rsi:.2f}, above the model’s preferred range. A high reading alone cannot predict a reversal.",
            )
        )
    elif p.rsi is not None and p.rsi < 35:
        flags.append(
            (
                "Weak momentum",
                f"RSI is {p.rsi:.2f}. A low reading alone does not confirm a rebound.",
            )
        )
    if p.volume is not None and p.volume < 1:
        flags.append(
            (
                "Below-average volume",
                f"Volume was {p.volume:.2f}× its 20-session average. Check whether a price move attracts wider participation.",
            )
        )
    if not p.signals:
        flags.append(
            (
                "No positive pattern",
                "None of the monitored positive patterns was active on this close.",
            )
        )
    if not flags:
        flags.append(
            (
                "Business checks pending",
                "The chart alone cannot establish earnings quality or valuation. Verify the latest filings.",
            )
        )
    return flags


def trend_test(p: Snapshot) -> tuple[str, str]:
    if p.ema200 is None:
        return (
            "Insufficient history",
            "Wait for 200 comparable sessions to test the long-term price trend.",
        )
    passes = p.close > p.ema200
    gap = (p.close / p.ema200 - 1) * 100
    detail = (
        f"Close ₹{p.close:,.2f} · 200-day exponential average ₹{p.ema200:,.2f} · gap {gap:+.1f}%."
    )
    if passes:
        return (
            "Above the long-term average",
            detail
            + " A future close at or below that day’s recalculated average would break this trend test.",
        )
    return (
        "Trend test already failed",
        detail
        + " The close would need to move above the recalculated average to meet this test again.",
    )
