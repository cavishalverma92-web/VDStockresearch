"""ISIN adjudication for the three reviewed NSE events, for comparison only.

Never register an issuer-wide alias. This module does not approve prices,
resolve unreviewed actions or change the split ledger.
"""

from dataclasses import dataclass

from stock_platform.data.providers.private_eod import PILOT


@dataclass(frozen=True)
class ActionReview:
    reported_isin: str
    reviewed_isin: str | None
    status: str


# Exact ex-date, record date, category and terms. See docs/DAILY_REFRESH.md.
_REVIEWED = {
    ("HDFCBANK", "INE040A01018", "2025-08-26", "2025-08-27", "bonus", "Bonus 1:1", 1, 1, None),
    (
        "HDFCBANK",
        "INE040A01018",
        "2026-06-19",
        "2026-06-19",
        "dividend",
        "Dividend - Rs 13 Per Share",
        None,
        None,
        13,
    ),
    (
        "ICICIBANK",
        "INE090A01013",
        "2026-08-03",
        "2026-08-03",
        "dividend",
        "Dividend - Rs 12 Per Share",
        None,
        None,
        12,
    ),
}


def review_bank_action(
    event: dict,
    *,
    snapshot_symbol: str,
    snapshot_isin: str,
    snapshot_series: str,
    snapshot_date: str,
) -> ActionReview:
    """Require matching ex-day NSE EQ identity before reconciling a TejHQ row."""
    reported = event.get("isin")
    blocked = ActionReview(reported if isinstance(reported, str) else "", None, "quarantine")
    symbol = event.get("symbol")
    if (
        symbol not in ("HDFCBANK", "ICICIBANK")
        or event.get("exchange") != "NSE"
        or snapshot_series != "EQ"
        or snapshot_symbol != symbol
        or snapshot_date != event.get("ex_date")
        or PILOT[symbol + ".NS"] != snapshot_isin
    ):
        return blocked
    if reported == snapshot_isin:
        return ActionReview(reported, snapshot_isin, "identity only")
    fields = (
        "symbol",
        "isin",
        "ex_date",
        "record_date",
        "type",
        "raw_subject",
        "ratio_num",
        "ratio_den",
        "cash_amount",
    )
    key = tuple(event.get(k) for k in fields)
    if not all(isinstance(v, str) for v in key[:6]) or any(
        v is not None and type(v) not in (int, float) for v in key[6:]
    ):
        return blocked
    if key not in _REVIEWED:
        return blocked
    return ActionReview(reported, snapshot_isin, "reviewed exception")
