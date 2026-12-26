"""NSE cash-market calendar check for the reviewed interval, not publication evidence.

NSE/CMTR 65587 and 71775, amended by 72260 and 72349. The October 2025
Muhurat session is a weekday. Budget and November 2026 Muhurat are Sundays.
"""

from datetime import date, timedelta

FIRST = date(2025, 4, 1)
LAST = date(2027, 1, 31)  # January only, NSE/CMTR/78111
_CLOSED = frozenset(
    map(
        date.fromisoformat,
        [
            "2025-04-10",
            "2025-04-14",
            "2025-04-18",
            "2025-05-01",
            "2025-08-15",
            "2025-08-27",
            "2025-10-02",
            "2025-10-22",
            "2025-11-05",
            "2025-12-25",
            "2026-01-15",
            "2026-01-26",
            "2026-03-03",
            "2026-03-26",
            "2026-03-31",
            "2026-04-03",
            "2026-04-14",
            "2026-05-01",
            "2026-05-28",
            "2026-06-26",
            "2026-09-14",
            "2026-10-02",
            "2026-10-20",
            "2026-11-10",
            "2026-11-24",
            "2026-12-25",
            "2027-01-26",
        ],
    )
)
_SPECIAL = {date(2026, 2, 1), date(2026, 11, 8)}


def nse_eq_sessions(start: date, end: date) -> tuple[date, ...]:
    """Enumerate only the bounded, reviewed interval. Never infer a final date."""
    if not FIRST <= start <= end <= LAST:
        raise ValueError("Outside reviewed NSE calendar")
    days = (start + timedelta(days=i) for i in range((end - start).days + 1))
    return tuple(d for d in days if d in _SPECIAL or (d.weekday() < 5 and d not in _CLOSED))


def check_calendar(sessions: tuple[date, ...]) -> None:
    """Require exact agreement on the overlap with the operator's calendar."""
    if not sessions:
        raise ValueError("No sessions")
    first, last = max(FIRST, sessions[0]), min(LAST, sessions[-1])
    if first <= last:
        provided = tuple(d for d in sessions if first <= d <= last)
        if provided != nse_eq_sessions(first, last):
            raise ValueError("Calendar conflicts with reviewed NSE trading sessions")
