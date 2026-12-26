"""Read-only Kite verification. No fallback, database writes or publication inference.

Supply an independently reviewed pair of dated NSE EQ observations via --reference.
The current session must be complete and checked on its actual date in India.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from time import sleep

from stock_platform.analytics.nse_sessions import FIRST, nse_eq_sessions
from stock_platform.analytics.session_bars import quoted_price
from stock_platform.data.providers.market_data_provider import MarketDataProvider

IST = timezone(timedelta(hours=5, minutes=30))
SYMBOLS = ("RELIANCE.NS", "TCS.NS", "INFY.NS", "HDFCBANK.NS", "ICICIBANK.NS")
FIELDS = ["open", "high", "low", "close", "volume"]


def _unique(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("Duplicate reference key")
    return data


def _check_session(day, now):
    here = now.astimezone(IST)
    if here.date() != day or here.time() < time(16):
        raise ValueError("Requires the same trading day after 16:00 IST")
    days = nse_eq_sessions(FIRST, day)
    if len(days) < 2 or days[-1] != day:
        raise ValueError("Session outside approved NSE dates")
    return days[-2:]


def _reference(data, days):
    if (
        data.get("source") != "EquityPandit"
        or data.get("series") != "NSE EQ"
        or data.get("published") is not True
    ):
        raise ValueError("Expected independently checked published NSE EQ history")
    rows = data["rows"]
    if set(rows) != set(SYMBOLS):
        raise ValueError("Expected all five symbols")
    for symbol in SYMBOLS:
        if set(rows[symbol]) != {str(d) for d in days}:
            raise ValueError("Both exact sessions required")
        for point in rows[symbol].values():
            if (
                not isinstance(point, list)
                or len(point) != 5
                or any(type(x) not in (int, float) or not 0 < x < float("inf") for x in point)
            ):
                raise ValueError("Invalid OHLCV")
            o, h, low, c, v = point
            if (
                low > min(o, c)
                or h < max(o, c)
                or int(v) != v
                or any(round(p, 2) != p for p in point[:4])
            ):
                raise ValueError("Invalid price or volume")
    return rows


def check_pair(provider, days, reference):
    """Compare two sessions from Kite with an independently sourced pair."""
    rows = _reference(reference, days)
    results = {}
    for i, symbol in enumerate(SYMBOLS):
        if i:
            sleep(0.4)
        try:
            frame = provider.get_ohlcv(
                symbol, days[0], days[1], require_kite=True, required_session=days[1]
            )
            if (
                tuple(frame.index.date) != days
                or frame.attrs.get("source") != "kite"
                or frame.attrs.get("fallback_reason")
                or not frame.source.eq("kite").all()
                or not frame.symbol.eq(symbol).all()
                or not frame.exchange.eq("NSE").all()
            ):
                results[symbol] = {"error": "INCOMPLETE_KITE_PAIR"}
                continue
            differences = []
            for d, bar in zip(days, frame[FIELDS].values, strict=True):
                price = quoted_price(bar[:4]).tolist() + [bar[4]]
                differences.extend(
                    f"{d} {k}"
                    for k, x, y in zip(FIELDS, price, rows[symbol][str(d)], strict=True)
                    if x != y
                )
            results[symbol] = (
                {"mismatch": differences}
                if differences
                else {
                    "previous": rows[symbol][str(days[0])][3],
                    "close": rows[symbol][str(days[1])][3],
                    "volume": rows[symbol][str(days[1])][4],
                }
            )
        except RuntimeError as exc:
            results[symbol] = {
                "error": str(exc)
                if str(exc)
                in {
                    "KITE_SESSION_REJECTED",
                    "KITE_PERMISSION_REQUIRED",
                    "KITE_NETWORK_ERROR",
                    "KITE_TIMEOUT",
                    "MISSING_CONFIRMED_CLOSE",
                    "INVALID_BAR",
                    "IDENTITY_MISMATCH",
                    "KITE_SIGN_IN_OR_CONFIGURATION_REQUIRED",
                    "EMPTY_HISTORY",
                }
                else "KITE_FAILED"
            }
        except Exception:
            results[symbol] = {"error": "KITE_FAILED"}
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, help="Reviewed local JSON from a separate source")
    parser.add_argument("--session", type=date.fromisoformat)
    parser.add_argument(
        "--check-access", action="store_true", help="Test quotes and historical access only"
    )
    args = parser.parse_args()
    if args.check_access:
        if args.session or args.reference:
            parser.error("Choose access or closing validation")
    elif not (args.session and args.reference):
        parser.error("Both --session and --reference are required")
    try:
        provider = MarketDataProvider("kite")
        if (
            not provider.enable_kite_market_data
            or not provider.kite.is_configured()
            or not provider.kite.has_access_token()
        ):
            print("KITE_SIGN_IN_OR_CONFIGURATION_REQUIRED")
            return 2
        if args.check_access:
            if not provider.kite.connection_test()["ok"]:
                print("QUOTE_ACCESS_FAILED")
                return 2
            today = datetime.now(IST).date()
            frame = provider.get_ohlcv(
                "RELIANCE.NS", today - timedelta(days=14), today, require_kite=True
            )
            if frame.empty or frame.attrs.get("source") != "kite":
                return 2
            print("KITE_QUOTES_AND_HISTORY_AVAILABLE", frame.index[-1].date())
            return 0
        days = _check_session(args.session, datetime.now(IST))
        reference = json.loads(
            args.reference.read_text(encoding="utf-8-sig"), object_pairs_hook=_unique
        )
        results = check_pair(provider, days, reference)
        finished = datetime.now(IST)
        _check_session(args.session, finished)
        ok = all("close" in results[s] for s in SYMBOLS)
        print(
            json.dumps(
                {
                    "passed": ok,
                    "checked_ist": finished.isoformat(),
                    "dates": list(map(str, days)),
                    "source": "kite",
                    "results": results,
                },
                allow_nan=False,
            )
        )
        return 0 if ok else 1
    except Exception:
        print("CHECK_BLOCKED: verify the session, reference, configuration and Kite permissions")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
