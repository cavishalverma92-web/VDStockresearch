"""Private, single-user daily observations. No website scraping or implicit fallback."""

import csv
import json
from datetime import date, datetime, time, timedelta
from http.client import HTTPSConnection
from pathlib import Path

import pandas as pd

from stock_platform.config import get_settings, is_csv_source

# NSE_EQ instrument keys. Expand only after checking symbol, series and ISIN.
PILOT = {
    "RELIANCE.NS": "INE002A01018",
    "TCS.NS": "INE467B01029",
    "INFY.NS": "INE009A01021",
    "HDFCBANK.NS": "INE040A01034",
    "ICICIBANK.NS": "INE090A01021",
}
FIELDS = ["open", "high", "low", "close", "volume"]
HEADER = ["supplier", "symbol", "isin", "exchange", "series", "date", *FIELDS]


class EodError(RuntimeError):
    """Only constant diagnostic codes are safe to surface in refresh outcomes."""


def _download(key, start, end, token):
    conn = HTTPSConnection("api.upstox.com", timeout=20)
    try:
        conn.request(
            "GET",
            f"/v3/historical-candle/{key}/days/1/{end}/{start}",
            headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
        )
        response = conn.getresponse()
        if response.status in (401, 403):
            raise EodError("UPSTOX_AUTHORIZATION_REQUIRED")
        if response.status == 429:
            raise EodError("UPSTOX_RATE_LIMIT")
        if response.status != 200:
            raise EodError("UPSTOX_UNAVAILABLE")
        return json.loads(response.read(2_000_000))
    finally:
        conn.close()


def _history(symbol, start, end, token):
    if not token:
        raise EodError("UPSTOX_TOKEN_REQUIRED")
    instrument = "NSE_EQ|" + PILOT[symbol]
    reply = _download(instrument.replace("|", "%7C"), start, end, token)
    data = reply["data"]
    if reply["status"] != "success" or data.get("instrument_key", instrument) != instrument:
        raise EodError("UPSTOX_HISTORY_REJECTED")
    for candle in data["candles"]:
        if (
            not isinstance(candle, list)
            or len(candle) != 7
            or any(type(v) not in (float, int) for v in candle[1:6])
        ):
            raise EodError("INVALID_DAILY_CANDLE")
        stamp = datetime.fromisoformat(candle[0])
        if stamp.utcoffset() != timedelta(hours=5, minutes=30) or stamp.time() != time.min:
            raise EodError("EXPECTED_IST_DAILY_TIMESTAMP")
        yield [stamp.date(), *candle[1:6]]


def _file(settings, source, symbol, start, end):
    if not settings.eod_csv_rights_confirmed:
        raise EodError("CSV_RIGHTS_REQUIRED")
    path = Path(settings.raw_dir) / "private_eod.csv"
    if not path.is_file():
        raise EodError("CSV_REQUIRED")
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream, strict=True)
        if rows.fieldnames != HEADER:
            raise EodError("INVALID_CSV_COLUMNS")
        for row in rows:
            if (
                None in row
                or None in row.values()
                or row["supplier"] != source[4:]
                or row["exchange"] != "NSE"
                or row["series"] != "EQ"
                or PILOT.get(row["symbol"]) != row["isin"]
            ):
                raise EodError("CSV_IDENTITY_MISMATCH")
            day = date.fromisoformat(row["date"])
            if day.isoformat() != row["date"]:
                raise EodError("INVALID_CSV_DATE")
            if row["symbol"] == symbol and start <= day <= end:
                yield [day, *(row[col] for col in FIELDS)]


def daily_frame(source: str, symbol: str, start: date, end: date, interval: str):
    settings = get_settings()
    if settings.app_env.lower() == "production":
        raise EodError("PRIVATE_DATA_DISABLED")
    if symbol not in PILOT or interval != "1d" or start > end:
        raise EodError("PILOT_DAILY_EQ_ONLY")
    try:
        if source == "upstox":
            rows = _history(
                symbol, start, end, settings.upstox_analytics_token.get_secret_value().strip()
            )
        elif is_csv_source(source):
            rows = _file(settings, source, symbol, start, end)
        else:
            raise EodError("INVALID_EOD_PROVIDER")
        frame = pd.DataFrame(list(rows), columns=["date", *FIELDS]).set_index("date")
        frame.index = pd.DatetimeIndex(frame.index)
        return frame.assign(
            adj_close=frame.close, symbol=symbol, exchange="NSE", series="EQ", source=source
        )
    except EodError:
        raise
    except Exception:
        raise EodError("DAILY_DATA_UNAVAILABLE_OR_MALFORMED") from None
