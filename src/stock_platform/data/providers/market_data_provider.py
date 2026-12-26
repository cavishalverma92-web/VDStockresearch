"""Private EOD router and explicit legacy market-data adapters."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from math import isfinite
from typing import Any

import numpy as np
import pandas as pd

from stock_platform.analytics.session_bars import load_grid
from stock_platform.auth import load_kite_access_token
from stock_platform.config import get_settings, private_source
from stock_platform.data.providers.kite_provider import KiteProvider
from stock_platform.data.providers.private_eod import EodError, daily_frame
from stock_platform.data.providers.yahoo import YahooFinanceProvider
from stock_platform.data.validators.ohlcv_validator import validate_ohlcv
from stock_platform.utils.logging import get_logger

log = get_logger(__name__)


def _checked_frame(frame, symbol, source, start, end, interval, required):
    """Validate the response before a caller can overwrite a confirmed session."""
    if frame is None or frame.empty:
        raise ValueError("EMPTY_HISTORY")
    if frame.attrs.get("source", source) != source:
        raise ValueError("SOURCE_MISMATCH")
    for key, expected in (
        ("source", source),
        ("symbol", symbol),
        ("exchange", "NSE"),
        ("series", "EQ"),
    ):
        if key in frame and not frame[key].eq(expected).fillna(False).all():
            raise ValueError("IDENTITY_MISMATCH")
    if not isinstance(frame.index, pd.DatetimeIndex) or frame.index.hasnans:
        raise ValueError("BAD_DATES")
    idx = frame.index
    if idx.tz is not None:
        idx = idx.tz_convert("Asia/Kolkata").tz_localize(None)
    if interval == "1d":
        idx = idx.normalize()
    if idx.min().date() < start or idx.max().date() > end or idx.has_duplicates:
        raise ValueError("UNEXPECTED_DATES")
    if required is not None and required not in idx.date:
        raise ValueError("MISSING_CONFIRMED_CLOSE")
    frame = frame.set_axis(idx).sort_index()
    cols = ["open", "high", "low", "close", "adj_close", "volume"]
    frame[cols] = frame[cols].apply(pd.to_numeric, errors="coerce")
    if (
        not np.isfinite(frame[cols].to_numpy(dtype=float)).all()
        or (frame[cols] <= 0).any().any()
        or (frame.high < frame[["open", "close"]].max(axis=1)).any()
        or (frame.low > frame[["open", "close"]].min(axis=1)).any()
        or (frame.volume % 1 != 0).any()
    ):
        raise ValueError("INVALID_BAR")
    validate_ohlcv(frame, symbol=symbol, raise_on_error=True)
    return frame


class MarketDataProvider:
    """Select a single private daily source unless explicitly using a legacy adapter."""

    def __init__(
        self,
        provider_name: str | None = None,
        kite_provider: KiteProvider | None = None,
        yfinance_provider: YahooFinanceProvider | None = None,
        enable_kite_market_data: bool | None = None,
    ) -> None:
        settings = get_settings()
        self.provider_name = (provider_name or settings.daily_source).lower()
        self.strict_kite = provider_name is None and self.provider_name == "kite"
        self.enable_kite_market_data = self.provider_name in ("kite", "auto") and (
            settings.enable_kite_market_data
            if enable_kite_market_data is None
            else bool(enable_kite_market_data)
        )
        self.kite = kite_provider or KiteProvider(
            api_key=settings.kite_api_key,
            api_secret=settings.kite_api_secret,
            access_token=(load_kite_access_token() or "")
            if self.provider_name in ("kite", "auto") and self.enable_kite_market_data
            else "",
        )
        self.yfinance = yfinance_provider or YahooFinanceProvider()
        self.last_source = ""
        self.last_warning = ""
        log.info(
            "Market data provider selected: {}, kite_enabled={}",
            self.provider_name,
            self.enable_kite_market_data,
        )

    def get_ohlcv(
        self,
        symbol: str,
        start: date,
        end: date,
        interval: str = "1d",
        *,
        require_kite: bool = False,
        required_session: date | None = None,
    ) -> pd.DataFrame:
        """Return validated OHLCV without crossing private source boundaries."""
        require_kite = require_kite or self.strict_kite
        self.last_warning = ""
        self.last_source = ""
        if required_session is None and interval == "1d":
            grid = load_grid()
            if grid and start <= grid.final <= end:
                required_session = grid.final
        if require_kite and self.provider_name not in ("auto", "kite"):
            raise RuntimeError("KITE_NOT_SELECTED")
        if symbol.upper().strip().endswith(".BO"):
            raise ValueError("BSE instrument unsupported")
        if private_source(self.provider_name):
            frame = daily_frame(self.provider_name, symbol, start, end, interval)
            try:
                frame = _checked_frame(
                    frame, symbol, self.provider_name, start, end, interval, required_session
                )
            except Exception as exc:
                raise EodError(self._safe_exception_message(exc)) from None
            self.last_source = self.provider_name
            frame.attrs.update(
                source=self.last_source, provider_label=self.last_source, fallback_reason=""
            )
            return frame
        if self.provider_name == "yfinance":
            return self._from_yfinance(
                symbol, start, end, interval, label="yfinance", required=required_session
            )

        if self.provider_name not in {"kite", "auto"}:
            raise EodError("INVALID_EOD_PROVIDER")

        kite_blocker = self._kite_unavailable_reason()
        if not kite_blocker:
            try:
                frame = self.kite.get_historical_candles(
                    symbol=symbol,
                    from_date=start,
                    to_date=end,
                    interval=interval,
                )
                frame = _checked_frame(
                    frame, symbol, "kite", start, end, interval, required_session
                )
                self.last_source = "kite"
                frame.attrs["source"] = "kite"
                frame.attrs["provider_label"] = "Zerodha Kite"
                frame.attrs["fallback_reason"] = ""
                return frame
            except Exception as exc:
                if require_kite:
                    raise RuntimeError(self._safe_exception_message(exc)) from None
                self.last_warning = (
                    "Kite data unavailable; using yfinance fallback. "
                    f"Reason: {self._safe_exception_message(exc)}"
                )
                log.warning(
                    "Fallback to yfinance triggered for {}: {}",
                    symbol,
                    self._safe_exception_message(exc),
                )
        else:
            if require_kite:
                raise RuntimeError("KITE_SIGN_IN_OR_CONFIGURATION_REQUIRED")
            self.last_warning = f"Kite data unavailable; using yfinance fallback. {kite_blocker}"
            log.warning(
                "Fallback to yfinance triggered for {}: {}",
                symbol,
                kite_blocker,
            )

        return self._from_yfinance(symbol, start, end, interval, required=required_session)

    def get_ltp(self, symbols: list[str]) -> pd.DataFrame:
        """Get LTP from Kite when possible, otherwise approximate via latest yfinance close."""
        if any(s.strip().upper().endswith(".BO") for s in symbols):
            raise ValueError("BSE instrument unsupported")
        if self._can_try_kite():
            try:
                return self.kite.get_ltp(symbols)
            except Exception as exc:
                log.warning("Kite LTP failed; falling back to yfinance: {}", type(exc).__name__)
        if self.strict_kite or self.provider_name not in ("yfinance", "kite", "auto"):
            return pd.DataFrame()
        rows = []
        today = datetime.now(timezone(timedelta(hours=5, minutes=30))).date()
        start = today - timedelta(days=365)
        for symbol in symbols:
            prior = pd.DataFrame()
            try:
                frame = self.yfinance.get_ohlcv(symbol, start=start, end=today).sort_index()
                if not frame.empty:
                    prior = frame.loc[frame.index.date < today]
                    if not prior.empty:
                        value = float(prior.close.iloc[-1])
                        if prior.index.has_duplicates or not isfinite(value) or value <= 0:
                            prior = pd.DataFrame()
            except Exception:
                prior = pd.DataFrame()
                log.warning("PRIOR_CLOSE_UNAVAILABLE")
            rows.append(
                {
                    "symbol": symbol,
                    "exchange": "NSE" if symbol.upper().endswith(".NS") else "",
                    "ltp": None,
                    "prior_close": None if prior.empty else float(prior.iloc[-1]["close"]),
                    "effective_date": None if prior.empty else prior.index[-1].date(),
                    "kind": "unavailable" if prior.empty else "prior close",
                    "instrument_token": None,
                    "source": "yfinance",
                }
            )
        return pd.DataFrame(rows)

    def get_ohlc(self, symbols: list[str]) -> pd.DataFrame:
        if any(s.strip().upper().endswith(".BO") for s in symbols):
            raise ValueError("BSE instrument unsupported")
        if self._can_try_kite():
            try:
                return self.kite.get_ohlc(symbols)
            except Exception as exc:
                log.warning("Kite OHLC failed; returning empty fallback: {}", type(exc).__name__)
        return pd.DataFrame()

    def get_quote(self, symbols: list[str]) -> pd.DataFrame:
        if any(s.strip().upper().endswith(".BO") for s in symbols):
            raise ValueError("BSE instrument unsupported")
        if self._can_try_kite():
            try:
                return self.kite.get_quote(symbols)
            except Exception as exc:
                log.warning("Kite quote failed; returning empty fallback: {}", type(exc).__name__)
        return pd.DataFrame()

    def _from_yfinance(
        self,
        symbol: str,
        start: date,
        end: date,
        interval: str,
        label: str = "yfinance fallback",
        required: date | None = None,
    ) -> pd.DataFrame:
        try:
            frame = self.yfinance.get_ohlcv(symbol=symbol, start=start, end=end, interval=interval)
            if isinstance(frame, pd.DataFrame) and frame.empty and required is None:
                # Stock Research uses the empty frame to explain an offline start.
                # Never label an empty reply as a successful delivery.
                return frame
            frame = _checked_frame(frame, symbol, "yfinance", start, end, interval, required)
        except Exception as exc:
            raise RuntimeError("YAHOO_" + self._safe_exception_message(exc)) from None
        self.last_source = "yfinance"
        frame.attrs["source"] = "yfinance"
        frame.attrs["provider_label"] = label
        frame.attrs["fallback_reason"] = self.last_warning
        return frame

    def _can_try_kite(self) -> bool:
        return (
            self.provider_name in {"kite", "auto"}
            and self.enable_kite_market_data
            and self.kite.is_configured()
            and self.kite.has_access_token()
        )

    def _kite_unavailable_reason(self) -> str:
        if not self.enable_kite_market_data:
            return "ENABLE_KITE_MARKET_DATA is false."
        if not self.kite.is_configured():
            return "KITE_API_KEY or KITE_API_SECRET is missing."
        if not self.kite.has_access_token():
            return "KITE_ACCESS_TOKEN is missing or expired. Generate a fresh access token in Zerodha API Setup."
        return ""

    @staticmethod
    def _safe_exception_message(exc: Exception) -> str:
        if type(exc) is ValueError and str(exc) in {
            "EMPTY_HISTORY",
            "SOURCE_MISMATCH",
            "IDENTITY_MISMATCH",
            "BAD_DATES",
            "UNEXPECTED_DATES",
            "MISSING_CONFIRMED_CLOSE",
            "INVALID_BAR",
        }:
            return str(exc)
        cause = type(exc.__cause__).__name__
        return {
            "TokenException": "KITE_SESSION_REJECTED",
            "PermissionException": "KITE_PERMISSION_REQUIRED",
            "NetworkException": "KITE_NETWORK_ERROR",
            "Timeout": "KITE_TIMEOUT",
            "ReadTimeout": "KITE_TIMEOUT",
        }.get(cause, "PROVIDER_FAILED")

    def status(self) -> dict[str, Any]:
        return {
            "selected": self.provider_name,
            "kite_enabled": self.enable_kite_market_data,
            "kite_configured": self.kite.is_configured(),
            "kite_access_token": self.kite.has_access_token(),
            "last_source": self.last_source,
            "last_warning": self.last_warning,
        }
