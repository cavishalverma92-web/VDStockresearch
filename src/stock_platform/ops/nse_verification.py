"""User-triggered informational comparison. No cache, persistence or model calls."""

import json
from datetime import datetime, timedelta, timezone
from http.client import HTTPSConnection
from itertools import count
from math import isfinite

from stock_platform.analytics.session_bars import load_grid, resolve_bars
from stock_platform.config import get_settings
from stock_platform.data.providers.private_eod import FIELDS, PILOT
from stock_platform.data.repositories.price_daily import fetch_price_daily


class _Reference:
    def __init__(self):
        self.ids = count(1)
        self.headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        info = self._rpc(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "private-close-review", "version": "1.4"},
            },
        )
        self.headers["MCP-Protocol-Version"] = info["protocolVersion"]
        self._rpc("notifications/initialized", {})

    def _rpc(self, method, params):
        request = {"jsonrpc": "2.0", "method": method, "params": params}
        if method != "notifications/initialized":
            request["id"] = next(self.ids)
        conn = HTTPSConnection("mcp.nseindia.in", timeout=12)
        try:
            conn.request("POST", "/bhavcopy/cm/mcp", json.dumps(request), self.headers)
            reply = conn.getresponse()
            if reply.status not in (200, 202, 204):
                raise ValueError
            if session_id := reply.getheader("Mcp-Session-Id"):
                self.headers["Mcp-Session-Id"] = session_id
            if "id" not in request:
                return None
            raw = reply.read(500_000).decode().strip()
            if raw.startswith(("data:", "event:", ":")):
                raw = next(line[5:] for line in raw.splitlines() if line.startswith("data:"))
            result = json.loads(raw)
            if result.get("id") != request["id"] or "error" in result:
                raise ValueError
            return result["result"]
        finally:
            conn.close()

    def query(self, tool, symbol, **dates):
        if tool not in ("get_stock_history", "get_corporate_actions") or symbol not in PILOT:
            raise ValueError
        ticker = symbol.removesuffix(".NS")
        body = self._rpc("tools/call", {"name": tool, "arguments": {"symbol": ticker, **dates}})
        if body.get("isError"):
            raise ValueError
        result = json.loads(body["content"][0]["text"])
        if result["symbol"] != ticker:
            raise ValueError
        return result


def _compare(reference, symbol, days, bars):
    first, last = map(str, days)
    actions = reference.query("get_corporate_actions", symbol, fromDate=first, toDate=last)
    if (
        actions["from"] != first
        or actions["to"] != last
        or actions["actions"] != []
        or type(actions["count"]) is not int
        or actions["count"] != 0
    ):
        return [{"symbol": symbol, "status": "Review corporate actions before comparing"}]
    history = reference.query("get_stock_history", symbol, months=1, endDate=last)
    result = []
    for day, (_, bar) in zip(days, bars.iterrows(), strict=True):
        rows = [r for r in history["data"] if r["date"] == str(day) and r["series"] == "EQ"]
        item = {
            "symbol": symbol,
            "session": str(day),
            "source": bar.observation_source,
            "basis": bar.price_basis,
            "actions": "None returned for pair",
        }
        if len(rows) != 1 or rows[0]["symbol"] != symbol.removesuffix(".NS"):
            result.append(dict(item, status="Missing, duplicate or wrong NSE EQ observation"))
            continue
        row = rows[0]
        if (
            any(
                type(row[f]) not in (int, float) or not isfinite(row[f]) or row[f] <= 0
                for f in FIELDS
            )
            or row["volume"] % 1
            or row["high"] < max(row["open"], row["close"])
            or row["low"] > min(row["open"], row["close"])
        ):
            result.append(dict(item, status="Invalid NSE bar"))
            continue
        different = [f for f in FIELDS if bar[f] != row[f]]
        item["status"] = "Review " + ", ".join(different) if different else "OHLCV match"
        for field in FIELDS:
            item["Saved " + field] = float(bar[field])
            item["NSE " + field] = row[field]
        result.append(item)
    return result


def verify_saved(session):
    """Compare the two most recent reviewed sessions, never infer a holiday close."""
    if get_settings().app_env.lower() == "production":
        raise ValueError("Private verification only")
    grid = load_grid()
    if not grid or len(grid.sessions) < 2:
        return [{"status": "Confirm two sessions first"}]
    days = grid.sessions[-2:]
    results = []
    reference = None
    for symbol in PILOT:
        saved = fetch_price_daily(session, symbol, start=days[0], end=days[-1])
        selection = resolve_bars(saved, symbol, grid, start=days[0])
        if selection.reason or any(day in grid.actions[symbol] for day in days):
            results.append(
                {"symbol": symbol, "status": selection.reason or "Check adjustment basis"}
            )
            continue
        try:
            if reference is None:
                reference = _Reference()
            results.extend(_compare(reference, symbol, days, selection.bars))
        except Exception:
            results.append({"symbol": symbol, "status": "NSE verification unavailable"})
            if reference is None:
                break
    checked = datetime.now(timezone(timedelta(hours=5, minutes=30))).isoformat(timespec="seconds")
    return [dict(row, checked_ist=checked) for row in results]
