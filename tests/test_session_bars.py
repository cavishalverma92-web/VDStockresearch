from datetime import date

import pandas as pd
import pytest

from stock_platform.analytics.session_bars import SessionGrid, resolve_bars

DAYS = (date(2026, 1, 5), date(2026, 1, 6))


def observations(prices=(131.79, 137.80), source="kite"):
    return pd.DataFrame(
        {**dict.fromkeys(("open", "high", "low", "close"), prices), "volume": 10, "source": source},
        index=pd.to_datetime(DAYS),
    )


def evidence(actions=None, basis="raw"):
    return SessionGrid(
        DAYS,
        DAYS[-1],
        {"A.NS": {"kite": basis, "yfinance": "raw"}},
        {"A.NS": actions or {}},
        "kite",
    )


def test_source_conflict_is_order_independent():
    rows = pd.concat([observations(), observations((131.79, 136.80), "yfinance").tail(1)])
    for order in (rows, rows.iloc[::-1]):
        result = resolve_bars(order, "A.NS", evidence())
        assert result.conflicts == (DAYS[-1],)
        assert result.bars.empty
    assert resolve_bars(observations(), "A.NS", evidence()).bars.close.tolist() == [131.79, 137.80]


@pytest.mark.parametrize(
    "kind",
    ["missing", "volume", "switch", "duplicate", "wrong venue", "unknown calendar", "series"],
)
def test_invalid_windows(kind):
    frame = observations()
    grid = evidence()
    if kind == "missing":
        frame = frame.head(1)
    if kind == "volume":
        frame["volume"] = None
    if kind == "switch":
        frame.loc[frame.index[-1], "source"] = "yfinance"
    if kind == "duplicate":
        frame = pd.concat([frame, frame.tail(1)])
    if kind == "wrong venue":
        frame["symbol"] = "A.BO"
    if kind == "unknown calendar":
        grid = None
    if kind == "series":
        frame["series"] = "BE"
    assert resolve_bars(frame, "A.NS", grid).reason


@pytest.mark.parametrize(
    ("basis", "price", "factor"),
    [("raw", 200, 2), ("raw", 200, 1 + 1 / 1), ("split_adjusted", 100, 2)],
)
def test_split_or_one_for_one_bonus_once(basis, price, factor):
    frame = observations((price, 100))
    original = frame.copy()
    result = resolve_bars(frame, "A.NS", evidence({DAYS[1]: factor}, basis))
    assert result.bars.close.tolist() == [100, 100]
    assert result.bars.volume.tolist() == [20 if basis == "raw" else 10, 10]
    pd.testing.assert_frame_equal(frame, original)


def test_local_evidence_loader(tmp_path, monkeypatch):
    import json

    from stock_platform import config
    from stock_platform.analytics.session_bars import load_grid

    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    assert load_grid() is None
    (tmp_path / "raw").mkdir()
    path = tmp_path / "raw/session_evidence.json"
    data = dict(
        sessions=[d.isoformat() for d in DAYS],
        final_ist=DAYS[-1].isoformat(),
        basis={"A.NS": {"kite": "raw"}},
        actions={"A.NS": {}},
    )
    path.write_text(json.dumps(data))
    assert resolve_bars(observations(), "A.NS", load_grid()).bars.close.tolist() == [131.79, 137.8]
    ambiguous = json.dumps(data).replace('"A.NS": {}', '"A.NS": {"2026-01-06":null,"2026-01-06":2}')
    path.write_text(ambiguous)
    assert load_grid() is None
    data["sessions"].reverse()
    path.write_text(json.dumps(data))
    assert load_grid() is None
