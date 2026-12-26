"""Synthetic statements only. The private evidence file is excluded from Git."""

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from stock_platform import config
from stock_platform.analytics.fundamentals import disclosures as d

PAGE = Path("src/stock_platform/ui/pages/15_financial_research.py")


def example(symbol):
    rows = []
    for i, key in enumerate(d.YEARS + d.QUARTERS):
        n = 100 if i < 5 else 25
        item = dict(period=key, source="Sep 2026", profit=n)
        if symbol in d.BANKS:
            item.update(gnpa=1.25)
            if symbol == "HDFCBANK.NS":
                item.update(interest_earned=4 * n, interest_expended=n, unit="crore")
                if i < 2:
                    item.update(
                        interest_earned=400 * n,
                        interest_expended=100 * n,
                        unit="lakh",
                        profit=100 * n,
                    )
            else:
                item["nii"] = 3 * n
        else:
            item["revenue"] = n * 3
        rows.append(item)
    return dict(
        name=symbol,
        headline="Example",
        fact="Fixture",
        watch="Read",
        basis="Example",
        locator="Table",
        sources={"Sep 2026": "https://example.org/"},
        records=rows,
        half=[149 if symbol == "INFY.NS" else 150, 50],
    )


@pytest.fixture
def sample(tmp_path, monkeypatch):
    folder = tmp_path / "processed"
    folder.mkdir()
    payload = json.dumps({s: example(s) for s in d.ISSUERS}).encode()
    (folder / d.FILE_NAME).write_bytes(payload)
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config.get_settings(), "app_env", "development")
    monkeypatch.setattr(d, "REVIEW_SHA256", hashlib.sha256(payload).hexdigest())
    return folder


@pytest.mark.parametrize("symbol", d.ISSUERS)
def test_period_alignment(sample, symbol):
    company = d.read_review(sample)[symbol]
    assert company.prior(company.quarters[-1]).key == "2025-09"
    assert company.prior(company.quarters[0]) is None
    assert company.prior(company.years[-1]).key == "FY25"
    assert company.years[0].income == 300
    assert company.years[0].profit == 100
    assert company.quarters[1].ratio == (Decimal("1.25") if company.bank else Decimal(100) / 3)
    assert company.half_gap == int(symbol == "INFY.NS")


def test_merger_and_growth(sample):
    bank = d.read_review(sample)["HDFCBANK.NS"]
    assert [bank.prior(p) is None for p in bank.years] == [True, False, True, True, False]
    assert d.growth(Decimal(81), Decimal(90)) == -10
    assert d.growth(Decimal(81), Decimal(-90)) is None
    assert d.growth(Decimal(81), Decimal(0)) is None


@pytest.mark.parametrize(
    "idx,key,value",
    [
        (0, "period", "FY25"),
        (1, "source", "unknown"),
        (4, "profit", 101),
        (7, "revenue", 76),
        (12, "revenue", 76),
        (12, "profit", 24),
        (0, "revenue", 0),
    ],
)
def test_reject_unexplained_difference(idx, key, value):
    info = example("TCS.NS")
    info["records"][idx][key] = value
    with pytest.raises(ValueError):
        d._company("TCS.NS", info)


def test_gnpa_is_an_observation():
    info = example("ICICIBANK.NS")
    info["records"][10]["gnpa"] = 1.6
    with pytest.raises(ValueError):
        d._company("ICICIBANK.NS", info)


def test_no_fallback_to_unreviewed_file(sample):
    p = sample / d.FILE_NAME
    p.write_bytes(p.read_bytes() + b" ")
    with pytest.raises(ValueError):
        d.read_review(sample)
    app = AppTest.from_file(str(PAGE), default_timeout=40).run()
    assert app.warning and not app.metric and not app.exception


def test_no_local_access_in_production(sample, monkeypatch):
    monkeypatch.setattr(config.get_settings(), "app_env", "production")
    monkeypatch.setattr(d, "read_review", lambda *_: pytest.fail("No local review access"))
    app = AppTest.from_file(str(PAGE), default_timeout=40).run()
    assert not app.exception and not app.metric and app.info


def test_uncovered_ticker_and_switching(sample):
    app = AppTest.from_file(str(PAGE), default_timeout=20)
    app.session_state["research_symbol"] = "ALPHA.NS"
    app.run()
    assert not app.metric and app.info and not app.exception
    for symbol in d.ISSUERS:
        app.selectbox[0].select(symbol).run()
        assert not app.exception
        assert app.session_state["research_symbol"] == symbol
        assert app.metric[0].label == (
            "Net interest income" if symbol in d.BANKS else "Revenue from operations"
        )
    app.selectbox[0].select("HDFCBANK.NS").run()
    app.radio[0].set_value("5 years").run()
    assert not app.exception and any("merger" in m.value for m in app.info)
