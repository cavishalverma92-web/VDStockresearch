"""Tests for manual fundamentals CSV/Excel import helpers."""

from __future__ import annotations

import pandas as pd
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from stock_platform.analytics.fundamentals.importer import (
    import_manual_fundamentals,
    normalize_manual_fundamentals_frame,
    preview_manual_fundamentals_import,
)
from stock_platform.data.repositories import fetch_fundamentals_annual
from stock_platform.db.models import Base, StockUniverse


def _annual_frame() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Ticker": "RELIANCE",
                "Year": 2025,
                "Sales": "10,000",
                "Gross Profit": "7,000",
                "Operating Profit": "2,500",
                "EBIT": "2,000",
                "Net Profit": "1,500",
                "EPS": "110",
                "Cash From Operating Activity": "2,100",
                "Capex": "-500",
                "Borrowings": "3,000",
                "Total Assets": "20,000",
                "Total Liabilities": "8,000",
                "Current Assets": "5,000",
                "Current Liabilities": "2,000",
                "Reserves": "9,000",
                "Shares Outstanding": "676",
                "Market Cap": "150,000",
            }
        ]
    )


def test_normalize_manual_fundamentals_aliases_and_crore_scaling() -> None:
    normalized = normalize_manual_fundamentals_frame(
        _annual_frame(),
        statement_type="annual",
        source="manual_screener_export",
        values_in_crores=True,
        share_unit="shares",
    )

    assert normalized.loc[0, "symbol"] == "RELIANCE.NS"
    assert normalized.loc[0, "fiscal_year"] == 2025
    assert normalized.loc[0, "revenue"] == 100_000_000_000
    assert normalized.loc[0, "eps"] == 110
    assert normalized.loc[0, "source"] == "manual_screener_export"


def test_preview_manual_fundamentals_reports_missing_required_columns() -> None:
    preview = preview_manual_fundamentals_import(
        pd.DataFrame([{"symbol": "TCS", "fiscal_year": 2025, "net_profit": 1000}]),
        statement_type="annual",
        source="manual_screener_export",
        values_in_crores=False,
    )

    assert not preview.ok
    assert "TCS.NS" in preview.errors


def test_import_manual_fundamentals_writes_annual_rows() -> None:
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)

    result = import_manual_fundamentals(
        _annual_frame(),
        statement_type="annual",
        source="manual_screener_export",
        values_in_crores=True,
        share_unit="shares",
        dry_run=False,
        engine=engine,
    )

    with Session(engine) as session:
        annual = fetch_fundamentals_annual(
            session,
            "RELIANCE.NS",
            source="manual_screener_export",
        )
        stock = session.scalar(select(StockUniverse).where(StockUniverse.symbol == "RELIANCE.NS"))

    assert result.inserted == 1
    assert result.updated == 0
    assert list(annual["symbol"]) == ["RELIANCE.NS"]
    assert annual.loc[0, "revenue"] == 100_000_000_000
    assert stock is not None


def test_units_aliases_and_bad_quarter():
    opts = dict(statement_type="annual", source="test")
    for frame in (
        _annual_frame().rename(columns={"EBIT": "PBT"}),
        _annual_frame().rename(columns={"Shares Outstanding": "Equity Capital"}),
    ):
        assert not preview_manual_fundamentals_import(
            frame, **opts, values_in_crores=True, share_unit="shares"
        ).ok
    assert not preview_manual_fundamentals_import(_annual_frame(), **opts).ok
    assert not preview_manual_fundamentals_import(_annual_frame(), **opts, values_in_crores=True).ok
    assert not preview_manual_fundamentals_import(
        _annual_frame().assign(quarter=7),
        statement_type="quarterly",
        source="test",
        values_in_crores=True,
        share_unit="shares",
    ).ok


def test_reimport_preserves_valid_amounts_and_rejects_conflicting_units():
    engine = create_engine("sqlite:///:memory:")
    opts = dict(
        statement_type="annual",
        engine=engine,
        dry_run=False,
        allow_partial=True,
        source="manual",
        values_in_crores=True,
        share_unit="shares",
    )
    assert import_manual_fundamentals(_annual_frame(), **opts).inserted == 1
    for value in ("mistyped", "inf", "1e400", "1,2,3"):
        result = import_manual_fundamentals(_annual_frame().assign(Sales=value), **opts)
        assert (result.updated, result.skipped) == (0, 1)
    for frame in (
        _annual_frame().rename(columns={"Sales": "Revenue (Rs)"}),
        _annual_frame().assign(source="another"),
    ):
        assert "file" in import_manual_fundamentals(frame, **opts).preview.errors
    import_manual_fundamentals(_annual_frame().assign(Sales=""), **opts)
    with Session(engine) as session:
        assert (
            fetch_fundamentals_annual(session, "RELIANCE.NS").iloc[0].revenue == 10000 * 10_000_000
        )


def test_repeat_csv_and_xlsx_and_partial(tmp_path):
    from sqlalchemy import inspect

    for extension in ("csv", "xlsx"):
        engine = create_engine("sqlite:///:memory:")
        frame = pd.concat([_annual_frame(), _annual_frame().assign(Ticker="BAD", Sales="-1")])
        path = tmp_path / ("accounts." + extension)
        if extension == "csv":
            frame.to_csv(path, index=False)
            data = pd.read_csv(path)
        else:
            frame.to_excel(path, index=False, engine="openpyxl")
            data = pd.read_excel(path, engine="openpyxl")
        opts = dict(
            engine=engine,
            statement_type="annual",
            source="test",
            values_in_crores=True,
            share_unit="crore shares",
            allow_partial=True,
        )
        preview = import_manual_fundamentals(data, **opts, dry_run=True)
        assert not inspect(engine).get_table_names()
        assert preview.skipped == 1
        assert preview.preview.normalized_frame.shares_outstanding.iloc[0] == 6760000000
        first = import_manual_fundamentals(data, **opts, dry_run=False)
        again = import_manual_fundamentals(data, **opts, dry_run=False)
        assert (first.inserted, first.skipped, again.updated, again.skipped) == (1, 1, 1, 1)
