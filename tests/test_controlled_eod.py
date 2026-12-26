"""Private imports must be all-or-none, bound to a reviewed set of data."""

from datetime import date
from unittest.mock import patch

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.orm import Session

from stock_platform.analytics.nse_sessions import nse_eq_sessions
from stock_platform.config import is_csv_source
from stock_platform.data.providers import private_eod as private
from stock_platform.data.providers.action_identity import review_bank_action
from stock_platform.jobs import refresh_eod_candles as job

from . import test_login_free as samples

pilot = samples.pilot
DAYS, NAME, candles = samples.DAYS, samples.NAME, samples.candles


def test_calendar_crossing():
    assert [str(d) for d in nse_eq_sessions(date(2026, 12, 25), date(2027, 1, 3))] == [
        "2026-12-28",
        "2026-12-29",
        "2026-12-30",
        "2026-12-31",
        "2027-01-01",
    ]
    assert not nse_eq_sessions(date(2027, 1, 26), date(2027, 1, 26))
    with pytest.raises(ValueError):
        nse_eq_sessions(date(2027, 2, 1), date(2027, 2, 1))


@pytest.mark.parametrize(
    "source", ["csv:tejhq", "csv:tej_hq", "csv:nse-mcp", "csv:nse", "csv:yfinance"]
)
def test_verifiers_cannot_be_named_as_licensed_suppliers(source):
    assert not is_csv_source(source)


@pytest.mark.parametrize(
    "sym,code,day,record,kind,terms,amount",
    [
        ("HDFCBANK", "INE040A01018", "2025-08-26", "2025-08-27", "bonus", "Bonus 1:1", None),
        (
            "HDFCBANK",
            "INE040A01018",
            "2026-06-19",
            "2026-06-19",
            "dividend",
            "Dividend - Rs 13 Per Share",
            13,
        ),
        (
            "ICICIBANK",
            "INE090A01013",
            "2026-08-03",
            "2026-08-03",
            "dividend",
            "Dividend - Rs 12 Per Share",
            12,
        ),
    ],
)
def test_exact_event_only(sym, code, day, record, kind, terms, amount):
    event = dict(
        symbol=sym,
        isin=code,
        ex_date=day,
        record_date=record,
        exchange="NSE",
        type=kind,
        raw_subject=terms,
        cash_amount=amount,
    )
    if kind == "bonus":
        event.update(ratio_num=1, ratio_den=1)
    ref = dict(
        snapshot_symbol=sym,
        snapshot_date=day,
        snapshot_series="EQ",
        snapshot_isin=private.PILOT[sym + ".NS"],
    )
    result = review_bank_action(event, **ref)
    assert result.reported_isin == code and result.reviewed_isin == ref["snapshot_isin"]
    assert event["isin"] == code
    for change in [
        dict(ex_date="2026-12-23"),
        dict(exchange="BSE"),
        dict(isin="OTHER"),
        dict(cash_amount=7),
        dict(ratio_num=3),
        dict(record_date="2026-01-01"),
    ]:
        assert review_bank_action(event | change, **ref).status == "quarantine"
    for change in [
        dict(snapshot_series="T0"),
        dict(snapshot_isin=code),
        dict(snapshot_date="2026-01-08"),
    ]:
        assert review_bank_action(event, **(ref | change)).status == "quarantine"


def counts(engine):
    with Session(engine) as session:
        return [
            session.scalar(text("SELECT COUNT(*) FROM " + name))
            for name in (
                "price_daily",
                "technical_snapshots",
                "composite_scores",
                "daily_refresh_runs",
                "stock_universe",
            )
        ]


@pytest.mark.parametrize(
    "scenario",
    ["missing", "subset", "broken", "changed", "late_failure", "rules", "calendar", "stale"],
)
def test_blocked_batches_have_no_side_effects(pilot, scenario):
    settings, grid, engine = pilot
    settings.upstox_analytics_token = SecretStr("local-test")
    payload = {"status": "success", "data": {"candles": candles()}}

    def run(**kw):
        return job.refresh_eod_candles("pilot_five", engine=engine, **kw)

    before = counts(engine)
    with patch.object(private, "_download", return_value=payload):
        preview = run(dry_run=True)
        assert preview.review_id and counts(engine) == before
        rid = preview.review_id
        if scenario == "missing":
            rid = None
        if scenario == "changed":
            payload["data"]["candles"][0][5] += 1
        if scenario == "rules":
            grid.basis[NAME]["upstox"] = "split_adjusted"
        if scenario == "broken":
            payload["data"]["candles"].pop()
        if scenario == "stale":
            rid = "bad"

        def fail(*args, **kwargs):
            if args[1] == "ICICIBANK.NS":
                raise ValueError("mock late failure")
            return real(*args, **kwargs)

        real = job.upsert_price_daily
        with patch.object(
            job, "upsert_price_daily", side_effect=fail if scenario == "late_failure" else real
        ) as put:
            result = run(
                review_id=rid,
                max_symbols=4 if scenario == "subset" else None,
                end_date=DAYS[-2] if scenario == "calendar" else None,
            )
            assert put.call_count == (5 if scenario == "late_failure" else 0)
        assert (
            result.failed_symbols == result.requested_symbols
            and result.price_rows_upserted == 0
            and result.run_id is None
        )
        assert counts(engine) == before


def test_updated_history_cannot_overwrite_first_observation(pilot):
    settings, _, engine = pilot
    settings.upstox_analytics_token = SecretStr("local-test")
    payload = {"status": "success", "data": {"candles": candles()}}

    def run(**kw):
        return job.refresh_eod_candles("pilot_five", engine=engine, **kw)

    with patch.object(private, "_download", return_value=payload):
        rid = run(dry_run=True).review_id
        assert run(review_id=rid).composite_scores_saved == 5
        baseline = counts(engine)
        payload["data"]["candles"][0][5] += 1
        assert run(dry_run=True).outcomes[0].error == "CONFLICT_WITH_REVIEWED_HISTORY"
        assert run(review_id=rid).failed_symbols == 5
        assert counts(engine) == baseline


def test_preview_next_session_after_complete_private_import(pilot):
    from dataclasses import replace
    from datetime import timedelta

    from stock_platform.data.providers import market_data_provider as router

    settings, grid, engine = pilot
    settings.upstox_analytics_token = SecretStr("local-test")
    payload = {"status": "success", "data": {"candles": candles()}}

    def run(**kw):
        return job.refresh_eod_candles("pilot_five", engine=engine, **kw)

    with patch.object(private, "_download", return_value=payload):
        initial = run(dry_run=True)
        assert run(review_id=initial.review_id).price_rows_upserted == 5 * len(DAYS)
        before = counts(engine)
        new_day = nse_eq_sessions(grid.final + timedelta(days=1), grid.final + timedelta(days=8))[0]
        extended = replace(grid, sessions=(*grid.sessions, new_day), final=new_day)
        payload["data"]["candles"].append(
            [f"{new_day}T00:00:00+05:30", 165, 168, 164, 166, 1065, 0]
        )
        with (
            patch.object(job, "load_grid", return_value=extended),
            patch.object(router, "load_grid", return_value=extended),
        ):
            preview = run(dry_run=True)
            assert preview.review_id and counts(engine) == before
            result = run(review_id=preview.review_id)
            assert result.price_rows_upserted == 5 and result.composite_scores_saved == 5
            payload["data"]["candles"][0][5] += 1
            revised = run(dry_run=True)
            assert revised.failed_symbols == 5 and revised.review_id is None
