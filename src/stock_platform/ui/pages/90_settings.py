"""Settings and safe Zerodha setup page."""

from __future__ import annotations

import streamlit as st

from stock_platform.auth import clear_kite_access_token, load_kite_access_token
from stock_platform.config import get_settings
from stock_platform.data.providers import KiteProvider, KiteProviderError
from stock_platform.ops import run_health_checks
from stock_platform.ui.components.common import save_kite_access_token_locally
from stock_platform.ui.components.layout import render_page_shell

render_page_shell(
    "Settings", "Check the active source and see which local settings need attention."
)
settings = get_settings()
st.subheader("Daily history")
st.caption(
    f"Selected source · {settings.daily_source}. Source changes are made in your local configuration and require a restart. Kite login is optional."
)
if settings.daily_setup:
    st.info(settings.daily_setup)


def _optional_kite():
    token = load_kite_access_token() or ""
    kite = KiteProvider(settings.kite_api_key, settings.kite_api_secret, token)

    st.warning(
        "No portfolio, holdings, funds, margins, orders, trades, or trading APIs are enabled."
    )
    st.caption("Set EOD_PROVIDER=kite locally only if you want to use Kite for daily prices.")

    status_cols = st.columns(3)
    status_cols[0].metric("KITE_API_KEY", "Yes" if settings.kite_api_key.strip() else "No")
    status_cols[1].metric("KITE_API_SECRET", "Yes" if settings.kite_api_secret.strip() else "No")
    status_cols[2].metric("Access token", "Yes" if token.strip() else "No")

    flag_cols = st.columns(3)
    flag_cols[0].metric(
        "Kite market data", "Enabled" if settings.enable_kite_market_data else "Disabled"
    )
    flag_cols[1].metric("Kite trading", "Disabled")
    flag_cols[2].metric("Kite portfolio", "Disabled")

    if settings.enable_kite_market_data or token:
        st.caption(
            "Sign in on Zerodha. Copy only the temporary request_token from the redirect "
            "address, even if the redirect page does not load. Never share it in chat. "
            "Only Kite users need to renew this session each trading day."
        )
        if settings.enable_kite_market_data and kite.is_configured():
            try:
                st.link_button("Open Zerodha login", kite.get_login_url())
            except KiteProviderError:
                st.error("Kite login is unavailable. Check the local SDK and key.")
            with st.form("kite_local_login", clear_on_submit=True):
                request_token = st.text_input("Temporary request_token", type="password")
                submit = st.form_submit_button("Verify and save Kite session")
            if submit:
                # Exchange without attaching an older session to the login request.
                candidate = KiteProvider(settings.kite_api_key, settings.kite_api_secret)
                try:
                    candidate.generate_session(request_token)
                    if not candidate.connection_test()["ok"]:
                        st.error("Kite quote check failed. Your saved session was left unchanged.")
                    else:
                        from datetime import date, timedelta

                        candles = candidate.get_historical_candles(
                            "RELIANCE.NS", date.today() - timedelta(days=14), date.today()
                        )
                        if candles.empty or not candles.close.gt(0).any():
                            st.error("Historical candles unavailable. Saved session unchanged.")
                        else:
                            save_kite_access_token_locally(candidate.access_token)
                            st.session_state["kite_session_verified"] = True
                            st.rerun()
                except KiteProviderError:
                    st.error(
                        "Kite authorization or historical access failed. Check the subscription and sign in again."
                    )
                except Exception:
                    st.error("Kite setup could not finish. Check the connection and local storage.")
            if st.session_state.pop("kite_session_verified", False):
                st.success("Kite quotes and history verified. Session saved locally.")
        else:
            st.info("For optional Kite access, enable market data and set a local key and secret.")
        if st.button("Clear saved Kite token"):
            if clear_kite_access_token():
                st.success("Local session cleared. Check any separate environment setting.")
            else:
                st.info("There is no stored session file.")

    test_cols = st.columns(3)
    with test_cols[0]:
        if st.button("Test Kite connection"):
            result = kite.connection_test()
            if result["ok"]:
                st.success(result["message"])
            else:
                st.warning(result["message"])
    with test_cols[1]:
        if st.button("Test RELIANCE LTP"):
            try:
                ltp = kite.get_ltp(["RELIANCE"])
                st.dataframe(
                    ltp[[c for c in ["symbol", "exchange", "ltp", "source"] if c in ltp]],
                    width="stretch",
                    hide_index=True,
                )
            except KiteProviderError:
                st.warning("Market data request failed.")
            except Exception as exc:  # noqa: BLE001
                st.warning(f"LTP test failed: {type(exc).__name__}")
    with test_cols[2]:
        if st.button("Test RELIANCE candles"):
            from datetime import date, timedelta

            try:
                frame = kite.get_historical_candles(
                    "RELIANCE",
                    from_date=date.today() - timedelta(days=30),
                    to_date=date.today(),
                )
                st.success(f"Kite returned {len(frame):,} candle rows.")
            except KiteProviderError:
                st.warning("Market data request failed.")
            except Exception as exc:  # noqa: BLE001
                st.warning(f"Candle test failed: {type(exc).__name__}")


if settings.app_env.lower() != "production":
    with st.expander("Optional Zerodha API Setup", expanded=settings.daily_source == "kite"):
        _optional_kite()
else:
    st.caption("The hosted demo uses yfinance. Keep private sources local.")

st.subheader("Local Health Checks")
checks = run_health_checks()
st.dataframe(
    [
        {
            "check": check.name,
            "status": "PASS" if check.ok else "ACTION",
            "detail": check.detail,
            "next_action": check.action,
        }
        for check in checks
    ],
    width="stretch",
    hide_index=True,
)

with st.expander("Advanced · local commands"):
    st.code(r".\scripts\health_check.ps1", language="powershell")
    st.code(r".\scripts\backup_local.ps1", language="powershell")
    st.code(
        r".\.venv\Scripts\python.exe -m stock_platform.jobs.refresh_eod_candles --universe pilot_five --dry-run",
        language="powershell",
    )
    if settings.daily_source == "kite":
        st.code(
            r".\.venv\Scripts\python.exe -m stock_platform.jobs.sync_instruments",
            language="powershell",
        )
