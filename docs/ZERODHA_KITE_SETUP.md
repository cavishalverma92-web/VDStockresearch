# Zerodha Kite Connect Setup

Kite is optional. The [private daily pilot](DAILY_REFRESH.md) works without a Kite session. Enable Kite only for a separate authorized check or by explicitly selecting it for local daily prices.

## What Kite Is Used For

- Instrument master
- Instrument token mapping
- Historical candles
- LTP
- OHLC quotes
- Full quotes where useful
- Future WebSocket live market-data readiness

## What Kite Is Not Used For

These are intentionally disabled:

- holdings
- positions
- funds
- margins
- orders
- trades
- place_order
- modify_order
- cancel_order
- automated trading
- profile display
- fundamentals
- insider trades
- mutual fund holdings
- concall data

## Create a Kite Connect App

1. Go to the Zerodha Kite Connect developer portal.
2. Create a Kite Connect app.
3. Use this local redirect URL while developing:

```text
http://localhost:8501
```

4. Copy the app API key and API secret.

Kite Connect is a paid developer API. Historical and live market data may require an active subscription.

## Configure `.env`

Open local `.env` in the project root and set:

```text
KITE_API_KEY=your_api_key_here
KITE_API_SECRET=your_api_secret_here
KITE_ACCESS_TOKEN=
EOD_PROVIDER=kite
ENABLE_KITE_MARKET_DATA=true
ENABLE_KITE_TRADING=false
ENABLE_KITE_PORTFOLIO=false
```

Never commit `.env`. It is ignored by Git.

## Provider selection

The legacy MARKET_DATA_PROVIDER setting cannot opt you into a daily login. A local EOD_PROVIDER=kite refresh requires working Kite access and will fail if access is missing. To return to the login-free pilot, select upstox or your authorized csv supplier and restart.

## Sign in for a local market-data check

Start the Settings page from the project directory. Bind it to the loopback address. This opens the sign-in tools without starting the full dashboard.

```powershell
.\.venv\Scripts\python.exe -I -B -m streamlit run src/stock_platform/ui/pages/90_settings.py --server.address=127.0.0.1 --server.port=8765 --server.headless=true --browser.gatherUsageStats=false
```

1. Open [local Settings](http://127.0.0.1:8765) and select **Open Zerodha login**. Enter credentials and complete the second factor only on Zerodha.
2. At the registered redirect address, copy only the temporary `request_token` value. The browser may show a connection error when the separate redirect server is absent. Do not share that URL or any token with another person or in chat.
3. Immediately paste the value into the password field in Settings and choose **Verify and save Kite session**. The form checks an Infosys quote and Reliance historical candles before replacing the local session. Failure leaves the previous file intact.
4. Confirm the success message. A successful login alone does not establish complete market history. The [Kite documentation](https://kite.trade/docs/connect/v3/user/) describes the short-lived request token and the 6 AM expiry. The app rejects stale stored sessions at the next 06:00 IST boundary. Sign in after 06:00 IST on each day of the check. A logout or revocation can end access earlier.
5. Keep the local session file private. It is stored as JSON under data/secure and is excluded from Git. It is not an encrypted vault. The app leaves .env unchanged.

Check the active session from the project directory with `.\.venv\Scripts\python.exe -I -B -m stock_platform.jobs.verify_kite_close --check-access`. This command checks market data only. A successful test is separate from the [two-session price comparison](DAILY_REFRESH.md).

## Source handling

The daily router validates candles and checks for a required reviewed close. It keeps the selected provider throughout a private refresh. Explicit legacy integrations can still request labelled fallback.

Fundamentals, events, ownership, insider trades, mutual fund holdings, and concalls remain separate providers. They do not use Kite.

## Instrument Master Cache

A manual instrument export is optional. The five-company check uses the in-memory NSE instrument list. To export separately, run this command locally.

```powershell
.\.venv\Scripts\python.exe scripts\sync_kite_instruments.py
```

Output files:

```text
data/raw/kite/
data/processed/kite/nse_instruments.csv
data/cache/kite/nse_instruments_latest.csv
```

The script fetches only instrument metadata. It does not fetch portfolio/trading data.

## Security Warnings

- Never commit `.env`.
- Never share API secret.
- Never expose access token.
- Never expose request token.
- Do not deploy publicly with local secrets.
- No trading APIs are enabled.
- No portfolio APIs are enabled.
- Review Zerodha and exchange data terms before redistribution or public deployment.

## Troubleshooting

### Login URL fails

Check `KITE_API_KEY` and restart Streamlit.

### Access-token generation fails

Most common causes:

- request_token expired
- request_token already used
- API secret copied incorrectly
- redirect URL mismatch
- Kite Connect subscription inactive

### Market-data connection fails

Regenerate the access token and test RELIANCE LTP.

### Historical candles fail

Check:

- access token is fresh
- instrument token exists
- date range is valid
- Kite Connect subscription supports historical data

### Saved chart mentions yfinance

Previously saved history retains its original provider and observation date. Check Data Health for actual refresh results.
