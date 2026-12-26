# Private close review

## Before opening the desk

Use an isolated copy for tests. Normal startup can repair, stamp and upgrade the configured SQLite file. Before any real run, back up the database using SQLite online backup, restore to a separate path and check integrity, foreign keys, Alembic revision and table counts. Do not point a test launcher at a personal file. No new schema revision was added.

Real refresh and direct research can contact the configured market provider. The private daily dry run checks the proposed additions against stored data without creating tables, updating rows or computing indicators. Legacy providers only estimate delivery. The normal Streamlit startup is a separate operation. No automatic job or NSE connector is enabled by this procedure.

## Sprint 1.6 | Private use without daily login

**For existing history** open **Data Health → Verify with NSE** and select **Compare five companies with NSE MCP**. The button compares the last two reviewed sessions of RELIANCE, TCS, INFY, HDFCBANK and ICICIBANK. It sends only these public tickers and date parameters to the [official NSE MCP service](https://www.nseindia.in/nse-mcp). It checks exact NSE EQ dates, OHLC in INR and volume in shares. The check uses the raw reference after excluding action dates and allowing only the established float storage tolerance on saved quotes. A holiday roll-back, missing field, discrepancy or event requires review. A match says nothing about older history or trading returns.

The display gives retrieval time in IST. Publication time and delay are unavailable. The app does not retain, export or score the NSE responses. Keep the comparison private and on demand under the [NSE terms](https://www.nseindia.in/static/nse-terms-of-use). Do not copy MCP results into the CSV. A verification does not update the calendar or certify a source.

**For new prices** choose one local method. Keep the database, files, credentials and screen private. Bind Streamlit to 127.0.0.1 and keep the project off shared hosting. The production demo disables private adapters. Restart the local app after configuration changes.

1. **Upstox** is the local default. The [usage policy](https://upstox.com/developer/api-documentation/api-usage-policy/) allows private storage and backtesting for account holders and prohibits displaying the data to other users. Generate an [Analytics Token](https://upstox.com/developer/api-documentation/analytics-token/) in Developer Apps, then set UPSTOX_ANALYTICS_TOKEN privately in the local environment or ignored .env. Never put it in chat, command arguments, .env.example, logs or Git. It lasts one year unless revoked or replaced. The adapter requests only [daily candles](https://upstox.com/developer/api-documentation/v3/get-historical-candle-data/) using [NSE_EQ instrument keys](https://upstox.com/developer/api-documentation/instruments/). Recheck identity after an instrument change. API access alone cannot certify the historical adjustment basis.
2. **Licensed file** works offline without a broker. Confirm your supplier permits storage, analysis and private backtests. Set EOD_PROVIDER=csv:vendor and EOD_CSV_RIGHTS_CONFIRMED=true only after confirming those rights. Replace vendor with a stable lowercase supplier ID starting with a letter, up to 30 letters, digits, underscores or hyphens. A different supplier needs a different ID. Supply data/raw/private_eod.csv (or RAW_DIR/private_eod.csv) in UTF-8. Use exactly the header below and one row per symbol per reviewed session. Include only the five supported instruments. The example is fictional.

```csv
supplier,symbol,isin,exchange,series,date,open,high,low,close,volume
vendor,TCS.NS,INE467B01029,NSE,EQ,2026-12-24,100,103,99,101,1000
```

### Review and save the five-company batch

Use a backed-up, initialized local SQLite database. Check final publication, calendar, share changes, ISIN and the price and volume basis across the entire window first. Keep the existing basis entries and attest the exact source key per name. Leave mixed or unknown history unapproved. Never treat a successful request as evidence of permission.

Open **Data Health → Refresh prices**. Choose **Preview five stocks** to check the entire pilot without writing data. The equivalent local command is

```powershell
.\.venv\Scripts\python.exe -m stock_platform.jobs.refresh_eod_candles --universe pilot_five --dry-run
```

A successful preview returns a Review ID. Inspect all five outcomes, the source, dates and addition counts. The CLI labels previews as skipped because it saved nothing. The final date comes solely from the evidence file, even on a later day. Confirm the backup is restorable before applying. To save, expand **Save a reviewed batch**, paste that ID, confirm you reviewed all five results and choose **Save reviewed batch**, or replace the placeholder in this command.

~~~powershell
.\.venv\Scripts\python.exe -m stock_platform.jobs.refresh_eod_candles --universe pilot_five --review-id <reviewed-sha256>
~~~

Both steps re-read the entire reviewed interval. The ID binds the proposed additions, source, observations, CSV bytes where applicable and reviewed basis and action inputs. It detects changes and does not authenticate the supplier. A missing session, revised same-source value, conflicting history, unresolved action, changed input or failed write blocks the batch. Investigate the cause before starting another preview. Never use another vendor name to bypass a hold.

The writer adds missing prices and calculates eligible indicators and latest audit scores in a single transaction with the run record. It uses no external split lookup. Recheck the final pair, counts, dates and evidence after saving. A fresh preview of identical stored data should show zero additions. Replaying the earlier changing proposal is refused. Live checks cannot authorize a write.

### Verification sources and bank exceptions

[TejHQ](https://tejhq.dev/data-terms) permits personal automation, storage and backtests on its side but reports no exchange licence or written clarification. Keep it outside the importer pending confirmed rights. Use [NSE MCP](https://www.nseindia.in/nse-mcp) on demand only. Do not relabel either source as a licensed file.

The diagnostic helper in data/providers/action_identity.py retains the reported ISIN alongside the reviewed one. It requires the exact NSE event terms and matching ex-date EQ snapshot. HDFCBANK uses INE040A01034 for the 26 August 2025 bonus and 19 June 2026 dividend. ICICIBANK uses INE090A01021 for the 3 August 2026 dividend. Other mismatches stay quarantined. This grants no adjustment or write authority.

EOD_PROVIDER=kite explicitly selects private Kite mode, which needs a current login. Old MARKET_DATA_PROVIDER settings cannot activate it. There is no automatic feed switch for the private daily job. Stock Research can display labelled saved history when private access is unavailable. That view does not log a new signal observation. Unrelated fundamentals and news features have their own providers. No scheduled run is installed.

## Confirm the evidence

The optional private file `data/raw/session_evidence.json` is reread on each operation. This is an operator attestation. Use it only after independently reviewing the complete exchange calendar, final IST publication, instrument identity, action history and each source's basis across the entire period. Do not infer them from weekdays, the clock, row timestamps or the provider name. An incorrect attestation can produce incorrect results. Leave it absent if uncertain.

This fictional two-session fixture illustrates the format only.

```json
{
  "sessions": ["2026-01-05", "2026-01-06"],
  "final_ist": "2026-01-06",
  "basis": {"EXAMPLE.NS": {"kite": "raw"}},
  "actions": {"EXAMPLE.NS": {}}
}
```

- List every eligible session in order through the last confirmed date. The keys of `basis` define the expected sample. Use exact .NS names for reviewed NSE EQ instruments. A source entry of `raw` means pre-action prices and volumes. Use `split_adjusted` only if both have already been adjusted through the same date. A source with mixed or unknown history cannot be certified.
- An empty action map means verified absence of relevant actions. An omitted map withholds the name. Enter ex-date and cumulative new shares per old share, for example `{"2026-01-06": 2}` for either a 2-for-1 split or a 1-for-1 bonus. Enter a factor once. Use JSON null for an unresolved action or delisting. Never attach a guessed basis to existing observations.
- Raw rows remain in source units. Only the analysis copy changes. One continuous source must cover the interval. Conflicting observations, inconsistent recorded actions, missing sessions, duplicates, unsupported venues and invalid prices or volume are excluded. Legacy overlap updates may replace the same source's values and fetch timestamp. The controlled private batch rejects revisions. SQLite is not an immutable archive of data vintages.

## Optional Kite checks

Use [local Settings](ZERODHA_KITE_SETUP.md) for each session. The stricter close check requires direct Kite data for five NSE equities. It cannot refresh or advance the personal database.

- Confirm the exchange traded and the independent daily history is published. Check for any holiday amendments or corporate actions first. After 16:00 IST on that same trading day, compare the final pair. A clock alone cannot confirm publication. The reviewed calendar ends on 31 January 2027.
- Use the regular NSE EQ histories for [Reliance](https://www.equitypandit.com/historical-data/reliance), [TCS](https://www.equitypandit.com/historical-data/TCS), [Infosys](https://www.equitypandit.com/historical-data/infy), [HDFC Bank](https://www.equitypandit.com/historical-data/HDFCBANK) and [ICICI Bank](https://www.equitypandit.com/historical-data/ICICIBANK). Review the dated close field and whole-share NSE volume. Do not use the last trade or a consolidated volume. Independently source the reference values before querying Kite.
- Prepare a private UTF-8 JSON file outside Git. Use keys `source` equal to `EquityPandit`, `series` equal to `NSE EQ`, `published` equal to true, and `rows` keyed by the five uppercase symbols including .NS. Each symbol maps the exact two ISO dates to arrays in the order **open, high, low, close, volume**. The web page displays close first, so map the fields by heading. Duplicate keys, incomplete dates or invalid bars fail.
- Run the command below from the project, substituting today's ISO date and the actual reference path. Exit 0 requires all ten observations to match, 1 indicates provider or comparison failures and 2 indicates a blocked check. Keep the dated results and reconcile the shared session across days. A late replay cannot replace a missed live check.

```powershell
.\.venv\Scripts\python.exe -I -B -m stock_platform.jobs.verify_kite_close --session YYYY-MM-DD --reference "PATH_TO_REVIEWED_JSON"
```

Each comparison uses only Kite historical candles, enforces session and instrument identity and checks shares exactly. The check cannot establish timing or independence of the separate reference beyond the operator's review. Record a pass only for a same-day check with verified independent publication. Leave the saved evidence and scores untouched until a separate reviewed refresh.

## Supervised refresh after Sprint 1.3

1. Back up SQLite and verify a separate restore. Review daily prices by trading date, symbol, series and source. Daily end dates include the requested day on both provider paths. A missing final close, a provisional price or a zero volume cannot confirm publication.
2. Reconcile every exceptional session. Keep a reviewed supplement separate from the parent feed. Record its source, original units and any limitations. Market Today may show reviewed:yfinance even when the final price came from Yahoo because the calculation uses a reviewed row earlier in the window.
3. Verify two complete closes using the same history start and universe. Check price and volume, technical inputs, changes, coverage and score source after reopening SQLite. If a delayed Yahoo row agrees with a reviewed bar the refresh keeps the reviewed provenance. Investigate any price or volume conflict before accepting the window.
4. Treat the evidence file as a dated local approval for the named sample. Recheck all dates and actions before extending it. Never advance the date by itself. Keep the source as reviewed for supplemental dates. A supervised replay cannot establish that the normal feed delivered both closes on time.
5. The application enables SQLite foreign keys per connection. Provider imports create missing parent references as inactive. A parent link does not confer index membership, approval of financial figures or eligibility for screening. Use the manual import workflow to inspect underlying statements.

## Sprint 1.2 checks

- The file must agree with reviewed NSE EQ sessions where it overlaps 1 April 2025 through 31 January 2027. Check new circulars before extending the range. The 15 January 2026 holiday is excluded. The Budget session on 1 February and Muhurat on 8 November are included. See the [2025 calendar](https://nsearchives.nseindia.com/content/circulars/CMTR65587.pdf), [2026 calendar](https://nsearchives.nseindia.com/content/circulars/CMTR71775.pdf), [holiday change](https://nsearchives.nseindia.com/content/circulars/CMTR72260.pdf) [January 2027](https://nsearchives.nseindia.com/content/circulars/CMTR78111.pdf) and [Budget session](https://nsearchives.nseindia.com/content/circulars/CMTR72349.pdf). Each operator must still check final publication and any dates beyond this range.
- Keep rejected observations under an unconfirmed source. Use reviewed:yfinance only for individually documented corrections in the units of the parent series. For this reconstruction, both yfinance and reviewed:yfinance must explicitly have the split_adjusted basis. Recheck the source of each correction before approval. A later Yahoo refresh skips a matching reviewed observation. A conflicting reissue or a duplicate already in storage blocks the window until reconciled. A standalone manual_review stream is for supervised comparison and must cover the full window by itself. These labels do not connect a feed.
- The resolver snaps floating-point noise close to a whole paise on the original quote basis and preserves fractional values after adjustment. A one-paise disagreement or a volume mismatch still blocks comparisons. A matching split observation for an existing bonus is skipped. A contradictory ratio requires review.
- Compare scores only for the same starting history and review basis. The 200-session exponential average depends on earlier prices. Technical v3 evidence includes observation sources and the input series. An old row without v3 evidence cannot displace a verified score. Multiple competing v3 entries still block the comparison. Reconstructed history is unsuitable for proving what was available on an earlier date.

## Interpreting results

- Confirm final publication before refreshing. With no calendar or for dates outside the supplied session list, the refresh stores rows under an `unconfirmed:` source label, outside normal price reads and the incremental cursor. Changing the calendar alone cannot promote them. Refresh again after confirmation. The raw inventory includes quarantined rows. A legacy row has no independent proof of publication.
- Use one action per date. Duplicate JSON keys invalidate the evidence. A recorded split or bonus without a matching reviewed factor blocks the affected window, including entry day. Delistings in the local universe or actions table block results from their effective date. Raw observations are adjusted only through the requested end. Provider-adjusted data retains the supplied basis.
- Market Today checks scores against the session history, values, source, adjustment basis and rules used to calculate them. Missing or mismatched evidence suppresses a score. A valid price pair can still count in breadth. Old scores and scans stay available as history. A fresh eligible refresh creates current score evidence. Scan comparisons need two consecutive complete runs with identical overlapping observations and the same rules and members. Missing coverage on another symbol leaves individual dates and sources visible.
- Breakout With Volume uses 252 prior observations or the labelled 120-session fallback. Below that, there is no breakout flag. A bearish cross carries no bullish points or long trade plan. The legacy number also counts oversold patterns, so a price decline can increase it. A scan with zero evaluated names cannot establish a lack of setups.
- A first eligible Stock Research view can save observations. Reopening identical evidence preserves observation times. Conflicting revisions appear with a warning and leave the first capture intact. There is no revision archive. Re-adding a name can merge tags and notes but preserves the review decision and reason. Use Save review edits to change either.
- Use plain column headings, explicitly select amount and share units and supply matching sources. Check every warning and normalized value before saving. A malformed or nonfinite amount rejects the entire symbol. Blank amounts preserve existing amounts on update. Annual and quarterly references follow their own row. No automatic approval or repair of older imports is implied. XLSX needs openpyxl in the runtime.

## Review five names

1. Open **Data Health → Refresh prices**. For private imports the batch is fixed at five names. Review responses, fallback codes, errors and estimated rows before a real write. Use the same names in the evidence file. A successful response may still yield dated history only. Check the refreshed health report. A job still marked started after interruption is incomplete. Retry the entire batch after investigating. There is no checkpoint resume.
2. In **Market Today**, compare only the final pair. In the generated rehearsal A and D rose, B and E fell and C stayed flat. All five qualified. A separate fixture with 137.80 and 136.80 on the same date after 131.79 excluded the symbol. Neither quote was treated as the previous day. Age-based stale counts are separate from these exclusions and may include names outside the sample.
3. **Technical Screen** uses a direct fetch. Read the technical value, signals and session first. Changes require matching universe, members, consecutive dates, rules, source per symbol, lookback and complete coverage. A two-name scan followed by three names has no comparison. Older runs without metadata remain history. Strategy confidence is a different measure.
4. **Stock Research** shows saved annual and quarterly statements independently. Source labels are not approval. Amounts must be INR or INR crore, shares must be actual shares or crore shares and EPS is unscaled. Remove PBT and equity capital and provide EBIT and share count explicitly. Partial import skips the entire erroneous symbol. A file error blocks all groups. No sample fallback or fiscal-end announcement inference is used. The legacy leverage field measures total liabilities divided by book equity.
5. Save a research note and review status in **Watchlist** using **Save review edits**. Reopen the row after restarting and use **Research** for a new direct check. The note records your thesis. It does not freeze the underlying feed.
6. **Backtests** evaluates selected legacy observations only. The entry must match the source and saved close and have been observed on the entry date in IST. Two later closes give 2 of 20, pending. No provisional return or excursion is shown. A missing due bar or unknown basis is unavailable. Unresolved actions are flagged. Walk-forward windows exclude outcomes whose exit or recorded availability falls beyond the cutoff. A refetch may conservatively remove older evidence. Descriptive event averages omit costs, dividends, slippage and portfolio effects.

## Operational limits

Real use still needs authorized price access, maintained publication and session evidence, reviewed source reconciliation, verified accounts and announcement dates, local dependency checks and recovery rehearsal on a private copy. Unattended publication additionally requires data rights, full membership and coverage checks, reliable point-in-time history, monitoring, secure credential handling, an interruption and retry policy and independent review. Keep scheduling off and use NSE only for manual checks.
