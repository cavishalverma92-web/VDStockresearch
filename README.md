# Indian Stock Research & Aggregator Platform

A personal research and aggregator platform for Indian equities (NSE / BSE), built by a Chartered Accountant learning to code with AI pair-programming assistants.

> **Disclaimer**: This platform is a **research aid**, not investment advice. It is not a SEBI-registered Research Analyst or Investment Adviser service. See [`DISCLAIMER.md`](./DISCLAIMER.md).

---

## Financial Research

Open **Fair value** for bear, base and bull estimates against the 24 December 2026 close. Read the risk beneath the table, then expand **Compare assumptions and check the arithmetic** for the inputs. These are alternative operating assumptions without assigned probabilities.

- Reliance uses illustrative enterprise value multiples on five segments’ operating profits. It subtracts financial claims and estimates the non-controlling share from group book equity. The September balance sheet predates the Jio listing.
- TCS and Infosys start with trailing cash after net investment, lease payments, applicable financing charges and minority dividends. Acquisitions and a separate excess cash valuation are excluded.
- The banks retain capital against risk-weighted asset growth, test common equity and total capital separately, and value the incremental profit beyond standalone earnings. No individual subsidiary quotation is added.

**Watch prices** show each case at 15%, 25% and 35% margins, rounded down to the paise from full precision. Open **Watchlist → Watch prices** for base levels on covered, filtered rows. These are dated review prompts. They never edit a saved item, send an alert or place an order.

For these cases keep unchanged copies of `data/processed/Scenarios_2026_12.json` and `Quality_2026_09.json` alongside the three earlier private files. The app checks each digest. If the new input is missing or altered, the earlier reference model remains available with an explanation. Production hides both views.

The price marker shows where the latest multiple falls relative to earlier June and December observations. The middle band contains the central half of the sample. The latest observation stays out of the range. Reliance starts in June 2024 after the demerger and HDFC Bank in December 2023 after the merger.

Under **Earlier model** use **Try your own assumptions** to change the required return or price for the original earnings or bank residual income estimate. The reference uses a 12% annual return in rupees, with 10% and 14% comparisons. Margin of safety equals estimated value less price, divided by estimated value. A negative result measures a premium and can be below −100%. The model does not forecast a price fall. Read the assumptions and filing links before relying on any comparison.

The local view requires the original reviewed results, valuation and `data/processed/Fair_value_2026_12.json` files. Keep them private and unchanged. An updated period requires a fresh review of prices, filings, share counts, corporate actions and model assumptions. No automatic imports or ranking changes are triggered.

Choose **Trends & valuation** for the five fiscal years ending March 2022 through March 2026. The table compares two fixed NSE closes on 24 December 2025 and 2026. Each uses the trailing year through the preceding September. **Try a different share price** changes only the selected company's scenario. The recorded comparisons stay fixed.

For Reliance, TCS and Infosys, read price to earnings alongside price to sales, owners’ margins and cash conversion. For the banks, read price to book alongside standalone returns on average equity, gross and net bad loans and price to earnings. For HDFC Bank the merger year has no calculated return and only FY25–26 contribute to the reference return. The median scenario holds the latest price, share count and sales or average equity constant. It estimates sensitivity to profitability. Two valuation dates cannot establish a fair price.

The local tab requires the reviewed results snapshot and `data/processed/Valuation_2026_12.json`. This additional Git-ignored file holds filing inputs and derived ratios. The app checks the file hash, reporting periods, trailing profit, cash or bank balances and consistency between multiples. Prices were compared manually against NSE. No market data feed is connected to this tab. Share counts are September estimates with an adjustment for the December 2025 Infosys buyback. Check later issuances and corporate actions before reusing any per-share number. New dates need fresh disclosure and price checks.

Choose **Business quality** beside **Reported results** to review the selected company. Read the first observation and the question to investigate, then use the tables to check the trend. The two growth counts compare each of the last four quarters with the same quarter a year earlier. They measure frequency only. All amounts are in ₹ crore. A change of 100 basis points equals one percentage point.

For Reliance, TCS and Infosys, compare the April–September halves separately from the full years to March. Cash conversion divides consolidated operating cash by group profit including minority interests. The margin uses profit attributable to owners. Cash after asset spending uses cash purchases less disposals of fixed and intangible assets, with scope notes for each company. The return on capital estimate divides profit before tax plus finance costs by the average of opening and closing capital employed (assets less current liabilities). It retains other income and exceptional items. The balance sheet section uses September balances. Only separately disclosed borrowings and leases are counted. A missing borrowing line cannot establish that debt is zero.

For HDFC Bank and ICICI Bank, use each bank’s standalone September quarter and period-end ratios. Compare margins, costs, profitability, funding, gross and net bad loans, credit costs and capital with the same bank's prior year. Margin denominators, loan definitions and provisioning measures differ. For ICICI Bank the presentation supplies both years' capital ratios including period profits. The statutory comparison uses a different prior figure. Open **Calculations and official filings** for the documents.

The optional quality file is `data/processed/Quality_2026_09.json`. Keep the original private review copy outside Git. Restore it unchanged alongside the reported results snapshot. Editing an input invalidates the quality view. New periods require a fresh review of inputs, formulas and observations. No company is given a composite quality grade. Neither view updates scores or provides point-in-time backtest inputs.

Open **Financial Research** in the sidebar or **Review reported results** in Stock Research. Choose a company and switch between **8 quarters** and **5 years**. The three figures above the table always compare the September 2026 quarter with September 2025. Select a period to see the original disclosure, sometimes in a later report's comparative column. A separate gross NPA link means the ratio came from a different release.

This is a fixed private review of selected figures for Reliance, TCS, Infosys, HDFC Bank and ICICI Bank. Corporate revenue and profit attributable to owners are consolidated. Banks use standalone net interest income, profit after tax and gross NPA ratios. The table keeps the issuer's exceptional items. Read **How to verify the numbers** before comparing periods. Filing dates would be needed for historical strategy tests.

The private snapshot belongs in `data/processed/Financials_2026_09.json`. This directory is ignored by Git. To restore it, copy the exact file from the private Sprint 2 review folder. A missing file shows setup guidance. The app checks the file digest, reporting periods, FY26 totals, March bank ratios and first-half FY27 totals before displaying results. It allows the documented ₹1 crore Infosys revenue difference. A future update needs separate source review, reconciliation, updated dates and a new digest. Never replace the digest just to accept an edited file.

The page reads no market database or provider. It stays disabled in production. A link opens a disclosure in the browser. These figures are excluded from scores, alerts, imports and backtests. **Stock Research → Financial statements** shows separate unverified provider data. Check currency, excise and reporting scope before using those rows.

## What this project is

A modular stock research platform that will eventually:

- Ingest fundamentals, price, volume, flow, and event data for Indian listed equities
- Compute technical indicators and prebuilt strategy signals
- Produce an **explainable composite conviction score** (0–100)
- Suggest entry zones, stop-loss, and risk/reward — as educational output only
- Support historical backtesting with walk-forward validation
- Log every signal for audit

See [`MASTER_PROMPT.md`](./MASTER_PROMPT.md) for the full vision and phased build plan.

---

## Daily review

1. Start on **Market Today**. Check the two dates and how many stocks have comparable closes. The newest stored price can come from a different date. Score changes describe points, not stock returns.
2. Search by ticker or select a row in the research queue. In **Stock Research**, use **Dates & sizing** to adjust the period. **Chart options** lets you choose one signal overlay. Use **Signals & indicators** for the underlying rules and **Financial statements** for the unverified accounts.
3. Add a stock to **Watchlist** and save any edits before changing filters. Clear Active to archive it. Use **Include inactive stocks** to bring archived records back into view.
4. **Technical Screen** requests prices from the configured provider. **Strategy Scanner** reads saved history. Check the scan date before interpreting results.
5. In **Data Health**, start with **Overview**. **Verify with NSE** is a private, on-demand check. **Refresh prices** and **Import accounts** are separate actions. See the [private import procedure](docs/DAILY_REFRESH.md) before any write.

## Reading the research brief

On **Market Today**, select a row and choose **Research**. The **Research brief** in Stock Research uses the last two reviewed closes regardless of the chart date range. Opening the stock page can also request chart data and record eligible direct signal observations as before. The score explanation itself only reads saved data.

- **What changed** shows the previous and latest saved audit scores. Expand **How the points add up** to see the contribution of each technical input and the rounding difference. Changes are score points. Returns and strategy confidence have different meanings.
- **Risks to check** identifies conditions present at that close. A close at or below the recalculated 200-day exponential average fails the illustrated long-term trend test. It does not establish impairment of a business.
- **What would change the case?** gives a sample assumption to test against company results. The two-quarter examples are illustrative. No filing is downloaded or assessed by the brief. In **Watchlist**, record your own assumption under **Thesis / reason** and the evidence, threshold and review date under **Risks & review notes**. Save changes before navigating. Active local notes appear in the brief and do not influence scoring.

### Limits of the comparison

The current daily score gives technical evidence 30% weight. Company fundamentals, flows, events and sector context each use neutral 50/100 inputs, contributing 35 fixed points together. The model averages the available technical inputs equally. It can reward higher volume on a falling price and an RSI moving back from an extreme. Several indicators use the same underlying prices.

Each score is reconstructed using its own history, adjustments, recorded evidence and the current rules. The brief checks the source, score, component scores and positive signals before attributing a change. A missing or incompatible earlier score leaves the latest valid result available on its own. A missing component changes the averaging denominator. The coverage row separates that effect from changes to shared inputs. All prices and averages use the reviewed basis for the stated date.

## Sprint 1.6 · private close review

Use [Data Health](docs/DAILY_REFRESH.md) for a private, on-demand NSE MCP check of the two latest reviewed sessions. The five-company daily refresh uses Upstox with an Analytics Token or a licensed file. Neither requires daily Kite login. Private imports require confirmed rights, reviewed evidence and the Review ID from a complete five-company preview. Changes to reviewed inputs or a failed write block the entire batch. TejHQ remains under evaluation. Existing snapshots remain dated history. [Kite](docs/ZERODHA_KITE_SETUP.md) is an optional separate mode.

The desk opens on **Market Today**. Start with [the local close procedure](docs/DAILY_REFRESH.md). Without reviewed final-session evidence, use dated observations only. Daily date ranges include the end date. SQLite enforces foreign keys on app connections. A bounded NSE calendar checks supplied dates but cannot establish publication or source approval. Reconstructed scores require matching v3 input evidence. No new provider or database revision is required.

- **Market Today** separates refresh job status from coverage of an explicitly named NSE EQ sample. Read the dates and exclusions before using any pair. Scores must match the saved inputs and rule version. Older scores without that evidence are withheld.
- **Technical Screen** fetches separately. The default minimum of one active signal is a display filter. Missing nontechnical inputs contribute neutral placeholders to a legacy audit number. Strategy Scanner uses saved prices and separate rules.
- **Stock Research** displays saved, unverified accounts with their source and period. It writes signal observations only for eligible direct history. Opening it can request market data. A repeat view preserves the first saved observation. Revised evidence is shown with a warning and is not saved over the original. Use the Watchlist editor to change a decision or reason.
- **Backtests** uses saved prices for selected legacy signal events. A completed observation needs a timely entry and exactly the chosen number of later confirmed sessions. There is no default 1,000-event limit. Recorded delistings and unresolved actions block the affected windows. The CSV includes exclusions. Results are descriptive gross same-close changes. No portfolio, annualized or trade execution results are estimated.

See [`PROJECT_STATE.md`](./PROJECT_STATE.md) for current status and
[`docs/master_prompt_audit.md`](./docs/master_prompt_audit.md) for the phase-by-phase audit
against the original master prompt. See
[`docs/phase_0_8_refinement.md`](./docs/phase_0_8_refinement.md) for the latest Phase 0-8 refinement pass.

---

## Folder structure

```
indian-stock-research-platform/
├── .vscode/                    # VS Code workspace settings
├── config/                     # YAML config (weights, thresholds, sources)
├── src/stock_platform/         # Application code
│   ├── alerts/                 # Alert preview rules; no messages sent yet
│   ├── data/                   # Providers, validators, cache
│   ├── analytics/              # Fundamentals, technicals, signals
│   │   └── scanner/            # Technical scans and saved runsing
│   ├── scoring/                # Composite scoring engine
│   ├── db/                     # DB models and migrations
│   ├── ops/                    # Local health checks and operations helpers
│   ├── ui/                     # Streamlit app
│   └── utils/                  # Logging, helpers
├── scripts/                    # Shell helpers (setup, run)
├── tests/                      # Unit / integration tests
├── data/                       # Raw, processed, cache (git-ignored)
├── logs/                       # Log files (git-ignored)
└── docs/                       # Architecture, phases, compliance
```

---

## Render deployment

The repo includes a conservative `render.yaml` for deploying the Streamlit app
as a Render Python web service. The hosted configuration defaults to yfinance,
uses temporary SQLite/generated data on Render's free instance type, and keeps
Kite credentials out of source control. Hosted data can reset on the free plan;
see the guide before relying on scanner history.

See [`docs/RENDER_DEPLOYMENT.md`](./docs/RENDER_DEPLOYMENT.md) before creating
the Render service.

---

## Quick start (Phase 0)

### 1. Install prerequisites

- **Python 3.11+** ([python.org](https://www.python.org/downloads/))
- **Git** ([git-scm.com](https://git-scm.com/downloads))
- **VS Code** ([code.visualstudio.com](https://code.visualstudio.com/))
- **PostgreSQL 16+** (optional for Phase 0; SQLite fallback is fine initially)

### 2. Clone / open the folder

```bash
cd indian-stock-research-platform
```

### 3. Create a virtual environment

**macOS / Linux:**
```bash
python3 -m venv .venv
source .venv/bin/activate
```

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 4. Install dependencies

```bash
pip install --upgrade pip
pip install -r requirements.txt
pip install -e .
```

### 5. Copy the environment file

```bash
cp .env.example .env          # macOS / Linux
copy .env.example .env        # Windows
```

Edit `.env` later as needed. Phase 0 does not require any API keys.

### 6. Run the Streamlit app

**Easiest Windows option:**

Double-click:

```text
start_app.cmd
```

Or run this from PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\run_app.ps1
```

This starts Streamlit on `http://localhost:8501`, opens the browser, and writes live
startup logs to:

```text
logs/streamlit_live_stdout.log
logs/streamlit_live_stderr.log
```

If the app ever shows "connection refused", run `start_app.cmd` again.

**Manual option:**

```bash
streamlit run src/stock_platform/ui/streamlit_app.py
```

Expect Market Today with an empty or historical state until evidence and observations are available. Normal startup can repair and migrate a configured file database. Use an isolated copy for testing.

Keep the terminal running while using the browser. If the terminal stops, `http://localhost:8501` will show "connection refused" until you start Streamlit again.

Data Health accepts CSV and XLSX (requires the declared openpyxl dependency). Choose the amount unit and share unit separately. Preview does not authorize a score. For recovery and comparison limitations see [Daily refresh](docs/DAILY_REFRESH.md).

The `all_nse_listed` universe reads a local NSE equity-list CSV from `data/universe/nse_equity_list.csv`. Refresh it with:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\update_nse_universe.ps1
```

### 7. Run a local health check

```powershell
.\scripts\health_check.ps1
```

### 8. Create a local backup

```powershell
.\scripts\backup_local.ps1
```

Backups are written under `backups/`, which is ignored by Git because it may contain your local SQLite signal history.

---

## Working with AI pair-programming

This repo is built to work well with Claude, Cursor, ChatGPT, Codex, and GitHub Copilot. When you ask for help:

1. Point the assistant at [`MASTER_PROMPT.md`](./MASTER_PROMPT.md) and [`PROJECT_STATE.md`](./PROJECT_STATE.md).
2. Tell it which phase you're on.
3. Ask it to **verify** after each change (don't just trust it).
4. Commit after every verified step.

---

## License

Personal / private project. Not licensed for redistribution. Data sources are subject to their own terms of service.
