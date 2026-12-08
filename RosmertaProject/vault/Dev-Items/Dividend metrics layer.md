---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: analysis
Cycle: "3"
DependsOn: Dividends source and fetcher fixes
StartDate: 2026-12-07
EndDate: 2026-12-08
tags: 
---
> [!success] **Done 2026-12-08.** Merged 2026-12-07 as PR #37 (`50993f7`); marked Done by bg after the dashboard was launched for the browser check.

> [!info] Added to [[Cycle 3]] on 2026-12-07 as the foundation of [[Dividend Returns View]]. Every panel reads from it, so build it first.

> [!success] Built 2026-12-07 on branch `worktree-dividend-metrics-layer`: `dividend_analysis.py` + 22 tests (suite 195 → 217). Verified read-only on prod: all 82 payers in ~2 s (1.4 s load, 0.6 s metrics); KO run rate 2025 = $2.04, PFE forward 4 × $0.43.

# Summary
A read-only analysis module that loads dividends, daily closes and fundamentals for a watchlist **in bulk** and computes per-stock dividend metrics as **pure functions over DataFrames**. The panels only lay out results. Like `data_models`, it never writes to the DB.

# What the data supports (prod probe, 2026-12-07)
- `dividends`: 2,667 regular + 10 special rows (5 stocks), all `source='ib_adjusted'`, ex-dates 2016-11-22 → 2026-11-16. `frequency`: 75 quarterly, 3 semi-annual, 3 annual, 1 null (BNTX, a single payment). **`pay_date`, `declaration_date` and `record_date` are always null.** Amounts are in today's share terms (split-adjusted).
- Prices: hourly `price_bars` start **2020-01-02** (later for recent listings: GEHC 2022-12, GEV 2024-03, AZN 2026-02, AAL 2026-04) and end 2026-11-12. Anything priced (yields, yield history, event study) covers about 7 years at most, not 10.
- Fundamentals: `eps_diluted` is well populated in every period type. `free_cash_flow` is reliable only on `FY` rows (1,259 of 1,414) and sparse on Q2–Q4. `shares_outstanding` is well populated.
- The `dividends` watchlist (82 members) is exactly the payers.

# Development Plan
- [x] New module `dividend_analysis.py` at the repo root, next to `data_models.py` and `indicators.py` (revisit if [[Finish Directory Reorg]] moves the analysis layer).
- [x] **Bulk loaders** (one query each per watchlist, not one `Asset` per ticker):
  - dividends: `symbol, ex_date, amount, dividend_type, frequency`;
  - **daily closes computed in SQL** (last hourly close per stock per UTC day, `DISTINCT ON (stock_id, timestamp::date)`), so ~1M hourly rows aren't pulled into pandas;
  - latest `FY` and last four quarterly fundamentals rows (`eps_diluted`, `free_cash_flow`, `shares_outstanding`).
  - Results are cached in-process per watchlist for 15 minutes (`clear_cache()` after a refresh); simpler than keying on the latest-bar date, which needs its own query.
- [x] **Pure metric functions** (regular dividends only; specials are excluded from yield and growth, but shown in history):
  - `ttm_dividend` / `ttm_yield`: regular amounts with an ex-date in the last 365 days ÷ latest close.
  - `forward_yield`: latest regular amount × payments per year (monthly 12, quarterly 4, semi-annual 2, annual 1); `None` when the frequency is null or irregular.
  - `annual_totals`: regular totals per calendar year, **complete years only** (2017–2025 today; 2016 is partial and 2026 isn't over).
  - `dividend_cagr(years)`: 3- and 5-year growth plus "max available". **A 10-year growth rate isn't possible** with data starting 2016-11; show "max (n yrs)" instead.
  - `streaks`: consecutive complete years with no cut, and with growth (capped by the data at 8).
  - `yield_history`: daily trailing-12-month dividend ÷ close series, and `yield_percentile`, where today's yield sits in its last 5 years (or available history).
  - `next_ex_date_estimate`: last ex-date + median gap; flagged as an estimate.
  - `payout_ratio`: TTM dividend ÷ TTM diluted EPS (sum of the last 4 quarters, falling back to the latest FY); `None` when EPS ≤ 0.
  - `fcf_coverage`: latest FY `free_cash_flow` ÷ (FY dividend per share × `shares_outstanding`).
- [x] Unit tests in `tests/test_dividend_analysis.py` on hand-built frames (DB-free): partial-year exclusion, specials excluded, irregular/single-payment stocks, negative EPS, missing fundamentals, a stock with prices shorter than 5 years.
- [x] Spot-check against known payouts: KO 2025 = $2.04, PFE 2025 = 4 × $0.43.

# Decisions made while building (2026-12-07)
- **Growth and streaks use a year-end run rate** (sum of the last *n* payments up to 31 Dec, within 450 days), not calendar totals. A Dec→Jan slip would otherwise read as a cut then a jump. `annual_totals` (calendar, complete years) stays for the drill-down chart.
- **A cut in the current year zeroes both streaks** (`cut_this_year`), so ARE and FMC, which cut in late 2025, don't show long no-cut streaks.
- **Variable payers** (`variable` flag): the payment count in the last year is off the frequency by more than one, or amounts swing both ways by more than 2×. Forward dividend falls back to TTM. Flags SQM, NVO (uneven interim/final) and ASML. Without it SQM showed a 10.3% forward yield.
- **Stopped payers** (`stopped`): last payment more than 2 expected gaps ago. No forward yield, next ex-date or yield percentile. Flags AAL, BNTX and INTC.
- `as_of` defaults to the latest close in the data (2026-11-12 today), not today's date.
- The planned non-US filter for payout/FCF was dropped: `stocks.country` is null for every stock in prod. Foreign filers come out blank anyway, since EDGAR has no US-GAAP fundamentals for them.

# Risks / open questions
- **EPS and splits.** Dividends are split-adjusted, but EDGAR EPS is as reported. TTM payout ratio is safe; a historical payout-ratio series would be wrong across a split. Only compute current values for now.
- **Payout ratio is GAAP.** MRK (3.5×) and PFE (2.4×) look alarming because of one-off charges in their TTM diluted EPS. The data is right; the screener should label the column "GAAP payout".
- **NVDA's history is wrong upstream.** The derivation drops payments under half a cent (`MIN_AMOUNT`), so NVDA's split-adjusted $0.004 payments from 2021–2024 are missing, and its growth and streak figures are meaningless. This is a fetcher fix in `dividends_api.py`, outside this item.
- Close-of-day comes from the last hourly bar, which matches the regular session close for US listings. Check one ADR (AZN, NVO).

# Dependencies
##### Depends on
- [[Dividends source and fetcher fixes]] (done).
##### Requires
- Live DB to verify; the tests don't need one.
# Links
##### Relevant Docs
- `price_retrival/dividends_api.py` (derivation, `_infer_frequency`, `_special_flags`), `price_retrival/ohlcv_store.py`, `utils/bars.py`, `data_models.py` (`Asset.get_dividends`).
- The `init.sql` gap for the extended `dividends` columns is already tracked in [[Reconcile DB schema - init migrations and scripts]].
##### Prerequisite for
- [[Dividend screener panel]], [[Dividend stock drill-down]], [[Ex-dividend price behaviour]], [[Dividend income projector]], [[Dividend total-return split]].
