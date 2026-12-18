# Price models and market comparison — design

Status: **done.** All Cycle 4 items built and merged (2026-12-13); bg reviewed and accepted them
2026-12-15; the epic closed 2026-12-18, with the composite score built (`valuation-model.md`) and
the deferred DCF filed as its own Backlog item (`DCF fair-value method`). D1 and D5 confirmed by bg 2026-12-11 (SPY + XLV; DCF deferred); the other decisions were built as proposed. Results are under *Findings* at the end. Epic: `RosmertaProject/vault/Dev-Items/Price Models and Market Comparison.md`.

> **2026-12-17:** the composite score (item 7, Cycle 5) is designed in
> `project/design/valuation-model.md`.

## Goal

For any stock in a watchlist, answer two questions with transparent numbers:

1. **How is it doing against the market?** Relative strength, excess return, beta/alpha and valuation multiples, measured against an index ETF, the equal-weight universe, and its sector/industry peers.
2. **Where should the price be, and how far does it plausibly move?** A fair-value band from the financials, plus an expected-range cone from its own price history.

It's for a long-only book: the output is buy candidates and entry context.

## Data as it stands (prod, checked 2026-12-11)

- `core` = 97 stocks, `dividends` = 82. Price bars end 2026-11-16 (the refresh is stale until the scheduler lands).
- `stock_tags`: `sector` on 99 stocks / 11 sectors (healthcare 39, technology 13, industrials 10, materials 10, utilities 6, financials 6, communication services 5, staples 4, discretionary 3, real estate 2, energy 1); `industry` on 99 stocks / 42 industries.
- `fundamentals`: 85 stocks, latest `period_end` 2026-10-03, `shares_outstanding` populated.
- **No index or sector ETF is stored.**

## Where the code goes

> **2026-12-15:** the four modules now live in the `price_models/` package
> (`price_models/market_comparison.py`, `price_stats.py`, `fair_value.py`, `price_ranges.py`).
> The root-level names below are from when this was written.

A new read-only module, `market_comparison.py`, mirrors `dividend_analysis.py`: watchlist-wide SQL loaders (daily closes reduced from hourly bars in SQL, tags, fundamentals) with a 15-minute in-process cache, then pure functions on DataFrames that are unit-tested in `tests/` with no DB. Fetchers stay the only writers; the only new data is the benchmark ETF bars, fetched through the existing `fetch price` path. The `Asset`/`Market` classes can gain thin convenience methods later, but the maths lives in pure functions.

## Decisions (proposed)

**D1 — Benchmarks.** ✅ *Confirmed 2026-12-11.* Fetch **SPY** as the market benchmark, and **XLV** because 40% of the book is healthcare. Store them as normal `stocks` rows in a new `benchmarks` watchlist, never in `core`. Internal benchmarks are computed, not stored: the equal-weight `core` index and per-group peer indices. *Alternative:* add more sector SPDRs (XLK, XLI, …) later if the sector comparison proves useful.

**D2 — Peer group.** Use the `industry` tag if that group has ≥ 5 members, else the `sector` tag if it has ≥ 5, else the whole universe. Exclude the stock itself from its own peer average (leave-one-out). Always show which group was used.

**D3 — Averaging.** Return indices are **equal-weight mean** by default, with median and cap-weight (`shares_outstanding` × price) as options. Valuation multiples use the **median**, which is robust to the odd P/E of 300.

**D4 — Windows and frequency.** Work on daily closes. Excess return over 1m / 3m / 6m / 1y / 3y. Beta, alpha and correlation on **weekly** returns over a rolling **2 years**, because daily betas on mixed US/ADR names are noisy.

**D5 — Fair-value methods.** ✅ *Confirmed 2026-12-11: DCF deferred.* This cycle: (a) peer-median P/E, P/S and P/FCF × own TTM per-share figures; (b) own 5-year median multiple × current TTM figure. The band is the IQR of the valid outputs, and its mid is their median. **(c) A two-stage FCF DCF is deferred** to a follow-up unless bg wants it now: it adds discount-rate and growth assumptions that need their own review.

**D6 — Movement model.** A block bootstrap of weekly returns over the last ~3 years (4-week blocks), giving 10/25/50/75/90 percentile cones for 1/3/6 months, plus a stretch-from-trend z-score against the 50- and 200-day MAs. It's statistical only, no ML. Report calibration (the share of past outcomes inside the 10–90 band).

**D7 — Point-in-time fundamentals.** A quarter's figures count as "known" from `period_end` + **45 days** (10-Q) or + **75 days** (FY / 10-K) until the actual filing date is stored. This stops historical multiples and fair-value history from using numbers that weren't public yet. *Better, later:* store the EDGAR `filed` date at ingestion (it's in the XBRL facts) and use it.

## Answers from bg (2026-12-11)

1. Benchmarks: **SPY + XLV.**
2. DCF (D5c): **deferred**, not this cycle.
3. Composite Basic Valuation Model score: **next cycle (Cycle 5)**, not a Cycle 4 stretch goal.

## Findings from building it (2026-12-11 to 2026-12-13, prod data)

- **Share counts needed cleaning (D3, D5).** Stored counts mix split bases (GOOGL Q1-2022 and
  NVDA 2021 are pre-split) and include placeholders of exactly 100 (GEHC, VTRS). `clean_shares`
  rescales at split-ratio jumps and drops placeholders and >3× outliers; without it cap weights
  and P/S were badly wrong.
- **Peer references only from real groups (D2, D5).** Universe-fallback peer multiples produced
  nonsense fair values, so fair value uses peer medians only at industry/sector level, and a band
  needs ≥ 2 methods from ≥ 2 different multiples (P/S-only bands were unreliable).
- **Fair value has no timing edge.** The look-ahead-free month-end backtest over 2020–2026 gave a
  Spearman IC of about 0 at 1 and 3 months and slightly negative at 6. Treat the band as
  valuation context, not a signal. This matters for the Cycle 5 composite score.
- **Ranges are roughly calibrated (D6).** Past 3-month outcomes landed inside the 10–90 band
  about 79.5% of the time (target 80%). The stretch z-score uses σ up to the previous close so a
  big day doesn't damp its own reading.
- **Data issues found, not fixed:** CTVA has an unadjusted drop on 2026-07-17; MRNA's +178% day
  on 2026-08-19 needs checking. `suspect_moves` lists them; nothing is filtered silently.
- **TECH retired from core** (2026-12-13, bg's decision): IB has no security definition for it
  (error 200). Restore SQL is in `db/db_scripts/seeds/retire_tech_from_core.sql`.

## Follow-up: fundamentals quality (2026-12-18)

`ttm_table`'s cash-flow fallback and its "ignore Q1–Q4 labels" rule work around two fetcher
bugs: year-to-date cash flow is discarded, and quarters are mislabelled for 52/53-week fiscal
calendars. The fix and a `check fundamentals` report are proposed in `fundamentals-quality.md`
(Cycle 5).
