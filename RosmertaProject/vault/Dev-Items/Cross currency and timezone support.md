---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Done
Priority: 🟡
Bucket: data-quality
Cycle: "7"
DependsOn: 
StartDate: 2026-12-19
EndDate: 2026-12-19
tags: 
---
> [!info] 2026-12-19: **Done** (bg: go with the design's recommendations).
> - **Trading days:** `utils/bars.SESSION_RULES`. Equities' daily closes are unchanged; FX daily-from-hourly matches IB's daily bars on 98.6% of days (55% before); ES rolls move to the 17:00 CT open.
> - **Portfolio in GBP:** a `ROSMERTA_BASE_CURRENCY` setting. Each P&L splits exactly into a price effect and an FX effect. Shown by `portfolio --db --currency` and the dashboard toggle.
> - **Guard:** a warning when a watchlist mixes currencies.
> - 30 tests; suite 671.
> - **bg, same day:** default base currency → **USD** (GBP via `--currency GBP` / `ROSMERTA_BASE_CURRENCY`), and rebuild `ES.c1` (done: 1-min series rebuilt after a CSV backup, the same 802,426 timestamps, rolls at the 17:00 CT open).
> [!todo] 2026-12-19: **design doc drafted, waiting on bg's review**: `project/design/cross-currency.md`.
> - **Proposal:** convert at analysis time only (stored data stays native). The first cut is the portfolio in a base currency, with each P&L split into a price effect and an FX effect (they add up exactly).
> - **Time zones:** session-aware trading days. US equities use the New York date, FX rolls at 17:00 New York, futures at 17:00 Chicago. Weekly and monthly bars group session days. This delivers the futures follow-ups' daily bars too.
> - **Cross-section:** a guard (warn if a watchlist mixes currencies), not conversion; everything is USD today.
> - **Needs bg:** D1 (base currency: configurable GBP? is the IB account's base GBP?), D3 (stored FX rates now vs IB's `fxRateToBase`), D7 (session rules in a helper vs a per-stock time-zone column).
> [!info] **2026-12-19: scheduled into [[Cycle 7]]** (bg), as its main item. Design doc first: `project/design/cross-currency.md`.
> [!info] 2026-12-18: its FX-source step is now its own item, [[Exchange rate data acquisition]] ([[Cycle 6]]). This item keeps the conversion and timezone work.

> [!note] Your item — drafted from the title. Edit freely. Migrated to the new schema + Cycle 2.

# Summary
The analysis layer treats every date as UTC and prices as a single implicit currency. For ADRs / foreign tickers and any non-USD instrument that breaks down: cross-sectional comparisons mix currencies, and exchange-local sessions/timezones matter for bar alignment. Add explicit **currency** handling (metadata + FX conversion) and **timezone** awareness.

> [!info] TZ storage checked 2026-10-27 (during [[Futures IB retrieval]]). `price_hourly.timestamp` is **`TIMESTAMPTZ`** and the dev DB session is **`Europe/London`**. **Equity ingest is correct**: `ib_api.get_hourly_bars` / `_save_bars_to_db` stores `row.date` **tz-aware** (exchange-local), so `TIMESTAMPTZ` records the true instant (verified: AAPL bars read back as UTC cluster at ~13:30–20:00 = US RTH). Futures ingest now matches (stores tz-aware UTC). The remaining timezone work here is *analysis-side*, not an ingest bug: `data_models`/`utils/bars` treat sessions as a single implicit tz, so **session-aware resampling** for ~24h futures vs US-RTH equities still needs explicit per-exchange tz handling. (Gotcha to keep in mind, not a stored-data bug: because the column is `TIMESTAMPTZ`, a *naive* insert would be reinterpreted in the session tz and shift the instant — always insert tz-aware.)

# Development Plan
- [x] Use/populate `stocks.currency`; add an FX-rate source (IB) and convert to a base currency for cross-sectional work. *(FX source: [[Exchange rate data acquisition]]. Converted: the portfolio, with a price/FX split. Cross-sectional work stays USD with a mixed-currency guard, D6.)*
- [x] Make timezone explicit end-to-end (store/tag UTC, convert to exchange-local for session-aware resampling in `utils/bars`). *(`SESSION_RULES` per sec_type)*
- [x] Decide where conversion happens (ingest vs analysis) so raw data stays faithful. *(analysis time, D2)*
- [x] Tests for a non-USD ticker and a non-US-session instrument. *(USD trades in a GBP base; FX and futures sessions)*

# Dependencies
##### Depends on
- Nothing hard.
##### Requires
- An FX-rate source; `stocks.currency` metadata.
# Links
##### Relevant Docs
- `data_models.py` (UTC date handling), `utils/bars.py` (resampling/sessions), `db/init.sql` (`stocks.currency`).
##### Prerequisite for
- Correct multi-market analysis; a precursor to [[Futures asset data retrival and storage]] (nearly-24h sessions).
