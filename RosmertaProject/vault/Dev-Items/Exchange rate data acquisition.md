---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: ingestion
Cycle: "6"
DependsOn: 
StartDate: 2026-12-19
EndDate: 2026-12-19
tags: 
---
> [!info] 2026-12-19: **Done** (started before Cycle 6 opens).
> - **Schema:** migration `add_cash_sec_type.sql` plus the bundle change; seed `fx_watchlist.sql`. Both applied to prod.
> - **Fetcher (`ib_api`):** exchange IDEALPRO → `Forex` contract, MIDPOINT bars, `useRTH=False`, volume 0, and a new `'1 day'` bar size pinned to UTC midnight.
> - **Refresh:** `refresh run` includes `fx`, hourly plus daily.
> - **Read helper:** `data_models/fx.py` (`fx_rate`: direct, inverse or cross; `convert`). 17 tests; suite 613.
> - **Backfill:** daily 2016-01-04 → 2026-12-18, 2,838 bars per pair; hourly 2020-01-02 → 2026-12-18, 43,355 per pair. No errors, and the counts are identical across pairs.
> - **Check:** stored EURGBP matches the EURUSD/GBPUSD cross to a median 0.009% (max 0.17%). On 12-18 GBPUSD was 1.2774 and EURGBP 0.8351.
> - **Pacing:** the hourly backfill needed no pacing governor (about 250 requests, ~6 minutes).
> - **Left out:** `check gaps` (equity sessions) and the dashboard watchlist pickers. Prices keep 4 decimals (`NUMERIC(12,4)`).
> [!info] **2026-12-18: added to [[Cycle 6]] before its start** (bg). Decided the same day: store pairs as `stocks` rows + `price_bars` (not a separate table); first cut is 3 pairs, daily and hourly bars.

# Summary
Store exchange rates so later analysis can work across currencies: USD↔GBP, USD↔EUR, GBP↔EUR to start. Today every stored instrument is USD (`stocks.currency` is USD for all 135 rows) and the IB fetcher only builds `Stock` contracts. This is the first concrete step of [[Cross currency and timezone support]], which needs an FX source before it can convert anything.

# Development Plan
- [x] **Schema:** allow `sec_type = 'CASH'` in `ck_stocks_sec_type`. That needs a migration in `db/db_scripts/migrations/` plus the matching create-bundle change (`db/init.sql`), per the schema rule. Pairs are stored under the normalised market-convention symbol (`GBPUSD`, `EURUSD`, `EURGBP`; base then quote), with `currency` = the quote currency. IB's `Forex('GBPUSD')` / `localSymbol` `GBP.USD` is mapped in at ingestion (the DB stays vendor-agnostic).
- [x] **Retrieval:** extend `price_retrival/ib_api.py` to build a `Forex` contract (IDEALPRO) and request `whatToShow='MIDPOINT'`, since FX has no traded prices. Volume is empty. Write through `ohlcv_store.upsert_bars` at `'1 day'` and `'1 hour'`.
- [x] **Watchlist + refresh:** an `fx` watchlist seed (`db/db_scripts/seeds/fx_watchlist.sql`). `bulk price --list fx` works through the same path, and `refresh run` gets `fx` in its lists. Check `check gaps`: FX trades ~24h on weekdays, and the session detector counts only `sec_type = 'STK'`, so FX may need its own session rule or should be left out of the gap check at first.
- [x] **Read helper:** `fx_rate(conn, base, quote, start, end)` (or a pure version on loaded closes). It returns a rate series for any direction: inverting GBPUSD gives USD→GBP, and a missing pair is derived as a cross through USD. Tests on synthetic closes.
- [x] **Backfill:** daily back ~10 years and hourly in line with the equities. IB FX history is deep, but check the pacing limits ([[IB historical-data pacing governor]]) on the hourly backfill.
- [x] Docs: `CLAUDE.md` (sec_type list, CLI), README.

# Dependencies
##### Depends on
- Nothing hard. Gateway up for the backfill.
##### Requires
- IB IDEALPRO FX data (midpoint; free on the account's existing permissions, to be confirmed on first fetch).

# Links
##### Relevant Docs
- `price_retrival/ib_api.py`, `price_retrival/ohlcv_store.py`, `price_retrival/futures.py` (the contracts-as-stocks precedent), `db/init.sql`, `workflows/refresh_data/`.
##### Prerequisite for
- [[Cross currency and timezone support]] (converting foreign filers, non-USD analysis).
