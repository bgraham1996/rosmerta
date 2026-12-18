---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟡
Bucket: ingestion
Cycle: "6"
DependsOn: 
StartDate: 
EndDate: 
tags: 
---
> [!info] **2026-12-18: added to [[Cycle 6]] before its start** (bg). Decided the same day: store pairs as `stocks` rows + `price_bars` (not a separate table); first cut is 3 pairs, daily and hourly bars.

# Summary
Store exchange rates so later analysis can work across currencies: USD↔GBP, USD↔EUR, GBP↔EUR to start. Today every stored instrument is USD (`stocks.currency` is USD for all 135 rows) and the IB fetcher only builds `Stock` contracts. This is the first concrete step of [[Cross currency and timezone support]], which needs an FX source before it can convert anything.

# Development Plan
- [ ] **Schema:** allow `sec_type = 'CASH'` in `ck_stocks_sec_type`. That needs a migration in `db/db_scripts/migrations/` plus the matching create-bundle change (`db/init.sql`), per the schema rule. Pairs are stored under the normalised market-convention symbol (`GBPUSD`, `EURUSD`, `EURGBP`; base then quote), with `currency` = the quote currency. IB's `Forex('GBPUSD')` / `localSymbol` `GBP.USD` is mapped in at ingestion (the DB stays vendor-agnostic).
- [ ] **Retrieval:** extend `price_retrival/ib_api.py` to build a `Forex` contract (IDEALPRO) and request `whatToShow='MIDPOINT'`, since FX has no traded prices. Volume is empty. Write through `ohlcv_store.upsert_bars` at `'1 day'` and `'1 hour'`.
- [ ] **Watchlist + refresh:** an `fx` watchlist seed (`db/db_scripts/seeds/fx_watchlist.sql`). `bulk price --list fx` works through the same path, and `refresh run` gets `fx` in its lists. Check `check gaps`: FX trades ~24h on weekdays, and the session detector counts only `sec_type = 'STK'`, so FX may need its own session rule or should be left out of the gap check at first.
- [ ] **Read helper:** `fx_rate(conn, base, quote, start, end)` (or a pure version on loaded closes). It returns a rate series for any direction: inverting GBPUSD gives USD→GBP, and a missing pair is derived as a cross through USD. Tests on synthetic closes.
- [ ] **Backfill:** daily back ~10 years and hourly in line with the equities. IB FX history is deep, but check the pacing limits ([[IB historical-data pacing governor]]) on the hourly backfill.
- [ ] Docs: `CLAUDE.md` (sec_type list, CLI), README.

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
