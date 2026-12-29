---
FileType: 🚥 Dev Item
Type: Feature
Status: In Progress
Priority: 🟡
Bucket: analysis
Cycle: "8"
DependsOn: Futures OHLCV storage and retrieval
StartDate: 2026-12-29
EndDate: 
tags: 
---
> [!todo] 2026-12-29: **design proposed** in `project/design/futures-analysis.md`; waiting on bg for D2 (store hourly bars rolled up from the one-minute ones), D8 (a `futures` watchlist) and D9 (one manual ES catch-up). No code yet.
> - **Found on prod:** ES has only one-minute bars, so hourly to monthly requests come back empty with no error. From minute bars, daily closes split sessions at midnight UTC (1-month volatility reads 20.1% instead of 27.3%).
> - **bg (2026-12-29):** it stays in [[Cycle 8]]; if it isn't done when the cycle ends on 2027-01-03, it moves to the backlog.
> [!info] 2026-12-21: scheduled into [[Cycle 8]] (bg), first on the cut list. `ES.c1` and its stored roll schedule (`futures_roll`) are solid now, but nothing in the analysis layer reads them. The feature-set design leaves room for a futures universe later.
# Summary
Decide and build how `data_models.Asset` / `Market` consume futures once contracts + candles exist in the DB (see [[Futures asset data retrival and storage]]). Deferred — deliberately not part of the near-term storage slice.

# Development Plan
- [ ] Decide: shared `Asset` path (a futures contract is "just another stock_id with price_hourly") vs a parallel `Future`/`FuturesMarket` class.
- [ ] Session/timeframe handling for ~24h futures in `utils/bars.py` (resampling rules differ from equity RTH). *Resampling done 2026-12-19; daily closes and offset growth are left (D4, D5).*
- [ ] Root → contract navigation (front-month, term structure) at the analysis layer.
- [ ] Tests against FakeDB.

# Dependencies
##### Depends on
- [[Futures OHLCV storage and retrieval]].
##### Requires
- `data_models.py`, `utils/bars.py`.
# Links
##### Relevant Docs
- Parent: [[Futures asset data retrival and storage]]. `data_models.py`, `utils/bars.py`.
