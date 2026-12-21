---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟡
Bucket: analysis
Cycle: "8"
DependsOn: Futures OHLCV storage and retrieval
StartDate: 
EndDate: 
tags: 
---
> [!info] 2026-12-21: scheduled into [[Cycle 8]] (bg), first on the cut list. `ES.c1` and its stored roll schedule (`futures_roll`) are solid now, but nothing in the analysis layer reads them. The feature-set design leaves room for a futures universe later.
# Summary
Decide and build how `data_models.Asset` / `Market` consume futures once contracts + candles exist in the DB (see [[Futures asset data retrival and storage]]). Deferred — deliberately not part of the near-term storage slice.

# Development Plan
- [ ] Decide: shared `Asset` path (a futures contract is "just another stock_id with price_hourly") vs a parallel `Future`/`FuturesMarket` class.
- [ ] Session/timeframe handling for ~24h futures in `utils/bars.py` (resampling rules differ from equity RTH).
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
