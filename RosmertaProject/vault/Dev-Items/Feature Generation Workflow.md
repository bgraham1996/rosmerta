---
FileType: 🚥 Dev Item
Type: Feature
Status: Backlog
Priority: 🟢
Bucket: analysis
Cycle:
DependsOn: 
StartDate: 2026-09-20
EndDate: 
tags: 
---
> [!info] 2026-12-15: back to **Backlog** (board tidy). No activity since 2026-09-20 and not in a cycle. The feature scripts in `workflows/basic_feature_generation/` stay as they are. Much of the per-stock stats side now exists in `price_models/price_stats.py` ([[Goals-Oriented Stats Layer]], done 2026-12-15), so a v1 feature set should start from it. Still to decide: the v1 feature set and whether to persist it. Pick this up with [[XGBoost Model]].

# Summary
A reusable **feature-generation** step that turns raw price/fundamental data into a standard, per-ticker feature set (returns, volatility, indicator values, macro stats) — the shared input other analysis and any future ML consumes. This is the home for the started `workflows/basic_feature_generation/` scaffolding, and it keeps feature logic in one place rather than re-derived per consumer.

# Development Plan
- [ ] Decide the v1 feature set (multi-timeframe returns, realised vol, indicator snapshots, running 20d returns, etc.).
- [ ] Build it on `data_models.Asset`/`Market` + the indicator registry so features come from the existing computation layer.
- [ ] Persist / cache generated features (table or on-demand panel) for reuse across views and models.
- [ ] Land under `workflows/basic_feature_generation/`; FakeDB tests for determinism.

# Dependencies
##### Depends on
- [[Goals-Oriented Stats Layer]] — overlapping stats; build the shared plumbing once.
##### Requires
- `indicators.py`, `data_models.py`.
# Links
##### Relevant Docs
- `workflows/basic_feature_generation/` (started), `workflows/macro_stats/`, `indicators.py`, `data_models.py`.
##### Prerequisite for
- Basic XGBoost / ML experiments (a clean feature matrix is the precondition).

> [!info] In progress (2026-09-20)
> The `workflows/basic_feature_generation/` scaffolding is now **real code** on `main` (commit `bedeb39`): `daily_ema_fan`, `ema_cross_rsi_booster`, `vwap_fan` (+ `macro_stats/running_20d_returns`), with workflow tests. **Remaining:** decide the v1 unified feature set and persist/cache a reusable per-ticker feature matrix (currently these are individual feature scripts, not one standard output).
