---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟢
Bucket: analysis
Cycle: "8"
DependsOn: 
StartDate: 2026-09-20
EndDate: 2026-12-27
tags: 
---
> [!info] 2026-12-29: **Done** (board sync). Phases 1–4 landed on 2026-12-23 and targets (phase 5, `features/targets.py`) on 2026-12-27 with the [[XGBoost Model]] evaluator (`0985250`). The cache (phase 6) isn't needed: a full `v1` build takes about 8 s. Clustering and `ml/` both use it.
> [!info] 2026-12-23: **phase 4 built**: `rosmerta features list | show | build | coverage`. That completes the feature side of the design; targets (phase 5) wait for [[XGBoost Model]], and the cache (phase 6) isn't needed. Next user: [[Basic clustering analysis]].
> [!info] 2026-12-23: **phase 3 built**: the 41-column `v1` set (`features/sets.py`), pinned to the snapshot models by `tests/test_feature_v1.py`. Prod: 162,452 rows in 7.9 s. Only 16 of 97 stocks have every column on the last day (fundamentals gaps), which matters for [[Basic clustering analysis]].
> [!info] 2026-12-23: **phase 2 built** (`features/data.py`, `features/build.py`, `tests/test_feature_build.py`): one source per universe, a view per timeframe, the point-in-time builder with coverage, and a look-ahead check over every feature. Trial on prod: 162,452 rows × 41 columns in 1.8 s.
> [!info] 2026-12-23: **phase 1 built** (`features/registry.py`, `tests/test_feature_registry.py`): registry, specs, transforms, sets and fingerprints, and the lookahead guard on indicators. Details in `feature-sets.md`, *As built*.
> [!info] 2026-12-22: **all design calls answered** (bg): D12 8% drop and excess return over the universe; D13 a fixed % to start; D15 the valuation score sits in the lens as the baseline. A second (drop) model isn't worth training yet: both targets get defined, the return model is trained first. `feature-sets.md` is ready to build.
> [!todo] 2026-12-21: **[[Cycle 8]] main item, In Progress** (bg wants to start on the ML side). Design doc drafted: `project/design/feature-sets.md`.
> - **Shape (bg's idea):** features registered with a decorator like the indicators; each `Feature(name, timeframe, **params)` is pinned to one timeframe and parameter set, with a stable key; feature sets are named lists of specs that combine with `+` / `-` and families.
> - **Safety:** forward-looking indicators are flagged and refused as features; labels get their own registry; a truncation test checks every feature is point-in-time.
> - **bg decided (2026-12-21):** D7 on demand (Parquet cache only if slow), D8 the v1 list as proposed, D10 a top-level `features/` directory.
> - **D5 became a targets registry** (D11–D15): `@target` specs like features, one model per target, and a lens that flags conflicts (e.g. a high predicted return *and* a high chance of an 8% drop). Prod probe: 11% of realised top-quintile winners dropped 8% on the way. Waiting on bg: D12 (threshold, excess vs raw), D13 (fixed vs vol-scaled), D15 (first conflict rule).
> [!info] 2026-12-15: back to **Backlog** (board tidy). No activity since 2026-09-20 and not in a cycle. The feature scripts in `workflows/basic_feature_generation/` stay as they are. Much of the per-stock stats side now exists in `price_models/price_stats.py` ([[Goals-Oriented Stats Layer]], done 2026-12-15), so a v1 feature set should start from it. Still to decide: the v1 feature set and whether to persist it. Pick this up with [[XGBoost Model]].

# Summary
A reusable **feature-generation** step that turns raw price/fundamental data into a standard, per-ticker feature set (returns, volatility, indicator values, macro stats) — the shared input other analysis and any future ML consumes. This is the home for the started `workflows/basic_feature_generation/` scaffolding, and it keeps feature logic in one place rather than re-derived per consumer.

# Development Plan
- [x] Decide the v1 feature set (multi-timeframe returns, realised vol, indicator snapshots, running 20d returns, etc.). *(`feature-sets.md` D8, about 35 columns; bg agreed 2026-12-21)*
- [x] Build it on `data_models.Asset`/`Market` + the indicator registry so features come from the existing computation layer. *(Built on the indicator registry and the `price_models` maths, not `Asset`/`Market`.)*
- [x] Persist / cache generated features (table or on-demand panel) for reuse across views and models. *(On demand, D7: `features.build` and `rosmerta features build`.)*
- [x] Land under `workflows/basic_feature_generation/`; FakeDB tests for determinism. *(Landed in the top-level `features/` instead, D10; tests in `tests/test_feature_*.py`.)*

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
- [x] Registry and specs: `@feature`, `Feature`, keys, transforms, `FeatureSet` composition and fingerprints; `lookahead` flag on `@register` (design phase 1).
- [x] `FeatureData` per universe + timeframe and the point-in-time builder, with the truncation test over every feature (phase 2).
- [x] v1 features and set, checked against the snapshot models (phase 3).
- [x] `rosmerta features list|show|build|coverage` and a prod run (phase 4).
