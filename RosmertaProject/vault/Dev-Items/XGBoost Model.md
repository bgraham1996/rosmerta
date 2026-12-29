---
FileType: 🚥 Dev Item
Type: Feature
Status: In Progress
Priority: 🟢
Bucket: analysis
Cycle: "8"
DependsOn: Feature Generation Workflow
StartDate: 2026-12-27
EndDate: 
tags: 
---
> [!todo] 2026-12-29: **a plan for widening the universe is waiting on bg** (written 2026-12-28; nothing built or downloaded).
> - About 400 more stocks: the S&P 500 as of January 2020, so today's winners aren't picked in hindsight. They go in a separate `research` watchlist.
> - Daily bars only (an estimated 2–3 hours to download), refreshed weekly at most.
> - A 20-stock pilot first, then a stop for bg's OK.
> - Pass mark fixed in advance: IC of at least 0.02 with t above 2, **and** better than the valuation score on the same stocks. If it fails, work on the return model stops.
> [!info] 2026-12-27: evaluator built (`ml/`, `rosmerta model evaluate`). **The first return model has no skill** (IC −0.03 from 2022; the valuation score has +0.05). The drop model works (AUC 0.68), **but volatility alone does as well (0.69)**. Results and options: `project/design/xgboost-model.md`.

> [!info] 2026-12-21: targets are now designed in `project/design/feature-sets.md` (D11–D15): `@target` specs, **one model per target** (v1: 21-day excess return and an 8% drop within 21 days), a `ModelSpec` naming feature set + target + model, purged walk-forward evaluation, and a lens that flags conflicting predictions.
# Summary
"Basic XGBoost implementation" from the V1.0.0 checklist — a first ML model over the generated feature matrix (e.g. predicting forward returns / the `days_offset_gain` target), benchmarked against the transparent valuation score. Post-V2: only worth doing once feature generation and clean data exist, so it sits behind them as a Cycle-3 candidate.

# Development Plan
- [x] Define the prediction target (forward N-day return via `days_offset_gain` / `get_offset_growth`) and evaluation (walk-forward, no look-ahead).
- [x] Assemble the training matrix from [[Feature Generation Workflow]] outputs.
- [x] Train/evaluate XGBoost; compare against the [[Basic Valuation Model]] baseline.
- [x] Train the 8% drop model (bg, 2026-12-27) and compare it with volatility alone.
- [x] `rosmerta model drops`: each open position's drop chance, from volatility alone.
- [ ] *(waiting on bg)* Widen the universe before trying the return model again.
- [ ] Surface predictions cautiously (as one signal, clearly separated from the transparent score).

# Dependencies
##### Depends on
- [[Feature Generation Workflow]] — needs a clean feature matrix.
- [[Basic Valuation Model]] — the non-ML baseline to beat.
##### Requires
- `xgboost`, `scikit-learn`; enough history + tickers (targeting 500–1000).
# Links
##### Relevant Docs
- `indicators.py` (`days_offset_gain`), `data_models.py` (`get_offset_growth`), V1.0.0 checklist, [[offset-gain-bar-count-decision]].
##### Prerequisite for
- Any model-driven ranking / signal in the dashboard.
