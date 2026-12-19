---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Done
Priority: 🟡
Bucket: analysis
Cycle: "7"
DependsOn: 
StartDate: 2026-12-19
EndDate: 2026-12-19
tags: 
---
> [!info] 2026-12-19: **Done.**
> - **Fail fast:** `Indicator(...)` now validates its parameters at construction (`check_params`, `indicator_params`), so `days=5` on `days_offset_gain` raises `TypeError` straight away, naming `days_ahead`.
> - **Batch helpers:** `Market.add_indicator_family(conn, name, param, values, source=, **fixed)` and `add_indicator_range(...)`. They validate the whole family before computing any.
> - **Argument order:** conn first everywhere. `Asset.add_indicator(conn, indicator)`; the legacy order still works, and passing a string to `add_indicators` gets a hint.
> - **Call sites updated:** `macro_stats/stats.py`, `daily_ema_fan.py`, `vwap_fan.py`, `asset_deep_dive.py`, and the live script.
> - 10 tests (`tests/test_indicator_ergonomics.py`); suite 681.
> [!info] **2026-12-19: scheduled into [[Cycle 7]]** (bg).
> [!info] Checked 2026-11-11 — **not done.** The workflow call sites now use the correct `add_indicators(conn, indicator, source=...)` order (`stats.py`, `daily_ema_fan.py`, `vwap_fan.py`), and `Market.get_indicator_panel` exists (`64703ef`), but the batch helpers and construction-time param validation below have not been built.

# Summary
The real workflow scripts under `workflows/` expose friction in the `Market`/`Indicator` API. In `macro_stats/stats.py` the author hand-writes **20** near-identical `Indicator('days_offset_gain', days=N)` + `add_indicators(...)` pairs; and both `stats.py` and `basic_feature_generation/daily_ema_fan.py` call `add_indicators` with the **wrong argument order / shape** (`add_indicators(indicator, conn)` and `add_indicators(conn, 'ema', [9])` vs the real `add_indicators(self, conn, indicator, source='close')`). When even the author calls it wrong, the API needs smoothing. Also: `Indicator(name, **params)` doesn't validate params, and `days_offset_gain`'s param is `days_ahead` (not `days`) — passing `days=5` fails only later at `compute`.

# Development Plan
- [x] Add a batch helper: apply an indicator across a list/range of params in one call, e.g. `market.add_indicator_family('ema', 'window', [9,20,50,100,200])` and `add_indicator_range('days_offset_gain', 'days_ahead', range(5,101,5))`.
- [x] Reconcile `add_indicators` signature / arg order so the common call is natural; update the workflow scripts to match.
- [x] Fail fast: validate `Indicator(name, **params)` against the registered function's signature at construction (clear error on unknown/misspelled params) instead of deferring to `compute`.
- [x] FakeDB tests for the batch helpers.

# Dependencies
##### Depends on
- Nothing.
##### Requires
- `data_models.Market`, `indicators.Indicator`.
# Links
##### Relevant Docs
- `data_models.py` (`add_indicators`, `get_indicator_panel`), `indicators.py` (`Indicator`), `workflows/macro_stats/stats.py`, `workflows/basic_feature_generation/daily_ema_fan.py`.
##### Prerequisite for
- [[Feature Generation Workflow]] and [[Goals-Oriented Stats Layer]] (both apply many indicators across the market).
