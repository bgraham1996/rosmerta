---
FileType: 🚥 Dev Item
Type: Feature
Status: Backlog
Priority: 🟡
Bucket: ingestion
Cycle:
DependsOn: Futures contract aggregation and continuous series
StartDate:
EndDate:
tags:
---
# Summary
Get ES 1-min history from before 2024-09-11, which IB can no longer supply. The plan is a one-off purchase from Databento (CME `GLBX.MDP3`, `ohlcv-1m`), imported as per-contract bars so the existing `ES.c1` builder rolls and back-adjusts it. IB drops expired contracts ~2 years after expiry (probe findings in `project/design/futures.md`, "Historical depth"), so this is the only route to longer history for backtests and behaviour studies.

# Development Plan
- [ ] Decide the depth (e.g. back to 2010 or 2015) and the roots (ES only, or NQ etc. too), then get a cost quote from Databento's cost API before buying.
- [ ] Buy per-contract outright 1-min bars for the quarterly contracts (skip spreads), up to and overlapping ESZ24 (front from 2024-09-12), so the 2024-09 roll can be found. Keep the raw files outside the repo (gitignored).
- [ ] Write a Databento importer (e.g. `price_retrival/databento_api.py` or a one-off workflow) that maps Databento symbols and instrument ids to normalised `ESU24`-style symbols, registers each contract via `futures.register_contract` (expiry, multiplier 50, `parent_stock_id` → ES), and writes candles through `ohlcv_store.upsert_bars(bar_size='1 min')`. No vendor-specific schema.
- [ ] Check the overlap with the IB data: compare a few days of ESZ24 and ESH25 bars from both sources (OHLC, volume, timestamps in UTC, bar labels at minute start).
- [ ] Rebuild `ES.c1` at `1 min` and check rolls (mid-month, ratio ~1.007–1.012) and daily bar counts (1,380 a normal day; gaps only on holidays and early closes).
- [ ] Optional: an hourly series from the same data, by resampling the 1-min bars or a separate `ohlcv-1h` purchase.
- [ ] Separately, stop the IB window eating more history: a step (or reminder) that fetches each contract's 1-min bars before it ages past ~2 years. This could become an `update_futures` 1-min run in `refresh run`.

# Dependencies
##### Depends on
- [[Futures contract aggregation and continuous series]] (done).
##### Requires
- A Databento account and a one-off purchase (bg's decision on depth and budget).
- `databento` Python client (`uv add databento`), only if the importer reads their files directly. DBN can also be converted to CSV/Parquet offline.

# Links
##### Relevant Docs
- `project/design/futures.md`: "Historical depth: what IB can supply (probed 2026-12-17)".
- `price_retrival/futures.py`, `price_retrival/ohlcv_store.py`, `price_retrival/continuous.py`.
- [[Futures continuous series follow-ups]]
##### Prerequisite for
- Longer-horizon futures backtests and behaviour reports.
