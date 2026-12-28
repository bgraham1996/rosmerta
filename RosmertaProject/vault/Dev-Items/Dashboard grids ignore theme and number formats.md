---
FileType: 🚥 Dev Item
Type: Bug
Status: Done
Priority: 🟡
Bucket: dashboard
Cycle:
DependsOn:
StartDate: 2026-12-28
EndDate: 2026-12-28
tags:
---
> [!info] 2026-12-23: found while building the Clusters view.

# Summary
Seen in Sector Moves: the tables show on white with raw numbers (`0.0746518…` where `+7.5%` is meant). The dividend, portfolio, market-vs-asset and watchlist views use the same code, so they probably do too (not checked).

`dash-ag-grid` 35 takes a formatter as an expression, so our `function(params) {…}` bodies are ignored. It also themes through `dashGridOptions['theme']`, so the `ag-theme-alpine-dark` class does nothing.

# Development Plan
- [x] Move `_CORR`-style expressions and `_GRID_THEME` from `dashboards/views/clusters.py` into one shared module.
- [x] Convert the shared formatters (`_PCT1`, `_SIGNED1`, `_PP2`, …) and each grid.
- [x] Look at every view in a browser afterwards.
- [x] Found on the way: both range ribbons were blank (a renderer passed as code is ignored), true/false columns drew checkboxes, unscored stocks sorted above #1 on the Score tab, and long headers were cut off.
- [x] Merge to `main` (`3f296e4`).
