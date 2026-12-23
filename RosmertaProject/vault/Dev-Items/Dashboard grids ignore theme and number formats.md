---
FileType: 🚥 Dev Item
Type: Bug
Status: Backlog
Priority: 🟡
Bucket: dashboard
Cycle:
DependsOn:
StartDate:
EndDate:
tags:
---
> [!info] 2026-12-23: found while building the Clusters view.

# Summary
Seen in Sector Moves: the tables show on white with raw numbers (`0.0746518…` where `+7.5%` is meant). The dividend, portfolio, market-vs-asset and watchlist views use the same code, so they probably do too (not checked).

`dash-ag-grid` 35 takes a formatter as an expression, so our `function(params) {…}` bodies are ignored. It also themes through `dashGridOptions['theme']`, so the `ag-theme-alpine-dark` class does nothing.

# Development Plan
- [ ] Move `_CORR`-style expressions and `_GRID_THEME` from `dashboards/views/clusters.py` into one shared module.
- [ ] Convert the shared formatters (`_PCT1`, `_SIGNED1`, `_PP2`, …) and each grid.
- [ ] Look at every view in a browser afterwards.
