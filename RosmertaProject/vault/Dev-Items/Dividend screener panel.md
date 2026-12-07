---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟡
Bucket: dashboards
Cycle: "3"
DependsOn: Dividend metrics layer
StartDate: 
EndDate: 
tags: 
---
> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 1 of [[Dividend Returns View]].

# Summary
The main panel of the view: a sortable, filterable AG Grid with one row per dividend payer in the chosen watchlist. It shows yield, growth, safety and valuation at a glance, so you can pick candidates to drill into.

# Development Plan
- [ ] Columns: ticker, name, last close, **TTM yield**, **forward yield**, 3y / 5y / max dividend growth, no-cut streak, growth streak, **payout ratio**, **FCF coverage**, **yield percentile vs 5y** (as a range ribbon, reusing the `watchlist_overview` SVG cell-renderer idea), frequency, **next ex-date (est.)**, specials in the last 5 years (count).
- [ ] Filters: minimum yield, minimum streak, hide payout > 100%. Default sort: forward yield, descending.
- [ ] Mark the special-dividend count and estimated dates clearly. Blank cells for stocks without fundamentals (12 of 97 `core`) show "—", not 0.
- [ ] Row click → selected-symbol `dcc.Store` → [[Dividend stock drill-down]] tab.
- [ ] Non-payers in a non-dividend watchlist (e.g. `core`): leave them out by default, with a toggle to show them.
- [ ] Test: the row-building function (metrics → AG Grid row dicts, null handling) is pure and unit-tested.

# Dependencies
##### Depends on
- [[Dividend metrics layer]].
##### Requires
- Live DB for the visual check.
# Links
##### Relevant Docs
- `dashboards/views/watchlist_overview.py` (grid options, formatters, ribbon renderer).
##### Prerequisite for
- [[Dividend stock drill-down]] (row selection), [[Dividend income projector]] (choosing tickers from the screener).
