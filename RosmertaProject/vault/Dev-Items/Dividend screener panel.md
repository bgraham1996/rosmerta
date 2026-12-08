---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: dashboards
Cycle: "3"
DependsOn: Dividend metrics layer
StartDate: 2026-12-07
EndDate: 2026-12-08
tags: 
---
> [!success] **Done 2026-12-08.** Merged 2026-12-07 as PR #38 (`de2c5e4`); marked Done by bg after the dashboard was launched for the browser check.

> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 1 of [[Dividend Returns View]].

> [!success] Built 2026-12-07 on branch `worktree-dividend-screener-panel`, together with the view shell. Checked by driving the live callbacks over HTTP against prod: `dividends` shows 79 of 82 rows (3 stopped payers hidden), ~2.3 s on first load and ~0.9 s once cached; `core` with every option ticked shows all 97.

# Summary
The main panel of the view: a sortable, filterable AG Grid with one row per dividend payer in the chosen watchlist. It shows yield, growth, safety and valuation at a glance, so you can pick candidates to drill into.

# Development Plan
- [x] Columns: ticker, name, last close, **TTM yield**, **forward yield**, 3y / 5y / max dividend growth, no-cut streak, growth streak, **payout ratio**, **FCF coverage**, **yield percentile vs 5y** (as a range ribbon, reusing the `watchlist_overview` SVG cell-renderer idea), frequency, **next ex-date (est.)**, specials in the last 5 years (count).
- [x] Filters: minimum yield, minimum streak, hide payout > 100%. Default sort: forward yield, descending.
- [x] Mark the special-dividend count and estimated dates clearly. Blank cells for stocks without fundamentals (12 of 97 `core`) show "—", not 0.
- [x] Row click → selected-symbol `dcc.Store` → [[Dividend stock drill-down]] tab.
- [x] Non-payers in a non-dividend watchlist (e.g. `core`): leave them out by default, with a toggle to show them.
- [x] Test: the row-building function (metrics → AG Grid row dicts, null handling) is pure and unit-tested.

# Notes from the build (2026-12-07)
- Filters run in Python (`filter_rows`), and the AG Grid column filters work on top of them. Min yield tests the forward yield, falling back to TTM.
- The checklist has three options: hide GAAP payout > 100%, show stopped payers, show non-payers. Stopped payers and non-payers are hidden by default.
- Colour cues: negative growth in red; GAAP payout > 100% and FCF cover < 1× in amber. Header tooltips explain the forward yield, max growth, GAAP payout and the yield ribbon.
- A "Notes" column lists `stopped`, `variable`, `n specials` and `no dividends`.
- Some `stocks.name` values are just the ticker (e.g. ARE), so the Name column repeats the symbol for those. This is a data issue, not fixed here.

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
