---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: dashboards
Cycle: 
DependsOn: 
StartDate: 2026-12-07
EndDate: 2026-12-08
tags: 
  - epic
---
> [!success] **Done 2026-12-08.** All six child items were built on 2026-12-07 and merged in order as PRs #36 → #42 (`main` = `d606833`, 260 tests). The view has five tabs: Screener, Stock, Ex-date behaviour, Income and Total return. Marked Done by bg after the dashboard was launched for the browser check.

> [!info] Epic, added 2026-12-07. Its child items are scheduled in [[Cycle 3]]; this note tracks the whole view. Scoped with bg on 2026-12-07 after a review of the dashboard code, the dividends code and the prod data.

# Summary
A new Dash view for **analysing potential dividend returns**: which payers are worth owning, when to buy them, and what $1,000 in each would pay. Prod now holds 10 years of IB-derived dividends (2,677 rows, 82 of 97 `core` stocks), so the data exists but nothing in the UI shows it.

The view has five panels, each with its own child item:

| # | Panel | Item |
|---|---|---|
| 0 | Shared metrics and loaders (no UI) | [[Dividend metrics layer]] |
| 1 | Screener table across a watchlist | [[Dividend screener panel]] |
| 2 | Single-stock drill-down | [[Dividend stock drill-down]] |
| 3 | Price behaviour around ex-dates | [[Ex-dividend price behaviour]] |
| 4 | Income projector ($1,000 per ticker by default) | [[Dividend income projector]] |
| 5 | Price vs dividend split of total return | [[Dividend total-return split]] |

# Development Plan
- [x] `dashboards/views/dividend_returns.py`: `@register_view("dividend_returns")`, label "Dividend Returns". Add its import to `dashboards/views/__init__.py`.
- [x] Layout: a shared controls row (watchlist selector, default `dividends`; the `core` list also works) above `dcc.Tabs`, one tab per panel. Selecting a row in the screener sets the drill-down ticker (`dcc.Store` for the selected symbol). *All five tabs built 2026-12-07 (Screener, Stock, Ex-date behaviour, Income, Total return); a screener row click opens the Stock tab and adds the ticker to Income.*
- [x] **No DB query at import time.** `watchlist_overview.py` ran `_fetch_watchlist_names()` at module import, so the whole dashboard failed to start when Postgres was down. Fixed on the screener branch: it now loads in `layout()`, and the new view loads its watchlist names in a callback. The full suite passes with `DB_HOST` pointed at an unreachable address.
- [x] Data-freshness line under the controls: the latest price-bar date and the latest ex-date, so stale yields are obvious. Prod prices stop at 2026-11-12 until the next refresh, and [[Scheduled data refresh]] is still in Cycle 4.
- [x] Shared styling: reuse `dashboards/theme.py` (`plotly_template`, colour tokens), dark AG Grid like `watchlist_overview`, and Plotly builders in a new `dashboards/figures/dividends.py`.
- [x] Every estimated value says so. With no pay, declaration or record dates in the data, next ex-dates and the payment calendar are projections.
- [x] Tests: the view module imports, registers under its key, and `layout()` builds without a DB. Callback logic stays in pure functions in the metrics layer so it can be tested there.
- [x] Docs: add the view to the dashboard section of the project `CLAUDE.md`. Live check with `uv run main.py dashboard`. *Callbacks checked against prod over HTTP for every tab; checked in the browser by bg on 2026-12-08.*

# Dependencies
##### Depends on
- [[Dividend metrics layer]] (all panels).
- [[Dividends source and fetcher fixes]] (done 2026-11-18: the `ib_adjusted` data this reads).
##### Requires
- Live prod DB for the visual check. Fresh prices make the yields current but aren't required to build.
# Links
##### Relevant Docs
- `dashboards/app.py`, `base.py`, `registry.py`; `dashboards/views/watchlist_overview.py` (AG Grid pattern), `asset_deep_dive.py` (`_resolve_symbol`, chart panel pattern).
- `price_retrival/dividends_api.py` (how the data is derived and what it lacks).
##### Prerequisite for
- Dividend-aware views of the real book in [[Trades and Portfolio Analytics]] (pre-filling the projector from holdings).
