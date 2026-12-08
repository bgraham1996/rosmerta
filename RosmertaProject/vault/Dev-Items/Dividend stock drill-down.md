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
> [!success] **Done 2026-12-08.** Merged 2026-12-07 as PR #39 (`031c608`); marked Done by bg after the dashboard was launched for the browser check.

> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 2 of [[Dividend Returns View]].

> [!success] Built 2026-12-07 on branch `worktree-dividend-drill-down` as the **Stock** tab. Checked by driving the live callbacks against prod for KO, PFE, NVDA, SQM, INTC, AMZN, an unknown ticker and an empty input: ~0.1–0.3 s per stock. Clicking a screener row switches to the tab on that ticker.

# Summary
A single-stock view of one payer's dividend record and how its yield compares with its own history. It opens from a screener row or from a typed ticker.

# Development Plan
- [x] Ticker input (reuse `_resolve_symbol` from `asset_deep_dive.py`, ideally moved somewhere shared) that is also set by the screener selection.
- [x] Headline strip: TTM and forward yield, 5y growth, streaks, payout ratio, next ex-date (est.).
- [x] Chart 1, **payment history**: a bar per ex-date, specials in a contrasting colour, with an annual-totals bar chart and year-on-year growth labels. Partial years are drawn hatched or labelled.
- [x] Chart 2, **yield over time**: the trailing-12-month yield line with a shaded 5-year min–max band and median line, today's percentile annotated. From 2020 only, because of price coverage.
- [x] Chart 3, **price with ex-dates**: daily close with ex-date markers (hover shows the amount).
- [x] Figure builders go in `dashboards/figures/dividends.py`, themed via `plotly_template()`.
- [x] Edge cases: a single payment (BNTX), annual or semi-annual payers, a stock with under a year of prices (AAL from 2026-04).

# Notes from the build (2026-12-07)
- `_resolve_symbol` moved to `dashboards/symbols.py` as `resolve_symbol`; `asset_deep_dive` re-exports it, so its import and test are unchanged.
- New in `dividend_analysis`: `load_stock_data(conn, symbol)` loads one stock by symbol, so a typed ticker needn't be in the watchlist. It shares the 15-minute cache. Also new: `calendar_totals(divs, as_of)`, every year's regular and special totals with `partial` and `growth` (YoY only between complete years).
- `as_of` is the stock's own latest close.
- The yield band is the last 5 years' min–max as a flat band, with the median dashed and today's percentile annotated. Not a rolling band.
- Ex-date markers snap to the first close on or after the ex-date.
- Non-payers (e.g. AMZN) get a status line and the price chart only: no stat strip, no flat-zero yield line.

# Dependencies
##### Depends on
- [[Dividend metrics layer]]; selection wiring from [[Dividend screener panel]] (the panel works on its own with a typed ticker).
##### Requires
- Live DB for the visual check.
# Links
##### Relevant Docs
- `dashboards/figures/price.py` (existing figure-builder style), `dashboards/views/asset_deep_dive.py`.
##### Prerequisite for
- 
