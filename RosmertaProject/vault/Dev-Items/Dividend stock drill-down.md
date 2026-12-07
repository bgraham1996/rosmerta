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
> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 2 of [[Dividend Returns View]].

# Summary
A single-stock view of one payer's dividend record and how its yield compares with its own history. It opens from a screener row or from a typed ticker.

# Development Plan
- [ ] Ticker input (reuse `_resolve_symbol` from `asset_deep_dive.py`, ideally moved somewhere shared) that is also set by the screener selection.
- [ ] Headline strip: TTM and forward yield, 5y growth, streaks, payout ratio, next ex-date (est.).
- [ ] Chart 1, **payment history**: a bar per ex-date, specials in a contrasting colour, with an annual-totals bar chart and year-on-year growth labels. Partial years are drawn hatched or labelled.
- [ ] Chart 2, **yield over time**: the trailing-12-month yield line with a shaded 5-year min–max band and median line, today's percentile annotated. From 2020 only, because of price coverage.
- [ ] Chart 3, **price with ex-dates**: daily close with ex-date markers (hover shows the amount).
- [ ] Figure builders go in `dashboards/figures/dividends.py`, themed via `plotly_template()`.
- [ ] Edge cases: a single payment (BNTX), annual or semi-annual payers, a stock with under a year of prices (AAL from 2026-04).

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
