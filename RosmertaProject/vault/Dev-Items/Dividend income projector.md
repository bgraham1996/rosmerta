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
> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 4 of [[Dividend Returns View]]. **Default: $1,000 invested in each ticker** (bg, 2026-12-07).

# Summary
A what-if panel showing what investing in a set of payers would pay, now and over time. By default each chosen ticker gets **$1,000**, so the income figures double as a like-for-like comparison between stocks.

# Development Plan
- [ ] Editable grid: ticker, amount (**default $1,000**), price, shares (amount ÷ last close, fractional), forward annual dividend per share, **annual income**, **monthly income**, yield on cost. Totals row. Tickers come from the screener selection or a multi-select.
- [ ] **Payment calendar**: month-by-month bar chart of projected payments over the next 12 months, from projected ex-dates. Labelled as ex-date months, because the data has no pay dates.
- [ ] **N-year projection** (default 10 years): income and position value, with and without reinvestment (DRIP), growing each dividend at its 5-year growth rate (capped, e.g. at 15%, to stop outliers compounding). Price assumption: constant yield, so price grows with the dividend. State the assumptions on screen.
- [ ] Pure functions `project_income(positions, metrics, years, reinvest)` and `payment_calendar(...)` in `dividend_analysis.py`, unit-tested ($1,000 at 4% forward yield = $40/yr; a quarterly payer gives 4 calendar entries; reinvest > no reinvest when growth > 0).
- [ ] Out of scope this cycle: pre-filling amounts from real holdings. That waits for positions from [[Trades and Portfolio Analytics]].
- [ ] Out of scope: tax and withholding.

# Dependencies
##### Depends on
- [[Dividend metrics layer]] (forward dividend, growth rate, ex-date projection).
##### Requires
- Nothing beyond the metrics layer.
# Links
##### Relevant Docs
- `project/design/portfolio-analytics.md` (Decision 6: dividends in total return).
##### Prerequisite for
- A holdings-based income view once [[Trades and Portfolio Analytics]] lands.
