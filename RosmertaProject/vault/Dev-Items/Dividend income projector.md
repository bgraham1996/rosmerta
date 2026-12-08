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
> [!success] **Done 2026-12-08.** Merged 2026-12-07 as PR #41 (`6aa13cb`); marked Done by bg after the dashboard was launched for the browser check.

> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 4 of [[Dividend Returns View]]. **Default: $1,000 invested in each ticker** (bg, 2026-12-07).

> [!success] Built 2026-12-07 on branch `worktree-dividend-income-projector` as the **Income** tab. Checked by driving the live callbacks against prod: the default 5 tickers (VZ, PFE, UPS, SMG, PEP) at $1,000 each plus KO from a screener click give $6,000 → **$282/yr** (4.70% yield on cost). Year 10: $443 if spent, $698 if reinvested. Editing one row and resetting the default both work. About 1.2 s per update.

# Summary
A what-if panel showing what investing in a set of payers would pay, now and over time. By default each chosen ticker gets **$1,000**, so the income figures double as a like-for-like comparison between stocks.

# Development Plan
- [x] Editable grid: ticker, amount (**default $1,000**), price, shares (amount ÷ last close, fractional), forward annual dividend per share, **annual income**, **monthly income**, yield on cost. Totals row. Tickers come from the screener selection or a multi-select.
- [x] **Payment calendar**: month-by-month bar chart of projected payments over the next 12 months, from projected ex-dates. Labelled as ex-date months, because the data has no pay dates.
- [x] **N-year projection** (default 10 years): income and position value, with and without reinvestment (DRIP), growing each dividend at its 5-year growth rate (capped, e.g. at 15%, to stop outliers compounding). Price assumption: constant yield, so price grows with the dividend. State the assumptions on screen.
- [x] Pure functions `project_income(positions, metrics, years, reinvest)` and `payment_calendar(...)` in `dividend_analysis.py`, unit-tested ($1,000 at 4% forward yield = $40/yr; a quarterly payer gives 4 calendar entries; reinvest > no reinvest when growth > 0).
- [ ] Out of scope this cycle: pre-filling amounts from real holdings. That waits for positions from [[Trades and Portfolio Analytics]].
- [ ] Out of scope: tax and withholding.

# Notes from the build (2026-12-07)
- Implemented in `dividend_analysis.py` as `income_positions`, `projected_ex_dates`, `payment_calendar`, `project_income` and `projection_growth`, with `DEFAULT_INVESTMENT = 1000`, `PROJECTION_YEARS = 10` and `GROWTH_CAP = 0.15`.
- **Default selection**: the top 5 forward yields among payers that aren't stopped or variable and have a no-cut streak of at least 3. The first cut defaulted to ARE and FMC, both of which cut in late 2025, which is a poor starting point for an income view. Clicking a screener row adds that ticker.
- **Amounts**: "Amount each" (default $1,000) resets every row. Editing a row's amount in the grid changes only that row. New tickers get the default.
- **Calendar**: each stock's annual income is split evenly over its projected ex-dates, so the calendar sums to the annual income. A known frequency gets exactly that many dates, because a 90-day median gap would otherwise fit five quarterly payments into a year. It starts from the data's as-of date (latest close), not today.
- **Growth used**: the 5-year rate, else the longest available, else 0, clipped to ±15% (e.g. VAR −50% → −15%). Stopped payers project zero.
- **Value lines** assume a constant yield, so the price grows with the dividend.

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
