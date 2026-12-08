---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟢
Bucket: analysis
Cycle: "3"
DependsOn: Dividend metrics layer
StartDate: 2026-12-07
EndDate: 2026-12-08
tags: 
---
> [!success] **Done 2026-12-08.** Merged 2026-12-07 as PR #42 (`d606833`); marked Done by bg after the dashboard was launched for the browser check.

> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 5 of [[Dividend Returns View]]. Lowest priority of the panels: drop to the next cycle first if time runs short.

> [!success] Built 2026-12-07 on branch `worktree-dividend-total-return` as the **Total return** tab. Checked by driving the live callback against prod for every preset, a custom 2022 window, `core` with non-payers, and an inverted range (which shows a message). ~1.9 s on first load, ~0.1 s after.

> [!abstract] Since 2020 (2020-01-02 → 2026-11-12, `dividends` watchlist)
> Median across 82 payers: price +59%, dividends +18%, total reinvested +90% (10.7%/yr). Dividends were at least half the gross move for 13 of 82. PFE is −25% on price, +6% total reinvested; VZ is −24% on price, +15% total. Price alone understates both badly.

# Summary
Over a chosen window, how much of each stock's return came from **price** and how much from **dividends**. Payers like KO, PFE and ABT look flat or negative on price alone, which understates them.

# Development Plan
- [x] Pure `total_return_split(daily_closes, dividends, start, end)`:
  - price return = close at end ÷ close at start − 1;
  - dividend return = sum of dividends with ex-dates in the window ÷ start close (simple);
  - total return with reinvestment (each dividend buys more shares at the ex-date close).
- [x] Panel: window presets (1y, 3y, 5y, since 2020) and a custom range; stacked bar per ticker (price + dividend), total-return marker, sorted by total return; annualised figures in the hover.
- [x] Unit tests: a flat price with 4% dividends → 4% dividend return; reinvested ≥ simple; a window with no ex-dates → dividend return 0.
- [x] Windows before 2020 are disabled (no price data).

# Notes from the build (2026-12-07)
- `total_return_split` (one stock) and `watchlist_total_returns` are in `dividend_analysis.py`. **All dividends count, specials included** (cash is cash), unlike yield and growth, which count regular payments only.
- Reinvestment buys shares at the first close on or after each ex-date. `dividend_share` = dividend ÷ (|price| + dividend), the part of the gross move that came from dividends.
- Windows end at the data's latest close and are clipped to the first close (so "since 2020" is the full history). Stocks whose prices start more than 7 days into the window are counted and flagged (`late_start`); their From date in the table shows it.
- The table sits alongside the chart for sorting. The Stock tab's ticker is shaded on the chart. Non-payers are hidden unless "Include non-payers" is ticked.

# Dependencies
##### Depends on
- [[Dividend metrics layer]].
##### Requires
- Live DB for the visual check.
# Links
##### Relevant Docs
- `project/design/portfolio-analytics.md` (total return on the real book, which reuses this maths).
##### Prerequisite for
- Total-return reporting in [[Trades and Portfolio Analytics]].
