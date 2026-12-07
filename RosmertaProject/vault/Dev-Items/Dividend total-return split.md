---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟢
Bucket: analysis
Cycle: "3"
DependsOn: Dividend metrics layer
StartDate: 
EndDate: 
tags: 
---
> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 5 of [[Dividend Returns View]]. Lowest priority of the panels: drop to the next cycle first if time runs short.

# Summary
Over a chosen window, how much of each stock's return came from **price** and how much from **dividends**. Payers like KO, PFE and ABT look flat or negative on price alone, which understates them.

# Development Plan
- [ ] Pure `total_return_split(daily_closes, dividends, start, end)`:
  - price return = close at end ÷ close at start − 1;
  - dividend return = sum of dividends with ex-dates in the window ÷ start close (simple);
  - total return with reinvestment (each dividend buys more shares at the ex-date close).
- [ ] Panel: window presets (1y, 3y, 5y, since 2020) and a custom range; stacked bar per ticker (price + dividend), total-return marker, sorted by total return; annualised figures in the hover.
- [ ] Unit tests: a flat price with 4% dividends → 4% dividend return; reinvested ≥ simple; a window with no ex-dates → dividend return 0.
- [ ] Windows before 2020 are disabled (no price data).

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
