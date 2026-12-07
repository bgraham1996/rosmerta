---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟡
Bucket: analysis
Cycle: "3"
DependsOn: Dividend metrics layer
StartDate: 
EndDate: 
tags: 
---
> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 3 of [[Dividend Returns View]]. A sibling of the weekly price-behaviour and dip-entry work, keyed to ex-dates.

# Summary
An event study of how prices behave around ex-dates: how much of the dividend the price drops on the ex-date, how many days it takes to recover, and whether buying shortly before the ex-date (long-only) has paid off historically.

# Development Plan
- [ ] Pure `ex_date_event_study(daily_closes, dividends, before=5, after=10)` in `dividend_analysis.py`. For each regular ex-date with full price coverage, take the path of closes from t−5 to t+10 trading days, normalised to the t−1 close.
- [ ] Per-event stats:
  - **drop ratio** = (close t0 − close t−1) ÷ dividend (1.0 means the price fell by exactly the dividend);
  - **days to recover** to the t−1 close (capped, with a "not recovered" count);
  - **buy-before / hold returns**: buy at the close k days before the ex-date (k = 1, 3, 5), sell h days after, with and without the dividend.
- [ ] **Market adjustment** (toggle): subtract the equal-weight watchlist return over the same days, so a market-wide move doesn't read as an ex-date effect.
- [ ] Panel: average path (mean and median, IQR band) for the selected stock and for the whole watchlist; a per-stock table of median drop ratio, median recovery days, and hit rate of the buy-before rule.
- [ ] Unit tests on synthetic closes: an exact dividend drop → ratio 1.0; recovery counting; events too close to the start or end of the data are skipped; the market adjustment cancels out a uniform move.
- [ ] Sample-size caveat on screen: quarterly payers have about 27 events since 2020 per stock.

# Dependencies
##### Depends on
- [[Dividend metrics layer]] (daily-close and dividend loaders).
##### Requires
- Live DB for the visual check.
# Links
##### Relevant Docs
- The weekly-price-report skill and its dip-entry backtest (same style of analysis), [[Lookforward gains]].
##### Prerequisite for
- A possible "dividend-capture" entry rule for backtesting later.
