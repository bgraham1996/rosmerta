---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: analysis
Cycle: "3"
DependsOn: Dividend metrics layer
StartDate: 2026-12-07
EndDate: 2026-12-08
tags: 
---
> [!success] **Done 2026-12-08.** Merged 2026-12-07 as PR #40 (`f4bc52d`); marked Done by bg after the dashboard was launched for the browser check.

> [!info] Added to [[Cycle 3]] on 2026-12-07. Panel 3 of [[Dividend Returns View]]. A sibling of the weekly price-behaviour and dip-entry work, keyed to ex-dates.

> [!success] Built 2026-12-07 on branch `worktree-ex-dividend-behaviour` as the **Ex-date behaviour** tab. Checked by driving the live callback against prod: 1,876 ex-dates across 81 stocks (2020-01 → 2026-10), ~2 s on first load and ~0.2 s after.

> [!abstract] First read of the results (prod, 2026-12-07, hold to day 10)
> | | raw | market-adjusted |
> |---|---|---|
> | Median day-0 drop | 0.82× dividend | **0.99× dividend** |
> | Recovered to the day −1 close within 10 days | 77% | 72% |
> | Buy 1 / 3 / 5 days before: hit rate | 51% / 53% / 53% | 46% / 47% / 47% |
> | Buy 1 / 3 / 5 days before: median return (incl. dividend) | +0.22% / +0.44% / +0.56% | −0.44% / −0.38% / −0.40% |
>
> Once the market is taken out, prices drop by almost exactly the dividend and buying just before the ex-date has **no edge**: the raw "gain" is the market's drift over the period. Per-stock figures rest on ~27 events each, so they're noisy.

# Summary
An event study of how prices behave around ex-dates: how much of the dividend the price drops on the ex-date, how many days it takes to recover, and whether buying shortly before the ex-date (long-only) has paid off historically.

# Development Plan
- [x] Pure `ex_date_event_study(daily_closes, dividends, before=5, after=10)` in `dividend_analysis.py`. For each regular ex-date with full price coverage, take the path of closes from t−5 to t+10 trading days, normalised to the t−1 close.
- [x] Per-event stats:
  - **drop ratio** = (close t0 − close t−1) ÷ dividend (1.0 means the price fell by exactly the dividend);
  - **days to recover** to the t−1 close (capped, with a "not recovered" count);
  - **buy-before / hold returns**: buy at the close k days before the ex-date (k = 1, 3, 5), sell h days after, with and without the dividend.
- [x] **Market adjustment** (toggle): subtract the equal-weight watchlist return over the same days, so a market-wide move doesn't read as an ex-date effect.
- [x] Panel: average path (mean and median, IQR band) for the selected stock and for the whole watchlist; a per-stock table of median drop ratio, median recovery days, and hit rate of the buy-before rule.
- [x] Unit tests on synthetic closes: an exact dividend drop → ratio 1.0; recovery counting; events too close to the start or end of the data are skipped; the market adjustment cancels out a uniform move.
- [x] Sample-size caveat on screen: quarterly payers have about 27 events since 2020 per stock.

# Notes from the build (2026-12-07)
- Implemented as `ex_date_events` (one stock), `watchlist_events`, `market_index` (equal-weight mean daily return of the watchlist, compounded), `event_path_summary` and `event_stock_summary` in `dividend_analysis.py`, rather than one `ex_date_event_study` function.
- Day 0 is the first close on or after the ex-date. An ex-date more than 4 days before the next close is treated as a data gap and skipped, as are events without 5 days before and 10 after.
- `recovery_days` = first day from day 0 with a close ≥ the day −1 close (0 = never fell). The median is over the events that recovered; the share that recovered is shown alongside.
- Buy-before returns sell at the day-10 close. With market adjustment, the market's return over the same span is subtracted from the price part; the dividend is added unadjusted.
- The overlay uses the Stock tab's ticker. A ticker outside the watchlist is loaded separately and adjusted against the watchlist's index.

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
