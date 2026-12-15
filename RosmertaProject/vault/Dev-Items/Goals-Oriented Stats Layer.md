---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: analysis
Cycle: "4"
DependsOn: 
StartDate: 2026-12-11
EndDate: 2026-12-15
tags: 
---
> [!info] 2026-12-11: pulled into [[Cycle 4]] as the foundation (item 0) of the [[Price Models and Market Comparison]] epic, which supplies its percentile-rank plumbing and per-asset stats. Its "fundamental-to-price metric" bullet moved to [[Valuation multiples history]]. `data_models.py` is now the `data_models/` package.

> [!success] **Done 2026-12-15**: bg reviewed the price models in the dashboard and accepted them. Code: `price_models/price_stats.py`. The four model modules moved into the `price_models/` package the same day.

> [!todo] **2026-12-11: code complete, awaiting bg's review** (branch `worktree-stats-layer`, on top of `worktree-market-vs-asset-view`).
> - **Code:** new `price_stats.py`; `Asset.get_daily_closes` / `Asset.get_price_stats` and `Market.get_stats_table`; a **Stats** tab in the Market vs Asset view. Tests: `tests/test_price_stats.py` (13) plus a view test; suite 349 passing.
> - **Prod run, read-only, `core` as of 2026-11-12:** 5.5 s for 97 stocks. Only the 2 short-history stocks lack 52-week figures. The `Asset` path from hourly bars matches the panel path exactly (PFE).
> - **Breadth:** 40% within 5% of their 52-week high, 4% near the low; 66% above their 200-day average; 76% up YTD, median +16.9%; median 3-month volatility 31%; median weekly move 3.4%; median 22% below the stock's peak since 2020.
> - **Read with care:** MRNA's 3-month volatility of 230% comes from its +178% day.

# Summary
The 2026-04-24 log asked for **goals, not just features** — concrete numbers to look at per stock and across the book: 52-week high / low / average, average weekly and monthly movement, YTD price range, dividend stats, and a fundamental-to-price metric. Build this as a stats layer on `data_models.Asset` / `Market` and surface it in the Dash dashboard. This is the analytical payoff of having the data, and the home for the started `workflows/macro_stats/` work (e.g. `running_20d_returns.py`).

# Development Plan
- [x] Per-asset stats on `Asset` (`get_price_stats`, maths in `price_stats.stock_stats`): 52-week high/low/average and range position, YTD return/high/low, average weekly/monthly move and up-week share, realised vol over 1m/3m/1y with its 5-year percentile, drawdowns, and whether the price is above its 200-day average.
- [x] Dividend stats: yield, growth, payout cadence. Joined from `dividend_analysis.compute_metrics` (`with_dividend_stats`) rather than recomputed.
- [-] ~~A fundamental-to-price metric (e.g. P/E, P/S) joining latest fundamentals to latest price.~~ Moved to [[Valuation multiples history]].
- [x] Cross-sectional versions on `Market` (`get_stats_table`): percentile ranks plus a breadth summary (near highs/lows, above the 200-day average, up YTD, medians).
- [x] Formalise `workflows/macro_stats/`: the running 20-day returns idea is now the `move_20d_*` distribution (median, p10/p90, share positive over 5 years, daily resolution). The workflow scripts themselves are left as they are.
- [x] Dashboard: the **Stats** tab in the Market vs Asset view, with a breadth strip, a grid, and row click opening the stock. FakeDB tests cover the `Asset`/`Market` wrappers; pure tests cover the maths.
- [x] bg reviews and marks Done. *(2026-12-15)*

# Dependencies
##### Depends on
- Cleaner inputs help: [[Incremental Fetch and Dedup]], [[Dedupe Stocks and Watchlist Rebuild]].
##### Requires
- `price_hourly`, `dividends`, `v_latest_fundamentals`.
# Links
##### Relevant Docs
- `data_models.py` (`Asset`/`Market`), `utils/bars.py`, `workflows/macro_stats/running_20d_returns.py`, `dashboards/views/`, Project Log 2026-04-24.
##### Prerequisite for
- [[Basic Valuation Model]] (shares the stats/rank plumbing).
