---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🔴
Bucket: analysis
Cycle: "4"
DependsOn: Benchmark and peer-average series
StartDate: 
EndDate: 
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 2). Added 2026-12-11 mid-[[Cycle 4]].

# Summary
Measure each stock's price behaviour **relative to** a chosen benchmark (index ETF, universe, or peer group), so "it's up 12%" becomes "it's up 12% while its peers are up 20%". This is the core market-vs-asset comparison on the movement side.

# Development Plan
- [ ] **Relative strength line**: price ÷ benchmark, rebased to 100 at the window start, with its slope / percentile over the window.
- [ ] **Excess return** over 1m / 3m / 6m / 1y / 3y windows, and its percentile rank across the universe (uses the [[Goals-Oriented Stats Layer]] rank plumbing).
- [ ] **Beta, alpha (annualised), correlation, R²** from weekly returns over a rolling 2-year window (window per D4).
- [ ] **Volatility ratio**, **max drawdown vs benchmark drawdown**, and **up/down capture** (how much of the benchmark's up and down weeks the stock takes).
- [ ] One `relative_metrics(prices, benchmark, as_of)` → one row per stock (like `dividend_analysis.METRIC_COLUMNS`), plus series functions for the charts.
- [ ] Tests on synthetic series with known answers (a stock = 2× benchmark has beta 2 and zero alpha, and so on).

# Dependencies
##### Depends on
- [[Benchmark and peer-average series]].
- [[Goals-Oriented Stats Layer]] for the percentile-rank helper (or build the helper here and let that item reuse it).
##### Requires
- Daily closes (resampled from hourly via `utils/bars.py` or reduced in SQL).
# Links
##### Relevant Docs
- `project/design/price-models.md` (D4), `data_models/__init__.py` (`Market.get_panel`).
##### Prerequisite for
- [[Market vs Asset view]], [[Basic Valuation Model]] (relative momentum as a factor).
