---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: analysis
Cycle: "4"
DependsOn: Benchmark and peer-average series
StartDate: 2026-12-11
EndDate: 2026-12-15
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 2). Added 2026-12-11 mid-[[Cycle 4]].

> [!success] **Done 2026-12-15**: bg reviewed the price models in the dashboard and accepted them. Code: `price_models/market_comparison.py`. The four model modules moved into the `price_models/` package the same day.

> [!todo] **2026-12-11: code complete, awaiting bg's review** (branch `worktree-relative-metrics`, on top of `worktree-benchmark-peer-series`). `market_comparison.relative_metrics` + series helpers; `tests/test_relative_metrics.py` (13 tests; suite 292 passing). Smoke-run read-only on prod `core` (as of 2026-11-12) against `universe` and `peers`: 97 rows in 0.5 s each. Only stocks with under a year (2) or under three years (3) of history get NaNs. Median beta vs universe 0.90, KO beta 0.26 with down-capture 0.10, PFE −13 pts vs universe over 1y.
> **Run against SPY/XLV later on 2026-12-11** after their history was fetched. Against SPY: median beta 0.75, median 1y excess +3.4 pts; KO beta 0.10 with down-capture −0.20; NVDA beta 1.78. Against XLV: median beta 0.66.
> **Caution when reading results:** prod outliers dominate the top and bottom of the tables. MRNA's stored price goes ×10 in the year (+178% on 2026-08-19), and CTVA has the unadjusted drop on 2026-07-17. NVDA's −133 pts vs peers is real per the stored prices (NVDA −12%; peers MU ×3.3, AMD ×2.5).

# Summary
Measure each stock's price behaviour **relative to** a chosen benchmark (index ETF, universe, or peer group), so "it's up 12%" becomes "it's up 12% while its peers are up 20%". This is the core market-vs-asset comparison on the movement side.

# Development Plan
- [x] **Relative strength line**: `relative_strength(stock, bench, start, end)`, at 100 at the window start; the table reports its 1-year percentile (`rs_percentile_1y`, 1.0 = at its 1-year high).
- [x] **Excess return** over 1m / 3m / 6m / 1y / 3y windows (`window_return`, NaN when the history doesn't cover the window), plus `*_rank` percentile ranks across the watchlist. The rank helper (`percentile_rank`) was built here; [[Goals-Oriented Stats Layer]] can reuse it.
- [x] **Beta, alpha (annualised), correlation, R²** from weekly returns over 2 years (D4), NaN under 52 weeks; `rolling_beta` for charts.
- [x] **Volatility ratio**, **max drawdown vs benchmark drawdown**, and **up/down capture**.
- [x] `relative_metrics(data, benchmark, as_of)` → one row per stock (`RELATIVE_COLUMNS`); the benchmark is `universe` / `peers` (stock left out) or a stored ETF.
- [x] Tests on synthetic series with known answers: 2× benchmark → beta 2, capture 2, correlation 1; a constant daily edge → beta 1 and the expected alpha; short or stale histories → NaN.
- [x] Run against SPY/XLV once their prices are fetched (2026-12-11).
- [x] bg reviews and marks Done. *(2026-12-15)*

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
