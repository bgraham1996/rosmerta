---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: analysis
Cycle: "4"
DependsOn: Benchmark and peer-average series
StartDate: 2026-12-11
EndDate: 2026-12-15
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 5). Added 2026-12-11 mid-[[Cycle 4]].

> [!success] **Done 2026-12-15**: bg reviewed the price models in the dashboard and accepted them. Code: `price_models/price_ranges.py`. The four model modules moved into the `price_models/` package the same day.

> [!todo] **2026-12-11: code complete, awaiting bg's review** (branch `worktree-price-ranges`, on top of `worktree-fair-value-model`). New module `price_ranges.py`; `tests/test_price_ranges.py` (10 tests; suite 329 passing). Prod snapshot vs SPY as of 2026-11-12 took 1.9 s for 97 stocks, with calibration; the 2 short-history stocks have no cone.
> - **Calibration is good:** on average 79.5% of past 3-month outcomes fell inside the 10–90 band (target 80%), with misses split 10.7% below and 9.7% above. The range is 61–93% per stock; the worst is GEV at 61%, mostly misses below, on a short trending history.
> - **Ranges are mostly stock-specific:** the median market share of the 3-month range vs SPY is 0.17 (NVDA 0.56; KO, PFE, BMY ≈ 0).
> - **Median 3-month 10–90 width is 41%** of price. KO is 21%; MRNA 120%; SMR 172%.
> - **Most stretched below the 50-day trend:** NVDA (z −2.7, lowest in its 5-year history), FMC, INTC, CAT.
>
> **Caveat:** the cone isn't demeaned, so its centre carries the past 3 years' drift (MRNA's median sits above its price). CTVA's cone includes its unadjusted −82% day.

# Summary
A **price model from stock movements**: given how a stock has actually moved, what price range is likely over the next 1 / 3 / 6 months, and where does today's price sit within its own normal behaviour? This complements the [[Fair-value price model]]: one says where the price "should" be, this says how far it plausibly moves. It is statistical, not ML ([[XGBoost Model]] stays in the backlog).

# Development Plan
- [x] **Expected-range cone**: seeded moving-block bootstrap (4-week blocks) of the last 156 weekly returns → 10/25/50/75/90th percentile prices for 1/3/6 months (`range_snapshot`), and dated paths for charts (`range_cone`).
- [x] **Stretch from trend**: log distance from the 50- and 200-day moving averages in units of σ_daily × √(n/3), with σ up to the previous close, plus its 5-year own-history percentile. This is dip-entry context, tying in with the weekly report's red-Wednesday dip rule.
- [x] **Market-conditioned version**: a cone from residual weekly returns (stock − β × SPY, β from `risk_metrics`), reported as `residual_3m_width` and `market_share_3m`.
- [x] Calibration check per stock: coverage plus below/above shares, using only data before each test date.
- [x] Tests: constant-return and seeded paths, ordering and widening of the cone, width vs normal theory, stretch sign and percentile, residual maths, ~80% calibration on a random walk, snapshot on a synthetic market-factor universe.
- [x] bg reviews and marks Done. *(2026-12-15)*

# Dependencies
##### Depends on
- [[Benchmark and peer-average series]] (for the market-conditioned version only; the plain cone has no dependency).
- [[Asset vs market relative metrics]] for beta.
##### Requires
- Daily or weekly closes; `numpy` only (no new dependency).
# Links
##### Relevant Docs
- `project/design/price-models.md` (D6), `utils/bars.py`, weekly-price-report skill (dip-entry backtest).
##### Prerequisite for
- [[Market vs Asset view]] (cone on the price chart), entry-timing work.
