---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟡
Bucket: analysis
Cycle: "4"
DependsOn: Benchmark and peer-average series
StartDate: 
EndDate: 
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 5). Added 2026-12-11 mid-[[Cycle 4]].

# Summary
A **price model from stock movements**: given how a stock has actually moved, what price range is likely over the next 1 / 3 / 6 months, and where does today's price sit within its own normal behaviour? This complements the [[Fair-value price model]]: one says where the price "should" be, this says how far it plausibly moves. It is statistical, not ML ([[XGBoost Model]] stays in the backlog).

# Development Plan
- [ ] **Expected-range cone**: bootstrap the stock's historical weekly returns (decision D6: block bootstrap over ~3 years, so volatility clusters are kept) → 10/25/50/75/90th percentile price paths for 1/3/6 months.
- [ ] **Stretch from trend**: distance from the 50- and 200-day moving averages in units of the stock's own volatility (z-score), and the percentile of that stretch in its own history. This flags "unusually far below trend" as dip-entry context, which ties in with the weekly report's red-Wednesday dip rule.
- [ ] **Market-conditioned version**: the same cone built from the stock's *residual* returns after beta × benchmark (from [[Asset vs market relative metrics]]), so you can see how much of the range is just the market.
- [ ] Calibration check: what share of historical 3-month outcomes landed inside the 10–90 band? It should be about 80%. Report it per stock.
- [ ] Tests: cone percentiles on a seeded synthetic series; z-score maths; calibration counting.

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
