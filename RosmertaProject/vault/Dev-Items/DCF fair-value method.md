---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Backlog
Priority: 🟢
Bucket: analysis
Cycle: 
DependsOn: Fair-value price model
StartDate: 
EndDate: 
tags: 
---
> [!info] 2026-12-18: split out of the [[Price Models and Market Comparison]] epic when bg closed it. The DCF was deferred on 2026-12-11 (design D5c in `project/design/price-models.md`).

# Summary
The fair-value band in `price_models/fair_value.py` uses only multiples: the peer median and the stock's own 5-year median for P/E, P/S and P/FCF. A two-stage free-cash-flow DCF would add a cash-flow-based estimate. It was deferred because its discount-rate and growth assumptions need their own review. The fair-value backtest found no timing edge in the multiples band (IC ≈ 0), so the DCF should be judged the same way before it goes into the band or the score.

# Development Plan
- [ ] Decide the assumptions with bg: discount rate (fixed, or CAPM from the `relative_metrics` beta), explicit-stage growth (from TTM FCF growth, capped), terminal growth, and how many years.
- [ ] A pure `dcf_value` over point-in-time TTM FCF (`ttm_table` / `asof_panel`, with the D7 filing lag) and `clean_shares`, unit-tested in `tests/`.
- [ ] Add it as a 7th method in `fair_value_panels` / `fair_value_snapshot`, kept apart from the multiples so either can be switched off.
- [ ] Re-run `fair_value_backtest` with and without the DCF, and record the result in the design doc.

# Dependencies
##### Depends on
- [[Fair-value price model]] (done).
##### Requires
- TTM FCF from `market_comparison.ttm_table`. Prod cash flow is thin for Q2–Q4 because 10-Qs report it year-to-date, so the annual fallback matters here.

# Links
##### Relevant Docs
- `project/design/price-models.md` (D5), `price_models/fair_value.py`, `price_models/market_comparison.py`.
##### Prerequisite for
- [[Basic Valuation Model]] could use it as another value factor.
