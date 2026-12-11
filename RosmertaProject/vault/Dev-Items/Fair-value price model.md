---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟡
Bucket: analysis
Cycle: "4"
DependsOn: Valuation multiples history
StartDate: 
EndDate: 
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 4). Added 2026-12-11 mid-[[Cycle 4]].

# Summary
A **price model from the financials**: turn multiples and fundamentals into an implied fair price **band** (low / mid / high) per stock, and show the current price's upside or downside against it. It stays transparent: each method's implied price is shown, not just a blended number.

# Development Plan
- [ ] **Peer-multiple method**: peer-median P/E, P/S and P/FCF × the stock's own TTM per-share figure → implied prices.
- [ ] **Own-history method** (mean reversion): the stock's 5-year median multiple × current TTM figure.
- [ ] ~~**Cash-flow method**: a simple two-stage FCF-per-share DCF.~~ **Deferred** (bg, 2026-12-11; D5). Leave room for a third method in the band, but don't build it this cycle.
- [ ] Combine into a band: the interquartile range of the valid method outputs → low/high, median → mid. Skip methods with negative or missing inputs and say which ones were used.
- [ ] Output per stock: price, fair-value low/mid/high, upside to mid (%), methods used, coverage flag. Plus a history of the fair-value mid over time (point-in-time, per D7) to plot against price.
- [ ] Backtest sanity check (light): did a big discount to fair value precede better forward returns on this universe? Use `Asset.get_offset_growth` for forward returns (bar-count lookahead, per the existing decision).
- [ ] Tests: each method on hand-built fundamentals; band with dropped methods; no look-ahead in the history.

# Dependencies
##### Depends on
- [[Valuation multiples history]].
##### Requires
- Design decision D5 (confirmed: peer and own-history multiples only; DCF deferred).
# Links
##### Relevant Docs
- `project/design/price-models.md` (D5, D7), `data_models/__init__.py` (`get_offset_growth`).
##### Prerequisite for
- [[Market vs Asset view]] (fair-value band on the price chart), [[Basic Valuation Model]] (upside as a factor), [[XGBoost Model]] (baseline).
