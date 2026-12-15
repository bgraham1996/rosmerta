---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: analysis
Cycle: "4"
DependsOn: Valuation multiples history
StartDate: 2026-12-11
EndDate: 2026-12-15
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 4). Added 2026-12-11 mid-[[Cycle 4]].

> [!success] **Done 2026-12-15**: bg reviewed the price models in the dashboard and accepted them. Code: `price_models/fair_value.py`. The four model modules moved into the `price_models/` package the same day.

> [!todo] **2026-12-11: code complete, awaiting bg's review** (branch `worktree-fair-value-model`, on top of `worktree-valuation-multiples`). New module `fair_value.py`; `tests/test_fair_value.py` (11 tests) plus 3 share-count tests; suite 319 passing. Prod snapshot as of 2026-11-12: 76 of 97 stocks have a band. Median upside −4%; 21 below their band, 27 inside, 28 above. Examples: PFE $29.26 vs mid $30.17 (inside); BMY $62.97 vs $114.84 (below); AAPL $357 vs $267 (above); KO valued on its own history only (no real peer group).
> **Backtest finding (the important bit):** across 76–81 month-ends 2020–2026, ranking by upside showed **no edge**. Rank IC −0.006 at 1 month, −0.018 at 3 months, −0.043 at 6 months; the t-stat of −2.1 is inflated by overlapping windows. The cheapest quintile did not beat the dearest. Use the band as valuation context next to the relative metrics, not as a buy-timing signal on its own.
> **Data fixes this item forced** (in `market_comparison.clean_shares`, so the multiples got better too): stored share counts mixed split bases (GOOGL's Q1-2022 row is pre-split; NVDA's 2021 rows predate its 10:1 split), which made pre-split P/Es read ~1.5 and implied prices 20–40× too high. Placeholder counts of 100 (GEHC, VTRS) gave market caps of a few thousand dollars and upsides in the millions.
> **Known weak spots:** AAL shows +1,268% (P/S and P/FCF vs the industrials sector; thin airline margins look cheap on sales). CTVA +596% comes from its unadjusted price drop. Loss-makers get no band (P/S alone isn't enough, by design).

# Summary
A **price model from the financials**: turn multiples and fundamentals into an implied fair price **band** (low / mid / high) per stock, and show the current price's upside or downside against it. It stays transparent: each method's implied price is shown, not just a blended number.

# Development Plan
- [x] **Peer-multiple method**: peer-median P/E, P/S and P/FCF × the stock's own TTM per-share figure → implied prices. Only used for real industry/sector peer groups, not the universe fallback.
- [x] **Own-history method** (mean reversion): the stock's trailing 5-year median multiple × current TTM figure (past values only).
- [-] ~~**Cash-flow method**: a simple two-stage FCF-per-share DCF.~~ **Deferred** (bg, 2026-12-11; D5). Leave room for a third method in the band, but don't build it this cycle.
- [x] Combine into a band: the interquartile range of the valid method outputs → low/high, median → mid. A band needs ≥ 2 methods from ≥ 2 different multiples; methods with negative or missing inputs are skipped and the used ones listed.
- [x] Output per stock (`fair_value_snapshot`): price, fair-value low/mid/high, upside to mid, band position, methods used, each method's implied price, and fundamentals age. Daily history via `fair_value_history` (point-in-time, per D7).
- [x] Backtest (`fair_value_backtest`): month-end upside quintiles, bar-count forward returns (same convention as `Asset.get_offset_growth`, computed on the daily panel) minus the cross-section mean, and Spearman IC. Result: no edge (see above).
- [x] Tests: each method on hand-built fundamentals, band quantiles and validity rules, no peer methods for universe fallback, history uses only the past, backtest mechanics on an injected panel with a known answer.
- [x] bg reviews and marks Done. *(2026-12-15)*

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
