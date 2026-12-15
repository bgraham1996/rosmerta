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
> [!info] Child of [[Price Models and Market Comparison]] (item 3). Added 2026-12-11 mid-[[Cycle 4]]. Takes over the "fundamental-to-price metric" bullet from [[Goals-Oriented Stats Layer]].

> [!success] **Done 2026-12-15**: bg reviewed the price models in the dashboard and accepted them. Code: `price_models/market_comparison.py`. The four model modules moved into the `price_models/` package the same day.

> [!todo] **2026-12-11: code complete, awaiting bg's review** (branch `worktree-valuation-multiples`, on top of `worktree-relative-metrics`). `ttm_table`, `known_from`, `asof_panel`, `multiples_panels`, `multiples_snapshot` and `multiple_history` in `market_comparison.py`; `tests/test_valuation_multiples.py` (13 tests; suite 305 passing). Smoke-run read-only on prod `core` as of 2026-11-12 (3.9 s). Coverage of 97: market cap 84, P/E 72, P/S 83, P/FCF 64, P/B 80, EV/Sales 64. Median P/E 27.2, P/S 3.9. Checked by hand: PFE P/E 41.6 (TTM NI $4.03B).
> **What the prod data forced:**
> - Quarterly cash flow is mostly empty for Q2–Q4 (10-Q cash flow is YTD and the EDGAR fetcher skips YTD), so TTM FCF is annual + quarters since − a year earlier for 71 stocks.
> - Quarter labels drift (KO's 2026 Q1–Q3 are stored as Q2–Q4), so quarters are matched by `period_end`, never by label.
> - Q3-2026 filings only count from ~2026-11-14 (45-day lag), after the last stored price, so most snapshots use Q2 figures (median age 135 days). This resolves once prices are refreshed.
>
> **Read with care:** CTVA shows as "cheapest" (P/E 6.5) only because of its unadjusted price drop. GAAP one-offs give P/Es of 387–407 (DD, CRL) and 116 (MRK), so peer medians, not means, are used. NVDA has no peer P/E median because only 2 of its 4 peers have one (TSM has no US filings; INTC is loss-making).

# Summary
Join price to financials to get **valuation multiples as time series**, then compare each stock's current multiple with (a) its peer-group median and (b) its own history. "Cheap vs peers" and "cheap vs itself" are different signals, and both feed the [[Fair-value price model]].

# Development Plan
- [x] TTM fundamentals per stock (`ttm_table`): last four consecutive quarters, else annual, else annual + quarters since − a year earlier; balances as at the period end. The derived Q4 rows the EDGAR fetcher already stores are used as quarters. FCF falls back to operating cash flow − capex.
- [x] **Point-in-time**: `known_from` (45 days; 75 for FY and FY-coincident Q4) plus `asof_panel` (newest period wins; figures older than 450 days dropped).
- [x] Daily multiples (`multiples_panels`): **P/E** (market cap / TTM net income, consistent with the share count rather than diluted EPS), **P/S**, **P/FCF**, **P/B**, **EV/Sales**, and **earnings / FCF yield**.
- [x] Per stock (`multiples_snapshot`): current value, own 5-year median and percentile, peer median (leave-one-out, ≥ 3 values) and premium/discount to both, plus TTM inputs, FCF basis and fundamentals age. Non-positive denominators give NaN, never a nonsense ratio. `multiple_history` is for charts.
- [x] Tests: TTM paths (quarters, annual, bridge, non-consecutive, missing prior year), label drift, filing-lag alignment, losses, missing debt, peer and history maths.
- [x] bg reviews and marks Done. *(2026-12-15)*

# Dependencies
##### Depends on
- [[Benchmark and peer-average series]] for peer-group resolution.
- Fundamentals quality: [[Fundamentals Gap Detection]] / [[Better financials coverage and processing]] would improve coverage, but this item reports coverage gaps rather than waiting for them.
##### Requires
- `fundamentals` (85 stocks; `shares_outstanding` populated), daily closes.
# Links
##### Relevant Docs
- `project/design/price-models.md` (D2, D7), `db/init.sql` (`fundamentals`, `v_latest_fundamentals`), `dividend_analysis.py` (payout ratio already uses diluted EPS).
##### Prerequisite for
- [[Fair-value price model]], [[Basic Valuation Model]], [[Market vs Asset view]].
