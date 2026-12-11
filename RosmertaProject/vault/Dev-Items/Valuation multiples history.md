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
> [!info] Child of [[Price Models and Market Comparison]] (item 3). Added 2026-12-11 mid-[[Cycle 4]]. Takes over the "fundamental-to-price metric" bullet from [[Goals-Oriented Stats Layer]].

# Summary
Join price to financials to get **valuation multiples as time series**, then compare each stock's current multiple with (a) its peer-group median and (b) its own history. "Cheap vs peers" and "cheap vs itself" are different signals, and both feed the [[Fair-value price model]].

# Development Plan
- [ ] TTM fundamentals per stock from quarterly rows (sum the last four quarters for flows such as revenue, net income and FCF; use the latest value for stocks such as equity, debt and cash), with derived Q4 = FY − Q1..Q3 where only FY is filed.
- [ ] **Point-in-time**: a fundamental only becomes "known" after a filing lag past `period_end` (design decision D7), so historical multiples don't use numbers that weren't public yet.
- [ ] Daily multiples: **P/E** (diluted EPS), **P/S**, **P/FCF**, **P/B**, **EV/Sales** (EV = market cap + debt − cash), and **earnings / FCF yield** (the inverses, which handle negative earnings better).
- [ ] Per stock: current multiple, own 5-year median and percentile, peer median (leave-one-out) and premium/discount to it. Flag where inputs are missing or negative instead of producing nonsense ratios.
- [ ] Tests: TTM assembly incl. derived Q4, filing-lag alignment, negative-EPS handling, peer premium maths.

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
