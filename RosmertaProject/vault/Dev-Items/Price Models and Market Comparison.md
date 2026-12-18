---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: analysis
Cycle: 
DependsOn: 
StartDate: 2026-12-11
EndDate: 2026-12-18
tags: 
  - epic
---
> [!success] **2026-12-18: Done** (closed by bg). All 8 children are Done: the 7 from [[Cycle 4]], plus the composite score ([[Basic Valuation Model]]), which was pulled forward from [[Cycle 5]] and finished 2026-12-17. The deferred DCF is now its own Backlog item, [[DCF fair-value method]].

> [!info] Epic, added 2026-12-11 by bg mid-[[Cycle 4]]. bg chose to **add it without swapping out** a planned item, overriding the Cycle 3 retro rule (recorded in the planning log). Its child items are scheduled in [[Cycle 4]]; this note tracks the whole piece of work. Design and open decisions: `project/design/price-models.md`.

> [!success] **2026-12-15:** all 7 [[Cycle 4]] children are Done (bg reviewed and accepted them). The code lives in the `price_models/` package plus the Market vs Asset view. Still open: the composite score ([[Basic Valuation Model]]) in [[Cycle 5]], and the deferred DCF.

# Summary
Answer **"is this stock worth buying, compared with the market?"** with numbers rather than feel. The work has two halves:

1. **Market vs asset**: build the averages a stock should be measured against (an index ETF, the equal-weight `core` universe, sector and industry peer groups). Then measure each stock against them: relative strength, excess return, beta/alpha, and valuation multiples against the peer median.
2. **Price models**: estimate where the price *should* be from the financials (a fair-value band from peer and historical multiples), and where it is *likely* to go based on how it has moved (an expected-range cone from historical returns).

Everything is read-only analysis on the data already in the DB (the only new data is a benchmark ETF's bars). It's framed for a long-only book: the output is buy candidates and entry context, never shorts.

| # | Piece | Item |
|---|---|---|
| 0 | Per-asset stats + percentile-rank plumbing (existing backlog item, now the foundation) | [[Goals-Oriented Stats Layer]] |
| 1 | The averages: index ETF, equal-weight universe, sector/industry peer series | [[Benchmark and peer-average series]] |
| 2 | Asset vs benchmark: relative strength, excess return, beta, alpha, capture | [[Asset vs market relative metrics]] |
| 3 | Valuation multiples over time (P/E, P/S, P/FCF, P/B, EV/Sales), vs peers and own history | [[Valuation multiples history]] |
| 4 | Fair-value price band from financials | [[Fair-value price model]] |
| 5 | Expected price range from historical movements | [[Price movement range model]] |
| 6 | Dash view: Market vs Asset (pick a stock and a benchmark) | [[Market vs Asset view]] |
| 7 | Composite score (existing backlog item, the capstone; **[[Cycle 5]]**) | [[Basic Valuation Model]] |

# Development Plan
- [x] Confirm the design decisions in `project/design/price-models.md`: bg confirmed SPY + XLV and deferring the DCF on 2026-12-11; the rest are proposed defaults.
- [x] Build in order: 1 → 0 → 2 → 3 → 4 → 5 → 6 in [[Cycle 4]]; 7 follows in [[Cycle 5]]. Items 2 and 3 can run in parallel once 1 exists.
- [x] One analysis module (`market_comparison.py`, following the `dividend_analysis.py` pattern): watchlist-wide SQL loaders with an in-process cache, then pure functions on DataFrames that are unit-tested in `tests/`. *Now `price_models/market_comparison.py`, alongside `fair_value.py`, `price_ranges.py`, `price_stats.py` and `valuation_score.py`.*
- Follow-up, outside this epic: [[DCF fair-value method]] (Backlog).

# Dependencies
##### Depends on
- Fresh prices help but aren't required: prod bars stop at 2026-11-16 until [[Scheduled data refresh]] lands. The models work on whatever is in the DB.
##### Requires
- Prod data (checked 2026-12-11): 97 `core` stocks; `sector` tags on 99 stocks across 11 sectors (healthcare 39, technology 13, some sectors with only 1–4 members); `industry` tags on 99 stocks across 42 industries; fundamentals for 85 stocks, latest period 2026-10-03. **No index ETF is stored yet.**
# Links
##### Relevant Docs
- `project/design/price-models.md`, `data_models/__init__.py` (`Asset`, `Market`), `dividend_analysis.py` (pattern to copy), `utils/bars.py`.
##### Prerequisite for
- [[XGBoost Model]] (the models here become features and the baseline to beat), [[Basic clustering analysis]].
