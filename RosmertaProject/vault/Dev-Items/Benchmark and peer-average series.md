---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: analysis
Cycle: "4"
DependsOn: 
StartDate: 2026-12-11
EndDate: 2026-12-15
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 1). Added 2026-12-11 mid-[[Cycle 4]].

> [!success] **Done 2026-12-15**: bg reviewed the price models in the dashboard and accepted them. Code: `price_models/market_comparison.py`. The four model modules moved into the `price_models/` package the same day.

> [!todo] **2026-12-11 progress** (branch `worktree-benchmark-peer-series`). Code done: `market_comparison.py` + `tests/test_market_comparison.py` (19 tests; suite 279 passing). Smoke-run read-only on prod `core`: 97 stocks, 2020-01-02 → 2026-11-12; peer groups resolve to industry for 81 stocks, sector for 6, universe for 10. Seed script `db/db_scripts/benchmarks_watchlist.sql` written, **not applied**.
> **Later on 2026-12-11:** the seed was applied to prod (SPY stock_id 453, XLV 454, `benchmarks` watchlist) and history fetched from IB: 12,176 hourly bars each, 2020-01-02 → 2026-12-10.
> **Left:** add `benchmarks` to the scheduled refresh when [[Scheduled data refresh]] lands; then bg reviews and marks Done.
> **Data issue found:** CTVA's stored close drops from $86.64 (2026-07-16) to $15.67 (2026-07-17), and all later bars sit near $15.6. It looks like an unadjusted corporate action (split or spin-off), so CTVA's history before that date needs re-fetching or adjusting. MRNA +178% on 2026-08-19 may be real; check it. `suspect_moves()` lists these; nothing is filtered silently.

# Summary
The "averages" every stock is compared against. Without them there is no "market vs asset". There are three kinds:
- **External index**: an ETF such as SPY (cap-weighted market), plus optionally a sector ETF such as XLV for the healthcare-heavy book. None is in the DB yet.
- **Universe average**: equal-weight (and median) daily return of the `core` watchlist, so stocks are compared with *this* book's universe, not only the S&P.
- **Peer averages**: the same, per `industry` and `sector` tag, with a minimum group size and a fallback (see design decision D2), because some sectors have only 1–4 members.

# Development Plan
- [x] Fetch hourly bars for SPY and XLV with the existing price path, stored as normal `stocks`/`price_bars` rows in a new `benchmarks` watchlist, **not** `core`. Done 2026-12-11: seed `db/db_scripts/benchmarks_watchlist.sql` applied, then `bulk price --list benchmarks -s 2020-01-01 -e 2026-12-12`.
- [x] Loader: `load_comparison_data` reuses the `dividend_analysis` loaders for members, daily closes (reduced from hourly in SQL) and fundamentals, plus a new tags query. Benchmark closes come from the `benchmarks` watchlist, and it is cached in-process for 15 minutes.
- [x] Pure functions: `average_returns` / `universe_returns` (`equal` | `median` | `cap`; cap weights use the previous day's market cap from `shares_panel` with filing lags), `index_from_returns`, `resolve_peer_groups` (industry → sector → universe, min group size 5, largest qualifying tag wins), `peer_returns` / `peer_return_panel`, `group_return_panel`, `benchmark_returns` / `benchmark_indices`, `stock_vs_benchmarks`, and `suspect_moves`.
- [x] The stock itself is excluded from its own peer and universe average (leave-one-out).
- [x] Add the `benchmarks` list to the scheduled price refresh once [[Scheduled data refresh]] exists (`update_core.main(stock_list='benchmarks')`).
- [x] Tests on synthetic panels cover equal vs median, leave-one-out, the group-size fallback, cap-weight maths with lagged weights, filing-lag share counts, and the loader cache.

# Dependencies
##### Depends on
- Nothing in code. Design decisions D1–D3 in `project/design/price-models.md`.
##### Requires
- IB Gateway to fetch the ETF bars (once). `stock_tags` sector/industry tags (present for 99 stocks).
# Links
##### Relevant Docs
- `dividend_analysis.py` (`load_watchlist_data`), `db/init.sql` (`stock_tags`, `v_active_tags`), `price_retrival/bulk_fetch.py`.
##### Prerequisite for
- [[Asset vs market relative metrics]], [[Valuation multiples history]] (peer groups), [[Market vs Asset view]].
