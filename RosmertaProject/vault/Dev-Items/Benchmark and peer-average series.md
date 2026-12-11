---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🔴
Bucket: analysis
Cycle: "4"
DependsOn: 
StartDate: 
EndDate: 
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 1). Added 2026-12-11 mid-[[Cycle 4]].

# Summary
The "averages" every stock is compared against. Without them there is no "market vs asset". There are three kinds:
- **External index**: an ETF such as SPY (cap-weighted market), plus optionally a sector ETF such as XLV for the healthcare-heavy book. None is in the DB yet.
- **Universe average**: equal-weight (and median) daily return of the `core` watchlist, so stocks are compared with *this* book's universe, not only the S&P.
- **Peer averages**: the same, per `industry` and `sector` tag, with a minimum group size and a fallback (see design decision D2), because some sectors have only 1–4 members.

# Development Plan
- [ ] Fetch daily (or hourly, matching the rest) bars for the benchmark ETF(s) with the existing `fetch price` path, stored as normal `stocks`/`price_bars` rows. Keep them in a new `benchmarks` watchlist, **not** `core`, so they never count towards the universe average.
- [ ] Loader: daily closes for a watchlist plus benchmarks, reduced from hourly bars in SQL (same approach as `dividend_analysis.load_watchlist_data`), plus active `sector`/`industry` tags from `v_active_tags`.
- [ ] Pure functions: `universe_index(returns, method='equal'|'median'|'cap')` → a rebased index series (cap-weight uses `shares_outstanding` × price); `peer_index(returns, tags, level, min_size)` → one series per group; `peer_group_of(symbol)` resolves the fallback chain.
- [ ] Exclude the stock itself from its own peer average (leave-one-out), so a large member doesn't flatter its own comparison.
- [ ] Add the benchmark ETF(s) to the scheduled price refresh once [[Scheduled data refresh]] exists.
- [ ] Tests on synthetic panels: equal-weight vs median, leave-one-out, fallback when a group is too small, cap-weight maths.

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
