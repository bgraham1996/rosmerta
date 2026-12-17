---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Done
Priority: 🟡
Bucket: data-quality
Cycle: "5"
DependsOn:
StartDate: 2026-12-17
EndDate: 2026-12-17
tags:
---
> [!success] **2026-12-17: Done** (branch `worktree-price-gap-repair`). `price_retrival/gaps.py` + `rosmerta check gaps [--repair [--apply]]`; 12 tests.
> - **Sessions from the data, not a calendar:** a NY day is a session when ≥ 50% of the usual number of stored equities have bars; expected bars = that day's most common count (holidays and 4-bar half-days come out right; no new dependency). Blind spot: a day missing for every stock.
> - **Prod, 2026-12-17** (core + holdings + benchmarks, 99 stocks, 1748 sessions since 2020-01-02): 7 gap windows in 5 stocks. TMO had 56 missing sessions (2026-07-20 → 2026-10-06; 392 bars). Smaller ones: BIIB 2020-11-06 and 2023-06-09, GSK 2022-07-22, TTE 2025-12-08, and CEG partial days in late Jan 2022 (just after its spin-off).
> - **TMO was refilled** on 2026-12-17 by an `--apply` run (392 bars, recheck: filled). That run wasn't meant to fetch: it was meant to show the Gateway-down refusal, but the Gateway was up. The other 6 windows (33 bars) are still open; `rosmerta check gaps --repair --apply` would refetch them.
> - Pacing: a fixed 2 s between windows plus the fetcher's per-chunk sleep; the real governor stays in [[IB historical-data pacing governor]]. The optional `refresh status` gap count isn't built.

> [!info] 2026-12-15: split out of [[Data Refresh Workflows]] (its p3 `repair`, never built) during the board tidy, and scheduled into [[Cycle 5]] by bg.

# Summary
Nothing checks stored price series for holes. The scheduled refresh only extends each ticker forward from its last bar, so a gap inside the history (a failed chunk, an IB outage, a ticker added mid-way) stays there unnoticed and quietly skews returns, volatility and the price models. Find the gaps and refetch only those windows.

# Development Plan
- [x] Define a gap: missing trading days per ticker against the US equity session calendar (weekends and exchange holidays excluded), for `1 hour` bars first; maybe short sessions too.
- [x] Pure detector over stored bars → per-ticker gap windows, with FakeDB tests (holiday, half-day, newly listed ticker, real gap).
- [x] `rosmerta check gaps --list <watchlist>` (read-only report) and `--repair` to refetch just those windows through the existing IB path (upsert, so it's idempotent).
- [x] Respect IB pacing (see [[IB historical-data pacing governor]]); dry-run by default.
- [ ] Optional: a gap count in `refresh status`.

# Dependencies
##### Depends on
- Nothing hard. Reuses `price_retrival/bulk_fetch.py` and `ib_api`.
##### Requires
- A trading-day calendar (e.g. `pandas_market_calendars`, or a small holiday list).

# Links
##### Relevant Docs
- `price_retrival/bulk_fetch.py`, `price_retrival/ohlcv_store.py`, `workflows/refresh_data/`, `dev_test/check_pfe_gaps.py` (an earlier one-off).
##### Prerequisite for
- Trustworthy inputs for [[Basic Valuation Model]] and the price models.
