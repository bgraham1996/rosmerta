---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Planned
Priority: 🟡
Bucket: data-quality
Cycle: "5"
DependsOn:
StartDate:
EndDate:
tags:
---
> [!info] 2026-12-15: split out of [[Data Refresh Workflows]] (its p3 `repair`, never built) during the board tidy, and scheduled into [[Cycle 5]] by bg.

# Summary
Nothing checks stored price series for holes. The scheduled refresh only extends each ticker forward from its last bar, so a gap inside the history (a failed chunk, an IB outage, a ticker added mid-way) stays there unnoticed and quietly skews returns, volatility and the price models. Find the gaps and refetch only those windows.

# Development Plan
- [ ] Define a gap: missing trading days per ticker against the US equity session calendar (weekends and exchange holidays excluded), for `1 hour` bars first; maybe short sessions too.
- [ ] Pure detector over stored bars → per-ticker gap windows, with FakeDB tests (holiday, half-day, newly listed ticker, real gap).
- [ ] `rosmerta check gaps --list <watchlist>` (read-only report) and `--repair` to refetch just those windows through the existing IB path (upsert, so it's idempotent).
- [ ] Respect IB pacing (see [[IB historical-data pacing governor]]); dry-run by default.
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
