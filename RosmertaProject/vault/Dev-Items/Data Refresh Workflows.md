---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: workflows
Cycle:
DependsOn: Incremental Fetch and Dedup
StartDate: 2026-09-20
EndDate: 2026-12-15
tags: 
---
> [!success] **Done 2026-12-15** (board tidy, bg's call). The p1 'daily download' is `rosmerta refresh run` (prices for `core`/`benchmarks`/`holdings`, one Flex trades attempt, weekly EDGAR fundamentals, staleness), run by launchd on weekdays, plus `bulk price --list L` without `--start`, which now continues each ticker from its last stored bar ([[Incremental Fetch and Dedup]], done 2026-12-15). The p2 backfill is `bulk price --list L -s <date>` (bars are upserted, so existing data is safe). The p3 `repair` (gap detection and refill) was never built and moves to [[Price gap repair]] in [[Cycle 5]].

# Summary
The Architecture Vision names three priority CLI workflows for keeping data current: **`daily download`** (p1 — recent bars for a ticker list), **`backfill`** (p2 — last ~2 years for a ticker list), and **`repair`** (p3 — find and fill gaps in existing series). Build these as first-class commands/workflows on top of the incremental-fetch logic, so refreshing the book is one command instead of manual per-ticker `fetch` calls. This is the concrete home for the started `workflows/refresh_data/` scaffolding.

# Development Plan
- [x] `daily download --list <watchlist>` — incremental price + (optionally) fundamentals for the whole list. *As `refresh run` and incremental `bulk price`.*
- [x] `backfill --list <watchlist> --years 2` — bounded historical pull respecting existing data. *As `bulk price --list L -s <date>`.*
- [-] `repair --list <watchlist>` — detect gaps (missing hours/days) and refetch only those windows. *Moved to [[Price gap repair]] (2026-12-15).*
- [x] Land them under `workflows/refresh_data/`; wire into the click CLI matching the lazy-import + Rich-output style. *`workflows/refresh_data/scheduled.py` + `update_core.py`; `refresh run|status`.*
- [x] Dry-run + summary table (per ticker: fetched / skipped / repaired / error). *`bulk price --dry-run` (shows each ticker's start) and the bulk results table.*

# Dependencies
##### Depends on
- [[Incremental Fetch and Dedup]] — these commands are thin drivers over that logic.
##### Requires
- Watchlist resolution (`bulk_fetch.get_watchlist_tickers`), IB Gateway + EDGAR.
# Links
##### Relevant Docs
- `workflows/refresh_data/` (started), `price_retrival/bulk_fetch.py`, `main.py` (CLI group), Architecture Vision → CLI priorities.
##### Prerequisite for
- Scheduled/automated refresh; reliable inputs for the stats + valuation layers.

> [!info] In progress (2026-09-20)
> `workflows/refresh_data/update_core.py` (refresh core-watchlist prices to date ≈ the p1 `daily download`) landed on `main` (commit `bedeb39`) with a test. **Remaining:** `backfill` (p2) and `repair`/gap-fill (p3), plus wiring all three into the click CLI. Still gated on [[Incremental Fetch and Dedup]].
