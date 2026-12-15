---
FileType: 🚥 Dev Item
Type: Enhancement
Status: In Progress
Priority: 🟡
Bucket: data-quality
Cycle: "4"
DependsOn: 
StartDate: 2026-12-15
EndDate: 
tags: 
---
> [!info] Carried from [[Cycle 3]] into [[Cycle 4]] / [[V1003]] at the Cycle 3 close on 2026-12-08 (not finished in Cycle 3).

> [!info] Progress — 2026-11-11 (scheduled into [[Cycle 3]]). The **price** half is largely done in the workflows: `workflows/refresh_data/update_core.py` / `update_futures.py` read the last stored bar per ticker **per bar size** (`get_last_price_dates`) and fetch forward from it, upserting `ON CONFLICT`. Still open: the same for the CLI `fetch`/`bulk price` paths, skipping already-present fundamentals before the EDGAR request (today it re-fetches and relies on `ON CONFLICT`), reading `fetch_log` in the freshness path, and `set()`-deduping watchlist tickers.

> [!success] **Built 2026-12-15** (branch `worktree-incremental-fetch`; awaiting bg's review to mark Done)
> - `fetch price TICKER` and `bulk price --list L` no longer need `--start`/`--end`. Without `--start` each ticker continues from the day of its last stored bar at that bar size, and `--end` defaults to tomorrow. `bulk price --dry-run` shows each ticker's start. An explicit `--start` still backfills or repairs a fixed range.
> - The window helpers (`incremental_starts`, `get_last_bar_times`, `tomorrow`, `default_start_for`, `start_from_last_bar`) now live in `price_retrival/bulk_fetch.py`, and `update_core` imports them, so the CLI and the scheduled refresh share one rule.
> - `get_watchlist_tickers` de-duplicates by symbol and logs any duplicates it drops.
> - `fetch_log` was already written by the IB, EDGAR and dividend fetchers, and read by `bulk fundamentals` (freshness skip) and `refresh run` (staleness). Nothing to add.
> - **Fundamentals per-period skip: not done, on purpose.** EDGAR returns all of a company's periods in one `companyfacts` request, so skipping stored periods saves no request. It would also stop restated figures and newly mapped XBRL tags from reaching stored rows, which the `ON CONFLICT DO UPDATE` upsert handles now. The expensive part, re-requesting a ticker at all, is already skipped by the `--max-age` freshness check.
> - Tests: `tests/test_incremental_fetch.py` (9). Suite: 405 pass.

# Summary
Milestone **M2** — flagged in the project log as the *highest-leverage* work to do first. Today the fetchers re-request overlapping data every run. Before fetching, query the DB for what's already there and only pull forward of it: for prices, `start_date = max(timestamp) + 1h` per ticker; for fundamentals, skip any `(stock_id, period_end, period_type)` already present. The `fetch_log` table was designed for exactly this — make sure it's written *and* read. Also dedupe ticker lists with a `set()` (fixes the repeated PFE double-pull).

# Development Plan
- [x] Read latest `timestamp` per stock (per bar size) from `price_bars`; set the IB start accordingly in the CLI `fetch price` / `bulk price` paths (2026-12-15).
- [-] ~~Read existing `(stock_id, period_end, period_type)` from `fundamentals`; skip those in `edgar_api.py`.~~ Dropped: it saves no request and would block restatements (see above).
- [x] Actually write + read `fetch_log` (last-success per ticker/kind) and use it in the `bulk` freshness path. Already in place before this cycle.
- [x] Dedupe watchlist ticker lists in `get_watchlist_tickers` (by symbol, order kept).
- [x] Tests: "already have up to T → only requests from T's day" (`tests/test_incremental_fetch.py`).

# Dependencies
##### Depends on
- Nothing — pure enhancement to existing fetchers.
##### Requires
- `fetch_log` schema (exists in `db/init.sql`).
# Links
##### Relevant Docs
- `price_retrival/{ib_api,edgar_api,bulk_fetch}.py`, `db/init.sql` (`fetch_log`), Project Log M2.
##### Prerequisite for
- [[Data Refresh Workflows]] (daily/backfill/repair rely on incremental logic).
