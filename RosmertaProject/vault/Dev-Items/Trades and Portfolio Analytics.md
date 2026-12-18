---
FileType: 🚥 Dev Item
Type: Feature
Status: Blocked
Priority: 🔴
Bucket: portfolio
Cycle: "4"
DependsOn: Flex Trade Timezone Fix, Refresh stale equity prices and trades, Dividends source and fetcher fixes
StartDate: 2026-12-14
EndDate: 
tags: 
---
> [!warning] **2026-12-18: Blocked** (bg's call). Phases 1, 2 and 4 are built and merged. Phase 3 (D3 full history, D4 commissions, D6 cash dividends received) can't start until **bg changes Flex query 1571459 in the IB portal**: widen the period, add `ibCommission`, and add Cash Transactions. When that's done, move this back to In Progress.

> [!info] Carried from [[Cycle 3]] into [[Cycle 4]] / [[V1003]] at the Cycle 3 close on 2026-12-08 (not finished in Cycle 3).

> [!info] 2026-11-18: design revised against prod data → `project/design/portfolio-analytics.md` (ready for review). Trades are current (39, to 2026-11-04, UTC). **Found:** 4 sells (KO, PFE, ADSK, DOMO) have no buy in the data because the Flex query only covers 2026, so opening positions are missing (design Decision 3). OKLO is held but has no price bars. The Flex query has no commission field.

> [!info] 2026-11-18: **now depends on dividends** (user decision): dividends are a real part of gains on this book (KO, PFE, ABT, BMY, GILD, MDT), so P&L ships with dividend income and total return. Design Decision 6: entitled income from IB-derived per-share history first, Flex Cash Transactions (cash received + withholding) later.

> [!info] Carried forward — headline [[V1001]] scope that didn't ship; scheduled into [[Cycle 3]] / [[V1002]]. Design: `project/design/portfolio-analytics.md`.


> [!todo] **2026-12-14: phases 1–2 built** (branch `worktree-portfolio-analytics`), using the design's recommended defaults: FIFO (D1), derive in memory (D2), unmatched sells reported (D3, runtime net), gross (D4), latest `1 hour` close (D5), entitled dividends (D6).
> - **Code:** `data_models/portfolio.py` (`fifo_match`, `attach_dividends`, `holdings`, `realized_summary`, `performance_stats`, `reconcile`, class `Portfolio`) and `rosmerta portfolio --db [--reconcile] [--as-of]`. Tests: `tests/test_portfolio.py` (12, covering every case the design lists); suite 380 passing.
> - **Prod (read-only, 2026-12-14):** 39 trades → realised **+697.41 gross** over 20 slices (19W/1L, median hold 49 days, best PFE +20.2%), entitled dividends 55.29, open BNTX 10 (−135.80) / SMR 2 (−11.54) / OKLO 32 (no price). This reproduces the 2026-11-18 probe exactly.
> - **Reconcile vs live IB:** BNTX and OKLO match. **IB holds 15 more SMR, plus ABT 4 and ADSK 14 that the trades don't explain.** Together with the 4 orphan sells (KO 7, PFE 5, ADSK 4, DOMO 20), this is the pre-2026 history D3 is about.
> - **Needs bg (IB portal, Flex query 1571459):**
>   1. Widen the period (D3A).
>   2. Add `ibCommission` (D4).
>   3. Add Cash Transactions (D6).
>
>   Then re-run `fetch trades` once (idempotent on `ib_trade_id`) and `portfolio --db --reconcile`.
> - **2026-12-14, `holdings` watchlist created** (bg's OK; D5): ABT, ADSK, BNTX, OKLO and SMR (live IB positions), via `db/db_scripts/holdings_watchlist.sql`. It's added to the refresh defaults, so the 22:35 job keeps it current. OKLO backfilled: 4,578 hourly bars from its May 2024 listing. `portfolio --db` now prices it: 32 @ 18.14 vs 42.80 cost, **−789.00 (−57.6%)**; total unrealised −936.34.
> - **Bug found and fixed on the way:** the IB price fetcher looked stocks up by symbol + exchange (the same bug fixed in the trades and dividends fetchers on 2026-11-12). OKLO's row, created by the trades import as NYSE, was missed and the insert hit `uq_stocks_symbol`. That error was swallowed, so 8,864 fetched bars were dropped and reported "empty". The fetcher now looks up by symbol alone, and a failed save raises after a rollback, so the refresh reports it as an error. Regression tests are in `tests/test_stock_lookup.py`.
> - **2026-12-14, Dash view built** (branch `worktree-portfolio-view`): `dashboards/views/portfolio.py` + `dashboards/figures/portfolio.py`, with an as-of date and three tabs:
>   - **Holdings:** headline strip, holdings grid, warnings, entitled dividend payments.
>   - **Closed trades:** stats strip, realised by month of exit, holding period vs return, closed-slice grid.
>   - **Trade chart:** price with buy/sell markers and average cost.
>   - Tests: `tests/test_portfolio_view.py` (5); suite 387 passing.
> - **Verified against prod by driving the callbacks over HTTP** (the Chrome extension isn't connected, so nobody has looked at it in a browser yet):
>   - The current book loads in 2 s and matches the CLI: unrealised −936.34, realised +697.41, 20 closed slices, 14 dividend payments.
>   - As of 2026-07-01: 9 trades, 3 holdings, nothing closed.
>   - Charts for OKLO, PFE and KO render (KO: sell marker only).
> - **Bug fixed on the way:** `realized_summary` failed when nothing had closed yet (any as-of before the first sell). It now returns an empty summary; a test was added.
> - **Left:** bg's browser check (`uv run main.py dashboard` → Portfolio); the Flex portal changes (D3/D4/D6). Keep `holdings` in step when the book changes (`portfolio --db --reconcile` lists live positions).

# Feature Summary
Now that executed trades land in `transaction` + `trade` (via `fetch trades`), build the **portfolio analytics layer**: realized/unrealized P&L, open positions, cost basis, holding periods, and per-trade outcomes. This is the payoff of the IB Flex work — turning raw executions into the position/performance picture the `position` table was designed for. Trader is **long-only** (buy then sell, never short), so position matching can assume that.

# Development Plan
- [x] **Design first** → `project/design/portfolio-analytics.md`: FIFO, derive-in-memory, opening positions, gross-then-net fees, price source. Decisions 3 and 4 need portal changes from you.
- [ ] (Optional, phase 4; D2 says derive in memory) Populate the `position` table from `trade` rows (open/close matching; `asset_status` holding/closed).
- [x] A read-only `Portfolio`/`Positions` analysis class mirroring `data_models.Asset`/`Market` (reads DB, computes, lazy-caches).
- [x] Metrics: realized P&L per closed position, current holdings + unrealized P&L (latest `1 hour` close from `price_bars`), holding-period distribution, win rate, avg gain/loss.
- [x] Dividend income per lot (shares open the day before each ex-date × amount) and total return (design Decision 6).
- [x] Expand the `portfolio` CLI command: `portfolio --db [--reconcile]` (2026-12-14).
- [x] Surface via a Dash view: `dashboards/views/portfolio.py` (2026-12-14; awaiting bg's browser check).
- [x] Tests: `tests/test_portfolio.py` (pure + stub connection).

# Dependencies
##### Depends on
- IB Flex trades ingest ✅ (39 trades in prod, UTC).
- Design ✅ (`project/design/portfolio-analytics.md`); confirm its decisions 1–6.
- [[Dividends source and fetcher fixes]]: per-share dividend history loaded for `core` (+ held symbols).
##### Requires
- Latest-price lookup from `price_bars` (`ohlcv_store.read_bars`) for unrealized P&L.
# Links
##### Relevant Docs
- `project/design/portfolio-analytics.md`, `db/add_positions.sql`, `price_retrival/trades_api.py`.
##### Prerequisite for
- Any "how am I doing" performance dashboard / reporting.
