---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: portfolio
Cycle: "4"
DependsOn: Flex Trade Timezone Fix, Refresh stale equity prices and trades, Dividends source and fetcher fixes
StartDate: 2026-12-14
EndDate: 2026-12-18
tags:
---
> [!success] **2026-12-18: Done** (bg). All four phases are built and loaded into prod. Every held symbol reconciles with live IB, and no sell is left unmatched. The design and build record is `project/design/portfolio-analytics.md`.
> - **Privacy:** the repo is public, so this note and the design doc give no personal portfolio figures (P&L, dividends, fees, cost basis, position sizes, trade prices). Those were removed on 2026-12-18. See them locally with `rosmerta portfolio --db [--reconcile]`. The git history from before that date still contains some.
> - **Optional follow-up, not filed:** replace the approximate opening lot with exact per-acquisition lots from the other broker's records.

> [!success] **2026-12-18: transferred-in shares resolved; every holding reconciles.** Some shares were transferred in from another broker, so there's no buy row for them. bg chose an approximate lot.
> - **Built:** a new `opening_lot` table (migration + create bundle), read by `Portfolio.get_opening_lots` as synthetic BUYs with no fee (merge `45cf66f`; suite 470).
> - **Prod:** one opening lot. Its cost is backed out of IB's average cost after removing later IB buys. The figures are in the DB only.
> - **Results:**
>   - `portfolio --db --reconcile`: every held symbol matches IB.
>   - No unmatched sells.

> [!success] **2026-12-18: phase 3 built and loaded into prod; unblocked.** bg renewed the Flex token and added `ibCommission` plus Cash Transactions to query 1571459. Merge `81da847`; see *As built: phase 3* and *Findings* in the design doc.
> - **Code:**
>   - `trade.commission` (positive cost) and a new `cash_transaction` table: migration plus create bundle, applied to prod after a backup.
>   - Commissions are filled in on stored trades. Cash Transactions are ingested.
>   - `fetch trades --file` loads saved portal reports.
>   - FIFO fees and `realized_net` per slice; `dividends_received` vs entitled.
>   - Shown in `portfolio --db` and the Dash view. 12 new tests; suite 468.
> - **Prod:** 49 trades from 2025-06, every one with a commission. **Dividends received equal entitled to the cent** for every payer, which validates the D6 model. Unmatched sells dropped from 4 to 2, which were the transferred-in shares above.

> [!info] **2026-12-18: the Flex token had expired**, which is why the 2026-12-17 22:35 refresh failed (IB 1012). bg renewed it the same day. The fetcher used to retry a dead token 7 times over ~10 min; it now fails on the first response with the fix in the message, and `refresh run` logs the reason (`tests/test_flex_send_errors.py`).

> [!info] Carried from [[Cycle 3]] into [[Cycle 4]] / [[V1003]] at the Cycle 3 close on 2026-12-08, and phase 3 into [[Cycle 5]] (done before it started).

> [!info] 2026-11-18: design revised against prod data → `project/design/portfolio-analytics.md`. **Found:** 4 sells have no buy in the data because the Flex query only covered 2026, so opening positions were missing (design Decision 3). One held symbol had no price bars. The Flex query had no commission field.

> [!info] 2026-11-18: **now depends on dividends** (user decision): dividends are a real part of gains on this book, so P&L ships with dividend income and total return. Design Decision 6: entitled income from IB-derived per-share history first, Flex Cash Transactions (cash received + withholding) later.

> [!info] 2026-12-14: **phases 1, 2 and 4 built**, using the design's recommended defaults: FIFO (D1), derive in memory (D2), unmatched sells reported (D3, runtime net), gross (D4), latest `1 hour` close (D5), entitled dividends (D6).
> - **Code:** `data_models/portfolio.py` (`fifo_match`, `attach_dividends`, `holdings`, `realized_summary`, `performance_stats`, `reconcile`, class `Portfolio`) and `rosmerta portfolio --db [--reconcile] [--as-of]`. Tests: `tests/test_portfolio.py`.
> - **`holdings` watchlist** (bg's OK; D5), via `db/db_scripts/seeds/holdings_watchlist.sql`, added to the refresh defaults so held names outside `core` get prices.
> - **Bug fixed on the way:** the IB price fetcher looked stocks up by symbol + exchange (the same bug fixed in the trades and dividends fetchers on 2026-11-12). A row created by the trades import was missed, the insert hit `uq_stocks_symbol`, and the swallowed error dropped the fetched bars as "empty". The fetcher now looks up by symbol alone, and a failed save raises after a rollback. Regression tests: `tests/test_stock_lookup.py`.
> - **Dash view:** `dashboards/views/portfolio.py` + `dashboards/figures/portfolio.py`, with an as-of date and three tabs (Holdings, Closed trades, Trade chart). Tests: `tests/test_portfolio_view.py`. Checked by driving the callbacks over HTTP; bg's browser check is still to do.
> - **Bug fixed on the way:** `realized_summary` failed when nothing had closed yet. It now returns an empty summary, with a test.

# Feature Summary
Now that executed trades land in `transaction` + `trade` (via `fetch trades`), build the **portfolio analytics layer**: realized/unrealized P&L, open positions, cost basis, holding periods, and per-trade outcomes. This is the payoff of the IB Flex work — turning raw executions into the position/performance picture the `position` table was designed for. Trader is **long-only** (buy then sell, never short), so position matching can assume that.

# Development Plan
- [x] **Design first** → `project/design/portfolio-analytics.md`: FIFO, derive-in-memory, opening positions, gross-then-net fees, price source. Decisions 3 and 4 need portal changes from you.
- Not built, by design: populating the `position` table (optional phase 4). D2 derives positions in memory on every run, and nothing has needed them stored.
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
