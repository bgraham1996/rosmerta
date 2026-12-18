# Design: Portfolio Analytics

_Status: **done 2026-12-18.** Phases 1, 2 and 4 (Dash view) built 2026-12-14 with the
recommended defaults; phase 3 (fees, cash dividends, history from saved reports) and opening
lots (D3B) built and loaded into prod 2026-12-18 · first draft 2026-08-01 · revised 2026-11-18 ·
owner: bg_

> **Privacy (2026-12-18):** this repo is public, so this doc gives no personal portfolio
> figures (P&L, dividends received, fees, cost basis, position sizes, trade prices). Run
> `rosmerta portfolio --db [--reconcile]` locally to see them.


**Built (2026-12-14).** `data_models/portfolio.py` (FIFO engine, entitled dividends, holdings,
stats, reconcile), `rosmerta portfolio --db [--reconcile] [--as-of]`, the `holdings` watchlist
(in the scheduled refresh), and the `portfolio` Dash view. On prod it reproduced the November
probe. `--reconcile` showed the gaps Decision 3 predicted: shares held from before the Flex
history, and 4 sells with no earlier buy. Decisions 3, 4 and 6 then waited on bg's Flex portal
changes (done 2026-12-18).
`build positions` materialisation was not built (Decision 2).

Turns executed trades (`fetch trades` → `transaction`/`trade`) into a **position and performance
picture**: what's held, what each closed trade earned, and how the book is doing. Companion dev
item: `[[Trades and Portfolio Analytics]]` (Cycle 3, target V1.0.0.2).

**What changed since the August draft.** Trades are now current and correctly timed: 39 STK
trades to 2026-11-04, stored as UTC (`[[Flex Trade Timezone Fix]]`). Running the draft's FIFO
algorithm over them found **an issue the draft missed**: the book has *opening positions* that
predate the trade data (Decision 3). Prices now live in `price_bars` (bar-size aware), not
`price_hourly`. Dividends are no longer parked: per-share history now comes from IB (Decision 6),
and portfolio work depends on it, since dividends are a real part of the return on this book.

## Goals

- Derive **positions** (open holdings and closed round-trips) from raw `trade` rows.
- **Realized P&L** per closed lot and in aggregate; **unrealized P&L** on open holdings.
- **Holding-period** and per-trade outcome stats (win rate, avg gain/loss, duration): the same
  raw material the forward-gain / weekly-behaviour work uses, but keyed to real entries.
- **Dividend income** per holding and **total return** (price + dividends), so dividend payers
  (KO, PFE, ABT, BMY, GILD, MDT in this book) aren't understated.
- A read-only analysis surface matching `data_models` (`Asset`/`Market`), plus CLI and Dash.

## Non-goals (first cut)

- **Shorting.** The trader is **long-only** (buy then sell, never short). Matching assumes it.
- **Multi-currency.** Ingest skips CASH/forex; every STK trade so far is USD. Single-currency USD book.
- **Tax-lot reporting / wash sales.** FIFO gives tax-lot-like semantics, but this is an analysis tool.
- **Dividend reinvestment / DRIP lots.** Dividends are cash income, not new lots.

## What the real data looks like (probe, 2026-11-18)

Read-only run of the FIFO algorithm below over prod `trade`:

| | |
|---|---|
| Trades / symbols | 39 / 12 (22 BUY, 17 SELL), 2026-03-27 → 2026-11-04 |
| Closed FIFO slices | 20; hold 0–96 days, median 49 |
| Multi-slice symbols | 5 (partial exits and multi-lot buys are normal here, not edge cases) |
| Same-second split fills | yes (ABT ×2, GILD ×2, MDT ×2) |
| **Sells with no prior buy** | **4** (in 4 symbols) |
| Open after matching | 3 symbols |
| Price for held symbols | 2 have `1 hour` bars to 2026-11-12; **1 has none** (not in `core`) |
| Flex fields available | `tradeID, symbol, conid, buySell, quantity, tradePrice, dateTime, orderTime, listingExchange`. **No commission, no currency.** |

The four orphan sells are shares bought **before 2026**: the Flex query's period is *YearToDate*,
so their buys were never downloaded. Without them, realized P&L is incomplete
and "open holdings" is only the part of the book bought this year.

## Source of truth

**`trade` is the source of truth; positions are *derived*** on each run. That keeps analysis fresh
after re-ingest, avoids a sync problem, and is testable against the FakeDB. It also keeps the
project rule *"fetchers persist; `data_models`/`indicators` only read."*

Order trades by `(trade_datetime, trade_id)`. `trade_datetime` is UTC, so holding periods are exact.
`stock_quantity` is stored positive with direction in `trade_type`.

## Decision 1: Cost basis → **FIFO** (recommended)

| | FIFO (per lot) | Average cost (per symbol) |
|---|---|---|
| Realized P&L on a sell | proceeds − cost of the **oldest** shares | proceeds − running avg × qty |
| Holding periods | **exact per lot** | not well defined |
| Matches IB reporting | yes | no |
| Complexity | lot queue, partial splits | one running (qty, avg) |

FIFO gives exact per-round-trip holding periods and outcomes, which is the point for this book: it
feeds the dip-entry and forward-gain work. Average cost discards the entry timing. With 5 of 12
symbols already multi-slice, the difference shows up immediately.

## Decision 2: Derive in memory (recommended), persist optionally

A read-only `Portfolio` class computes lots from `trade` each run. Writing to `position` is an
**optional materialization** (`build positions`, truncate-and-rebuild) for the dashboard, never the
source of truth. At 39 trades, deriving takes milliseconds; materialize only if the dashboard needs it.

The existing `position` table can't hold a lot slice anyway: it pairs one open trade with one close
trade and has **no quantity**, so a 20-share buy closed by two 10-share sells doesn't fit. If it's
ever materialized, it needs a migration first (see *Persistence*).

## Decision 3: Opening positions (**new; needs your call**)

Positions bought before the trade data starts have no `BUY` row. Options:

| Option | How | Pros | Cons |
|---|---|---|---|
| **A. Widen the Flex history** | Set the query period to the longest IB allows and re-ingest (idempotent on `ib_trade_id`) | Real fills, exact cost and dates; no new concepts | IB caps a Flex period (I believe 365 days, to check in the portal), so trades from before then are still missing; needs a portal change |
| **B. Opening-balance lots** | Seed one synthetic lot per symbol held at a cut-off date (qty, cost basis, as-of date) from IB's *Open Positions* Flex section or a statement | Complete book from a known date, whatever IB's history limit | Synthetic entries: holding periods for those lots start at the cut-off, not the real buy |
| **C. Ignore and flag** | Treat orphan sells as data gaps: log them and exclude them from realized P&L | Zero work | Realized P&L and win rate silently incomplete; whole sales vanish |

**Recommendation: A, then B for whatever's left.** Widen the query first: if it covers every orphan
sell, no synthetic lots are needed. For anything older, add opening-balance lots from IB's
*Open Positions* (it reports quantity and cost basis per holding). They'd live in a small
`opening_lot` table (`stock_id, quantity, cost_price, as_of, source`) that the FIFO engine reads as
BUYs dated `as_of` and flags as `synthetic` in its output. **C stays as the runtime safety net:**
any sell that still can't be matched is logged and reported, never invented.

## Decision 4: Fees → gross first, net later (recommended)

The Flex query has **no commission field**, so net P&L needs:
1. adding `ibCommission` (+ `ibCommissionCurrency`) to the Trades section of query `1571459` in
   the IB portal (your action);
2. a `trade.commission NUMERIC(10,4)` migration, and ingesting it;
3. a re-ingest. New fields only arrive on new rows, so backfill the existing 39 by `ib_trade_id`.

Recommendation: ship **gross** P&L in phase 1, labelled "gross" everywhere it's shown. Make the
portal change now so commissions start accumulating, and net them in phase 3.

## Decision 5: Price for unrealized P&L

- **Price source:** latest `close` from `price_bars` with `bar_size='1 hour'` via
  `ohlcv_store.read_bars` (not the legacy `price_hourly` view). Report the bar's timestamp next to
  each value so staleness is visible. As-of evaluation uses the last bar at or before `as_of`.
- **Held symbols without prices** (one at the time): unrealized = NaN with a "no price" flag, never 0.
  Fix the gap with a `holdings` watchlist that the portfolio layer can *report* (symbols held but
  missing bars). The refresh workflows, and later `[[Scheduled data refresh]]`, fetch it alongside
  `core`. The analysis layer itself never fetches.

## Decision 6: Dividends → entitled from IB history first, received from Flex later

Two different things, from two sources:

- **Entitled (per-share history × shares held).** `dividends` rows with `source='ib_adjusted'`,
  derived from IB's daily adjusted vs unadjusted closes (`price_retrival/dividends_api.py`):
  ex-date and cash amount per share, no pay date. For each ex-date, shares held = open FIFO lot
  quantity at the *close of the day before* the ex-date (bought before ex-date → entitled; sold
  before ex-date → not). Entitled income = Σ(shares × amount), attributed to the lots open at
  the time, so a closed round-trip carries the dividends it collected.
- **Received (cash).** IB Flex **Cash Transactions** (dividends, withholding tax, payments in
  lieu) give the actual cash, pay date and the 15% US withholding. Needs that section added to
  the Flex query in the IB portal (your action) plus an ingest; until then income is **gross of
  withholding** and labelled so.

Recommendation: ship entitled dividends with the engine (phase 2) and reconcile against Flex cash
once it's ingested (phase 3). Orphan sells (Decision 3) mean early-2026 holdings are incomplete,
so dividends on those positions are understated until the opening positions are fixed.

## The FIFO matching algorithm

```
lots   = defaultdict(deque)   # stock_id -> open lots (qty, price, trade_id, dt, synthetic)
closed = []                   # closed lot slices
unmatched = []                # sells (or parts) with no lot to match: data gaps
for t in opening_lots_as_buys + trades, ordered by (dt, trade_id):
    if t.side == 'BUY':
        lots[t.stock_id].append(Lot(t.qty, t.price, t.id, t.dt, t.synthetic))
    else:  # SELL
        remaining = t.qty
        while remaining > 0 and lots[t.stock_id]:
            lot = lots[t.stock_id][0]
            m = min(remaining, lot.qty)
            closed.append(ClosedSlice(t.stock_id, m, lot.price, t.price, lot.dt, t.dt,
                                      realized=m * (t.price - lot.price),
                                      open_trade=lot.trade_id, close_trade=t.id,
                                      synthetic_open=lot.synthetic))
            lot.qty -= m; remaining -= m
            if lot.qty == 0: lots[t.stock_id].popleft()
        if remaining > 0:
            unmatched.append((t.id, t.stock_id, remaining))   # long-only: a gap, not a short
```

- **Holding period** of a slice = `close_dt − open_dt` (both UTC).
- **Open holding** per symbol = Σ remaining lot qty; **avg open cost** = Σ(qty·price) / Σqty.
- Split fills at the same second become separate lots and match in `trade_id` order: correct
  and deterministic.

## P&L definitions

- **Realized (slice)** = `qty × (sell − buy)`. Aggregate by symbol, by month, or total.
- **Unrealized (open lot)** = `qty × (last_close − buy)`; NaN when there's no price.
- **Return %** (slice) = `sell / buy − 1`; the capital-weighted aggregate is Σrealized / Σ(qty·buy).
- **Dividend income** (lot) = Σ over ex-dates while the lot was open of `qty × amount`
  (Decision 6); gross of withholding until Flex cash is ingested.
- **Total P&L** = realized + unrealized + dividend income. All **gross** until Decision 4 lands.
- **Total return %** (slice) = `(sell − buy + dividends per share) / buy`.
- Every result carries `synthetic_open` and an `unmatched` list, so incomplete numbers are visible.

## `Portfolio` class (mirrors `data_models.Asset`/`Market`)

```python
class Portfolio:
    """Read-only view of the traded book, derived from `trade` (+ `opening_lot`).

    Lazy-cached like Asset/Market (self._*_cache); reads the DB, never writes.
    """
    def __init__(self, conn, as_of=None, bar_size='1 hour'): ...

    def get_lots(self, conn)              # -> (open_lots_df, closed_slices_df), FIFO
    def get_unmatched(self, conn)         # -> sells with no lot (data gaps)
    def get_holdings(self, conn)          # per symbol: qty, avg_cost, last_close, last_bar_ts,
                                          #             mkt_value, unrealized_pl, price_missing
    def get_closed_positions(self, conn)  # closed slices + holding period + realized + return %
    def realized_pl(self, conn, by='symbol')   # 'symbol' | 'month' | 'total'
    def unrealized_pl(self, conn)
    def get_performance_stats(self, conn) # count, win rate, avg/median gain & loss,
                                          # avg/median hold, payoff ratio, best/worst
```

`as_of` replays trades and prices up to a timestamp, so the book can be evaluated at past dates.

## Persistence (optional; phase 4)

Only if the dashboard needs precomputed rows: `build positions` truncates and repopulates `position`
from the FIFO result, after this migration:

```sql
ALTER TABLE position
  ADD COLUMN IF NOT EXISTS quantity       INT,
  ADD COLUMN IF NOT EXISTS open_price     NUMERIC(12,4),
  ADD COLUMN IF NOT EXISTS close_price    NUMERIC(12,4),
  ADD COLUMN IF NOT EXISTS synthetic_open BOOLEAN DEFAULT FALSE;
-- asset_status: 'holding' (open) / 'closed hold' (closed long); realized_pl exists.
```

Any schema added here (`opening_lot`, `trade.commission`, `position` columns) also goes into the
fresh-create bundle under `[[Reconcile DB schema - init migrations and scripts]]`.

## Surfacing

- **CLI:** keep `portfolio` (live IB positions) and add `portfolio --db` (or a `book` command):
  holdings, realized/unrealized, performance summary, and an **unmatched/synthetic warning
  line**. Rich tables, lazy imports, like the `fetch`/`bulk` commands.
- **Reconciliation:** when the Gateway is up, compare derived open holdings with live IB
  positions and print any differences. That's the cheapest end-to-end check that the book is complete.
- **Dashboard:** `dashboards/views/portfolio.py` (`@register_view`). Holdings table,
  realized-by-month bars, holding-period histogram, entry/exit markers on the asset price chart.

## Testing (FakeDB, `tests/test_portfolio.py`)

- FIFO across a partial exit: buy 20 @10, buy 4 @12, sell 10 @15 → realized 50 on the 10 oldest; 14 remain.
- Multi-lot buys then full liquidation; holding periods in UTC.
- Same-second split fills match in `trade_id` order.
- Orphan sell → `unmatched`, excluded from realized, nothing invented.
- Opening-balance lot matches a later sell and is flagged `synthetic_open`.
- Unrealized uses the latest `1 hour` close at or before `as_of`; a missing price gives NaN + flag.
- `get_performance_stats` on a known set (win rate, payoff, median hold).
- Regression fixture built from the real probe shape (12 symbols, 4 orphans, 3 open).

## Decisions to confirm

1. **FIFO** cost basis. Recommended.
2. **Derive in memory**, materialize `position` only if needed. Recommended.
3. **Opening positions:** widen the Flex period first, then opening-balance lots for the rest.
   *Needs you:* change the query period in the IB portal, and later export Open Positions if gaps remain.
4. **Fees:** gross first. *Needs you:* add `ibCommission` to the Flex query now.
5. **Held-but-unpriced symbols:** a `holdings` watchlist fetched by the refresh workflows. Recommended.
6. **Dividends:** entitled income from IB-derived history in phase 2; Flex cash (and withholding)
   in phase 3. *Needs you:* add Cash Transactions to the Flex query.

## Phasing

1. **Engine:** `Portfolio` + FIFO + realized P&L + open holdings + unmatched reporting, with tests.
   Re-ingest with the widened Flex period first, if Decision 3A goes ahead.
2. **Prices, dividends and stats:** unrealized from `price_bars`, entitled dividend income and
   total return (Decision 6), `get_performance_stats`, `holdings` watchlist; CLI `portfolio --db`
   with IB reconciliation. Needs `bulk dividends --list core` (and `holdings`) loaded first.
3. **Completeness:** `opening_lot` for any remaining orphans; commissions → net P&L; Flex Cash
   Transactions → dividends received and withholding.
4. **Dash view**; optional `build positions` materialization.

## As built: phase 3 (2026-12-18)

bg renewed the Flex token and changed query `1571459` on 2026-12-18: `ibCommission` and
`ibCommissionCurrency` were added to Trades, and the Cash Transactions section was added. bg
also saved a manual portal run for 2025-04-16 → 2026-04-16 as XML. Merge `81da847`.

**Code:**
- Migration `db/db_scripts/migrations/add_trade_commission_and_cash_transactions.sql`, with
  the matching change in `db/create/portfolio.sql`:
  - `trade.commission` (a **positive** cost; IB's `ibCommission` is negative cash, so the
    ingest flips the sign) and `trade.commission_currency`;
  - a new `cash_transaction` table (`txn_type` dividend / payment_in_lieu / withholding_tax /
    other, signed `amount`, `pay_date`, `ex_date`, unique on `(source, source_id)`).
- `price_retrival/trades_api.py`:
  - stores the commission on new trades and fills it in on stored trades by `ib_trade_id`;
  - `parse_cash_transactions` keeps DETAIL rows only and normalises the types, then
    `_save_cash_transactions` stores them (`ON CONFLICT DO NOTHING`);
  - `load_report_file` plus `fetch trades --file X.xml` load a report saved from the portal,
    with no token and no throttle.
- `data_models/portfolio.py`:
  - `fifo_match` spreads each trade's commission per share, so every closed slice has `fees`
    (its share of the buy and sell commissions) and `realized_net`, and open lots keep their
    buy fees. Unknown commission → NaN, never 0.
  - `dividends_received` compares cash received and withheld per symbol with the entitled
    figure.
  - `Portfolio.get_dividends_received`; `summary` gains `fees`, `realized_net`,
    `fees_missing`, `open_fees`, `dividends_received` and `withholding`.
- `portfolio --db` and the Dash view show fees, net and dividends received.
- Tests: `tests/test_portfolio_phase3.py` (12). Suite 468.

**Differences from the plan:**
- **D3 widen history:** the Flex Web Service caps a query at 365 days, so older history comes
  from **saved portal runs** loaded with `--file`, not from the query period.
- **D4:** commissions are stored as positive costs, not IB's sign. Price P&L columns stay
  gross, and fees and net sit beside them rather than replacing them.
- **D6:** cash goes into a new `cash_transaction` table, not the old `transfer` table. That
  table has no symbol, type or vendor id.

## Findings: prod load (2026-12-18)

Backup first: `db_exports/portfolio_backup_2026-12-18_pre_phase3.sql` (gitignored). Then:
- **The saved file (2025-04-16 → 2026-04-16):** 9 trades inserted, 2 commissions filled in, 14
  cash rows.
- **One live Web Service fetch:** 0 new trades, **38 commissions filled in**, 14 new cash rows.
  The query period is unconfirmed: it was YearToDate before the edit, and nothing in the
  counts tells it apart from Last 365 Days.

| | Before (2026-12-14) | After |
|---|---|---|
| Trades | 39 (from 2026-03) | 49 (from 2025-06), all with a commission |
| Sells with no earlier buy | 4 | 2, in one symbol (shares transferred in) |

- **Realised P&L changed materially** once the 2025 history was in. Sells that had been left
  out as unmatched now count, and older lots are first in line under FIFO, so later sells match
  against different costs. This is why D3 matters.
- **Entitled and received dividends agree to the cent for every payer.** That validates the
  per-share entitlement model (D6) against IB's actual cash.
- **Withholding is 15%** throughout (US treaty rate).
- **Open at that point:** the remaining unmatched sells were shares transferred in (resolved
  with `opening_lot`, below), and a reconcile run, which waited for the Gateway.

## As built: opening lots (2026-12-18)

bg explained the last gap: those shares were **transferred in from another broker**, so they
will never have a buy row. bg chose **an approximate lot for now** (option 3 of three offered:
exact acquisition records from the other broker, IB Open Positions at lot level, or one lot at
IB's average cost).

- Migration `add_opening_lot.sql` + create bundle: `opening_lot` (`stock_id, quantity,
  cost_price, commission DEFAULT 0, as_of, source, note`). `Portfolio.get_opening_lots` reads
  rows up to `as_of` (unless lots are passed in), and FIFO treats them as synthetic BUYs.
- Prod: one opening lot, `source = 'ib_avg_cost'`, dated at the start of the loaded trade
  history (before the first sale it covers; the real transfer date isn't stored). Its figures
  live only in the DB.
- **How the cost was derived.** IB's average cost covers all the shares it holds now, which
  under IB's default FIFO include shares bought at IB later. So the lot's cost is IB's total
  cost minus those later buys (with fees), divided by the transferred shares still held. A
  first insert used IB's blended average directly, which understated the transferred cost; it
  was corrected the same day.
  - **Check:** the derived holding's average cost equals IB's.
  - **Reconcile:** every held symbol matches IB.
- **Effect on the book:** no unmatched sells are left. Realised P&L changed materially, because
  sells of the transferred shares now count at their cost, and FIFO now matches one later sell
  against the older transferred lot instead of a later buy.
- Limits of the approximation: one cost for every transferred share (they were acquired at
  different prices), it assumes IB matched FIFO, and holding periods start at the lot date, not
  the real acquisition dates. To make it exact, replace the row with one row per acquisition
  from the other broker's records.
- Tests: `tests/test_portfolio_phase3.py` (+2). Suite 470.

## Links

- Schema: `db/create/portfolio.sql` (`transaction`/`trade`/`position`/`transfer`, with
  `ib_trade_id` and `commission`; `cash_transaction`; `opening_lot`); applied to prod by
  `db/db_scripts/migrations/add_positions.sql`, `add_trade_ib_id.sql`,
  `add_trade_commission_and_cash_transactions.sql` and `add_opening_lot.sql`.
- Ingest: `price_retrival/trades_api.py` (Flex query `1571459`). Prices: `price_retrival/ohlcv_store.py`
  (`read_bars`, `price_bars`).
- Patterns: `data_models/__init__.py` (`Asset`/`Market`), `tests/conftest.py` (FakeDB).
- Tests: `tests/test_portfolio.py`, `tests/test_portfolio_phase3.py`, `tests/test_portfolio_view.py`,
  `tests/test_flex_send_errors.py`.
- Dev items: `[[Trades and Portfolio Analytics]]`, `[[Flex Trade Timezone Fix]]` (done),
  `[[Scheduled data refresh]]`, `[[Dividends source and fetcher fixes]]`.
