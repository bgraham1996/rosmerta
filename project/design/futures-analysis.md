# Futures in Asset and Market — design

Status: **proposed 2026-12-29** (draft; needs bg's calls on D2, D8 and D9). Board item: `Futures in Asset and Market`
(Cycle 8). Builds on `futures.md` (storage, rolls, continuous series) and `cross-currency.md` D7/D8 (trading days).

## Goal

`Asset` and `Market` should give right answers for a futures contract (`ESH27`) or a continuous series (`ES.c1`) at
every timeframe, or say clearly why they can't. Today some calls work, some return nothing without an error, and some
return wrong numbers.

## Non-goals (first cut)

- Trading signals, margin, or futures P&L in `Portfolio`.
- Futures features for `features/` and `ml/`. D2 makes them possible later.
- A full futures curve: the data isn't there (see below).
- New roots beyond ES.

## What exists now (checked 2026-12-29, read-only against prod)

**Data.** One root, ES. `ES.c1` has 802,426 one-minute bars, 2024-09-11 to 2026-12-17, over 586 sessions, and 11
contracts have one-minute bars too. **No futures row has any `1 hour` bars.** No watchlist contains a future.

**What `Asset` does with it:**

| Call | Result |
|---|---|
| `Asset('ES.c1', …, '1min')` | works; 3.3 s to load, stats and indicators run |
| `Asset('ES.c1', …)` hourly (the default), daily, weekly, monthly | **empty table, no error**: these all read `1 hour` bars |
| `Asset('ES', …)` (the root) | **empty table, no error**: a root never has bars |
| `get_daily_closes()` from minute bars | **wrong**: groups by UTC day, so the Sunday evening open counts as a day of its own (709 "days" for 586 sessions) |
| `get_price_stats()` from minute bars | **wrong**, because it uses those closes (table below) |
| `get_offset_growth(days=20)` on minute bars | **wrong**: assumes 480 bars a day. An ES session has 1,380, so it looks 7 sessions ahead, not 20 |
| Daily, weekly and monthly resampling | the rule is right since 2026-12-19; it only lacks hourly bars to work on |

| `ES.c1` stat | Now (UTC days) | By session |
|---|---|---|
| 1-month volatility | 20.1% | **27.3%** |
| 1-year volatility | 15.2% | 15.7% |
| 20-day move, 10th to 90th percentile | −3.5% to +4.1% | −4.1% to +4.7% |

**The continuous series is sound.** By session, its daily returns correlate 0.975 with SPY's, and the 0.75–1.16% price
gap at each of the nine rolls is gone. Its prices are ratio-adjusted, so old ones were never traded: the first close reads
6,085.90, about 8% above the real price that day.

**Few contracts overlap.** 530 of 587 sessions have two contracts with bars and 52 have three.

**`Market`** needs no futures-specific code to hold a future: it builds an `Asset` per watchlist symbol, and daily bars
from both kinds carry the same trading-day label.

## Decisions

### D1: One `Asset` class, or a separate `Future` class? → **one `Asset`** (recommended)

- **(a) Shared `Asset`.** A contract is already a `stocks` row with ordinary `price_bars`, and `Asset` already reads
  `sec_type`. Every gap above is a session rule or missing data, not a different kind of object.
- **(b) `Future` / `FuturesMarket`.** Cleaner names for expiry and rolls, but it copies stats, indicators, levels and
  panels, and every later fix would be needed twice.

Take (a). Futures-only facts become attributes (`expiry`, `multiplier`, `root`), empty for stocks. Equity-only methods
(`get_dividends`, `get_net_income`) already return empty tables, which is correct.

### D2: Where do hourly bars come from? (**needs bg's call**; I'd pick a)

- **(a) Store them.** Roll the one-minute bars up into `1 hour` rows, for `ES.c1` and the contracts. That's about
  37,000 rows, 2.6% more hourly rows than now. The roll-up query takes 0.8 s for `ES.c1`, and its bars match a pandas
  roll-up exactly. Everything that reads `1 hour` bars then works unchanged: `Asset`, `features/data.py`, the dashboards.
  The cost is a prod write, and a derived copy that must be redone after each fetch, so
  `futures continuous ROOT --bar-size '1 min'` would do it as its last step.
- **(b) Roll up when reading.** Nothing is stored, but `Asset` would quietly use another bar size, which its docstring
  rules out on purpose, and every other reader would need the same change.
- **(c) Fetch hourly bars from IB.** A second download of data we already hold.

With (a), `ES.c1` hourly is rolled up from the one-minute **series**, not spliced again from hourly contracts, so both
sizes share one set of rolls. The code belongs in `price_retrival/` because it writes; `data_models` stays read-only.
Undo: delete the futures `1 hour` rows, since no others exist.

### D3: What should an empty request do? → **explain itself** (recommended)

- A root raises `ValueError`, naming `ES.c1` and the active contract. Not an automatic switch to `ES.c1`: adjusted and
  real prices differ, so the caller should choose.
- Any other empty load logs a warning listing the bar sizes that are stored. It doesn't raise, because `Market` relies
  on empty assets being allowed.

### D4: Daily closes → **by trading session** (recommended)

`daily_closes_from_bars` takes `sec_type` and groups with `utils.bars.session_day`. Stocks don't change (regular hours
never cross midnight UTC; a test pins this). Currencies loaded hourly have the same fault and get the same fix.

### D5: Bars per day in `get_offset_growth` → **set by `sec_type`** (recommended)

Futures get 1,380 one-minute bars a session (276, 92, 46 and 23 at the coarser sizes). Stocks keep today's numbers, and it stays a **bar count**,
as bg chose. Early closes make it approximate, as for stocks.

### D6: Finding contracts from a root → **three small read-only helpers** (recommended)

A new `data_models/futures.py`:
- `contracts(conn, root)`: every contract with its expiry, and the first and last stored bar.
- `active_contract(conn, root, as_of)`: the contract `ES.c1` was on that day, from `futures_roll`. This isn't always the nearest
  expiry, which is what `get_front_contract` returns: from 14 to 18 December 2026 the nearest was `ESZ26`, but
  volume had already moved to `ESH27`.
- `rolls(conn, series)`: the stored schedule, for marking charts.

A term structure waits: with two contracts there's one spread, not a curve.

### D7: Adjusted or real prices? → **mark them, and warn where it matters** (recommended)

`ES.c1` is right for returns, volatility and indicators. A single contract is right for price levels, stops and dollar
values. `Asset` gets `is_adjusted` (true for `CONTFUT`), and `get_price_levels` logs a warning when it's true, because
volume at an adjusted price was never traded there. For a continuous series, `multiplier` comes from its contracts (50 for ES).

### D8: A `futures` watchlist for `Market`? (**needs bg's call**; I'd wait)

`Market` picks its members from a watchlist, and with one root the list would have one member. I'd test `Market` with a
mixed list in the test suite and create no list in prod until there's a second root.
Either way, **futures stay out of `core` and `holdings`**: the valuation score, peers and gap checks all expect companies.

### D9: Keeping ES up to date (**needs bg's call**; I'd catch up once now)

The one-minute bars stop at 2026-12-17 15:30 UTC and nothing refreshes them. `ESZ26` has since expired, and `ESH27` is
the active contract.
- **(a) One manual catch-up** before building. It's about eight sessions of `ESH27`, then a rebuild of `ES.c1`.
- **(b) Add futures to the nightly refresh.** Useful in time, but that job is still waiting for its first clean nights, so it
  shouldn't change this week.
- **(c) Leave it.** The analysis works, but on data that ends on 17 December.

I'd do (a), and file (b) for a later cycle.

## Build plan

Each phase is useful alone. All tests use the existing FakeDB and synthetic bars.

1. **Right numbers** (D3, D4, D5). No prod writes. Tests: a Sunday evening open joins Monday's session; stock closes
   are unchanged; a root raises; offsets land on the right bar.
2. **Hourly bars** (D2). The roll-up function, its call from `futures continuous`, then one prod run after a backup.
   Tests: hours are complete, a rerun changes nothing, and daily bars from hours equal daily bars from minutes (true on
   prod for all 586 sessions).
3. **Navigation and labels** (D1 attributes, D6, D7). Tests: the active contract either side of a roll; the adjusted flag.
4. **`Market`** (D8): a mixed stock-and-future list in tests, checking that daily panels line up.

If time runs short, stop after phase 2: by then every timeframe works and the numbers are right.

## Out of scope / later

- Nightly futures refresh (D9 b), and more roots.
- `ES.c2` and spreads: `ES.c2` isn't stored, by bg's choice on 2026-12-21.
- A futures universe for `features/`.

## Open questions

- **D2:** store hourly bars rolled up from the one-minute ones? (a / b / c)
- **D8:** wait for a second root before creating a `futures` watchlist?
- **D9:** one manual catch-up of ES now? (a / b / c)

## Links

- `project/design/futures.md`, `project/design/cross-currency.md`, `project/design/feature-sets.md`
- `data_models/__init__.py`, `utils/bars.py`, `price_models/price_stats.py`, `price_retrival/continuous.py`, `price_retrival/futures.py`
