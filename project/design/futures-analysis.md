# Futures in Asset and Market — design

Status: **built, and all five markets stored, 2026-12-29**. Board item: `Futures in Asset and Market`
(Cycle 8). Builds on `futures.md` (storage, rolls, continuous series) and `cross-currency.md` D7/D8 (trading days).

## Goal

`Asset` and `Market` should give right answers for a futures contract (`ESH27`) or a continuous series (`ES.c1`) at
every timeframe, or say clearly why they can't. Today some calls work, some return nothing without an error, and some
return wrong numbers.

## Non-goals (first cut)

- Trading signals, margin, or futures P&L in `Portfolio`.
- Futures features for `features/` and `ml/`. D2 makes them possible later.
- A full futures curve: the data isn't there (see below).
- ~~New roots beyond ES.~~ Four were added by bg the same day (D10).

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

### D2: Where do hourly bars come from? → **(a) store them** (decided 2026-12-29)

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

### D8: A `futures` watchlist for `Market`? → **yes, once the D10 markets are in** (decided 2026-12-29)

*bg settled the "one member" problem by adding four markets. The proposal below was to wait until then.*

`Market` picks its members from a watchlist, and with one root the list would have one member. I'd test `Market` with a
mixed list in the test suite and create no list in prod until there's a second root.
Either way, **futures stay out of `core` and `holdings`**: the valuation score, peers and gap checks all expect companies.

### D9: Keeping ES up to date → **(a) one manual catch-up** (decided and run 2026-12-29)

The one-minute bars stop at 2026-12-17 15:30 UTC and nothing refreshes them. `ESZ26` has since expired, and `ESH27` is
the active contract.
- **(a) One manual catch-up** before building. It's about eight sessions of `ESH27`, then a rebuild of `ES.c1`.
- **(b) Add futures to the nightly refresh.** Useful in time, but that job is still waiting for its first clean nights, so it
  shouldn't change this week.
- **(c) Leave it.** The analysis works, but on data that ends on 17 December.

I'd do (a), and file (b) for a later cycle.

### D10: Which other markets? → **Nasdaq, Dow, one European, one UK** (bg, 2026-12-29)

Checked against IB the same day (read-only): all four exist, and this account gets hourly bars for each.

| Stored root | Market | IB symbol, exchange | Currency | Value per point | Hours (local) |
|---|---|---|---|---|---|
| `NQ` | E-mini Nasdaq 100 | `NQ`, CME | USD | 20 | 17:00–16:00 Chicago |
| `YM` | E-mini Dow | `YM`, CBOT | USD | 5 | 17:00–16:00 Chicago |
| `FESX` | Euro Stoxx 50 | `ESTX50`, EUREX | EUR | 10 | 01:15–22:05 Frankfurt |
| `FTSE` | FTSE 100 | `Z`, ICEEU | GBP | 10 | 01:00–21:00 London |

Euro Stoxx 50 rather than the DAX: it covers the whole euro area, and about 15 times as many contracts traded over the two days
sampled. Three things would go wrong if these were added the way ES was:
- **IB's `ESTX50` is two contracts**, the full-size `FESX` and the micro `FSXE` (1 per point), with the same expiry. They would
  overwrite each other under one name, so registration must pin the trading class.
- **IB's FTSE symbol is `Z`**, which is also a stock ticker (Zillow), and `stocks.symbol` is unique. Hence our own name, `FTSE`, with IB's symbol
  mapped in at fetch time.
- **IB reports a FTSE multiplier of 1,000 with a price magnifier of 100.** The real value is 10 per point. Prices come through
  normally (10,960).

The existing trading-day rule (Chicago time plus 7 hours) also puts European and London sessions on the right date, summer
time included. Only bars per day differ: about 22 hourly bars for Eurex and 20 for ICE, against 23 for CME, so `bars_per_day` needs the exchange.

Prices stay in their own currency, so compare markets by returns, never by price level.

### D11: Which bar size for the new markets? → **(a) hourly** (decided 2026-12-29)

- **(a) Hourly from IB**, for the roughly two years it keeps expired contracts. My estimate is about 180 requests. It covers hourly to
  monthly analysis, which is what `Market` compares.
- **(b) One-minute, like ES.** Much more: about 800,000 bars per market, fetched in far smaller pieces. Only worth it for intraday work.

(a) doesn't rule out (b) later, but IB drops the oldest contract each quarter, so one-minute history not fetched now shrinks over time.

## Build plan

Each phase is useful alone. All tests use the existing FakeDB and synthetic bars.

1. **Right numbers** (D3, D4, D5). No prod writes. Tests: a Sunday evening open joins Monday's session; stock closes
   are unchanged; a root raises; offsets land on the right bar.
2. **Hourly bars** (D2). The roll-up function, its call from `futures continuous`, then one prod run after a backup.
   Tests: hours are complete, a rerun changes nothing, and daily bars from hours equal daily bars from minutes (true on
   prod for all 586 sessions).
3. **Navigation and labels** (D1 attributes, D6, D7). Tests: the active contract either side of a roll; the adjusted flag.
4. **`Market`** (D8): a mixed stock-and-future list in tests, checking that daily panels line up. *(Test written in phase 1.)*
5. **New markets** (D10, D11): the IB symbol mapping, bars per day by exchange, then register, fetch, build each `.c1` and
   create the `futures` watchlist. Prod writes, clear of the 22:35 refresh.

If time runs short, stop after phase 2: by then every timeframe works and the numbers are right.

## Out of scope / later

- Nightly futures refresh (D9 b).
- `ES.c2` and spreads: `ES.c2` isn't stored, by bg's choice on 2026-12-21.
- A futures universe for `features/`.

## Open questions

None. Answered by bg on 2026-12-29: D2 (a), D8 (a list, with the D10 markets), D9 (a), D11 (a).

## As built

**Phase 1 (2026-12-29)**, D3–D5. No prod writes.
- `utils.bars.bars_per_day(timeframe, sec_type)`; `daily_closes_from_bars(bars, sec_type)`; `ohlcv_store.stored_bar_sizes`;
  `Asset` raises for a root and logs a warning when a load is empty.
- **Daily bars skip the session rule:** they're already labelled with their trading day, and applying it again would move
  each one back a day.
- **The root's error names `ES.c1` and `rosmerta futures list ES`**, not the active contract, which needs D6.
- Tests: `tests/test_futures_analysis.py`.

**Checked on prod (read-only):** `ES.c1` from minute bars gives 586 days and 27.3% 1-month volatility. All 114 stock and ETF
entries in `core`, `benchmarks` and `holdings` have exactly the same daily closes as before. GBPUSD from hourly bars goes from 720 days to 601.

**Phase 2 (2026-12-29)**, D2. Code only; nothing written to prod yet.
- `price_retrival/rollup.py`: `roll_up_candles` (pure) and `roll_up_root(conn, root, series_symbol, source)`. `futures continuous`
  calls it last for any size finer than an hour; `--no-hourly` skips it.
- **The series is always rolled up in full.** A new front contract rescales the whole adjusted history, so updating only recent
  hours would leave a false price jump. If the series has hourly bars from before its finer ones start, it stops and writes nothing.
- **The series' rolls are copied to the hourly size**, so a later hourly build reuses the same dates and ratios.
- **Two reports read every stored hourly bar**, whatever the type: the weekly price report without `--list`, and `db/scripts/returns_base.sql`
  (its view isn't installed in prod). Both are now limited to stocks. The weekly report had been including the three FX pairs since 2026-12-19.
- Tests: `tests/test_rollup.py`.

**Dry run on prod data (writes disabled):** 37,121 rows (13,380 for `ES.c1`, 23,741 for 11 contracts) in about 15 s. Daily, weekly and
monthly bars from the hours match those from the minutes exactly (586, 119 and 28 bars).

**Phase 3 (2026-12-29)**, D1, D6, D7. Read-only.
- `data_models/futures.py`: `contracts`, `rolls`, `active_contract`, plus `contract_terms`, which `Asset` uses.
- `Asset` has `root`, `expiry`, `multiplier` and `is_adjusted`; `asset_metadata()` includes them for futures only. `get_price_levels`
  warns on an adjusted series. Stocks cost no extra query.
- **`active_contract` returns nothing, with a warning, when it can't know:** no stored schedule, before the series starts, or after
  its newest contract expired. A switch since the last build isn't known either, so it depends on ES being kept up to date.
- **When schedules exist at several bar sizes, the one reaching furthest is used**, so an hourly copy that wasn't rebuilt can't win.
- Added to the plan: the root's error now names the active contract (as D3 intended), and `rosmerta futures list` marks it.
- Tests: `tests/test_futures_analysis.py`.

**Checked on prod (read-only):** the active contract is `ESZ26` on 11 December 2026 and `ESH27` on the 14th, four days before `ESZ26` expired.

**Phase 5 code (2026-12-29)**, D8, D10, D11. Nothing registered or downloaded yet.
- `price_retrival/futures.py`: `FuturesMarket`, `MARKETS` and `market_for(root)` map our root to IB's symbol, exchange, currency,
  trading class and real multiplier. The CLI and `update_futures.main` use them, so `--exchange` isn't needed for a known root,
  and a wrong one is an error. Other roots work as before.
- **IB adds a time to FTSE expiries** (`20270319 10:15:00 GB`) and then refuses that form in a request for bars, so it's trimmed.
- **A continuous series takes its market's exchange and currency.** It was always stored as CME and USD, which only suited ES.
- `bars_per_day` takes the exchange: 21 hourly bars for Eurex, 20 for ICE, 23 for CME and CBOT.
- `update_futures.main(roots, history=8, lookback=130)` is the first download. `db/db_scripts/seeds/futures_watchlist.sql` adds the
  list once the series exist. The dashboard's stock views leave the list out, like `fx`.
- Tests: `tests/test_futures_markets.py`.

**Checked against IB (2026-12-29, nothing saved):**
- `FTSE` and `FESX` bars arrive through the new code, for the current contract and for ones that have expired.
- Each market has 8 expired quarterly contracts, back to March 2025, and no other months. The March 2025 contract gives bars from
  8–11 November 2024 in all four.
- **Eurex opens at 02:15 Frankfurt time in summer** (01:15 in winter), so a day is 21 hourly bars for seven months of the year and 22 for
  five. `bars_per_day` uses 21. ICE is 20 all year.
- **Download size:** 36 contracts (9 per market) at 4 requests each, so 144 requests. About 70,000 contract bars, plus
  about 47,000 for the four series (both estimated from the March 2025 contracts and session counts).

**ES prod run (2026-12-29, 15:12 UK)**, D2 and D9, after a backup to `db_exports/`.
- Caught up from 17 December: `ES.c1` now has 811,842 one-minute bars, plus 13,538 hourly. 11 contracts have 23,928 hourly bars.
- The 9 stored rolls were reused unchanged. Daily, weekly and monthly bars from the hours match those from the minutes exactly (593, 121 and
  28 bars), and stock and FX row counts didn't change.
- **Leave `-e` off when fetching one-minute bars for a live contract.** IB returns nothing for a one-minute request that ends in the
  future, which drops the current session. Hourly requests aren't affected.
- The run was during the session, so 29 December is a part day until the next catch-up.

**New markets on prod (2026-12-29)**, D8, D10, D11, after a second backup.
- `NQ`, `YM`, `FESX` and `FTSE`: 36 contracts with 66,188 hourly bars and four series with 47,203. Each has 8 volume rolls. The `futures`
  watchlist holds the five `.c1` series, and `Market(conn, …, 'futures', 'daily')` works on it.
- Checked: currencies and multipliers are right, median bars per day match `bars_per_day` (23, 23, 21, 20), there are no duplicate or weekend
  sessions, no move across a roll is over 1.3%, and stock and FX row counts didn't change. `ES` alone has minute bars.
- **European rolls come the day before expiry**, against about five days for the US markets, because that's when volume moves there.
- **`FTSE.c1` is thin until about 10 December 2024.** The March 2025 contract wasn't the active one yet, and IB no longer has the one that was.
  Six weekdays in November 2024 have no bars.
- **Daily closes aren't simultaneous:** London and Frankfurt stop trading before Chicago, so same-day correlations between them are understated.
- Later updates: `update_futures.main(('NQ', 'YM', 'FESX', 'FTSE'))`, by hand. They aren't in the nightly refresh (D9 b).

## Links

- `project/design/futures.md`, `project/design/cross-currency.md`, `project/design/feature-sets.md`
- `data_models/__init__.py`, `utils/bars.py`, `price_models/price_stats.py`, `price_retrival/continuous.py`, `price_retrival/futures.py`
