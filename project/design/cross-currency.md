# Cross currency and time zones — design

Status: **built 2026-12-19** (bg: "go with the recommendations", so D1 (a), D3 (c), D7 (b)).
bg then changed the default base to **USD**; GBP stays one setting or flag away. Results are under *Findings*. Board item:
`RosmertaProject/vault/Dev-Items/Cross currency and timezone support.md` (Cycle 7, main item).
It builds on `Exchange rate data acquisition` (Cycle 6): GBPUSD, EURUSD and EURGBP are stored
as `CASH` rows with daily bars from 2016 and hourly bars from 2020, and read through
`data_models/fx.py` (`fx_rate`, `convert`). This doc decides what to *do* with them, plus the
time-zone half of the item (session-aware daily bars), which `Futures continuous series
follow-ups` shares.

## Goal

1. **See the book in your own currency.** Holdings, cost basis, realised and unrealised P&L,
   fees and dividends in a base currency (likely GBP), with the P&L split into the part the
   stock price earned and the part the exchange rate added or took away.
2. **Make "a day" mean the instrument's trading day.** Daily bars and daily closes should follow
   each instrument's session, not the UTC calendar day. That's harmless for US equities today,
   but wrong for FX and futures, whose sessions cross UTC midnight.
3. Do both without changing what's stored: raw prices, trades and cash stay exactly as the
   source reported them.

## Non-goals (first cut)

- Converting the cross-sectional models (`market_comparison`, the score, fair value, ranges).
  Every member of `core`, `holdings` and `benchmarks` trades in USD, foreign companies included
  (US listings and ADRs), and EDGAR fundamentals are in USD. D6 adds a guard rather than
  conversion.
- Non-USD listings (LSE, Euronext). Nothing in the DB trades in another currency yet, and
  buying one is what would trigger the schema work in D5.
- More FX pairs. The three stored pairs cover GBP, USD and EUR in every direction.
- Intraday session calendars (holidays, half-days). The gap detector already infers sessions
  from the data (`gaps.py`).

## What exists now (prod, checked 2026-12-19, read-only; aggregates only, this repo is public)

**Currencies:**
- All 114 `STK` rows and all 31 futures rows (`FUTROOT`/`FUT`/`CONTFUT`) have
  `currency = 'USD'`. The 3 `CASH` rows carry their quote currency: GBPUSD and EURUSD → USD,
  EURGBP → GBP.
- `trade` has **no currency column**: a trade is in its stock's `currency`. `commission_currency`
  is stored and is USD on every trade row. `cash_transaction.currency` is stored and is USD on
  every row. `opening_lot` has no currency, so it implicitly uses the stock's.
- The Flex report carries `currency` and `fxRateToBase` for each trade and cash row. The ingest
  keeps `currency` for cash rows only, and keeps `fxRateToBase` nowhere.
- `data_models/portfolio.py` works in a single implicit currency: `HOLDING_COLUMNS`,
  `CLOSED_COLUMNS` and `DIVIDEND_RECEIVED_COLUMNS` are all plain numbers.
- `stocks.country` is NULL for every `core` + `holdings` member, so it can't say which stocks
  are foreign.

**Time zones:**
- `price_bars.timestamp` is `TIMESTAMPTZ`, and every ingest path stores tz-aware instants (checked
  in Cycle 2 and again for FX daily bars in Cycle 6).
- Daily views are built on the **UTC day** in three places:
  - `utils/bars.resample_ohlcv` resamples hourly bars with pandas `'B'` on UTC timestamps
    (`Asset` daily/weekly/monthly);
  - `dividend_analysis._DAILY_CLOSES_SQL` takes the last hourly close per
    `(timestamp AT TIME ZONE 'UTC')::date` (reused by `market_comparison` and the dashboards);
  - `continuous._daily_volume` groups the roll's daily volume by `ts.date()` of UTC timestamps.
- For US equities (RTH 14:30–21:00 UTC) a session sits inside one UTC day, so this is correct
  today.
- For **FX** (Sunday 17:00 → Friday 17:00 New York) and **CME futures** (17:00 → 16:00 Chicago,
  i.e. 23:00 → 22:00 UTC in winter), a session crosses UTC midnight. A UTC day takes the first
  hour of the next session, and the "Friday" bar includes Sunday evening's hour.
- IB's own `'1 day'` FX bars (stored since Cycle 6) are already session days. Hourly bars
  resampled to days aren't.

## Decisions

### D1: base currency (**needs your call**)

- **(a) GBP, configurable.** A `ROSMERTA_BASE_CURRENCY` setting, default `GBP`, read by the
  portfolio layer and the CLI/dashboard. Native-currency (USD) figures stay available alongside.
- **(b) GBP, fixed.**
- **(c) Stay in USD.** Only show FX as context (e.g. what the book is worth in GBP today).

**Recommend (a).** Presumably you think in sterling (UK user, GBP pairs stored), and a setting
costs nothing. If the IB account's base currency is GBP, it also lines up with the statements.
**Question:** is the IB account's base currency GBP?

### D2: where conversion happens → **at analysis time; stored data stays native** (recommended, load-bearing)

Fetchers keep persisting what the source reported, in the source's currency. Only the analysis
layer converts, through `data_models/fx.py`. This keeps "fetchers persist, models compute",
means a rate correction never needs a data reload, and lets any figure be shown in either
currency. Converting at ingestion was rejected: it bakes one rate and one base into the rows.

### D3: which rate a figure uses (**needs your call**)

| Figure | Rate |
|---|---|
| A trade (cost of a buy, proceeds of a sell) and its commission | the rate **at the trade** |
| A dividend or other cash row | the rate on its **pay date** |
| A holding's market value / unrealised P&L | the rate **at the valuation time** (the same `as_of` as the price) |

Options for "the rate at the trade":
- **(a)** Our stored FX: the hourly GBPUSD bar at or just before the trade time, falling back to
  the daily close. Available back to 2020 hourly and 2016 daily. It's a midpoint, so it differs
  from IB's booked rate by the spread (a few basis points).
- **(b)** IB's own `fxRateToBase`, captured from Flex into a new `trade.fx_rate_to_base` column
  (and `cash_transaction.fx_rate_to_base`). This matches IB's statements to the penny, but needs
  a migration, an ingest change and a re-pull of history (saved XML or the 365-day Web Service
  window), and it only means anything if the account base is the chosen base currency.
- **(c)** (a) now, with (b) as a later refinement if the statements don't match closely enough.

**Recommend (c).** (a) needs no schema change and covers every trade since 2016, and the spread
error is small next to the FX moves being measured (GBPUSD ranged 1.22–1.38 over 2025–26, about 14%).

### D4: what the first cut converts → **the portfolio, with a price / FX split** (recommended)

- **Portfolio layer:** a `currency` argument in `data_models/portfolio.py` (default: native),
  and `Portfolio(conn, as_of, base=…)`, so every money column can come out in the base currency:
  - lots and closed slices get `*_base` columns;
  - holdings get `cost_basis_base`, `market_value_base` and `unrealized_base`;
  - realised P&L gets `realized_base` and `realized_net_base`;
  - fees and dividends received are converted at their own dates.
- **The split** for a held lot (q shares, bought at price p₀ and rate r₀, now p₁ and r₁):
  - base P&L = q·p₁·r₁ − q·p₀·r₀;
  - **price effect** = q·(p₁ − p₀)·r₁;
  - **FX effect** = q·p₀·(r₁ − r₀).
  - The two add up exactly. Realised slices use the sell's price and rate in place of p₁, r₁.
- **Reported as:** price and FX effect per holding and per closed slice, and summed in
  `summary()` ("of +x in GBP, y came from the dollar").
- **Surfacing:**
  - `rosmerta portfolio --db --currency GBP` (default: the D1 setting; `--currency USD` for native);
  - a currency toggle on the dashboard's Portfolio view, with the split shown in the
    Holdings and Closed trades tabs.
- **Missing rate** (a timestamp before the FX history starts, i.e. pre-2016): the base figures
  are NaN, flagged in `summary()`, and never 0. The same rule as missing prices.

### D5: currency metadata → **no schema change now; a rule, and a guard** (recommended)

- **Rule:** an amount is in its stock's `stocks.currency` unless the row carries its own
  currency (`cash_transaction.currency`, `trade.commission_currency`). The portfolio loader
  attaches a `currency` column to trades and lots from `stocks.currency`.
- **Guard:** if any row's currency isn't covered by the stored FX pairs (directly, inverted or
  crossed), the conversion raises a clear `KeyError`. `fx_rate` already does. It never falls back
  to 1.0.
- `trade.currency` (and `opening_lot.currency`) are added only when a non-USD listing is first
  bought, in its own migration. Until then, `stocks.currency` says it all. `stocks.country`
  stays as it is: it isn't needed for conversion.

### D6: cross-sectional models → **guard, don't convert** (recommended)

`market_comparison.load_comparison_data` checks that all members (and the benchmarks) share one
currency and **warns** if they don't (say, a GBP listing added to `core`), naming the odd ones
out. Averages across currencies would be silently wrong. Converting returns isn't needed while
everything is USD. A return series is currency-specific, so a GBP investor's view of a USD
stock is a separate, later question.

### D7: session-aware daily bars (**needs your call** on (b) vs (c))

The trading day per kind of instrument:

| sec_type | Trading day of a bar at instant *t* |
|---|---|
| `STK` | the New York date of *t* (`America/New_York`). The same as the UTC day for RTH bars, but correct for pre/post-market bars too. |
| `CASH` (FX) | the New York date of *t* + 7 h, so the day rolls at 17:00 New York (the FX convention, and how IB's daily FX bars are dated). |
| `FUT`, `CONTFUT` | the Chicago date of *t* + 7 h, so the day rolls at 17:00 Chicago (CME Globex; the 16:00–17:00 pause sits between days). |

Options for where the rule lives:
- **(a)** Keep UTC days everywhere. Simple and correct for equities, but wrong for FX and futures
  as shown above.
- **(b)** A `session_day(timestamps, sec_type)` helper in `utils/bars`, used by
  `resample_ohlcv` (with a `sec_type` argument; `Asset` passes its row's), by the daily-volume
  roll in `continuous.py`, and by a sec_type-aware version of the daily-closes SQL (`CASE` on
  `sec_type` with `AT TIME ZONE` per rule).
- **(c)** (b), plus an `exchange_tz` column on `stocks` so each row carries its own time zone and
  roll hour (for a future LSE or Euronext listing).

**Recommend (b).** It fixes FX and futures now with three small rules and no schema change.
(c) is the natural extension when a non-US listing arrives (it pairs with D5's trigger).
**Check:** resample stored hourly FX bars by the rule and compare with IB's stored daily bars
(closes should match to the pip on almost every day). For futures, compare a few `ES.c1`
days with CME's settlement-day boundaries.

### D8: weekly and monthly bars → **follow the session day** (recommended)

Weekly (`W-FRI`) and monthly (`BME`) resampling group *session days*, not UTC instants. FX's
Sunday-evening hour then belongs to Monday's day and the week ending that Friday, not the week
before. In `resample_ohlcv` this falls out of D7 (b): label each bar with its session day, then
resample the labels.

## Out of scope / later

- D3 (b): IB's `fxRateToBase` captured at ingestion, if the statements need to match exactly.
- D7 (c): an `exchange_tz` per stock, once a non-US listing exists.
- Converted cross-sectional views (a GBP investor's relative returns).
- FX-hedged vs unhedged comparisons, and the FX share of the dividend yield.

## Build plan

1. **Time zones (D7 b, D8):**
   - `utils/bars.session_day`;
   - `resample_ohlcv(…, sec_type=)`, with `Asset` passing its row's `sec_type`;
   - the sec_type-aware daily-closes SQL in `dividend_analysis`;
   - `continuous._daily_volume` on session days.
   - Tests on synthetic FX and futures hours around midnight UTC and the Sunday open.
   - Then the FX check (resampled hourly vs IB daily) and a look at `ES.c1` roll dates before
     and after.
   - **Hand-off:** this is the shared step with `Futures continuous series follow-ups`, whose
     session-aware daily bars it delivers.
2. **Portfolio in a base currency (D1–D5):**
   - the `ROSMERTA_BASE_CURRENCY` setting;
   - currency attached in the loaders;
   - `portfolio.py` base columns and the price/FX split;
   - `Portfolio(…, base=)`;
   - `summary()` totals and missing-rate flags.
   - Tests on synthetic trades with known rates (a USD gain wiped out by a falling dollar, and
     the reverse).
3. **Surfacing:** `portfolio --db --currency`, the dashboard toggle and split columns.
4. **Guard** (D6) in `load_comparison_data`, with a test.
5. Docs: CLAUDE.md (`data_models/fx.py`, portfolio, `utils/bars`), README, this doc's
   *Findings*, the board.

## Findings

### Build (2026-12-19)

1. **Trading days** (D7 b, D8), commit 3fb36a6.
   - What changed: `utils/bars.SESSION_RULES`, `session_day`, `session_date` and
     `session_day_sql`; `resample_ohlcv(…, sec_type=)` (with `Asset` passing its `sec_type`); the
     daily-close SQL in `dividend_analysis`; and `continuous._daily_volume` /
     `_find_roll_ts` on CME trading days.
   - Equities: daily closes over `core` are **identical** to the UTC-day version (161,790 rows,
     0 differences).
   - FX: daily closes built from hourly bars match IB's own daily bars within 0.0002 on
     **98.6%** of 5,346 pair-days (median difference 0). With the UTC day it was 55.1%.
   - ES 1-min: all 9 volume rolls move from 00:00 UTC to the 17:00 CT session open (22:00 or
     23:00 UTC), and the back-adjustment ratios change in the 4th decimal. **Rebuilt** on 2026-12-19 at
     bg's request (`futures continuous ES --bar-size '1 min'`, after a CSV backup in
     `db_exports/es_c1_1min_pre_session_rebuild_20261219.csv`). The new build has exactly the
     same 802,426 timestamps as the stored series, so the upsert left no stale rows. Bars in the
     roll hour now come from the next contract.
2. **Base-currency portfolio** (D1–D5), commit b04350f.
   - Code: `fx.base_currency`, `rate_series` and `rate_at`; `portfolio.lots_in_base`,
     `closed_in_base`, `holdings_in_base` and `cash_in_base`; `Portfolio(base=)` and
     `base_summary`. Closed slices keep `open_fees` / `close_fees`.
   - Prod (read-only, no figures recorded here because the repo is public): every holding,
     closed slice and cash row has a rate, and both splits add up exactly.
3. **Surfacing and guard** (D4, D6), commit 7a2b7a1.
   - `portfolio --db --currency` (default: the setting).
   - The dashboard Portfolio view's currency toggle.
   - `market_comparison.warn_mixed_currencies` in `load_comparison_data`.
   - Tests: `tests/test_session_day.py` (17) and `tests/test_portfolio_base.py` (13). Suite 671.

## Open questions

- **D1:** ~~base currency~~: (a), configurable. **bg then set the default to USD**
  (2026-12-19): with an all-USD book, `portfolio --db` shows the native view and the dashboard
  toggle shows only Native. `--currency GBP`, or `ROSMERTA_BASE_CURRENCY=GBP`, gives the sterling
  view with the split.
- **D3:** ~~rate source~~: (c), stored FX now, with IB's `fxRateToBase` as a later option.
- **D7:** ~~helper vs column~~: (b), the helper.
- **ES.c1 rebuild:** ~~waiting for bg~~: done 2026-12-19.

## Links

- Board: `RosmertaProject/vault/Dev-Items/Cross currency and timezone support.md`; `Futures
  continuous series follow-ups.md` (shares D7); Cycle 7 note.
- Code: `data_models/fx.py` (`fx_rate`, `convert`, `load_fx_closes`); `data_models/portfolio.py`
  (`fifo_match`, `holdings`, `realized_summary`, `dividends_received`, `Portfolio`);
  `utils/bars.py` (`resample_ohlcv`, `RESAMPLE_RULES`); `dividend_analysis.py`
  (`_DAILY_CLOSES_SQL`); `price_retrival/continuous.py` (`_daily_volume`);
  `price_retrival/trades_api.py` (Flex fields).
- Docs: `portfolio-analytics.md`, `futures.md` (sessions, `ES.c1`), CLAUDE.md (FX pairs note).
