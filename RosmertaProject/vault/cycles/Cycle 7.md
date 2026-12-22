---
StartDate: 2026-12-19
EndDate: 2027-01-01
Version: "[[V1006]]"
Priority: 🔴
Status: ✅ Done
Dev Status:
DevStatus: Released
Cycle: "7"
ReviewCount: "0"
---

# Cycle Objectives

> [!success] **Closed 2026-12-21, early** (bg moved on to [[Cycle 8]] to start the ML work). [[V1006]] is released.
> **Retro.**
> - **Delivered:** 5 of 6 items: cross currency and trading-day rules (USD base, GBP view with a price/FX split), the EDGAR filing fallback, indicator ergonomics and docs, and the futures follow-ups (stored roll schedule, `.c2` builder; ES.c2 not stored, by choice).
> - **Carried to [[Cycle 8]]:** [[Scheduled data refresh]]. Its trades step keeps failing on IB's side, so it now depends on the new [[Reliable Flex trades step]].
> - **What to change:** the refresh has been "evidence only" for three cycles. Give it a concrete code fix (the trades step) instead of waiting for clean nights.

**Planned 2026-12-19** (bg picked the window, the main item and the extras; the order and cut line are suggestions). bg chose to start straight away: [[Cycle 6]] closed early with its whole scope done.

1. **Currencies and time zones** (main): [[Cross currency and timezone support]]. It builds on the FX pairs that landed in Cycle 6 (`data_models/fx.py`).
   - **Design doc first** (`project/design/cross-currency.md`): where conversion happens (analysis-side, raw data stays as stored), which base currency (likely GBP for the portfolio), and what `stocks.currency` / trade currencies mean.
   - **Likely first cut:** the portfolio in a base currency (holdings, P&L and dividends at the rate in force), and per-exchange time zones for session-aware daily resampling. The daily-resampling part is shared with the futures follow-ups.
2. **Futures:** [[Futures continuous series follow-ups]]. Session-aware daily bars for the ~23h futures day come first, since they share the time-zone work. Then persist the roll schedule, and the second-month series.
3. **Indicators:** [[Market Indicator API Ergonomics]] (batch helpers, fail-fast parameter checks) and the last section of [[Docs for using indicators]].
4. **Data quality:** [[EDGAR filing fallback for lagging filers]]. Re-run `check fundamentals --filings` first, because the companyfacts lag may have cleared on its own.
5. **Carry-over:** [[Scheduled data refresh]] closes after a few clean 22:35 runs with the Gateway left up.

# Cycle Metadata

- **Version:** [[V1006]] (1.0.0.6)
- **Window:** 2026-12-19 → 2027-01-01, two weeks over the holidays, so expect less time than usual.
- **Predecessor:** [[Cycle 6]] (V1.0.0.5, closed 2026-12-19, all done early).
- **Carry-over from Cycle 6:** [[Scheduled data refresh]] (evidence only, no code).
- **Rule from the Cycle 3 retro:** anything added mid-cycle replaces a named item here, which moves back to the backlog. Don't stack.

# Dev Items in Cycle

> [!info] Suggested order:
> 1. ~~Check the EDGAR lag~~ (done 2026-12-19: **not cleared**; DUK/PLD/SO still end 2026-03-31 and CEG 2026-06-30 in companyfacts, though all four filed Q3 10-Qs with XBRL instances). ~~Build the fallback parser~~: done 2026-12-19 (`price_retrival/edgar_filings.py`; DUK/PLD/SO/CEG caught up in prod).
> 2. ~~The cross-currency design doc~~: drafted 2026-12-19 (`project/design/cross-currency.md`), waiting on bg's D1/D3/D7.
> 3. ~~Indicator ergonomics and docs~~: done 2026-12-19 (parameter checks, batch helpers, conn-first order, the three missing doc sections).
> 4. ~~Cross currency~~: done 2026-12-19. That covers trading days, the GBP portfolio with its price/FX split, and the guard; `ES.c1` was rebuilt with the new roll rule; the default base currency is USD (bg).
> 5. Futures follow-ups: ~~session-aware daily bars~~, ~~the persisted roll schedule~~, `.c2` built and the deferred months backfilled; **ES.c2 not stored, by choice** (bg, 2026-12-21). The OI roll and sub-hourly refresh are cut; keeping `.c2` current later is Fetch deferred futures months earlier (Backlog). **Only [[Scheduled data refresh]] is left in the cycle.**
>
> **Cut order if time runs short:** the open-interest roll and sub-hourly continuous series (futures), then `.c2`, then the indicator docs section, then the EDGAR fallback parser (keep the check).

> [!warning] Needs bg
> - **Cross currency:** review the design doc (base currency, where conversion happens) before building.
> - **Scheduled data refresh:** leave the Gateway up overnight a few times; `rosmerta health -q` in the morning shows whether the run came back clean.

## Currencies and time zones (main):
- [x] [[Cross currency and timezone support]] 🟡: design doc first (`project/design/cross-currency.md`), then the base-currency portfolio and per-exchange session time zones.

## Futures:
- [x] [[Futures continuous series follow-ups]] 🟡: session-aware daily bars, persisted roll schedule, `.c2`. The OI roll and sub-hourly series are the first to cut.

## Indicators:
- [x] [[Market Indicator API Ergonomics]] 🟡: `add_indicator_family` / `add_indicator_range`, a natural `add_indicators` signature, parameter validation at construction, FakeDB tests.
- [x] [[Docs for using indicators]] 🟢: the detailed `ema_arb`, `rsi_ema_cross` and `trading_days_offset_gain` sections in `docs/indicators.md`.

## Data quality:
- [x] [[EDGAR filing fallback for lagging filers]] 🟡: check whether the lag cleared, then the filing-instance parser for DUK, PLD, SO and CEG if needed.

## Carry-over:
- [ ] [[Scheduled data refresh]] 🔴: no code left; it closes on clean nightly runs. *Carried to [[Cycle 8]] on 2026-12-21.*
