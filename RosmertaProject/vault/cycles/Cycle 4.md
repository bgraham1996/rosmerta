---
StartDate: 2026-12-09
EndDate: 2026-12-22
Version: "[[V1003]]"
Priority: 🔴
Status: ⚪ Planned
Dev Status:
DevStatus: Planned
Cycle: "4"
ReviewCount: "0"
---

# Cycle Objectives

Make the data look after itself, then finally ship portfolio analytics. Target version [[V1003]] (1.0.0.3).

1. **Unattended refresh**: run IB Gateway headless and put the refreshes on a schedule, with a staleness check that flags a missed run. Prod sat four months stale before [[Cycle 3]], and prices have been frozen at 2026-11-12 since.
2. **Ship portfolio analytics**: realized/unrealized P&L, holdings and dividend income on the 39 Flex trades. Carried out of [[Cycle 1]], [[Cycle 2]] and [[Cycle 3]]; nothing technical blocks it now.
3. **Close the small consolidation debts**: the leftover directory reorg and the rest of the `init.sql` reconcile, so a fresh DB builds.
4. **Market vs asset, and price models** (added 2026-12-11): benchmark and peer averages to compare each stock against, relative and valuation metrics, a fair-value band from the financials and an expected-range cone from price movements. Epic: [[Price Models and Market Comparison]].

# Cycle Metadata

- **Version:** [[V1003]] (1.0.0.3)
- **Window:** 2026-12-09 → 2026-12-22 (two weeks; runs into the holidays, so the scope is deliberately small)
- **Predecessor:** [[Cycle 3]] (V1.0.0.2, released 2026-12-08)
- Opened 2026-11-18 as a placeholder for [[Headless IB]] and [[Scheduled data refresh]]; planned in full at the [[Cycle 3]] close on 2026-12-08, taking its four unfinished items.
- **Rule from the Cycle 3 retro:** anything added mid-cycle replaces a named item here, which moves back to the backlog. Don't stack.
- **Rule overridden 2026-12-11 by bg:** the [[Price Models and Market Comparison]] epic (8 items, 6 of them new) was added on top of the plan without swapping anything out. That more than doubles the open scope of a two-week holiday cycle, so expect a carry-over into [[Cycle 5]]. See [[2026-12-11 Price models added to Cycle 4]].

# Dev Items in Cycle

> [!info] Suggested order: reorg (an hour; clears the syntax error) → Headless IB → scheduler, then portfolio analytics while the scheduler beds in → incremental fetch → schema. If time runs short, the schema reconcile moves out first, then incremental fetch.

> [!warning] Needs bg
> - [[Headless IB]]: IB credentials for IBC (kept out of the repo) and a decision on how 2FA / the weekly re-auth is handled.
> - [[Trades and Portfolio Analytics]]: confirm design decisions 1–6 in `project/design/portfolio-analytics.md`. Decisions 3 and 4 need Flex query changes in the IB portal (pre-2026 history for opening positions; a commission field).
> - [[Price Models and Market Comparison]]: confirm decisions D1–D7 and the three questions in `project/design/price-models.md` (benchmark ETFs, whether the DCF is in scope, whether the composite score is this cycle's stretch goal).

## Unattended refresh:
- [ ] [[Headless IB]] 🔴: IBC auto-login and restart for the Gateway; prerequisite for the scheduler.
- [ ] [[Scheduled data refresh]] 🔴: launchd jobs for prices/trades (then fundamentals/futures), plus a last-bar-age check. Depends on [[Headless IB]].
- [ ] [[Incremental Fetch and Dedup]] 🟡: carried from [[Cycle 3]]. CLI `fetch`/`bulk price` paths, fundamentals skip, write + read `fetch_log` (the staleness check can use it), `set()` ticker dedupe. The scheduled price job already fetches incrementally via `update_core.py`, so this isn't blocking.

## Portfolio:
- [ ] [[Trades and Portfolio Analytics]] 🔴: carried from [[Cycle 1]]. FIFO positions from `trade`, a read-only `Portfolio` analysis class, P&L + dividend income + total return, a Dash view. Could pre-fill the dividend Income tab from holdings.

## Consolidate:
- [x] [[Finish Directory Reorg]] 🟡: carried from [[Cycle 3]]. One home for the analysis layer (`data-models/` vs `data_models.py`); fix the `raise:` syntax error in `data-models/time-periods.py`. **Done 2026-12-08**: merged as PR #45 (`a0674de`). `data_models/` is now a package holding the stubs; both repo syntax errors fixed.
- [ ] [[Reconcile DB schema - init migrations and scripts]] 🟢: carried from [[Cycle 3]]. Add `trade`/`transaction`/`transfer`/`position`, `watchlist_members`, `v_watchlists` and the missing dividend/fundamental columns to the fresh-create bundle; verify on a throwaway Postgres. First to move out if time runs short.

## Market vs asset & price models (added 2026-12-11):
> [!info] Epic [[Price Models and Market Comparison]]; design `project/design/price-models.md`. Order: benchmarks → stats layer → relative metrics ∥ multiples → fair value → movement model → view, with the composite score as the stretch goal. If time runs short, cut from the bottom: the composite score goes first, then the movement model.

- [ ] [[Benchmark and peer-average series]] 🔴: fetch SPY (+ XLV) into a `benchmarks` watchlist; equal-weight universe index; industry/sector peer indices with min-size fallback and leave-one-out.
- [ ] [[Goals-Oriented Stats Layer]] 🔴: from the backlog. Per-asset stats (52-week range, average moves, realised vol) and the percentile-rank plumbing the rest reuses.
- [ ] [[Asset vs market relative metrics]] 🔴: relative-strength line, excess return by window, beta/alpha/correlation, up/down capture, drawdown vs benchmark.
- [ ] [[Valuation multiples history]] 🔴: point-in-time TTM fundamentals → daily P/E, P/S, P/FCF, P/B, EV/Sales; vs peer median and own 5-year history.
- [ ] [[Fair-value price model]] 🟡: implied price band from peer and own-history multiples (DCF deferred, per D5); upside to mid; light backtest.
- [ ] [[Price movement range model]] 🟡: bootstrap expected-range cone (1/3/6 months), stretch-from-trend z-score, market-conditioned version, calibration.
- [ ] [[Market vs Asset view]] 🟡: Dash view with Screener, Stock and Peers tabs; overlays added as the models land.
- [ ] [[Basic Valuation Model]] 🟢: from the backlog, the **stretch goal**. A transparent composite score built from the factors above.
