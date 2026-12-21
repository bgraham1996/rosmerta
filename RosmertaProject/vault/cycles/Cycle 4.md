---
StartDate: 2026-12-09
EndDate: 2026-12-22
Version: "[[V1003]]"
Priority: 🔴
Status: ✅ Done
Dev Status:
DevStatus: Released
Cycle: "4"
ReviewCount: "0"
---

# Cycle Objectives

> [!success] **Closed 2026-12-21** (board tidy; the note had been left In Progress). Every item was done by 2026-12-18 except [[Scheduled data refresh]], which moved to [[Cycle 6]] on 2026-12-18 and is now in [[Cycle 8]]. [[V1003]] marked released.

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
- **Rule overridden 2026-12-11 by bg:** the [[Price Models and Market Comparison]] epic (7 items in this cycle, 6 of them new; the composite score waits for [[Cycle 5]]) was added on top of the plan without swapping anything out. That more than doubles the open scope of a two-week holiday cycle, so expect a carry-over into [[Cycle 5]]. See [[2026-12-11 Price models added to Cycle 4]].

# Dev Items in Cycle

> [!info] Suggested order: reorg (an hour; clears the syntax error) → Headless IB → scheduler, then portfolio analytics while the scheduler beds in → incremental fetch → schema. If time runs short, the schema reconcile moves out first, then incremental fetch.

> [!summary] **Status 2026-12-18** (day 10 of 14): 12 of 13 items Done; only [[Scheduled data refresh]] is open.
> - [[Headless IB]] **Done** 2026-12-17, without the launch agent: bg starts the Gateway by hand, and IBC's restarts keep it up.
> - [[Scheduled data refresh]]: the agent runs nightly and the `pmset` wake is set. It isn't marked Done yet because the Gateway was down on 12-16 and 12-17, so those nights' prices were skipped.
> - [[Trades and Portfolio Analytics]]: **Done 2026-12-18.** Phase 3 (fees, cash dividends, older history) and opening lots built and loaded after bg's Flex changes; every holding reconciles with IB.
> - Epic [[Price Models and Market Comparison]] **Done** (closed by bg). The DCF is now its own Backlog item ("DCF fair-value method", linked from the epic).
> - **Pulled forward from [[Cycle 5]] on 2026-12-17:** [[Basic Valuation Model]] (score, CLI, Score tab), [[Price gap repair]] and the three small fixes are all Done.
> - `main` is pushed to GitHub at `50898ce`. 449 tests pass.

> [!summary] **Status 2026-12-14** (day 6 of 14)
> - **Unattended refresh: working.**
>   - IBC runs the Gateway (live login, read-only API). The Sunday cold restart worked on 2026-12-13.
>   - The refresh launch agent is installed. Its kickstart test passed (exit 0, all fresh); the first scheduled 22:35 run is 2026-12-14.
>   - The `holdings` watchlist is refreshed too.
> - **Portfolio analytics: built.** FIFO engine, `portfolio --db --reconcile`, `holdings` watchlist and the Dash view (phases 1, 2 and 4). Phase 3 needs the Flex changes below.
> - **Price models epic: all 7 items Done** (bg reviewed them 2026-12-15); the modules now live in `price_models/`.
> - **2026-12-15:** [[Incremental Fetch and Dedup]] done. [[Reconcile DB schema - init migrations and scripts]] done (the `align_with_create_bundle.sql` migration still to run on prod). Every engineering item in the cycle is now built; [[Cycle 5]] already holds the composite score.
> - **2026-12-15 board tidy:** 4 stale In Progress items re-filed (Data Refresh Workflows Done; the indicators docs, Feature Generation and the futures epic back to Backlog). [[Cycle 5]] drafted (2026-12-23 → 2027-01-05, [[V1004]]): composite score, portfolio phase 3, [[Price gap repair]] and three small fixes.
> - All of it is merged to `main` locally (30 commits ahead of `origin/main`; GitHub SSH failing, so not pushed). 387 tests pass.

> [!warning] Needs bg
> - ~~**`sudo pmset repeat wake MTWRF 22:30:00`.**~~ Set (`wakepoweron` weekdays 22:30, seen 2026-12-18).
> - **IB portal, Flex query 1571459:** widen the period, add `ibCommission`, add Cash Transactions (portfolio D3/D4/D6). ~~Done 2026-12-18.~~
> - **Browser check** of the Portfolio view (`uv run main.py dashboard`). Market vs Asset reviewed 2026-12-15.
> - **Reviews to mark Done:** Scheduled data refresh after a few clean nightly runs; ~~Headless IB~~ (Done 2026-12-17; the launch agent was dropped).
> - ~~Headless IB credentials + 2FA decision~~ (done 2026-12-11: live login, weekly tap Sunday 13:00). ~~Portfolio design decisions~~ (recommended defaults applied 2026-12-14; D3/D4/D6 completion waits on the Flex changes).

## Unattended refresh:
- [x] [[Headless IB]] 🔴: IBC auto-login and restart for the Gateway; prerequisite for the scheduler.
- [ ] [[Scheduled data refresh]] 🔴: launchd jobs for prices/trades (then fundamentals/futures), plus a last-bar-age check. Depends on [[Headless IB]]. *Moved to Cycle 6 on 2026-12-18 (bg).*
- [x] [[Incremental Fetch and Dedup]] 🟡: carried from [[Cycle 3]]. CLI `fetch`/`bulk price` paths, fundamentals skip, write + read `fetch_log` (the staleness check can use it), `set()` ticker dedupe. **Done 2026-12-15**: merged as `6e44d83`. `fetch price` / `bulk price` continue from the last stored bar when `--start` is omitted, sharing the date-range logic with `update_core`; watchlist tickers are de-duplicated. The per-period fundamentals skip was dropped on purpose (it saves no EDGAR request and would block restatements), and `fetch_log` was already written and read.

## Portfolio:
- [x] [[Trades and Portfolio Analytics]] 🔴: carried from [[Cycle 1]]. **Done 2026-12-18.** FIFO positions from `trade`, a read-only `Portfolio` analysis class, P&L + dividend income + total return, a Dash view. Could pre-fill the dividend Income tab from holdings.

## Consolidate:
- [x] [[Finish Directory Reorg]] 🟡: carried from [[Cycle 3]]. One home for the analysis layer (`data-models/` vs `data_models.py`); fix the `raise:` syntax error in `data-models/time-periods.py`. **Done 2026-12-08**: merged as PR #45 (`a0674de`). `data_models/` is now a package holding the stubs; both repo syntax errors fixed.
- [x] [[Reconcile DB schema - init migrations and scripts]] 🟢: carried from [[Cycle 3]]. Add `trade`/`transaction`/`transfer`/`position`, `watchlist_members`, `v_watchlists` and the missing dividend/fundamental columns to the fresh-create bundle; verify on a throwaway Postgres. First to move out if time runs short. **Done 2026-12-15**: merged as `e6807bf`. The fresh-create bundle (`init.sql` + `db/create/`) matches prod's schema, and `db/README.md` holds the rules. `align_with_create_bundle.sql` (3 small prod drifts) is still to be applied to prod.

## Market vs asset & price models (added 2026-12-11):
> [!info] Epic [[Price Models and Market Comparison]]; design `project/design/price-models.md`. Order: benchmarks → stats layer → relative metrics ∥ multiples → fair value → movement model → view. If time runs short, the movement model moves out first. Decided by bg 2026-12-11: benchmarks are SPY + XLV, the DCF is deferred, and the composite score ([[Basic Valuation Model]]) waits for [[Cycle 5]].

- [x] [[Benchmark and peer-average series]] 🔴: fetch SPY (+ XLV) into a `benchmarks` watchlist; equal-weight universe index; industry/sector peer indices with min-size fallback and leave-one-out.
- [x] [[Goals-Oriented Stats Layer]] 🔴: from the backlog. Per-asset stats (52-week range, average moves, realised vol) and the percentile-rank plumbing the rest reuses.
- [x] [[Asset vs market relative metrics]] 🔴: relative-strength line, excess return by window, beta/alpha/correlation, up/down capture, drawdown vs benchmark.
- [x] [[Valuation multiples history]] 🔴: point-in-time TTM fundamentals → daily P/E, P/S, P/FCF, P/B, EV/Sales; vs peer median and own 5-year history.
- [x] [[Fair-value price model]] 🟡: implied price band from peer and own-history multiples (DCF deferred by bg); upside to mid; light backtest.
- [x] [[Price movement range model]] 🟡: bootstrap expected-range cone (1/3/6 months), stretch-from-trend z-score, market-conditioned version, calibration.
- [x] [[Market vs Asset view]] 🟡: Dash view with Screener, Stock and Peers tabs; overlays added as the models land.