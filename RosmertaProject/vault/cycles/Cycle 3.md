---
StartDate: 2026-11-11
EndDate: 2026-11-24
Version: "[[V1002]]"
Priority: 🔴
Status: ✅ Done
Dev Status:
DevStatus: Released
Cycle: "3"
ReviewCount: "1"
---

> [!success] Closed 2026-12-08: released as [[V1002]] (`main` @ `5b36354`, 260 tests)
> Ran two weeks past its 2026-11-24 window. **Delivered:** the sanity check and test audit; the in-flight Cycle 2 drafts (#11, #12, #13); prod data current again (prices, trades, fundamentals, and 10 years of IB-derived dividends); the Flex trade timezone fix; and, added mid-cycle, the whole [[Dividend Returns View]]. **Not delivered:** the schema reconcile (partly done), the directory reorg, incremental fetch, and portfolio analytics. All four move to [[Cycle 4]].
>
> **Retro.** Objectives 1 and 5 were met, 2 was partial, and 3 and 4 were missed. Restoring the data first was the right call, since nothing downstream works on four-month-old data, but it took the first week. The dividend view was then added on top of the plan rather than in place of something, so the consolidation items never started. Portfolio analytics has now been carried out of three cycles. For [[Cycle 4]]: fewer objectives, and new mid-cycle work replaces planned work explicitly instead of stacking on it.

# Cycle Objectives

Consolidate after two big feature cycles (futures + bar size) before building more, then land the carried-forward portfolio feature. Target version [[V1002]] (1.0.0.2).

1. **Prove the system still hangs together** after the `price_bars` migration — full sanity check + test audit.
2. **Make a fresh DB buildable** — finish reconciling `init.sql` with the live schema.
3. **Clear the oldest tech debt** — the rescoped directory reorg; incremental fetch on the remaining paths.
4. **Ship portfolio analytics** — the headline [[V1001]] objective that didn't make it (on correctly-timestamped trades).
5. **Land the in-flight Cycle 2 work** — review + merge draft PRs #11 and #13.

# Cycle Metadata

- **Version:** [[V1002]] (1.0.0.2)
- **Window:** 2026-11-11 → 2026-11-24 (two weeks)
- **Predecessor:** [[Cycle 2]] (V1.0.0.1, released 2026-10-31) · **Successor:** [[Cycle 4]]
- **Closed:** 2026-12-08, released as [[V1002]] ([[V 0003]]). PRs #11–#43 merged; tests 135 → 260.

# Dev Items in Cycle

> [!info] At close (2026-12-08) the four unticked items below moved to [[Cycle 4]].

## Land in-flight work:
- [ ] [[Reconcile DB schema - init migrations and scripts]] 🟡 — **→ [[Cycle 4]]**. Futures columns landed (PR #12); trades/positions + `watchlist_members` still missing from `init.sql`.

## Consolidate:
- [ ] [[Finish Directory Reorg]] 🔴 — **→ [[Cycle 4]]**, not started. `data-models/` vs `data_models.py` + the `time-periods.py` syntax error.
- [ ] [[Incremental Fetch and Dedup]] 🔴 — **→ [[Cycle 4]]**, not started. CLI paths, fundamentals skip, `fetch_log`, ticker dedupe.

## Data (pulled in 2026-11-12 from the sanity check):
- [x] [[Refresh stale equity prices and trades]] 🔴: **done 2026-11-18**. prices current (97/97, 2026-11-12); trades loaded 2026-11-17 (`trade` 21 → 39, to 2026-11-04); ABB/APGE/DOMO dropped from `core` 2026-11-17 (100 → 97). The refresh cadence moved to [[Cycle 4]] as [[Scheduled data refresh]] (with [[Headless IB]]).
- [x] [[Restore fundamentals and dividends in prod]] 🔴 — **done 2026-11-18**: fundamentals restored 2026-11-12 and corrected 2026-11-17 (85/97 stocks); dividends loaded 2026-11-18 from IB: 2,677 `ib_adjusted` rows for 82 of 97 `core` stocks (2016-11-22 → 2026-11-16); the other 15 pay no dividend. PFE 2025 = 4 × $0.43, KO 2025 = $2.04.
  - [x] [[EDGAR fundamentals extraction fixes]] 🟡 — code merged (PR #23). APGE/DOMO dropped from `core` 2026-11-17.
  - [x] [[Clean up and re-fetch corrected fundamentals]] 🟡 — done 2026-11-17: backed up, deleted the 63 stale FY rows, re-fetched 8 tickers, all checks pass.
  - [x] [[Dividends source and fetcher fixes]] 🔴 — done 2026-11-18. **IB only**: ex-dates + amounts derived from daily adjusted vs unadjusted closes (`source='ib_adjusted'`), PR #33 `9885b6a` + special-flag fix. 56 bad PFE EDGAR rows backed up and deleted; `core` loaded.

## Portfolio:
- [x] [[Flex Trade Timezone Fix]] 🟢 — PR #26 merged `a0abbee` (2026-11-17). Flex times are US/Eastern and are now stored as UTC; all 39 prod rows backfilled.
- [ ] [[Trades and Portfolio Analytics]] 🟡 — **→ [[Cycle 4]]**. Carried from [[Cycle 1]]. Design done (PR #32); **now depends on [[Dividends source and fetcher fixes]]** (dividends are part of the return; design Decision 6).

## Dividend returns view (added 2026-12-07):
Epic: [[Dividend Returns View]], a new Dash view for analysing potential dividend returns. **All six items done 2026-12-08** (PRs #36 → #42).
- [x] [[Dividend metrics layer]] 🔴: bulk loaders + pure, unit-tested metrics (yields, growth, streaks, payout/FCF cover, yield history, next ex-date estimate). Blocks every panel. **Done 2026-12-08**: merged as PR #37.
- [x] [[Dividend screener panel]] 🟡: AG Grid across a watchlist (default `dividends`). **Done 2026-12-08**: merged as PR #38.
- [x] [[Dividend stock drill-down]] 🟡: payment history, yield vs its 5y band, price with ex-dates. **Done 2026-12-08**: merged as PR #39.
- [x] [[Ex-dividend price behaviour]] 🟡: event study of the ex-date drop, recovery time and buy-before returns. **Done 2026-12-08**: merged as PR #40. Market-adjusted: drop ≈ 0.99× dividend, no buy-before edge.
- [x] [[Dividend income projector]] 🟡: $1,000 per ticker by default; income, payment calendar, N-year projection with/without reinvestment. **Done 2026-12-08**: merged as PR #41.
- [x] [[Dividend total-return split]] 🟢: price vs dividend share of return over a window. First to move out if time runs short. **Done 2026-12-08**: merged as PR #42.

## Done:
- [x] [[Full codebase sanity check and test audit]] — 2026-11-12. Fixed the `Market` crash (PR #18) and the trades/dividends stock lookup (PR #21); IB- and DB-side passes done.
- [x] [[IB backfill truncation on empty chunk]] — PR #11 merged `c657a8e` (2026-11-12).
- [x] [[Futures in the dashboard]] — PR #13 merged `52623ec` (2026-11-12).

## Also landed this cycle (outside the plan):
- PR #16 (`12d6f06`): forward-looking indicators `max_forward_gain` / `max_forward_drawdown` / `bars_to_target` + `docs/indicators.md`, salvaged from an uncommitted worktree. Advances [[Docs for using indicators]].
- Git cleanup: every stale worktree/branch removed; repo is down to `main`.
- Test suite: 135 → **195** passing (2026-11-18) → **260** at close (2026-12-08).
- 2026-11-18: checkout moved up from `~/dev/rosmerta_neo/rosmerta_prod` to `~/dev/rosmerta_neo`; `.venv` rebuilt, `rosmerta` zsh alias, Claude memory and the dev/home `CLAUDE.md` files updated.
