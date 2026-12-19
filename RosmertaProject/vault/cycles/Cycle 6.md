---
StartDate: 2026-12-18
EndDate: 2026-12-19
Version: "[[V1005]]"
Priority: 🔴
Status: ✅ Done
Dev Status:
DevStatus: Released
Cycle: "6"
ReviewCount: "0"
---

# Cycle Objectives

> [!success] **Closed 2026-12-19, done early** (bg). Every planned and added item landed on 2026-12-18/19, before the planned window (2026-12-23 → 2027-01-05). The dates above are when the work actually happened. [[V1005]] is released. bg chose to start [[Cycle 7]] at once (2026-12-19 → 2027-01-01) rather than wait for the window.
>
> **Retro.**
> - **Delivered:** all 9 items. That's the hygiene chores, logging, the sector ETFs and Sector Moves view, the financials fixes with a prod reload and read-time metrics, FX data, and `health` / `init`.
> - **Carried to [[Cycle 7]]:** [[Scheduled data refresh]]. Its only open step is evidence (clean 22:35 runs with the Gateway left up), not code.
> - **What to change:** the cut order never came into play, because the scope fit inside two days. When a cycle finishes this early, pull the next one forward (done here) rather than stacking additions.

**Planned 2026-12-18** (bg picked the window, the main item and the extras; the order and cut line are suggestions). Cycle 6 takes over [[Cycle 5]]'s window because Cycle 5's whole scope was done before it started.

1. **Fundamentals you can build on** (main): [[Better financials coverage and processing]]. It picks up where [[Fundamentals Gap Detection]] stopped, with the gaps that reload left behind: bank revenue (MS), wider XBRL tag coverage with logging of unmapped tags, why DUK/PLD/SO stop at 2026-03-31, and derived metrics. The value pillar is the score's weakest, and these are its inputs.
2. **Operability:** [[Centralised Logging]] and a one-shot [[Health and Init Command]].
3. **Hygiene:** [[Prune pyproject Dependencies]], [[Add env.example]], [[Install process]]. CI now runs on every push, so these are cheap to check.
4. **Carry-over:** [[Scheduled data refresh]] closes after a few clean 22:35 runs with the Gateway left up (moved here on 2026-12-18).
5. **Added 2026-12-18, before the start** (bg): [[Exchange rate data acquisition]] (GBPUSD, EURUSD, EURGBP, daily and hourly, in `stocks`/`price_bars`) and a [[Sector movement dashboard view]] (sector moves and contributions from the existing tags, plus SPDR sector ETFs). Nothing is replaced, because the cycle hasn't started (the same call as Cycle 5's additions). It is now a full cycle for a holiday fortnight, so the cut order below matters.

> [!summary] **Status 2026-12-18, before the start:** five items done early: [[Centralised Logging]], the three hygiene chores ([[Prune pyproject Dependencies]], [[Add env.example]], [[Install process]]) and the [[Sector movement dashboard view]] (sector ETFs in `benchmarks` with full history, `price_models/sector_moves.py`, and the Sector Moves page, pushed as c3f6d95). [[Better financials coverage and processing]] is done too: fixes, prod reload, reports and read-time metrics. The filing parser follow-up went to [[Cycle 7]]. [[Exchange rate data acquisition]] is done as well (3 pairs, daily from 2016 and hourly from 2020). The [[Health and Init Command]] is done as well (`rosmerta health` / `rosmerta init`). **Only [[Scheduled data refresh]] is left**, and it closes on clean nightly runs with the Gateway up (`rosmerta health -q` is a quick morning check).

# Cycle Metadata

- **Version:** [[V1005]] (1.0.0.5)
- **Window:** 2026-12-23 → 2027-01-05 (two weeks over the holidays; expect less time than usual, see the cut order).
- **Predecessor:** [[Cycle 5]] (V1.0.0.4, all done early on 2026-12-17/18). [[Cycle 4]] runs to 2026-12-22.
- **Rule from the Cycle 3 retro:** anything added mid-cycle replaces a named item here, which moves back to the backlog. Don't stack.

# Dev Items in Cycle

> [!info] Suggested order:
> 1. Small chores (an afternoon; CI catches breakage).
> 2. Sector ETFs into `benchmarks` and their backfill, early, so the history is there when the view is built.
> 3. Centralised Logging.
> 4. Better financials: design doc, then the stale filers, bank revenue and tag logging, then derived metrics.
> 5. Exchange rates (schema, fetch, backfill, read helper).
> 6. The sector view.
> 7. The Health command.
>
> The FX and sector work need the Gateway, so they fit days it's up.
> **Cut order if time runs short:** derived metrics, then the Health command, then FX hourly bars (keep daily), then Install process.

> [!warning] Needs bg
> - **Better financials:** the item is broad, so its design doc will propose a first-cut scope. Review it before building.
> - **Scheduled data refresh:** leave the Gateway up overnight a few times so the 22:35 runs can come back clean.

## Data quality:
- [x] [[Better financials coverage and processing]] 🟡: design doc first (`project/design/financials-coverage.md`). Leads from the 2026-12-18 reload (`project/design/fundamentals-quality.md`, *Findings*):
  - MS has no revenue (banks tag net revenue differently).
  - DUK, PLD and SO end at 2026-03-31 even after a fresh fetch.
  - Unmapped-tag logging, so coverage gaps are visible.
  - Derived metrics (margins, growth) last.
  - Known limit: V's per-class EPS and shares aren't in companyfacts.

## Market data and views (added 2026-12-18):
- [x] [[Exchange rate data acquisition]] 🟡: `sec_type 'CASH'` rows (migration + create bundle), an IB `Forex` contract with `MIDPOINT` bars at `1 day` and `1 hour`, an `fx` watchlist in `refresh run`, and an `fx_rate()` helper that reads any direction or cross. First step of [[Cross currency and timezone support]].
- [x] [[Sector movement dashboard view]] 🟡: sector returns, contributions to the universe move, breadth and rebased lines by `sector` tag (96/97 tagged). Add XLK, XLF, XLE, XLI, XLB, XLU, XLP, XLY, XLRE and XLC to `benchmarks`.

## Operability:
- [x] [[Centralised Logging]] 🟡: one logging setup instead of `basicConfig` inside each fetcher.
- [x] [[Health and Init Command]] 🟡: one command for DB, Gateway and EDGAR reachability plus per-watchlist staleness. Reuse `gateway status` (`price_retrival/gateway.py`) and the `refresh status` freshness checks rather than rebuilding them.

## Hygiene:
- [x] [[Prune pyproject Dependencies]] 🟡: drop the stdlib backports (`argparse`, `dataclasses`, `pathlib`) and check `dotenv` vs `python-dotenv`.
- [x] [[Add env.example]] 🟢: a committed template of every variable (`DB_*`, `email`, `IB_FLEX_*`, `ROSMERTA_LOG_DIR`), placeholders only.
- [x] [[Install process]] 🟢: wire a `[project.scripts]` entry point or make the README honest about `uv run main.py`.

## Carry-over:
- [ ] [[Scheduled data refresh]] 🔴: no code left; it closes on clean nightly runs. **Carried to [[Cycle 7]]** (2026-12-19).
