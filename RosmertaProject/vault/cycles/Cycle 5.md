---
StartDate: 2026-12-17
EndDate: 2026-12-18
Version: "[[V1004]]"
Priority: 🔴
Status: ✅ Done
Dev Status:
DevStatus: Released
Cycle: "5"
ReviewCount: "0"
---

# Cycle Objectives

> [!success] **Closed 2026-12-18, done early** (bg). Every item landed on 2026-12-17/18, before the planned window (2026-12-23 → 2027-01-05), which went to [[Cycle 6]] instead. The dates above are when the work actually happened. [[V1004]] is released.

> [!summary] **Status 2026-12-18, end of day: every item in the cycle is Done, before its 2026-12-23 start.** The three added items (CI, Move PostgreSQL Local, Fundamentals Gap Detection) all landed the same day. [[Scheduled data refresh]] moved to Cycle 6.
>
> Earlier the same day: 5 of the 6 items were **done early**, on 2026-12-17 inside [[Cycle 4]]: the score, gap repair and the three small fixes. [[Trades and Portfolio Analytics]] phase 3 was then finished on 2026-12-18 too, so the planned scope is all done and the three items added on 2026-12-18 are what's left. The Cycle 3 rule applies: anything added names what it replaces.
>
> **2026-12-18: three items added before the start** (bg; nothing is replaced, because the cycle hasn't begun and its planned scope is used up): [[Fundamentals Gap Detection]] as the main item, the first step of [[CI and Fetcher Test Coverage]], and finishing [[Move PostgreSQL Local]]. Suggested order: CI → Postgres defaults → fundamentals report → fetcher fixes → prod reload (after bg's D4 call). **Cut order:** the prod reload, then the fetcher fixes (the report alone still shows the holes).

**Original scope** (draft 2026-12-15, picked by bg), all done before the start: the composite score ([[Basic Valuation Model]]), portfolio analytics phase 3 ([[Trades and Portfolio Analytics]]), [[Price gap repair]], and the three small fixes. The checked items below have the details.

# Cycle Metadata

- **Version:** [[V1004]] (1.0.0.4)
- **Window:** 2026-12-23 → 2027-01-05 (two weeks, straight on from [[Cycle 4]], over the holidays). Expect less time than a normal cycle; the cut order is below.
- **Predecessor:** [[Cycle 4]] (V1.0.0.3, ends 2026-12-22).
- **Carry-over from Cycle 4:** none. [[Scheduled data refresh]] went to Cycle 6 instead (bg, 2026-12-18); [[Trades and Portfolio Analytics]] phase 3 finished 2026-12-18; [[Headless IB]] is done.
- **Rule from the Cycle 3 retro:** anything added mid-cycle replaces a named item, which moves back to the backlog.

# Dev Items in Cycle

> [!info] Suggested order: CI → Postgres defaults → fundamentals report → fetcher fixes → prod reload (after bg's D4 call). **Cut order if time runs short:** the prod reload, then the fetcher fixes (the report alone still shows the holes).

> [!warning] Needs bg
> - ~~**Flex query 1571459 in the IB portal**~~: done 2026-12-18 (token renewed, `ibCommission` and Cash Transactions added).
> - ~~**Shares with no buy row:**~~ transferred in from another broker; an approximate opening lot was added 2026-12-18.
> - ~~**Composite score:** review the factor set and weights~~ (done 2026-12-17).
> - ~~**Fundamentals:** answer D4 (how to reload prod) and D6 (foreign filers)~~: answered 2026-12-18 (a, a).

## Valuation:
- [x] [[Basic Valuation Model]] 🟢 — done early (2026-12-17): score, CLI and dashboard Score tab. (raise to 🔴 for this cycle?): design doc first (`project/design/valuation-model.md`), then factors from `price_models/` (multiples vs peers, fair-value upside, relative momentum, stretch), percentile-ranked, combined, with a CLI table and a dashboard view.

## Portfolio:
- [x] [[Trades and Portfolio Analytics]] 🔴: phase 3 only (D3 widen history, D4 commissions, D6 cash dividends received). Carried from [[Cycle 4]]. **Done 2026-12-18, before the cycle started** (merges `81da847`, `45cf66f`): commissions, cash dividends (received = entitled to the cent), older history from a saved report, and an opening lot for shares transferred in. Every holding reconciles with IB.

## Data quality:
- [x] [[Price gap repair]] 🟡 — done early (2026-12-17): gap detector over stored bars, `check gaps --list`, `--repair` through the IB path.

## Data quality (added 2026-12-18):
- [x] [[Fundamentals Gap Detection]] 🟡: `check fundamentals` report, then fix the fetcher's 52/53-week quarter labels and the year-to-date cash flow it discards, then reload prod. Design: `project/design/fundamentals-quality.md`. *Done early (2026-12-18): report, fetcher fixes and prod reload (D4 a, D6 a). Cash flow filled 32% → 100% of stored quarters; stocks with findings 95 → 27.*

## Tech debt (added 2026-12-18):
- [x] [[CI and Fetcher Test Coverage]] 🟡: first step only, a GitHub Actions `uv run pytest` workflow. Done early (2026-12-18): `.github/workflows/tests.yml`, first run green (run 50304062081, 1m13s).
- [x] [[Move PostgreSQL Local]] 🟡: finish it: localhost code defaults, the `server-*` aliases, a check with the LAN box off. *Done early (2026-12-18): localhost defaults, verified with the box off, aliases kept (bg). bg drops the old `stocks` DB on the Ubuntu box by hand later.*

## Small fixes:
- [x] [[RSI Divide-by-Zero Guard]] 🟢 (done early, 2026-12-17)
- [x] [[Asset get_growth Cache Inconsistency]] 🟢 (done early, 2026-12-17)
- [x] [[FetchResult Source Field Overloading]] 🟢 (done early, 2026-12-17)
