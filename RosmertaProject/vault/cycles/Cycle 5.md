---
StartDate: 2026-12-23
EndDate: 2027-01-05
Version: "[[V1004]]"
Priority: 🔴
Status: ⚪ Planned
Dev Status:
DevStatus: Planned
Cycle: "5"
ReviewCount: "0"
---

# Cycle Objectives

> [!summary] **Status 2026-12-18** (before the start): 5 of the 6 items were **done early**, on 2026-12-17 inside [[Cycle 4]]: the score, gap repair and the three small fixes. [[Trades and Portfolio Analytics]] phase 3 was then finished on 2026-12-18 too, so the planned scope is all done and the three items added on 2026-12-18 are what's left. The Cycle 3 rule applies: anything added names what it replaces.
>
> **2026-12-18: three items added before the start** (bg; nothing is replaced, because the cycle hasn't begun and its planned scope is used up): [[Fundamentals Gap Detection]] as the main item, the first step of [[CI and Fetcher Test Coverage]], and finishing [[Move PostgreSQL Local]]. Suggested order: CI → Postgres defaults → fundamentals report → fetcher fixes → prod reload (after bg's D4 call). **Cut order:** the prod reload, then the fetcher fixes (the report alone still shows the holes).

**Draft, 2026-12-15.** Scope picked by bg; the order and cut line below are suggestions.

1. **Rank the universe**: the composite score ([[Basic Valuation Model]]), one transparent, sortable attractiveness number per stock built from the price-model factors, with per-factor contributions shown. Promised to this cycle on 2026-12-11.
2. **Finish portfolio analytics**: phase 3 of [[Trades and Portfolio Analytics]] (commissions, cash dividends received, the full trade history), **if** bg has made the Flex query changes by the start date.
3. **Data you can trust**: [[Price gap repair]], so holes in stored price series are found and refilled.
4. **Small fixes**: [[RSI Divide-by-Zero Guard]], [[Asset get_growth Cache Inconsistency]], [[FetchResult Source Field Overloading]].

# Cycle Metadata

- **Version:** [[V1004]] (1.0.0.4)
- **Window:** 2026-12-23 → 2027-01-05 (two weeks, straight on from [[Cycle 4]], over the holidays). Expect less time than a normal cycle; the cut order is below.
- **Predecessor:** [[Cycle 4]] (V1.0.0.3, ends 2026-12-22).
- **Carry-over from Cycle 4** (decided at its close): [[Trades and Portfolio Analytics]] (phase 3, blocked on the Flex changes); [[Headless IB]] and [[Scheduled data refresh]] if they haven't had their clean nightly runs yet.
- **Rule from the Cycle 3 retro:** anything added mid-cycle replaces a named item, which moves back to the backlog.

# Dev Items in Cycle

> [!info] Suggested order: small fixes first (an afternoon, warms up the cycle) → composite score design doc → score → gap repair. Portfolio phase 3 slots in whenever the Flex changes land. **Cut order if time runs short:** gap repair, then portfolio phase 3, then the score's dashboard view (the CLI table alone is enough).

> [!warning] Needs bg
> - ~~**Flex query 1571459 in the IB portal**~~: done 2026-12-18 (token renewed, `ibCommission` and Cash Transactions added).
> - ~~**Shares with no buy row:**~~ transferred in from another broker; an approximate opening lot was added 2026-12-18.
> - ~~**Composite score:** review the factor set and weights~~ (done 2026-12-17).
> - **Fundamentals:** answer D4 (how to reload prod) and D6 (foreign filers) in `project/design/fundamentals-quality.md` before phase 3.

## Valuation:
- [x] [[Basic Valuation Model]] 🟢 — done early (2026-12-17): score, CLI and dashboard Score tab. (raise to 🔴 for this cycle?): design doc first (`project/design/valuation-model.md`), then factors from `price_models/` (multiples vs peers, fair-value upside, relative momentum, stretch), percentile-ranked, combined, with a CLI table and a dashboard view.

## Portfolio:
- [x] [[Trades and Portfolio Analytics]] 🔴: phase 3 only (D3 widen history, D4 commissions, D6 cash dividends received). Carried from [[Cycle 4]]. **Done 2026-12-18, before the cycle started** (merges `81da847`, `45cf66f`): commissions, cash dividends (received = entitled to the cent), older history from a saved report, and an opening lot for shares transferred in. Every holding reconciles with IB.

## Data quality:
- [x] [[Price gap repair]] 🟡 — done early (2026-12-17): gap detector over stored bars, `check gaps --list`, `--repair` through the IB path.

## Data quality (added 2026-12-18):
- [ ] [[Fundamentals Gap Detection]] 🟡: `check fundamentals` report, then fix the fetcher's 52/53-week quarter labels and the year-to-date cash flow it discards, then reload prod. Design: `project/design/fundamentals-quality.md`.

## Tech debt (added 2026-12-18):
- [ ] [[CI and Fetcher Test Coverage]] 🟡: first step only, a GitHub Actions `uv run pytest` workflow.
- [ ] [[Move PostgreSQL Local]] 🟡: finish it: localhost code defaults, the `server-*` aliases, a check with the LAN box off.

## Small fixes:
- [x] [[RSI Divide-by-Zero Guard]] 🟢 (done early, 2026-12-17)
- [x] [[Asset get_growth Cache Inconsistency]] 🟢 (done early, 2026-12-17)
- [x] [[FetchResult Source Field Overloading]] 🟢 (done early, 2026-12-17)
