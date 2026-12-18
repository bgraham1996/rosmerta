---
StartDate: 2026-12-23
EndDate: 2027-01-05
Version: "[[V1005]]"
Priority: 🔴
Status: ⚪ Planned
Dev Status:
DevStatus: Planned
Cycle: "6"
ReviewCount: "0"
---

# Cycle Objectives

**Planned 2026-12-18** (bg picked the window, the main item and the extras; the order and cut line are suggestions). Cycle 6 takes over [[Cycle 5]]'s window because Cycle 5's whole scope was done before it started.

1. **Fundamentals you can build on** (main): [[Better financials coverage and processing]]. It picks up where [[Fundamentals Gap Detection]] stopped, with the gaps that reload left behind: bank revenue (MS), wider XBRL tag coverage with logging of unmapped tags, why DUK/PLD/SO stop at 2026-03-31, and derived metrics. The value pillar is the score's weakest, and these are its inputs.
2. **Operability:** [[Centralised Logging]] and a one-shot [[Health and Init Command]].
3. **Hygiene:** [[Prune pyproject Dependencies]], [[Add env.example]], [[Install process]]. CI now runs on every push, so these are cheap to check.
4. **Carry-over:** [[Scheduled data refresh]] closes after a few clean 22:35 runs with the Gateway left up (moved here on 2026-12-18).

# Cycle Metadata

- **Version:** [[V1005]] (1.0.0.5)
- **Window:** 2026-12-23 → 2027-01-05 (two weeks over the holidays; expect less time than usual, see the cut order).
- **Predecessor:** [[Cycle 5]] (V1.0.0.4, all done early on 2026-12-17/18). [[Cycle 4]] runs to 2026-12-22.
- **Rule from the Cycle 3 retro:** anything added mid-cycle replaces a named item here, which moves back to the backlog. Don't stack.

# Dev Items in Cycle

> [!info] Suggested order: small chores first (an afternoon; they warm up the cycle and CI catches breakage) → Centralised Logging (the financials work then logs unmapped tags through it) → Better financials: design doc, then the stale filers, bank revenue and tag logging, then derived metrics → Health command.
> **Cut order if time runs short:** derived metrics, then the Health command, then Install process.

> [!warning] Needs bg
> - **Better financials:** the item is broad, so its design doc will propose a first-cut scope. Review it before building.
> - **Scheduled data refresh:** leave the Gateway up overnight a few times so the 22:35 runs can come back clean.

## Data quality:
- [ ] [[Better financials coverage and processing]] 🟡: design doc first (`project/design/financials-coverage.md`). Leads from the 2026-12-18 reload (`project/design/fundamentals-quality.md`, *Findings*):
  - MS has no revenue (banks tag net revenue differently).
  - DUK, PLD and SO end at 2026-03-31 even after a fresh fetch.
  - Unmapped-tag logging, so coverage gaps are visible.
  - Derived metrics (margins, growth) last.
  - Known limit: V's per-class EPS and shares aren't in companyfacts.

## Operability:
- [ ] [[Centralised Logging]] 🟡: one logging setup instead of `basicConfig` inside each fetcher.
- [ ] [[Health and Init Command]] 🟡: one command for DB, Gateway and EDGAR reachability plus per-watchlist staleness. Reuse `gateway status` (`price_retrival/gateway.py`) and the `refresh status` freshness checks rather than rebuilding them.

## Hygiene:
- [ ] [[Prune pyproject Dependencies]] 🟡: drop the stdlib backports (`argparse`, `dataclasses`, `pathlib`) and check `dotenv` vs `python-dotenv`.
- [ ] [[Add env.example]] 🟢: a committed template of every variable (`DB_*`, `email`, `IB_FLEX_*`, `ROSMERTA_LOG_DIR`), placeholders only.
- [ ] [[Install process]] 🟢: wire a `[project.scripts]` entry point or make the README honest about `uv run main.py`.

## Carry-over:
- [ ] [[Scheduled data refresh]] 🔴: no code left; it closes on clean nightly runs.
