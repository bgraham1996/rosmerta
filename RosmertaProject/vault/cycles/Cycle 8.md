---
StartDate: 2026-12-21
EndDate: 2027-01-03
Version: "[[V1007]]"
Priority: 🔴
Status: 🟡 In Progress
Dev Status:
DevStatus: In Progress
Cycle: "8"
ReviewCount: "0"
---

# Cycle Objectives

> [!summary] **Status 2026-12-29** (day 9 of 14)
> - **Done:** [[Feature Generation Workflow]], [[Basic clustering analysis]].
> - **In progress:** [[Reliable Flex trades step]] (trades now run before prices; watching the nightly runs), [[XGBoost Model]] (added 2026-12-27; evaluator and `model drops` merged, wider universe waiting on bg) and [[Scheduled data refresh]] (needs nights with the Gateway up).
> - **Phase 1 built:** [[Futures in Asset and Market]] (hourly bars, navigation and four new markets left; moves to the backlog if not done by the end of the cycle).

**Planned 2026-12-21** (bg agreed the proposal: the main item, the extras and the cut order, and wants to start on the ML side now). [[Cycle 7]] closed the same day with all but the carry-over done.

1. **Feature sets** (main): [[Feature Generation Workflow]]. A registry of features in the indicator style, each spec pinned to one timeframe and parameter set, and named feature sets that recombine freely. Design doc first: `project/design/feature-sets.md` (decided 2026-12-22; phases 1–4 built 2026-12-23).
2. **First use:** [[Basic clustering analysis]] over the `v1` matrix at a date.
3. **Reliability:** [[Reliable Flex trades step]]. The trades step failed on 3 of the last 4 nights (IB's "could not be generated" throttle, probably IB's end-of-day processing around 17:30 New York). Fixing it lets [[Scheduled data refresh]] close.
4. **Futures in the analysis layer:** [[Futures in Asset and Market]].

# Cycle Metadata

- **Version:** [[V1007]] (1.0.0.7)
- **Window:** 2026-12-21 → 2027-01-03, over the holidays.
- **Predecessor:** [[Cycle 7]] (V1.0.0.6, closed 2026-12-21).
- **Carry-over from Cycle 7:** [[Scheduled data refresh]].
- **Rule from the Cycle 3 retro:** anything added mid-cycle replaces a named item here, which moves back to the backlog. Don't stack.

# Dev Items in Cycle

> [!info] Suggested order:
> 1. ~~bg answers the feature-set design calls~~ (all answered by 2026-12-22).
> 2. ~~Registry and specs, then the builder with the point-in-time test, then the v1 features and CLI~~ (done 2026-12-23).
> 3. The trades-step timing check can run alongside: it needs a couple of manual Flex requests at different times, at least 15 minutes apart.
> 4. Clustering on the v1 matrix.
> 5. Futures in Asset and Market.
>
> **Cut order if time runs short:** Futures in Asset and Market, then clustering. Labels (design phase 5) can wait for the XGBoost cycle.

> [!warning] Needs bg
> - **Futures in Asset and Market:** D11 (bar size for the new markets) in `project/design/futures-analysis.md`.
> - **XGBoost Model:** a decision on the plan to add about 400 stocks.
> - **Feature sets:** nothing; all design calls answered (2026-12-21/22).
> - **Scheduled data refresh:** keep the Gateway up on weeknights; `rosmerta health -q` in the morning.

## Feature sets (main):
- [x] [[Feature Generation Workflow]] 🟢 (done 2026-12-27): registry, `FeatureData`, point-in-time builder, the `v1` set and `rosmerta features`.

## First use:
- [x] [[Basic clustering analysis]] 🟡 (done 2026-12-23, dashboard view included): the `v1` matrix at a date, standardised, k-means / hierarchical; adds `scikit-learn`.

## Added mid-cycle:
- [ ] [[XGBoost Model]] 🟢 (2026-12-27): evaluator and drop model built; next is the wider-universe plan, waiting on bg.

## Reliability:
- [ ] [[Reliable Flex trades step]] 🔴: check the timing theory, move or reschedule the trades attempt, treat a soft throttle as a warning.
- [ ] [[Scheduled data refresh]] 🔴: carry-over; closes on clean nightly runs.

## Futures:
- [ ] [[Futures in Asset and Market]] 🟡: how `Asset` / `Market` read contracts and continuous series. First to cut.
