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

**Planned 2026-12-21** (bg agreed the proposal: the main item, the extras and the cut order, and wants to start on the ML side now). [[Cycle 7]] closed the same day with all but the carry-over done.

1. **Feature sets** (main): [[Feature Generation Workflow]]. A registry of features in the indicator style, each spec pinned to one timeframe and parameter set, and named feature sets that recombine freely. Design doc first: `project/design/feature-sets.md` (drafted 2026-12-21, waiting on bg's D5/D7/D8/D10).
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
> 1. ~~bg answers the feature-set design calls~~ (D7/D8/D10 done 2026-12-21; the targets calls D12/D13/D15 are open but only block design phase 5).
> 2. Registry and specs, then the builder with the point-in-time test, then the v1 features and CLI.
> 3. The trades-step timing check can run alongside: it needs a couple of manual Flex requests at different times, at least 15 minutes apart.
> 4. Clustering on the v1 matrix.
> 5. Futures in Asset and Market.
>
> **Cut order if time runs short:** Futures in Asset and Market, then clustering. Labels (design phase 5) can wait for the XGBoost cycle.

> [!warning] Needs bg
> - **Feature sets:** D7, D8, D10 answered 2026-12-21. Still open: the targets calls D12, D13 and D15 (they don't block the feature registry).
> - **Scheduled data refresh:** keep the Gateway up on weeknights; `rosmerta health -q` in the morning.

## Feature sets (main):
- [ ] [[Feature Generation Workflow]] 🟢: registry, `FeatureData`, point-in-time builder, the `v1` set and `rosmerta features`.

## First use:
- [ ] [[Basic clustering analysis]] 🟡: the `v1` matrix at a date, standardised, k-means / hierarchical; adds `scikit-learn`.

## Reliability:
- [ ] [[Reliable Flex trades step]] 🔴: check the timing theory, move or reschedule the trades attempt, treat a soft throttle as a warning.
- [ ] [[Scheduled data refresh]] 🔴: carry-over; closes on clean nightly runs.

## Futures:
- [ ] [[Futures in Asset and Market]] 🟡: how `Asset` / `Market` read contracts and continuous series. First to cut.
