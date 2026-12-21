---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Backlog
Priority: 🟢
Bucket: ingestion
Cycle:
DependsOn: "[[Futures continuous series follow-ups]]"
StartDate:
EndDate:
tags:
---
> [!info] 2026-12-21: filed from [[Futures continuous series follow-ups]] (bg chose not to store `ES.c2` for now). Only worth doing once something needs a second-month series.

# Summary
The nightly futures update fetches each contract only about 3 weeks before it becomes the front month. A second-month series (`ES.c2`) needs the next contract for the whole time it's second. On 2026-12-19 that took a 523-day 1-minute backfill (about 2 hours of paced IB requests) before `.c2` could even be built. Fetching the next contract alongside the front each night would keep `.c2` buildable without big catch-up runs.

# Development Plan
- [ ] `workflows/refresh_data/update_futures.py`: also fetch the contract after the front (incremental, same bar size) on each run.
- [ ] Keep it within IB pacing: one extra contract per root per night.
- [ ] Optionally rebuild `.c2` after `.c1` when it clears the coverage check (`MIN_DEEP_COVERAGE`).
- [ ] Note in `project/design/futures.md`: thinly traded deferred months leave minute gaps by nature, so `.c2` coverage stays under 100%.

# Dependencies
##### Depends on
- [[Futures continuous series follow-ups]] (`.c2` builder, `futures_roll`).
##### Requires
- IB Gateway; the futures data subscription.

# Links
##### Relevant Docs
- `price_retrival/continuous.py` (`build_and_store_continuous`, `MIN_DEEP_COVERAGE`), `workflows/refresh_data/update_futures.py`.
##### Prerequisite for
- Any calendar-spread or roll-yield work on `.c2`.
