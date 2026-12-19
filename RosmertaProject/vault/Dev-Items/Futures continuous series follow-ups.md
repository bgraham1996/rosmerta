---
FileType: 🚥 Dev Item
Type: Enhancement
Status: In Progress
Priority: 🟡
Bucket: analysis
Cycle: "7"
DependsOn: Futures contract aggregation and continuous series
StartDate:
EndDate:
tags:
---
> [!info] **2026-12-19: scheduled into [[Cycle 7]]** (bg). Session-aware daily bars and the persisted roll schedule first; the OI roll and sub-hourly series are first to cut.
# Summary
Follow-ups split out of [[Futures contract aggregation and continuous series]] (Done, [[Cycle 2]]). The `CONTFUT` series (`ES.c1`, volume roll + ratio back-adjustment) works and is live-verified; these extend it.

# Development Plan
- [ ] Persist the roll schedule (roll dates + adjustment ratios) to a table instead of recomputing on every rebuild.
- [ ] Open-interest–based roll as an alternative to the volume crossover.
- [ ] Second-month (`.c2`) continuous series.
- [x] Session-aware daily resampling for futures (~23h session, not the equity RTH day) — ties into [[Cross currency and timezone support]]. *(2026-12-19: `utils/bars.SESSION_RULES`, 17:00 CT roll, also used by the roll volume. `ES.c1` (1 min) was rebuilt with it the same day, after a CSV backup: 802,426 bars, same timestamps.)*
- [ ] Sub-hourly continuous series — `update_futures` currently skips the continuous rebuild for non-hourly bar sizes.

# Dependencies
##### Depends on
- [[Futures contract aggregation and continuous series]] (done).
##### Requires
- Raw contract bars in `price_bars` (incl. expired contracts via `include_expired`).

# Links
##### Relevant Docs
- `price_retrival/continuous.py`, `workflows/refresh_data/update_futures.py`, `project/design/futures.md`.
##### Prerequisite for
- [[Futures in Asset and Market]]
