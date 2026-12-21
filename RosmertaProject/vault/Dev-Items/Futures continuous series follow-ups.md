---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Done
Priority: 🟡
Bucket: analysis
Cycle: "7"
DependsOn: Futures contract aggregation and continuous series
StartDate:
EndDate: 2026-12-21
tags:
---
> [!info] 2026-12-21: **Done** (bg agreed with the recommendation).
> - **Deferred-month backfill:** 1-minute bars fetched for ES's deferred months (523 contract-days plus 10 join days).
> - **`.c2` joins:** all 9 now share a bar, with ratios of 1.006–1.013.
> - **ES.c2 not stored, by choice:** the deferred contracts didn't trade in about a third of minutes (54–99% coverage per window). Nothing reads a `.c2` yet, and it rebuilds in about a minute when something does: `futures continuous ES --bar-size '1 min' --depth 2 --min-coverage …`.
> - **Kept:** the code, the stored `ES.c1` roll schedule and the raw contract bars.
> - **Cut** (left unticked below): the open-interest roll and the sub-hourly nightly rebuild.
> - **Keeping a `.c2` current later** would need deferred months fetched earlier: [[Fetch deferred futures months earlier]] (Backlog).
> [!todo] 2026-12-19: **roll schedule stored, `.c2` built; OI roll and sub-hourly refresh cut.**
> - `futures_roll` table (migration applied to prod). `.c1` builds reuse stored rolls; `futures rolls ES --bar-size '1 min'` lists the 9 ES rolls. `ES.c1` was rebuilt and is unchanged.
> - `futures continuous --depth 2` builds `.c2` on `.c1`'s dates, with a coverage guard.
> - **ES.c2 is data-blocked:** each deferred contract's 1-min history starts only about 3 weeks before it became front, so coverage is 14–41% on 9 of 10 windows. A first build stored a gappy series; I removed it (211,981 bars, 9 rolls) and added the guard.
> - **Next step for .c2:** fetch the deferred contracts further back (1-min is about 1 request a day per contract, so several hours with IB pacing; hourly is cheap), or build `.c2` at 1 hour after an hourly backfill. bg's call.
> - 8 tests; suite 689.
> [!info] **2026-12-19: scheduled into [[Cycle 7]]** (bg). Session-aware daily bars and the persisted roll schedule first; the OI roll and sub-hourly series are first to cut.
# Summary
Follow-ups split out of [[Futures contract aggregation and continuous series]] (Done, [[Cycle 2]]). The `CONTFUT` series (`ES.c1`, volume roll + ratio back-adjustment) works and is live-verified; these extend it.

# Development Plan
- [x] Persist the roll schedule (roll dates + adjustment ratios) to a table instead of recomputing on every rebuild. *(2026-12-19: `futures_roll`; builds reuse stored rolls, `--recompute-rolls` rebuilds; ES.c1 1-min schedule stored, 9 rolls)*
- [ ] Open-interest–based roll as an alternative to the volume crossover. *(cut from Cycle 7: first on the cut list)*
- [x] Second-month (`.c2`) continuous series. *(2026-12-19: `--depth 2`, on .c1's roll dates; stored only at ≥ 80% coverage per window. **ES.c2 built, not stored, by choice** (bg, 2026-12-21): see the note at the top.)*
- [x] Session-aware daily resampling for futures (~23h session, not the equity RTH day) — ties into [[Cross currency and timezone support]]. *(2026-12-19: `utils/bars.SESSION_RULES`, 17:00 CT roll, also used by the roll volume. `ES.c1` (1 min) was rebuilt with it the same day, after a CSV backup: 802,426 bars, same timestamps.)*
- [ ] Sub-hourly continuous series — `update_futures` currently skips the continuous rebuild for non-hourly bar sizes. *(cut from Cycle 7; the CLI builds 1-min series by hand)*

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
