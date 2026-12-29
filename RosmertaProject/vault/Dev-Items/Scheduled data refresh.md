---
FileType: 🚥 Dev Item
Type: Feature
Status: In Progress
Priority: 🔴
Bucket: ingestion
Cycle: "8"
DependsOn: Headless IB
StartDate:
EndDate:
tags:
---
> [!info] **2026-12-29 board sync: still no clean scheduled night.** On 12-21 to 12-25 and 12-28 the Gateway was down at 22:35, so prices were skipped; trades worked every time. A manual price run on 12-27 caught up to 12-24. The lost-connection fix (`2f940f6`) hasn't had a scheduled run with the Gateway up yet; tonight (12-29) could be the first, since bg has started it.
> [!info] **2026-12-21: carried to [[Cycle 8]]** ([[Cycle 7]] closed). Runs since the last note: 12-15 prices ✓ trades ✗ (Flex "could not be generated"); 12-16 and 12-17 Gateway down, prices skipped (12-17 trades ✗, token expired, since renewed); 12-18 prices ✓ trades ✗ ("could not be generated" on all 7 tries). So a clean night now also needs [[Reliable Flex trades step]].
> [!info] **2026-12-19: carried to [[Cycle 7]]** ([[Cycle 6]] closed early). Still no code left. It closes after a few clean 22:35 runs with the Gateway up; `rosmerta health -q` is the quick morning check. The last plan box mentions the LAN DB box, which is no longer involved: Postgres moved to the Mac on 2026-12-15.
> [!info] **2026-12-18: moved to Cycle 6** (bg), skipping [[Cycle 5]]. Still In Progress: it closes after a few clean 22:35 runs with the Gateway left up.

> [!info] **2026-12-18 board sync:**
> - **The `pmset` wake is set:** `pmset -g sched` shows `wakepoweron at 10:30PM weekdays only`, so "To finish" step 1 is done.
> - The refresh launch agent (`com.rosmerta.refresh.plist`) is still loaded and has run every weekday since. Results from `refresh.jsonl`: 2026-12-15 ✓ prices and trades. 2026-12-16 and 12-17: **the Gateway was down, so prices were skipped**, but trades worked on 12-16 and the Flex download failed on 12-17.
> - **What changed:** [[Headless IB]] went Done on 2026-12-17 *without* its launch agent, because bg starts the Gateway by hand. So a night's prices now depend on the Gateway having been started. Skipping when it's down is the designed behaviour, and the staleness check flags it after 2 business days.
> - **Left:** a clean run of the week with the Gateway up, then Done.

> [!info] Split out of [[Refresh stale equity prices and trades]] on 2026-11-18, where it was the "decide on a cadence" step. Scheduled into [[Cycle 4]] with [[Headless IB]]: the Gateway's manual login is what has kept this off the board.

> [!info] 2026-12-11: [[Headless IB]] is done apart from confirming over the next login and the first Sunday. The Gateway runs under IBC with a read-only API, and `rosmerta gateway status -q` (exit 0/1/2) is the pre-flight check for the price job.
> - **bg decided:** the Mac wakes on **weekdays at 22:30** UK time, after the US close at 21:00. Set with `sudo pmset repeat wake MTWRF 22:30:00`, run by bg since it needs admin.
> - So the price job can run from about 22:35, well clear of IBC's 23:45 daily restart.

> [!todo] **2026-12-11: built and run once for real; install waits on the merge** (branch `worktree-scheduled-refresh`, on top of `worktree-headless-ib`).
> - **Code:**
>   - `workflows/refresh_data/scheduled.py` plus `rosmerta refresh run` / `refresh status`: Gateway pre-flight → prices for `core` + `benchmarks` → **one** Flex trades attempt → staleness.
>   - Each run is logged as JSON lines to `~/Library/Logs/rosmerta/refresh.jsonl`.
>   - `ops/launchd/com.rosmerta.refresh.plist.example`: weekdays 22:35 under `caffeinate -i`, plus a runbook.
>   - Tests: `tests/test_scheduled_refresh.py` (12); suite 367 passing.
> - **First real run** (13:25–13:34 UTC, this branch's code against prod):
>   - Gateway OK.
>   - **13,182 bars written across 99 tickers in 8 min, no errors.** 96 of 97 `core` and both benchmarks are now current to 2026-12-10, ending the freeze at 2026-11-12.
>   - Trades: one Flex attempt, 0 new, 39 already stored.
>   - Staleness: **`core` still stale because of one ticker**, **TECH**. IB now answers `Error 200: No security definition` for it (most likely a ticker change, acquisition or delisting after 2026-11-12). Needs bg: update the symbol or retire it from `core`.
>   - A small bug was found and fixed: a trades success in the current run now counts as fresh.
> - **2026-12-13:**
>   - bg retired **TECH from `core`**, applied with `db/db_scripts/retire_tech_from_core.sql`. One row removed; the restore statement is in the script. TECH keeps its price history and its `dividends` membership.
>   - `core` now has 96 members, and `refresh status` reports everything fresh: `core` and `benchmarks` to 2026-12-10, trades refreshed 2026-12-11.
>   - bg chose to merge the branches to `main` locally.
> - **2026-12-14: the launch agent is installed and live** (bg's OK). `~/Library/LaunchAgents/com.rosmerta.refresh.plist` is loaded with `launchctl bootstrap` and runs the main checkout on weekdays at 22:35. Undo: `launchctl bootout gui/$(id -u)/com.rosmerta.refresh` and delete the plist.
>   - **Test run** (`launchctl kickstart`, 11:42–11:51 UTC): exit 0, every step ✓. 1,374 bars across 98 tickers (96 `core` + 2 benchmarks, now to 2026-12-11); trades 0 new / 39 stored; staleness all fresh.
>   - **Log fix:** that run's `refresh.err.log` held ~2,100 ib_insync INFO lines (~400 KB), including portfolio and account lines. `refresh run` now sets `ib_insync` to WARNING (`scheduled.quiet_ib_logging`). A check run on `benchmarks` gave 14 stderr lines, no ib_insync lines and no account ids. IB errors still show.
> - **2026-12-14:** the `holdings` watchlist was added to the default lists (`core`, `benchmarks`, `holdings`), so held names outside `core` (OKLO) are refreshed too.
> - **Also 2026-12-14:** fixed a silent failure in `ib_api.get_hourly_bars`. A DB save error used to be reported as "empty" and the price step showed ✓; it now raises, and the step reports an error.
> - **2026-12-15: weekly fundamentals step added** to `refresh run`, after trades. A pass over `core` + `holdings` runs when the newest successful EDGAR fetch in `fetch_log` is ≥ 7 days old; other nights it reports "not due". Foreign filers (13 names: ASML, NVO, TSM, …) come back empty every pass and are reported, not errors. The fundamentals staleness limit drops from 45 to 14 days. Flag `--no-fundamentals`. The first pass is due on the next run (last success 2026-11-17). Daily futures left out on purpose: nothing held or watched is a future.
> - **2026-12-15:** the 2026-12-14 22:35 run was missed (the Mac was off). A manual `refresh run` at 20:18 UTC passed (2,110 bars, 1 new trade, all fresh).
> - **To finish:**
>   1. ~~bg runs `sudo pmset repeat wakeorpoweron MTWRF 22:30:00` (`wakeorpoweron` also starts a Mac that's shut down). `pmset -g sched` was still empty on 2026-12-14; without it, the 22:35 run only happens if the Mac is awake.~~ Done (seen 2026-12-18).
>   2. Watch the first week of scheduled runs (`rosmerta refresh status`). Then mark this Done (weekly fundamentals added 2026-12-15; futures not needed yet).

# Summary
Every data refresh is a manual command today, and nothing is scheduled: no cron job and no launchd agent. Before [[Cycle 3]], prod prices stopped at 2026-07-17 and trades at 2026-07-24, and nothing noticed for four months. Run the refreshes on a timer and flag any that didn't happen.

# Development Plan
- [x] `rosmerta refresh run` (orchestrator with Gateway pre-flight, run log, exit code) and `refresh status`. Run once for real on 2026-12-11.
- [x] Log each run to a file: `~/Library/Logs/rosmerta/refresh.jsonl` (per-step status, counts, errors, staleness).
- [x] **Staleness check:** `refresh status` and the last step of every run. Prices ≤ 2 business days (judged on a list's oldest ticker), fundamentals ≤ 14 days (45 until the weekly step landed on 2026-12-15), trades step ≤ 4 days.
- [x] Install the launchd agent: weekdays 22:35, installed and loaded 2026-12-14; a kickstart test run passed.
- [x] bg sets the 22:30 `pmset` wake. *Set as `wakepoweron` weekdays 22:30 (checked 2026-12-18 with `pmset -g sched`).*
- [x] **Scheduler:** a launchd job (macOS) on weekdays after the US close. Start with:
  - `workflows/refresh_data/update_core.py` (prices; needs the Gateway)
  - **one** `fetch trades` attempt (Flex; no Gateway). Never retry in a loop: repeated SendRequests caused the 2026-11-12 lockout. If a run fails, wait for the next one.
- [x] Log each run to a file (per-job status, rows written, errors). *Same as the `refresh.jsonl` step above.*
- [x] **Staleness check:** report the age of the newest `price_bars` bar for `core`, the newest `trade`, and the latest fundamentals fetch, with a threshold. Could live in [[Health and Init Command]] or a line in the weekly report.
- [x] Once the price job has run reliably for a while, add `bulk fundamentals --list core` (weekly) and `update_futures.py` (daily). *Weekly fundamentals added 2026-12-15 (`core` + `holdings`, inside `refresh run`); `update_futures.py` deferred until a future is held or watched.*
- [x] Note what has to be awake: the Mac (the 22:30 `pmset` wake) and the Gateway, which bg starts by hand. *The LAN DB box dropped out on 2026-12-15, when Postgres moved to the Mac.*
- [ ] A few clean 22:35 runs with the Gateway up (needs bg to leave it running on weeknights).

# Dependencies
##### Depends on
- [[Headless IB]] (the price and futures jobs need a logged-in Gateway).
##### Requires
- launchd (or cron); the existing refresh workflows; Flex token; EDGAR.

# Links
##### Relevant Docs
- `workflows/refresh_data/update_core.py`, `workflows/refresh_data/update_futures.py`, `price_retrival/trades_api.py`, [[Data Refresh Workflows]].
##### Prerequisite for
- Reliable recent-window analysis, the weekly report, [[Trades and Portfolio Analytics]] staying current.
