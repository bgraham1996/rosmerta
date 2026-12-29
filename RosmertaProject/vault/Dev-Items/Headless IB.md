---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🔴
Bucket: ingestion
Cycle: "4"
DependsOn: 
StartDate: 2026-12-11
EndDate: 2026-12-17
tags: 
---
> [!info] 2026-12-29: **"API client needs write access" pop-up fixed** (branch `gateway-read-only`). It opened after most Gateway logins because the price fetcher and `portfolio` connected without `readonly=True`, so ib_insync asked for the order lists. Now every connection is read-only, pinned by `tests/test_ib_readonly.py`. `ReadOnlyApi=yes` stays (live account), so IBC still ticks the box at each start; there should be no reason left to untick it. To confirm at the next Gateway restart.
> [!success] **2026-12-17: Done, without the launch agent.** bg prefers starting the Gateway by hand (`rosmerta gateway start`): once it's up, IBC's daily and Sunday restarts keep it going and IBKR Mobile pings when 2FA is needed. The plist was never loaded; it was moved to `~/ibc/disabled/` (template still in `ops/ibc/`). Consequence: after a reboot or power-off, nothing starts it, and the 22:35 refresh skips prices until bg runs `gateway start`.

> [!info] **2026-12-14: no longer blocked.** IBC runs the Gateway and the 13 Dec Sunday cold restart worked. Left: confirm the launch agent takes over at bg's next login, then mark Done.

> [!warning] **2026-12-11: groundwork done, blocked on bg** (branch `worktree-headless-ib`, on top of `worktree-stats-layer`).
> - **Found:** the Gateway on 4001 is a **live** login, not paper as the docs said (`gateway status`: `live (1 account)`). Live logins need IBKR Mobile 2FA on every full login, so the realistic target is a daily IBC auto-restart plus **one phone tap a week**, not zero.
> - **Built:**
>   - `price_retrival/gateway.py` + `rosmerta gateway status [-q]`: a read-only health check with exit codes 0/1/2 for the scheduler; account ids are never shown. Tests: `tests/test_gateway.py` (6); suite 355 passing. Checked against the running Gateway: OK, server v176, skew ≈ −1 s.
>   - `ops/ibc/`: runbook, the non-secret IBC settings (read-only API, port 4001, daily restart, 2FA retry), and a launchd agent template that only relaunches on a crash, throttled to 10 minutes. `.gitignore` blocks `ops/ibc/config.ini`.
>   - Design note: `project/design/headless-ib.md`.
> - **Later on 2026-12-11:**
>   - bg chose **live** and approved downloading IBC.
>   - **IBC 3.24.2** was installed to `~/ibc` (SHA-256 recorded in `ops/ibc/README.md`) and configured: `TWS_MAJOR_VRSN=10.51`, live, 2FA retry, read-only API, port 4001, daily restart 23:45, Sunday full login 13:00, demo credentials blanked, `config.ini` chmod 600, original kept as `config.ini.shipped`.
>   - IBC has **not** been started.
> - **Verified 2026-12-11 13:18 UTC:** bg entered the credentials and started IBC by hand. `gateway status` reports OK, `live (1 account)`, server v176, skew −1.1 s.
>   - IBC's log shows 2FA approved, auto-restart 23:45, API port 4001, the read-only API checkbox on, incoming connections rejected, and the first Sunday cold restart at 2026-12-13 13:00.
>   - IBC renamed the app to `IB Gateway 10.51-1.app` as expected.
>   - The existing fetcher works unchanged: `fetch price SPY --no-db` → 14 hourly bars; fetcher connect ≈1.5 s. The first call after login logged two harmless order-sync timeouts; later connects had none.
> - **Launch agent installed 2026-12-11** (bg's OK): `~/Library/LaunchAgents/com.rosmerta.ibgateway.plist` (lint OK). It is deliberately **not loaded now**, so it starts IBC at bg's next login; loading it now would start a second Gateway and a 2FA prompt. Undo: `launchctl bootout gui/$(id -u)/com.rosmerta.ibgateway` and delete the file.
> - **Wake:** bg chose a weekday wake at **22:30**. It needs admin (`sudo pmset repeat wake MTWRF 22:30:00`), so bg runs it; see [[Scheduled data refresh]].
> - **Left to close this item:** after the next login, `gateway status` shows the agent-started Gateway is logged in; after Sunday 13 Dec 13:00, it shows the cold restart went through.
> [!info] Scheduled into [[Cycle 4]] on 2026-11-18 as the prerequisite for [[Scheduled data refresh]]: the manual Gateway login is what blocks unattended jobs.

> [!note] Your item — drafted from the title. Edit freely. Migrated to the new schema + Cycle 2.

# Summary
Run the IB **Gateway headless** (no manual desktop login) so scheduled/automated fetch — and eventually [[Live data streaming]] — can run unattended. Today the Gateway is a manual GUI app at `127.0.0.1:4001`, which blocks any cron/scheduled workflow. Use **IBC (IBController)** for auto-login + auto-restart, optionally containerised.

# Development Plan
- [x] Evaluate IBC for automated login and IB's 2FA / session handling. IBC can type the credentials and restart daily, but can't approve 2FA, so a live login means a weekly tap. Details in `project/design/headless-ib.md`.
- [x] Health check for the scheduler and for verifying the setup: `rosmerta gateway status [-q]`.
- [x] Supervise and auto-restart: IBC's own restarts. The launch agent (installed 2026-12-11) was dropped on 2026-12-17 in favour of starting by hand. IBC does the daily restart and the Sunday cold restart. Containerising is deferred (design D1: native on the Mac first).
- [x] Credentials out of the repo: `~/ibc/config.ini`, chmod 600, typed in by bg; `.gitignore` guards the repo.
- [x] Confirm the Sunday cold restart: IBC's log shows it closed and reloaded the Gateway at 2026-12-13 13:00 (bg approved 2FA), plus the 23:45 auto-restart. `gateway status` on 2026-12-13 at 23:46 was OK (live). The next cold restart is 2026-12-20 13:00.
- [x] ~~Confirm the launch agent after bg's next login.~~ Dropped 2026-12-17: bg starts the Gateway by hand; the plist was moved to `~/ibc/disabled/`.
- [x] Install and configure IBC 3.24.2 in `~/ibc` (2026-12-11, with bg's permission). Credentials are left blank for bg.
- [x] Run `~/ibc/gatewaystartmacos.sh -inline` by hand once and approve 2FA (bg, 2026-12-11).
- [x] Confirm the existing fetchers connect unchanged to the headless endpoint: `gateway status` OK and `fetch price SPY --no-db` returned 14 bars (2026-12-11).

# Dependencies
##### Depends on
- Nothing hard.
##### Requires
- IBC; optionally Docker.
# Links
##### Relevant Docs
- `price_retrival/ib_api.py` (`127.0.0.1:4001`), Architecture Vision → containerisation, [[Move PostgreSQL Local]].
##### Prerequisite for
- [[Scheduled data refresh]] / [[Data Refresh Workflows]] on a schedule and [[Live data streaming]] running unattended.
