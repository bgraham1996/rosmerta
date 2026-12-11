---
FileType: 🚥 Dev Item
Type: Feature
Status: Blocked
Priority: 🔴
Bucket: ingestion
Cycle: "4"
DependsOn: 
StartDate: 2026-12-11
EndDate: 
tags: 
---
> [!warning] **2026-12-11: groundwork done, blocked on bg** (branch `worktree-headless-ib`, on top of `worktree-stats-layer`).
> - **Found:** the Gateway on 4001 is a **live** login, not paper as the docs said (`gateway status`: `live (1 account)`). Live logins need IBKR Mobile 2FA on every full login, so the realistic target is a daily IBC auto-restart plus **one phone tap a week**, not zero.
> - **Built:**
>   - `price_retrival/gateway.py` + `rosmerta gateway status [-q]`: a read-only health check with exit codes 0/1/2 for the scheduler; account ids are never shown. Tests: `tests/test_gateway.py` (6); suite 355 passing. Checked against the running Gateway: OK, server v176, skew ≈ −1 s.
>   - `ops/ibc/`: runbook, the non-secret IBC settings (read-only API, port 4001, daily restart, 2FA retry), and a launchd agent template that only relaunches on a crash, throttled to 10 minutes. `.gitignore` blocks `ops/ibc/config.ini`.
>   - Design note: `project/design/headless-ib.md`.
> - **Needs bg:**
>   1. Live (weekly tap) or paper login with shared market data?
>   2. Install IBC from GitHub (a download).
>   3. Type the credentials into `~/ibc/config.ini` (chmod 600).
>   4. Install the launch agent.
>   5. Decide when the Mac must be awake.
>
>   Nothing was installed or changed on the machine.
> [!info] Scheduled into [[Cycle 4]] on 2026-11-18 as the prerequisite for [[Scheduled data refresh]]: the manual Gateway login is what blocks unattended jobs.

> [!note] Your item — drafted from the title. Edit freely. Migrated to the new schema + Cycle 2.

# Summary
Run the IB **Gateway headless** (no manual desktop login) so scheduled/automated fetch — and eventually [[Live data streaming]] — can run unattended. Today the Gateway is a manual GUI app at `127.0.0.1:4001`, which blocks any cron/scheduled workflow. Use **IBC (IBController)** for auto-login + auto-restart, optionally containerised.

# Development Plan
- [x] Evaluate IBC for automated login and IB's 2FA / session handling. IBC can type the credentials and restart daily, but can't approve 2FA, so a live login means a weekly tap. Details in `project/design/headless-ib.md`.
- [x] Health check for the scheduler and for verifying the setup: `rosmerta gateway status [-q]`.
- [ ] Supervise and auto-restart: launchd template written (`ops/ibc/com.rosmerta.ibgateway.plist.example`); **bg installs it**. Containerising is deferred (design D1: native on the Mac first).
- [ ] Credentials out of the repo: `~/ibc/config.ini`, chmod 600, **typed in by bg**; `.gitignore` guards the repo.
- [ ] Install IBC (**bg**, download), run `~/ibc/gatewaystartmacos.sh -inline` by hand once, approve 2FA.
- [ ] Confirm the existing fetchers connect unchanged to the headless endpoint: `gateway status` → `update_core.py` dry run → a real `bulk price --list benchmarks`.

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
