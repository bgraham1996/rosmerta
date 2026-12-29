# Headless IB Gateway — design

Status: **done (2026-12-17); started by hand, no launch agent.** bg decided on 2026-12-17 to
start the Gateway by hand (`rosmerta gateway start`) rather than at login: once it's up, IBC's
restarts keep it running and IBKR Mobile pings for 2FA when a re-login is needed. The installed
plist was moved to `~/ibc/disabled/`; the template stays in `ops/ibc/`. History below. D2 decided by bg
2026-12-11: stay on the live login. IBC 3.24.2 is installed in `~/ibc`, bg typed the
credentials into `~/ibc/config.ini` (chmod 600, never in the repo), and the Gateway was verified
under IBC (live, read-only API). The launch agent was installed on 2026-12-11 but never loaded, and was
removed on 2026-12-17 (see above). D1, D3 and D4 are as proposed.
Board item: `Headless IB`.
Runbook and templates: `ops/ibc/`.

## Why

Every price refresh needs a logged-in IB Gateway, and today that is a desktop app
someone has to log into. That is what keeps the `Scheduled data refresh` item off
the board. Prod prices sat four months stale before Cycle 3, and have been
frozen at 2026-11-12 since.

## What is true today (checked 2026-12-11)

- IB Gateway **10.51** runs as a desktop app from `~/Applications/IB Gateway 10.51/`,
  with its bundled Java; there is no system JRE. The API listens on **4001**, with
  `TrustedIPs=127.0.0.1` in `jts.ini`.
- **It is a live login**: `rosmerta gateway status` reports `live (1 account)`.
  The project CLAUDE.md said "paper"; that was wrong and is now corrected.
- *Since then (2026-12-14):* IBC and the Gateway launch agent are in place (see Status), and the
  scheduled refresh (`ops/launchd/`, weekdays 22:35) runs its gateway pre-flight through the
  same health check.
- `price_retrival/gateway.py` plus `rosmerta gateway status` (merged to `main`). It
  makes a read-only health check (port → API handshake → server time and account
  type, never account ids) with exit codes 0/1/2 for schedulers.

## The constraint that decides everything: 2FA

IBKR requires **IBKR Mobile 2FA on every full login to a live account**. IBC can
automate typing the username and password but cannot approve the phone prompt. What it
*can* do is the Gateway's **daily auto-restart**, which keeps the session without a
new login, until IBKR forces a full re-authentication about once a week. So a live
setup is "one phone tap a week", and `gateway status` (exit 2) is how the scheduled
jobs notice when that tap is overdue.

A **paper** login is usually exempt from 2FA and could run with no taps at all. But
paper market data is a separate, often delayed feed unless the live account shares
its subscriptions with the paper user, which IBKR allows from the account settings.

## Decisions (proposed)

**D1 — Where it runs.** *Proposed: on the Mac, natively, with IBC + a launchd
agent.* The Gateway, its settings and the fetchers are already here. The Ubuntu box
is always on, which is better for unattended jobs, but moving there means Docker
(e.g. a community ib-gateway image), a second Gateway install, and coordinating
with `Move PostgreSQL Local`. Revisit if the Mac being asleep turns out to be the
weak point.

**D2 — Live or paper login.** ✅ *Decided: stay on the live login, with a
read-only API. The weekly full login is pinned to Sunday 13:00 UK time
(`ColdRestartTime`).* It's what works today and what the fetchers use. The cost is the
weekly 2FA tap. The alternative is a paper login with market data shared from the live
account: no taps, but bg has to check that the paper user's data is real-time and
covers the same symbols.

**D3 — Credentials.** *Proposed: IBC's standard `~/ibc/config.ini`, `chmod 600`,
outside the repo, typed in by bg.* Alternatives: the macOS Keychain plus a wrapper
script that passes them to IBC on start (more moving parts, and IBC's command-line
form shows them in the process list), or no stored password with bg logging in by hand
weekly (IBC then only handles restarts).

**D4 — Safety settings.** *Proposed: `ReadOnlyApi=yes`, API only from 127.0.0.1
(`AcceptIncomingConnectionAction=reject`), no IBC command server, daily restart at
23:45 local, and launchd relaunch only on a crash, throttled to 10 minutes* (so it
never spams 2FA prompts).
*2026-12-29:* the setting stays, but it caused a "write access" pop-up after most logins, because the
price fetcher and `portfolio` connected without `readonly=True`. They now pass it, like the health check.

## Questions for bg

1. ~~Live or paper?~~ **Live** (bg, 2026-12-11).
2. ~~Install IBC?~~ **Approved and done**: 3.24.2 in `~/ibc`.
3. ~~Credentials?~~ **`~/ibc/config.ini`**, typed by bg (2026-12-11).
4. ~~Wake time?~~ **Weekdays 22:30** (bg, 2026-12-11), launch agent from the next login.
   The `sudo pmset repeat wake MTWRF 22:30:00` is bg's to run and **not yet set**
   (checked 2026-12-14: `pmset -g sched` is empty).
