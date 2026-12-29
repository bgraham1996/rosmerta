# Headless IB Gateway (IBC + launchd) — runbook

Goal: keep IB Gateway running and logged in without anyone at the desktop, so the
scheduled refreshes can fetch prices. Design and decisions:
`project/design/headless-ib.md`. Board: `RosmertaProject/vault/Dev-Items/Headless IB.md`.

> **Credentials never go in this repo.** IBC reads them from `~/ibc/config.ini`
> (outside the repo, `chmod 600`). `.gitignore` also blocks `ops/ibc/config.ini`
> and `*.local.ini` in case one is copied here by mistake.

## What is here

| File | What it is |
|---|---|
| `config.settings.ini` | The **non-secret** IBC settings to set in `~/ibc/config.ini` (read-only API, port 4001, daily restart, 2FA retry). |
| `com.rosmerta.ibgateway.plist.example` | launchd agent that starts the Gateway through IBC at login. |
| `README.md` | This runbook. |

The health check lives in the CLI: `rosmerta gateway status` (`-q` for one line;
exit 0 = logged in, 1 = not running, 2 = running but not logged in).

## Facts that shape the setup (checked 2026-12-11)

- Gateway **10.51** is installed at `~/Applications/IB Gateway 10.51/` (10.35 is also
  there). It bundles its own Java; the Mac has no system JRE, and IBC doesn't need one.
- The Gateway on **port 4001 is logged into a live account** (`gateway status`:
  `live (1 account)`), not paper.
- Live logins need **IBKR Mobile 2FA** on every *full* login. A daily *auto-restart*
  keeps the session without re-authenticating, but IBKR requires a full login
  (with 2FA) about once a week. So "headless" here means **one phone tap a
  week**, not zero, unless the jobs move to a paper login.

## Steps (bg does the ones marked 🔐)

1. ✅ **Install IBC** (done 2026-12-11, with bg's permission). IBC **3.24.2** came from
   <https://github.com/IbcAlpha/IBC/releases/tag/3.24.2> (`IBCMacos-3.24.2.zip`,
   284,543 bytes, SHA-256 `2449ef36d758ea56c6ca15fc6b6c4cbe626c8f0a95e36f6455c717ee390add93`;
   GitHub publishes no checksum to compare against). It was unzipped to `~/ibc`, with
   the scripts made executable.
2. ✅ **Point IBC at this Gateway** (done). In `~/ibc/gatewaystartmacos.sh`:
   `TWS_MAJOR_VRSN=10.51` (on macOS the version **includes the period**),
   `TRADING_MODE=live`, `TWOFA_TIMEOUT_ACTION=restart`, `IBC_PATH=~/ibc`. The rest
   were already right (`IBC_INI=~/ibc/config.ini`, `TWS_PATH=~/Applications`,
   `LOG_PATH=~/ibc/logs`).
3. **Config.** Done except the credentials. `~/ibc/config.ini` (chmod 600) has every
   setting from `config.settings.ini`; IBC's original is kept as
   `~/ibc/config.ini.shipped`. The shipped file came with IBKR's public demo login
   (`edemo` / `demouser`), which has been blanked.
   🔐 **bg:** open `~/ibc/config.ini` and type your username and password into
   `IbLoginId=` and `IbPassword=` (lines 83 and 88). Nobody else touches these.
4. 🔐 **Try it by hand first.** Quit the desktop Gateway, run
   `~/ibc/gatewaystartmacos.sh -inline`, approve the IBKR Mobile prompt, then
   `rosmerta gateway status` → expect `live (1 account)`. **Note:** on its
   first run IBC renames `~/Applications/IB Gateway 10.51/IB Gateway 10.51.app` to
   `IB Gateway 10.51-1.app`. That's deliberate, so the Gateway can't restart itself
   outside IBC. To go back to the desktop app, rename it back.
5. ⏸️ **launchd: not used.** bg prefers starting the Gateway by hand with `rosmerta gateway start`;
   once it's up, IBC's restarts keep it going and IBKR Mobile pings when 2FA is needed. The plist
   installed on 2026-12-11 was never loaded and was moved to `~/ibc/disabled/` on 2026-12-17. To
   opt back in: `cp ops/ibc/com.rosmerta.ibgateway.plist.example
   ~/Library/LaunchAgents/com.rosmerta.ibgateway.plist`, fix the paths in it
   (`/Users/bengraham/ibc` if IBC is elsewhere), then
   `launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.rosmerta.ibgateway.plist`.
   Undo with `launchctl bootout gui/$(id -u)/com.rosmerta.ibgateway`.
6. **Weekly:** approve the 2FA push on **Sunday at 13:00 UK time**
   (`ColdRestartTime=13:00`). That's when IBC does the full re-login IBKR requires
   each week; 13:00 is always after 01:00 US/Eastern. Every other day the 23:45
   auto-restart needs no tap. If you miss it, `rosmerta gateway status -q` in the
   scheduled jobs reports `DOWN ... API handshake failed` until you approve.

## Using IBKR Mobile or the website

IBKR allows one login at a time on a live account, and IBC is set to take the session back
(`ExistingSessionDetectedAction=primary`), so stop the Gateway first:

```bash
rosmerta gateway stop      # launchd agent → bootout; started by hand → kills IBC's scripts, then the JVM
rosmerta gateway start     # runs the IBC script detached (or loads the agent if installed); approve 2FA; waits for the login
```

Don't just `pkill` the Java process: under launchd that looks like a crash (relaunch after 10
minutes), and by hand `ibcstart.sh` relaunches it if an autorestart file exists. While it's
stopped (including after a reboot, since nothing starts it at login), the 22:35 refresh skips prices (the Flex trades step still runs) and records a failed run.

## Things to keep in mind

- **Read-only API** (`ReadOnlyApi=yes`) is set because the account is live: no job
  in this repo places orders, and this makes sure none can. IBC re-ticks the box at every start,
  so unticking it by hand never lasts; to change it, edit `~/ibc/config.ini`.
- **"API client needs write access"** pop-ups mean something connected without `readonly=True`:
  ib_insync then asks for the order lists. Every rosmerta connection passes it (since 2026-12-29,
  pinned by `tests/test_ib_readonly.py`). Decline the pop-up; prices and positions don't need it.
- **The Mac must be awake** at the scheduled times (launchd jobs don't run while
  it sleeps). `pmset` can schedule a wake; deciding that is part of
  the Scheduled data refresh item.
- Don't let launchd restart the Gateway in a tight loop: each full login sends a
  2FA push. The plist uses `KeepAlive` only on a crash, with a 10-minute throttle.
- IBC's logs (`~/ibc/logs`) are the first place to look when `gateway status`
  says `DOWN`.
