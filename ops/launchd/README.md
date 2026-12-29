# Scheduled data refresh (launchd) — runbook

Board: `RosmertaProject/vault/Dev-Items/Scheduled data refresh.md`. The Gateway side is in
`ops/ibc/README.md`.

## What runs

`rosmerta refresh run` (`workflows/refresh_data/scheduled.py`), weekdays at **22:35 UK**:

1. **Trades**: exactly **one** Flex attempt. No retry loop: repeated SendRequests
   caused the 2026-11-12 lockout. It runs first because Flex answered every time at 22:35,
   but refused both nights it started after the price step (about 22:43).
   If Flex refuses, waiting it out delays prices by about 10 minutes. That refusal ("could
   not be generated") is a **warning**, not a failed run; any other Flex error still fails it,
   and so does going more than 4 days without a successful trades step.
2. **Gateway pre-flight** (`gateway status`). If the Gateway isn't logged in (e.g. the
   Sunday 2FA tap was missed), prices are **skipped**, not retried.
3. **Prices**: incremental hourly bars for `core`, `benchmarks` and `holdings` (`update_core.py`; `holdings` = every stock currently held, `db/db_scripts/seeds/holdings_watchlist.sql`).
4. **Fundamentals** (weekly): when the newest successful EDGAR fetch is 7 or more days
   old, one pass over `core` + `holdings` (`bulk_fetch_fundamentals`, no Gateway needed;
   a few minutes). Other nights it reports "not due". Foreign filers (ASML, NVO, TSM, …)
   have no US-GAAP data and are listed as empty, not errors.
5. **Staleness**: `core`/`benchmarks` prices must be at most 2 business days old,
   fundamentals at most 14 days, and the last successful trades step at most 4 days.

Each run appends a JSON line to `~/Library/Logs/rosmerta/refresh.jsonl`; stdout and
stderr go to `refresh.out.log` / `refresh.err.log` beside it, and the log lines also go
to the rotating `rosmerta.log` there (shared with every other `rosmerta` command).
Exit 0 = all good.

Check any time: `rosmerta refresh status` (freshness table + recent runs; exit 1 if
anything is stale).

## Timing

| UK time | What |
|---|---|
| 21:00 | US close |
| 22:30 | Mac wakes (`sudo pmset repeat wake MTWRF 22:30:00`, bg) |
| 22:35 | `refresh run` (under `caffeinate -i`, ~10 min; ~20 if Flex refuses) |
| 23:45 | IBC restarts the Gateway (daily, no 2FA) |
| Sun 13:00 | IBC full login: **approve the IBKR Mobile prompt** |

## Install (bg's OK needed; not done yet)

The agent runs the **main checkout**, so the `refresh` command has to be merged to `main`
in `~/dev/rosmerta_neo` first. Then:

```bash
mkdir -p ~/Library/Logs/rosmerta
cp ops/launchd/com.rosmerta.refresh.plist.example ~/Library/LaunchAgents/com.rosmerta.refresh.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.rosmerta.refresh.plist
launchctl kickstart -p gui/$(id -u)/com.rosmerta.refresh   # optional: run once now
```

Undo: `launchctl bootout gui/$(id -u)/com.rosmerta.refresh` and delete the plist.

## Later (from the board item)

Once the price job has run reliably for a while, add a weekly `bulk fundamentals --list core`
and a daily `update_futures.py`.
