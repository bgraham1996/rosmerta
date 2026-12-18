---
FileType: 🚥 Dev Item
Type: Tech-Debt
Status: Done
Priority: 🟡
Bucket: tech-debt
Cycle: "5"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] **2026-12-18: scheduled into [[Cycle 5]] to finish** (bg). Three steps are left: code defaults to localhost (`db_config.py`, `db/rebuild.sh`), retire or update the `server-*` aliases and `pgcli` docs, then check everything with the LAN box off.

> [!info] 2026-12-15: **partly done** (found during the board tidy; bg confirmed "partly; keep it open"). Prod (`rosmerta__prod`) already runs on this Mac: `.env` has `DB_HOST=localhost`, and Homebrew PostgreSQL 15.14 listens on `127.0.0.1:5432`. The nightly refresh and the dashboard use it. CLAUDE.md and README corrected the same day. **Left:** retire or update the `server-*` zsh aliases and the `pgcli` notes; decide what happens to the copy on the Ubuntu box; check everything works with that box off; the code defaults (`db_config.py`, `db/rebuild.sh`) still say `10.0.0.1`.

# Summary
Postgres currently lives on the LAN Ubuntu box (`bg@10.0.0.1`), so every DB operation depends on that server being awake and mounted — friction for the "get rosmerta set up fully locally" goal (Week 25). Move the `stocks` DB onto this machine (local Postgres, optionally containerised) so the CLI and dashboard work with nothing else powered on.

# Development Plan
- [x] Stand up local Postgres (native or Docker); create the `stocks` DB + schema from `db/init.sql`. *Native Homebrew PostgreSQL 15 (found 2026-12-15).*
- [x] Migrate existing data (dump from `10.0.0.1` → restore locally). *Prod data is local; the 2026-12-15 refresh wrote to it.*
- [x] Update `.env` defaults (`DB_HOST=10.0.0.1` → local) and note the change in `CLAUDE.md` / README. *`.env` was already local; docs noted 2026-12-15.*
- [x] Point the code defaults at localhost too (`db_config.py`, `db/rebuild.sh` still default to `10.0.0.1`). *2026-12-18: both default to `localhost` (name `stocks`, user `stock_user` unchanged; `.env` sets prod's). `edgar_api` docstring example updated; `tests/test_db_config.py` pins the defaults. Comments in already-applied migrations/seeds still say `10.0.0.1`; left alone (migrations are never edited).*
- [x] Update / retire the `server-*` zsh aliases and the `pgcli` connect docs. *2026-12-18, bg: **keep the aliases** (they're for the box in general; aaja compute still runs there) and change nothing outside this project. The only `pgcli` note with `10.0.0.1` is in the archived `Versions/V1000` notes, left as history.*
- [x] Verify CLI + dashboard + pytest all work with the server box off. *2026-12-18, with `10.0.0.1` unreachable (no ping, port 5432 closed): `refresh status` read prod; `db_config` connected to `localhost`/`rosmerta__prod`; dashboard served `/` and `/_dash-layout` with no errors; pytest 473 passed. The 2026-12-18 11:11 refresh also ran with the box off.*
- [x] Drop the old `stocks` copy on the Ubuntu box. *2026-12-18, bg marked the item Done and will drop it by hand later (`sudo -u postgres psql -c 'DROP DATABASE stocks;'` on the box); rosmerta no longer depends on it either way. Needs bg's sudo on the box (Claude can't: sudo wants a password, and `pg_hba.conf` only lets `stock_user` in with a password nobody has on the Mac).*

# Dependencies
##### Depends on
- Nothing.
##### Requires
- Local Postgres install (or Docker); enough disk (DB ≈ 127 MB at 50×10yr, room to grow).
# Links
##### Relevant Docs
- `db_config.py`, `.env`, `db/init.sql`, `~/.zshrc` (`server-*` aliases), Roadmap → local infrastructure backlog.
##### Prerequisite for
- Reliable offline dev; a precondition for later containerisation.
