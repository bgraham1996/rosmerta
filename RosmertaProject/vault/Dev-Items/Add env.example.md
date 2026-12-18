---
FileType: 🚥 Dev Item
Type: Chore
Status: Done
Priority: 🟢
Bucket: tech-debt
Cycle: "6"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] 2026-12-18: done on branch `worktree-cycle6-chores`. `.env.example` covers `DB_*`, `email`, `EDGAR_USER_AGENT` (optional), `IB_FLEX_TOKEN`, `IB_FLEX_TRADES_QUERY_ID` and `ROSMERTA_LOG_DIR`, taken from every `os.getenv` in the code, with placeholders only. README step 3 now says `cp .env.example .env`, and CLAUDE.md points at it. The optional missing-var error is left to [[Health and Init Command]]: `db_config` has defaults for every `DB_*` variable, so the useful check is reachability, not presence.
> [!info] **2026-12-18: scheduled into [[Cycle 6]]** (bg).

# Summary
There's no `.env.example`, so a new setup has to reverse-engineer the required environment variables from `db_config.py` and `main.py`. `.env` is (correctly) gitignored — but that means the *shape* of the config is undocumented in-repo. Add a committed template listing every variable with placeholder values and a comment on each.

# Development Plan
- [x] Create `.env.example`: `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASS` (from `db_config.get_db_config`) and `email` (SEC EDGAR User-Agent contact, from `main.py`).
- [x] Placeholder values only — no real credentials.
- [x] Reference it in README / CLAUDE.md setup steps.
- [ ] Optionally have `db_config` raise a clear error when a required var is missing (ties into [[Health and Init Command]]).

# Dependencies
##### Depends on
- Nothing.
##### Requires
- Nothing.
# Links
##### Relevant Docs
- `db_config.py`, `main.py` (EDGAR `email`), README.md / CLAUDE.md (Configuration).
##### Prerequisite for
- Smoother onboarding; complements [[Move PostgreSQL Local]] (which changes the DB_* defaults).
