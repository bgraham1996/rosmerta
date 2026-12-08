---
FileType: 🚥 Dev Item
Type: Tech-Debt
Status: In Progress
Priority: 🟡
Bucket: tech-debt
Cycle: "4"
DependsOn: 
StartDate: 2026-12-08
EndDate: 
tags: 
---
> [!success] Remaining scope built 2026-12-08 on branch `worktree-finish-directory-reorg` (mark Done when merged).
> - **One home for the analysis layer:** root `data_models.py` moved verbatim to `data_models/__init__.py`; the `data-models/` stubs (unimportable — hyphen) moved in as `data_models/time_periods.py`, `technical_events.py`, `main.py`. `from data_models import …` is unchanged everywhere; 260 tests pass.
> - **Syntax errors fixed:** `raise:` in `time_periods.py`, and a second one found by byte-compiling the repo — a missing `:` on `Logs.init` in `utils/utils/logs.py`. The whole repo now compiles. Only the syntax was touched; both stubs still import names that don't exist yet (`utils.i`, `logger`, `log`) — left as drafts.
> - **Docs:** `README.md`, `CLAUDE.md`, `docs/indicators.md` point at `data_models/` and `db/db_scripts/`; the README tree no longer lists the non-existent root `db_scripts/` and `db_tools/`.
> [!info] Carried from [[Cycle 3]] into [[Cycle 4]] / [[V1003]] at the Cycle 3 close on 2026-12-08 (not finished in Cycle 3).

> [!info] Rescoped — 2026-11-11 (scheduled into [[Cycle 3]]). Most of this has already landed: the `db/` layout (`db/db_scripts/`, `db/scripts/`), the move to the `RosmertaProject/` vault, the `trades_api.py` + offset-growth commits, and the `.gitignore` tidy-up. **What remains:** decide `data-models/` vs the root `data_models.py` (one home for the analysis layer), and fix `data-models/time-periods.py` (`raise:` syntax error at line 46). Empty stub files are intentional placeholders — leave them.


# Summary (Tech Debt)
The working tree has a **half-finished reorganization**, all uncommitted, leaving the repo in a fragile checkpoint. Land it into clean commits before starting new feature work — the messy tree is part of what made the project hard to return to.

# What's in flight (uncommitted)
- `db_scripts/` → `db/db_scripts/` + new `db/scripts/returns_*.sql` (old paths deleted, new untracked).
- `project/vault/*.md` deleted → replaced by the `RosmertaProject/` Obsidian vault.
- New stub packages: `data-models/`, `utils/utils/`, `workflows/` (some empty; `data-models/time-periods.py` has a `raise:` syntax error).
- Today's real work, also uncommitted: `trades_api.py` fixes, `days_offset_gain` + `get_offset_growth` + tests.

# Development Plan
- [x] Commit the genuinely-done work first, in coherent chunks:
    - [x] `trades_api.py` (transaction_date fallback + SendRequest retry hardening).
    - [x] offset-growth feature (`indicators.py`, `data_models.py`, tests) — suite green (42 passed).
- [x] Settle the `db/` layout and update `CLAUDE.md` (it still references `db_scripts/`). *Docs fixed 2026-12-08.*
- [x] Flesh out or remove the empty stub packages; fix/remove broken `data-models/time-periods.py`. *Stubs kept (intentional); merged into `data_models/`, syntax fixed 2026-12-08.*
- [x] Reconcile `RosmertaProject/` vs the deleted `project/vault/` — one home for planning.
- [x] Update `.gitignore` / `CLAUDE.md` to match the new layout.

# Dependencies
##### Depends on
- Nothing — bookkeeping, but blocks clean history for everything after.
# Links
##### Relevant Docs
- CLAUDE.md (paths need updating post-reorg).
