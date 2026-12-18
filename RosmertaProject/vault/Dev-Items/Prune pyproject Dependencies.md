---
FileType: 🚥 Dev Item
Type: Tech-Debt
Status: Done
Priority: 🟡
Bucket: tech-debt
Cycle: "6"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] 2026-12-18: done on branch `worktree-cycle6-chores`, started early, before the cycle opens on 12-23. Removed the stdlib backports `argparse`, `dataclasses` and `pathlib`. Removed the unused `marimo`, `seaborn`, `statsmodels` and `flask-caching` (nothing imports them). `dotenv` → `python-dotenv` (already in the lock as 1.2.2, so `load_dotenv` resolves). Added `plotly`, which the figures import directly but which only came in through `dash`. Kept `dash-ag-grid` (4 views), `scipy` (the weekly-price-report skill) and `matplotlib` (the live-DB scripts). `version` → `1.0.0.4` (the V1004 release), and the description is real now. Clean `.venv` + `uv sync`: 531 tests pass, `main.py --help` works and `create_app()` builds; `uv lock --check` passes.
> [!info] **2026-12-18: scheduled into [[Cycle 6]]** (bg).

# Summary
`pyproject.toml` declares several dependencies that are **standard library** on Python 3.13 and pull dead — sometimes install-breaking — PyPI backports: `argparse`, `dataclasses` (the `dataclasses` backport is for <3.7 and misbehaves on modern Python), and `pathlib` (the PyPI `pathlib` backport is known to break builds). `dotenv>=0.9.9` is also suspect — the package that provides `import dotenv` / `load_dotenv` is **`python-dotenv`**, not `dotenv`. Plus some heavy deps look unused (`marimo`, `seaborn`, `dash-ag-grid`?), and the metadata is placeholder (`description = "Add your description here"`, `version = "0.1.0"` vs metadata.json's 1.0.0.0).

# Development Plan
- [x] Remove `argparse`, `dataclasses`, `pathlib` (all stdlib on 3.13).
- [x] Replace `dotenv` with `python-dotenv` (verify `db_config.load_dotenv` still resolves).
- [x] Audit actually-imported packages (`grep -r import`) vs declared; drop unused (`marimo`/`seaborn`/`dash-ag-grid` unless used by dashboards).
- [x] Fix `description` + align `version`.
- [x] `uv sync` from clean, run `uv run pytest` + `uv run main.py --help` to confirm nothing broke.

# Dependencies
##### Depends on
- Nothing.
##### Requires
- Clean `uv sync` to validate.
# Links
##### Relevant Docs
- `pyproject.toml`, `db_config.py` (`load_dotenv`), `dashboards/` (dash-ag-grid usage check).
##### Prerequisite for
- Reliable installs (ties into [[Install process]]); trustworthy dependency surface.
