---
FileType: 🚥 Dev Item
Type: Tech-Debt
Status: Done
Priority: 🟢
Bucket: tech-debt
Cycle: "6"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] 2026-12-18: done on branch `worktree-cycle6-chores`, choosing the entry point. `[project.scripts] rosmerta = "main:cli"` with a hatchling build (`dev-mode-dirs = ["."]` puts the flat-layout root on `sys.path`; no wheel is meant for distribution). `uv run rosmerta --help` works, including from another directory. `--version` now reads the package metadata (`1.0.0.4`) instead of a hard-coded `0.1.0`. README and CLAUDE.md are updated. The zsh alias (`.venv/bin/python main.py`) keeps working; the main checkout's `.venv` needs one `uv sync` after the merge.
> [!info] **2026-12-18: scheduled into [[Cycle 6]]** (bg).


# Summary (Tech Debt)
The README advertises a `rosmerta ...` entry point (via `pip install -e .`), but `pyproject.toml` has **no `[project.scripts]`**, so in practice everything runs as `uv run main.py <command>`. Either wire up the console script or fix the docs so the install story is honest.

# Development Plan
- [x] Decide: add `[project.scripts] rosmerta = "main:<group>"` (needs the click group importable), or document `uv run main.py` and drop the entry-point claim.
- [x] If adding the script: verify `uv run rosmerta --help` after `uv sync`.
- [x] Align README + CLAUDE.md (both mention the entry point).

# Dependencies
##### Depends on
- Nothing.
# Links
##### Relevant Docs
- `pyproject.toml`, `main.py` (click group `rosmerta`), README.md.
