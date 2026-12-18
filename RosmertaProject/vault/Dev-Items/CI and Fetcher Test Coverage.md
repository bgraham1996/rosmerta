---
FileType: 🚥 Dev Item
Type: Chore
Status: Backlog
Priority: 🟡
Bucket: tech-debt
Cycle: 
DependsOn: 
StartDate: 2026-12-18
EndDate: 
tags: 
---
> [!info] 2026-12-18 (bg): back to **Backlog**, Cycle cleared. [[Cycle 5]]'s step, the GitHub Actions workflow, is done and green. The three remaining steps (analysis tests, fetcher mocks, pre-commit hook) wait for a future cycle. Cycle 6 is full.
> [!info] **2026-12-18: scheduled into [[Cycle 5]], first step only** (bg): the GitHub Actions workflow running `uv run pytest` on push/PR. The suite (449 tests on 2026-12-17) is already DB-free and network-free. The other three steps (more analysis tests, fetcher mocks, pre-commit) stay for later.

> [!info] Measured 2026-11-12 ([[Full codebase sanity check and test audit]], `pytest-cov`, 144 tests): **47% overall.** 0%: `edgar_api`, `dividends_api`, `trades_api`, `portfolio`, `update_futures`, most `workflows/`. Low: `bulk_fetch` 15%, `main.py` 25%, `ib_api` 32%, `asset_deep_dive` 29%. Strong: `indicators` 95%, `ohlcv_store` 92%, `futures` 87%, `data_models` 82%.
# Summary
`tests/README.md` treats `uv run pytest` as the CI/pre-commit gate, but the repo has **no CI** and the fetchers (`price_retrival/`) have **no tests**. Add a minimal GitHub Actions workflow that runs the DB-free/network-free pytest suite on push, and grow coverage — especially a way to exercise the fetchers without hitting live IB/EDGAR.

# Development Plan
- [x] `.github/workflows/tests.yml` — `uv sync --locked` + `uv run pytest` on push to `main`, on PRs and by hand (added 2026-12-18). It installs `libpq-dev` first because `psycopg2` builds from source. The suite (470 tests) passed locally with `TZ=UTC` and no `.env`. First run on GitHub green 2026-12-18 (run 50304062081, 1m13s). The cycle-5 step is done; the item stays In Progress for the remaining three steps.
- [ ] Extend analysis-layer tests (`data_models.py`, more indicators) using the existing `FakeConnection` fixture.
- [ ] Introduce fetcher tests: mock IB (`ib-insync`) and EDGAR HTTP so `price_retrival/` logic (chunking, XBRL mapping, dividend dispatch) is covered offline.
- [ ] Wire a pre-commit hook or document the CI gate.

# Dependencies
##### Depends on
- Nothing.
##### Requires
- GitHub Actions (repo is on GitHub); `pytest` (already configured).
# Links
##### Relevant Docs
- `tests/` (+ `tests/README.md`, `conftest.py` FakeDB), `price_retrival/`, Supporting Notes → GitHub Actions Guide.
##### Prerequisite for
- Confidence to refactor the fetchers and data layer without regressions.
