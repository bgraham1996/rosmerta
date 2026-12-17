---
FileType: 🚥 Dev Item
Type: Tech-Debt
Status: Done
Priority: 🟢
Bucket: tech-debt
Cycle: "5"
DependsOn: 
StartDate: 2026-12-17
EndDate: 2026-12-17
tags: 
---
> [!success] **2026-12-17: Done** (branch `worktree-cycle5-small-fixes`). `FetchResult` has `source: str | None` and a `note` property (error/reason, else `source: …`). `bulk_fetch_dividends` sets `source`, so successful fetches have `error=None`; the bulk results table's Notes column uses `r.note`, so the display is unchanged. Tests: `tests/test_fetch_result.py`.

> [!info] 2026-12-15: scheduled into [[Cycle 5]] by bg (draft plan made during the board tidy). Part of the small-fixes bundle; checked 2026-12-15 and still open.

# Summary
`bulk_fetch_dividends` stuffs the dividend **source** (`edgar` / `ib` / `ib_fallback`) into `FetchResult.error` so the existing results table prints it in the Notes column — a self-documented hack in `bulk_fetch.py`. It conflates "which source succeeded" with "what went wrong", so a successful fetch carries a non-None `error`. Add a proper field instead.

# Development Plan
- [x] Add an optional `source: str | None = None` (or `note`) field to the `FetchResult` dataclass.
- [x] Populate `source` in `bulk_fetch_dividends`; stop overloading `error`.
- [x] Update the Rich results renderer in `main.py` to show `source` for dividends and keep `error` for failures.

# Dependencies
##### Depends on
- Nothing.
##### Requires
- Nothing.
# Links
##### Relevant Docs
- `price_retrival/bulk_fetch.py` (`FetchResult`, `bulk_fetch_dividends`), `main.py` (results table renderer).
##### Prerequisite for
- Nothing (cleanup; makes success/error state unambiguous).
