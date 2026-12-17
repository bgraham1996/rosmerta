---
FileType: 🚥 Dev Item
Type: Tech-Debt
Status: Done
Priority: 🟢
Bucket: analysis
Cycle: "5"
DependsOn: 
StartDate: 2026-12-17
EndDate: 2026-12-17
tags: 
---
> [!success] **2026-12-17: Done** (branch `worktree-cycle5-small-fixes`). `Asset.get_growth` now returns `_growth_cache` when set; `clear_growth()` and `clear_price_cache()` still drop it. Test `test_get_growth_is_cached_until_cleared` checks identity reuse and both invalidations.

> [!info] 2026-12-15: scheduled into [[Cycle 5]] by bg (draft plan made during the board tidy). Part of the small-fixes bundle; checked 2026-12-15 and still open.

> [!info] Checked 2026-11-11 — **still open.** `64703ef` fixed cache *invalidation* (`clear_price_cache` cascades, `clear_growth` added) but `Asset.get_growth` (now `data_models.py:134`) still recomputes on every call with no `_growth_cache` guard.

# Summary
`Asset.get_growth` (`data_models.py:116`) recomputes the growth frame on **every** call and overwrites `_growth_cache`, instead of returning the cache when it exists — unlike every other `get_*` method on `Asset`, which short-circuits on a populated cache. The result is correct but the caching is dead weight (and inconsistent with the documented lazy-cache pattern), so repeated calls on a large frame do needless work.

# Development Plan
- [x] Add the standard `if self._growth_cache is None:` guard so a second call returns the cache.
- [x] Confirm `clear_growth()` / `clear_price_cache()` still invalidate correctly.
- [x] Extend the existing `data_models` FakeDB test to assert the cache is reused (identity).

# Dependencies
##### Depends on
- Nothing.
##### Requires
- Nothing.
# Links
##### Relevant Docs
- `data_models.py` (`get_growth`, `clear_growth`), `tests/test_data_models.py`.
##### Prerequisite for
- Nothing (pure cleanup).
