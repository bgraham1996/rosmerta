---
FileType: 🚥 Dev Item
Type: Tech-Debt
Status: Done
Priority: 🟢
Bucket: indicators
Cycle: "5"
DependsOn: 
StartDate: 2026-12-17
EndDate: 2026-12-17
tags: 
---
> [!success] **2026-12-17: Done** (branch `worktree-cycle5-small-fixes`). `rsi` masks `avg_loss == 0` before dividing: no losses + gains → 100, flat (no gains, no losses) → **50** (chosen over NaN as the neutral reading; only a series flat since its start hits it), warm-up stays NaN. No division warnings. Tests: flat → 50, all-down → 0, flat-then-rise → 50 then 100.

> [!info] 2026-12-15: scheduled into [[Cycle 5]] by bg (draft plan made during the board tidy). Part of the small-fixes bundle; checked 2026-12-15 and still open.

# Summary
`rsi` (`indicators.py:69`) computes `rs = avg_gain / avg_loss` with no guard: over a window with no down-moves, `avg_loss` is 0, so `rs` is `inf` and RSI collapses to exactly 100 (and `0/0` gives NaN). The formula converges to the right value in the limit, but relying on IEEE inf/NaN division is fragile and noisy. Make the edge cases explicit.

# Development Plan
- [x] Define behaviour: `avg_loss == 0 & avg_gain > 0` → RSI 100; `avg_gain == 0 & avg_loss == 0` → NaN (or 50, decide) during warm-up.
- [x] Implement with an explicit guard / `np.where` rather than raw division.
- [x] Add a `tests/test_indicators.py` case for an all-up (and flat) series.

# Dependencies
##### Depends on
- Nothing.
##### Requires
- Nothing.
# Links
##### Relevant Docs
- `indicators.py` (`rsi`), `tests/test_indicators.py`.
##### Prerequisite for
- Nothing (robustness of an existing indicator).
