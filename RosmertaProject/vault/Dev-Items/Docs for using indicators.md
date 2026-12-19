---
FileType: 🚥 Dev Item
Type: Chore
Status: Done
Priority: 🟢
Bucket: docs
Cycle: "7"
DependsOn: 
StartDate: 2026-12-19
EndDate: 2026-12-19
tags: 
---
> [!info] 2026-12-19: **Done.** `docs/indicators.md` now has detailed sections for `ema_arb`, `rsi_ema_cross` and `trading_days_offset_gain` (the 2026-11-12 note is gone). It also covers construction-time parameter checks, the conn-first `add_indicator`, and a "Across a `Market`" section with the batch helpers.
> [!info] **2026-12-19: scheduled into [[Cycle 7]]** (bg). Only the detailed sections for `ema_arb`, `rsi_ema_cross` and `trading_days_offset_gain` are left.
> [!info] 2026-12-15: back to **Backlog** (board tidy). Not in a cycle, and nothing has moved since PR #16. `docs/indicators.md` covers the original plan (sections 1–4: registry, `Indicator` wrapper, input contract, using indicators, adding one, the catalog). Only the detailed sections for three later indicators are left (new plan line below).

> [!info] Largely delivered 2026-11-12 by PR #16 (`12d6f06`): `docs/indicators.md` covers the registry, the `Indicator` wrapper, the `source=` contract, recipes, how to add one, and the full catalog. **Remaining:** detailed sections for `ema_arb`, `rsi_ema_cross` and `trading_days_offset_gain` (catalog rows only so far).

# Feature Summary
Write a **user-facing guide** for indicators: how the `@register` registry works, how to add one, and how to attach/read them on an `Asset` (`add_indicator`/`get_indicator`) and across a `Market` (`add_indicators`). The docstrings are good, but there's no single "how to" doc.

# Development Plan
- [x] Short doc (repo `project/design/` or vault) covering: registry model, writing a `@register` fn, params & caching (`Indicator.key`), source columns (single series vs OHLCV like `obv`/`vwap`), consuming via `Asset`.
- [x] Worked example: add a custom indicator end-to-end.
- [x] Cross-link the built-ins (sma/ema/rsi/bollinger/obv/vwap/days_offset_gain).
- [x] Detailed sections for `ema_arb`, `rsi_ema_cross` and `trading_days_offset_gain` in `docs/indicators.md` (catalog rows only so far; see the note at the top of its section 4).

# Dependencies
##### Depends on
- Nothing (nice to include MACD once it lands).
# Links
##### Relevant Docs
- `indicators.py`, CLAUDE.md → indicators section.
