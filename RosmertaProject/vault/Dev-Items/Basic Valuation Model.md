---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟢
Bucket: analysis
Cycle: "5"
DependsOn: Valuation multiples history, Fair-value price model, Asset vs market relative metrics
StartDate: 2026-12-17
EndDate: 2026-12-17
tags: 
---
> [!success] **2026-12-17: Done.** The Score tab in Market vs Asset (branch `worktree-score-tab`) has editable weights, a holdings toggle, the ranked grid, a top-25 points-by-pillar chart and an on-demand backtest. Row click opens the Stock tab.

> [!success] **2026-12-17: score and CLI built** (branch `worktree-valuation-score`). bg answered the design questions: equal thirds, stretch as context only, foreign filers unscored, 6m + 12m momentum, `core` + `holdings`. `price_models/valuation_score.py` + `rosmerta score [--backtest]`; 83 of 97 scored (V unscored: no `shares_outstanding`). Backtest 2020–2026: only the momentum pillar shows an edge (IC ≈ 0.06 at 63 bars); value slightly negative; composite ≈ 0.025, not significant. **Left:** the dashboard Score tab (first on the Cycle 5 cut list). Details in the design doc's *Findings*.

> [!info] **2026-12-17: design drafted** in `project/design/valuation-model.md`: three pillars (Value 40 / Momentum 30 / Growth & quality 30), percentile ranks averaged within pillars, stretch shown as context only, a coverage rule instead of waiting for gap detection, and a reported (not fitted) backtest. **Waiting on bg:** the five questions at the end of the doc.

> [!info] 2026-12-15: scheduled into [[Cycle 5]] by bg (draft plan made during the board tidy). Notes for the design step: sector/industry tags now exist in `stock_tags` (used by `price_models.market_comparison.resolve_peer_groups`), so no new `sector` column is needed; decide whether [[Fundamentals Gap Detection]] has to come first or whether factor coverage is just reported (13 foreign filers have no EDGAR fundamentals).

> [!info] 2026-12-11: bg decided the score waits for **[[Cycle 5]]** (not a Cycle 4 stretch goal). It stays in the backlog with `Cycle` blank until the Cycle 5 note exists, then gets scheduled there.

> [!info] 2026-12-11: item 7 (the capstone) of the [[Price Models and Market Comparison]] epic. Factors now come from that epic's items: multiples vs peer median ([[Valuation multiples history]], replacing "P/E vs sector median"), fair-value upside ([[Fair-value price model]]), relative momentum ([[Asset vs market relative metrics]]), and stretch from trend ([[Price movement range model]]). The "Sector metadata" requirement is already met: `sector`/`industry` tags exist on 99 stocks. It no longer waits for [[Fundamentals Gap Detection]]; it scores with a coverage flag instead. Write the factor set into `project/design/price-models.md` rather than a separate `valuation-model.md`.

# Summary
Milestone **M5** — a composite, **transparent** valuation score (no ML yet), so the universe can be ranked into one sortable "attractiveness" number per stock. Inputs are deliberately simple and explainable: trailing P/E vs sector median, revenue growth QoQ/YoY, EPS trend, and price vs 200-day MA. Each is normalised to a percentile rank within the universe and combined into a single score.

# Development Plan
- [x] Define the factor set + weights in `project/design/valuation-model.md` (design first).
- [x] Compute each factor across the universe (`core` + `holdings`, on `ComparisonData` rather than `Market`); percentile-rank within it.
- [x] Combine into one score; sortable CLI table (`rosmerta score`).
- [x] Dashboard view: a Score tab in `market_vs_asset`.
- [x] Keep it inspectable — show the per-factor contributions, not just the total.
- [x] Tests for the factor maths and ranking (`tests/test_valuation_score.py`, DB-free).

# Dependencies
##### Depends on
- [[Fundamentals Gap Detection]] — needs reasonably complete fundamentals to score fairly.
- [[Goals-Oriented Stats Layer]] — reuses the percentile-rank plumbing.
##### Requires
- Sector metadata (for "vs sector median") — may need a `sector` field on `stocks`.
# Links
##### Relevant Docs
- `data_models.py` (`Market`), `v_latest_fundamentals`, `project/design/valuation-model.md` (to write), Project Log M5.
##### Prerequisite for
- Any ranked "what to buy" screen; later ML (XGBoost) as a comparison baseline.
