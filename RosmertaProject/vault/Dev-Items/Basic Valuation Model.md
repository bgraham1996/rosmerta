---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟢
Bucket: analysis
Cycle: "5"
DependsOn: Valuation multiples history, Fair-value price model, Asset vs market relative metrics
StartDate: 
EndDate: 
tags: 
---
> [!info] **2026-12-17: design drafted** in `project/design/valuation-model.md`: three pillars (Value 40 / Momentum 30 / Growth & quality 30), percentile ranks averaged within pillars, stretch shown as context only, a coverage rule instead of waiting for gap detection, and a reported (not fitted) backtest. **Waiting on bg:** the five questions at the end of the doc.

> [!info] 2026-12-15: scheduled into [[Cycle 5]] by bg (draft plan made during the board tidy). Notes for the design step: sector/industry tags now exist in `stock_tags` (used by `price_models.market_comparison.resolve_peer_groups`), so no new `sector` column is needed; decide whether [[Fundamentals Gap Detection]] has to come first or whether factor coverage is just reported (13 foreign filers have no EDGAR fundamentals).

> [!info] 2026-12-11: bg decided the score waits for **[[Cycle 5]]** (not a Cycle 4 stretch goal). It stays in the backlog with `Cycle` blank until the Cycle 5 note exists, then gets scheduled there.

> [!info] 2026-12-11: item 7 (the capstone) of the [[Price Models and Market Comparison]] epic. Factors now come from that epic's items: multiples vs peer median ([[Valuation multiples history]], replacing "P/E vs sector median"), fair-value upside ([[Fair-value price model]]), relative momentum ([[Asset vs market relative metrics]]), and stretch from trend ([[Price movement range model]]). The "Sector metadata" requirement is already met: `sector`/`industry` tags exist on 99 stocks. It no longer waits for [[Fundamentals Gap Detection]]; it scores with a coverage flag instead. Write the factor set into `project/design/price-models.md` rather than a separate `valuation-model.md`.

# Summary
Milestone **M5** — a composite, **transparent** valuation score (no ML yet), so the universe can be ranked into one sortable "attractiveness" number per stock. Inputs are deliberately simple and explainable: trailing P/E vs sector median, revenue growth QoQ/YoY, EPS trend, and price vs 200-day MA. Each is normalised to a percentile rank within the universe and combined into a single score.

# Development Plan
- [ ] Define the factor set + weights in `project/design/valuation-model.md` (design first).
- [ ] Compute each factor across the `Market` universe; percentile-rank within the universe.
- [ ] Combine into one score; expose a sortable table (CLI + dashboard view).
- [ ] Keep it inspectable — show the per-factor contributions, not just the total.
- [ ] FakeDB tests for the factor math and ranking.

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
