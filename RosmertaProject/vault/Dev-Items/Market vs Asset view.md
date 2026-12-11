---
FileType: 🚥 Dev Item
Type: Feature
Status: Planned
Priority: 🟡
Bucket: dashboards
Cycle: "4"
DependsOn: Asset vs market relative metrics, Valuation multiples history
StartDate: 
EndDate: 
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 6). Added 2026-12-11 mid-[[Cycle 4]].

# Summary
A Dash view that puts it together: pick a watchlist and a benchmark, screen the universe on relative and valuation metrics, then drill into one stock to see it against the market. It follows the tabbed pattern of the [[Dividend Returns View]].

# Development Plan
- [ ] `dashboards/views/market_vs_asset.py` registered with `@register_view`, added to `views/__init__.py`. No DB queries at import time.
- [ ] **Screener tab** (AG Grid): excess returns, beta/alpha, relative-strength percentile, multiples vs peer median, fair-value upside, stretch-from-trend z-score. Clicking a row opens the Stock tab.
- [ ] **Stock tab**: price vs the selected benchmark (rebased), the relative-strength line, multiples vs peer median and own history, and the price chart overlaid with the fair-value band and the expected-range cone.
- [ ] **Peers tab**: the stock's peer group side by side (which group was used and why, per D2).
- [ ] Tabs for the fair-value band and cone appear as those items land; the view ships with whatever is ready.
- [ ] Figure builders in `dashboards/figures/market_vs_asset.py`; pure helpers tested like `tests/test_dividend_screener.py`.

# Dependencies
##### Depends on
- [[Asset vs market relative metrics]], [[Valuation multiples history]]; then [[Fair-value price model]] and [[Price movement range model]] for their overlays.
##### Requires
- `dash-ag-grid` (already used by the dividend view).
# Links
##### Relevant Docs
- `dashboards/views/dividend_returns.py` (pattern), `dashboards/symbols.py` (`resolve_symbol`), `dashboards/figures/`.
##### Prerequisite for
- Day-to-day "what to buy" screening.
