---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: dashboards
Cycle: "4"
DependsOn: Asset vs market relative metrics, Valuation multiples history
StartDate: 2026-12-11
EndDate: 2026-12-15
tags: 
---
> [!info] Child of [[Price Models and Market Comparison]] (item 6). Added 2026-12-11 mid-[[Cycle 4]].

> [!success] **Done 2026-12-15**: bg reviewed the price models in the dashboard and accepted them. Code: `dashboards/views/market_vs_asset.py` (models in `price_models/`). The four model modules moved into the `price_models/` package the same day.

> [!todo] **2026-12-11: code complete, awaiting bg's browser check** (branch `worktree-market-vs-asset-view`, on top of `worktree-price-ranges`). `dashboards/views/market_vs_asset.py` + `dashboards/figures/market_vs_asset.py`; `tests/test_market_vs_asset_view.py` (7 tests; suite 336 passing).
> - **Verified against prod by driving the Dash callbacks over HTTP** on a worktree server (port 8051, since stopped). The Chrome extension wasn't connected, so nobody has looked at it in a browser yet.
> - Screener vs SPY: 97 rows, 11.3 s cold, 3.1 s on a benchmark switch.
> - Stock tab 0.1–0.2 s: PFE shows 8 stats and all 3 charts (6, 9 and 2 traces); KO's status explains its peers are the whole watchlist, and its multiple chart says "Watchlist median"; an unknown ticker gets a clear message.
> - Peers tab: PFE's 15 pharma peers.
>
> **To check:** `uv run main.py dashboard` → View "Market vs Asset".

# Summary
A Dash view that puts it together: pick a watchlist and a benchmark, screen the universe on relative and valuation metrics, then drill into one stock to see it against the market. It follows the tabbed pattern of the [[Dividend Returns View]].

# Development Plan
- [x] `dashboards/views/market_vs_asset.py` registered with `@register_view`, added to `views/__init__.py`. No DB queries at import time.
- [x] **Screener tab** (AG Grid): excess 3m/1y, relative-strength percentile, beta/alpha, capture, P/E (+ vs peers), P/S, P/FCF, fair value + upside + position vs band, 3-month range width, stretch vs the 50-day average and its percentile, market share, market cap, peer group. Clicking a row opens the Stock tab. Benchmark selector: SPY / XLV / watchlist average / peer group.
- [x] **Stock tab**: stat strip; stock vs SPY, XLV, universe and peers rebased (selected benchmark highlighted) with the relative-strength line; price with the fair-value band and the 3-month cone; P/E, P/S or P/FCF vs peer median; 1y/3y/5y window.
- [x] **Peers tab**: the stock's peer group side by side, with which group was used and why (D2).
- [x] All four model items had landed, so the view ships complete.
- [x] Figure builders in `dashboards/figures/market_vs_asset.py`; pure helpers tested.
- [x] bg checks it in the browser and marks Done. *(2026-12-15)*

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
