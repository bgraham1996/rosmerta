---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: dashboards
Cycle: "6"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] 2026-12-18: **Done.** bg looked over the Sector Moves page and was happy with it. Shipped: the ten SPDR ETFs in `benchmarks` with full history (c0e52cd), the `price_models/sector_moves.py` model (baaa683) and the view (c3f6d95, pushed; CI green).
> [!info] 2026-12-18: **view built** (`dashboards/views/sector_moves.py` + `dashboards/figures/sector_moves.py`, 8 view tests; suite 556). Every callback was fired against a local dashboard on prod data: the cold load is 3.1 s, and the grid, headline, heatmap, contribution chart, members drill-down and ETF lines all came back filled. The ETF history is complete (all 12 at 12,217 bars). Not checked by eye: the Chrome extension wasn't connected, so bg should look at the layout once (`rosmerta dashboard` → Sector Moves). Status stays In Progress until then.
> [!info] 2026-12-18: **model built** (`price_models/sector_moves.py`, 14 tests; suite 548). Contributions are buy-and-hold over the period with weights fixed at its start, so they add up exactly to the universe's period return; `median` gives returns only. On prod (core + holdings, 1m to 12-17) the equal-weight universe was −1.9% with materials the biggest drag. Cap-weighted it was −3.3%, mostly technology (AAPL, NVDA, MSFT). Energy is a single foreign filer (TTE) with no shares, so it has no cap weight. One holding (OKLO) has no sector tag and shows as `untagged`. **Next:** the view (`dashboards/views/sector_moves.py`).
> [!todo] 2026-12-18: started early, before the cycle opens. The ten ETFs are added to `benchmarks_watchlist.sql` and **seeded in prod**: `benchmarks` now has 12 members, and the 10 new ones have 0 bars. `market_comparison.SECTOR_ETFS` maps each of the 11 `sector` tags to its ETF. `stock_vs_benchmarks` now shows SPY, XLV and the stock's own sector ETF only, so the Stock tab chart doesn't get 12 lines. 3 new tests; suite 534. **Left:** the history fetch, which needs the Gateway: `uv run main.py bulk price --list benchmarks` (the dry run shows the new ETFs from 2020-01-01, the same start as SPY/XLV). The nightly `refresh run` would also pick them up from 2020 on its own once the Gateway is up.
> [!info] **2026-12-18: added to [[Cycle 6]] before its start** (bg). Decided the same day: add the SPDR sector ETFs to `benchmarks` for a market-wide view beside our own universe.

# Summary
A dashboard view that breaks market movements down by sector: which sectors moved, by how much, and how much of the overall move each one explains. The tags already exist. On 2026-12-18, 96 of the 97 `core` + `holdings` stocks had an active `sector` tag across 11 sectors (and an `industry` tag, 42 values). The universe is lopsided, though: healthcare 37, technology 12, materials 10, industrials 10, utilities 6, financials 6, communication services 5, consumer staples 4, consumer discretionary 3, real estate 2, energy 1. So the SPDR sector ETFs give the market-wide picture next to it.

# Development Plan
- [x] **Sector ETFs:** *(seeded 2026-12-18; history fetched the same day: 12 × 12,217 hourly bars, 2020-01-02 → 2026-12-18)* add XLK, XLF, XLE, XLI, XLB, XLU, XLP, XLY, XLRE and XLC to the `benchmarks` watchlist beside SPY and XLV (seed in `db/db_scripts/seeds/benchmarks_watchlist.sql`), then `bulk price --list benchmarks`. XLRE starts in 2015 and XLC in 2018, so their history is shorter.
- [x] **Model (pure, tested):** *(2026-12-18: `price_models/sector_moves.py`)* a `price_models/sector_moves.py` (or functions in `market_comparison`). It reuses `load_comparison_data` and `average_returns` (equal / median / cap weighting) grouped by the `sector` tag.
  - Sector returns over 1d / 1w / 1m / 3m / YTD / 1y.
  - **Contribution** to the universe's move: sector weight × sector return, summing to the universe return.
  - Breadth per sector (% of members up) and the top / bottom movers within each.
  - Rebased sector index lines.
  - Sectors with < 3 members are flagged, not hidden.
- [x] **View:** `dashboards/views/sector_moves.py`, registered in `dashboards/views/__init__.py`, with a period selector and a weighting toggle. Panels:
  - a sector × period heatmap;
  - a contribution waterfall or bar chart for the chosen period;
  - rebased sector lines with an "ETFs vs our universe" toggle;
  - a drill-down table of a sector's members.

  No DB queries at import time, per the dashboard rule.
- [x] Tests (`tests/test_sector_moves.py`, synthetic data, 14 tests).
- [x] The view's data helpers, tested like the other views' (`tests/test_sector_moves_view.py`, 8).
- [x] Docs: `CLAUDE.md` views list, README.

# Dependencies
##### Depends on
- Nothing hard. The tags are already populated (`db/db_scripts/seeds/seed_stock_tags.sql`).
##### Requires
- The sector ETF price history (Gateway, one `bulk price` run).

# Links
##### Relevant Docs
- `price_models/market_comparison.py` (`average_returns`, `resolve_peer_groups`), `dashboards/views/market_vs_asset.py` (grid/figure helpers to reuse), `db/init.sql` (`stock_tags`, `v_active_tags`).
##### Prerequisite for
- Sector-aware screens and regime views later (e.g. [[Basic clustering analysis]]).
