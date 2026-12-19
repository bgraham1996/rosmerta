---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Done
Priority: 🟡
Bucket: data-quality
Cycle: "6"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] 2026-12-18: **Done.** bg asked for D8 too.
> - `price_models/fundamental_metrics.py` computes at read time: TTM margins, ROE and ROA on average balances, net debt and net debt ÷ operating income, OCF ÷ net income, and YoY revenue and operating-income growth.
> - `rosmerta metrics` shows them, point in time.
> - 7 tests; suite 596.
> - Not part of the score.
> [!info] 2026-12-18: **phases 1–3 done and prod reloaded** (bg: D4 b, D6 a, D9 back up and reload). Fetcher fixes in cf07ae9. Effects of the reload:
> - `total_liabilities` = assets: 847 rows → 0;
> - gross profit filled: 28% → 67%;
> - debt is now total borrowings (74 stocks changed);
> - IBKR P/S is 5.15 (was about 2.5× too high), and MS has revenue.
>
> New tools: `check edgar-tags` and `check fundamentals --filings` (flags DUK, PLD, SO, CEG). In the score backtest value is still slightly negative and momentum is still the only pillar with an edge. Backups: `db_exports/fundamentals-pre-financials-reload-20261218-231927.dump` + CSVs. **Left:** D8 derived metrics (optional). The item stays In Progress until bg decides to build or drop them.
> [!todo] 2026-12-18: **design doc drafted, waiting on bg's review**: `project/design/financials-coverage.md`. Probing prod and EDGAR found three bugs that change numbers the models use:
> - `total_liabilities` holds total assets in 847 rows for 31 stocks;
> - IBKR revenue is commissions only (2.44 bn vs 6.21 bn net revenue), and MS has none;
> - `total_debt` is long-term only and loses the current portion when filers switch tags (KO, DUK).
>
> DUK/PLD/SO are two quarters behind because EDGAR's companyfacts lags their filings, not because of tags. **Needs bg:** D4 (debt definition), D6 (stale filers: report vs parse filings), D9 (reload after the fixes).
> [!info] **2026-12-18: scheduled into [[Cycle 6]]** (bg), as its main item. Design doc first; leads from the fundamentals reload are in `project/design/fundamentals-quality.md` (*Findings*).

> [!note] Your item — drafted from the title. Edit freely. Migrated to the new schema + Cycle 2.

# Summary
Broaden and clean the fundamentals pipeline beyond the current EDGAR pull: capture more statement line-items, widen XBRL tag coverage, compute derived metrics (margins, growth, ratios), and handle units/restatements consistently. This is the broader coverage/quality effort that **extends** [[Fundamentals Gap Detection]] (which focuses on finding the missing quarters).

# Development Plan
- [x] Audit captured vs desired line-items across income statement / balance sheet / cash flow. *(design doc, What exists now)*
- [x] Extend `XBRL_TAG_MAP` in `edgar_api.py`; log unmapped concepts to find gaps. *(D3 revenue, D2/D4/D5 via `COMPONENT_TAGS`; unmapped concepts via `check edgar-tags`, D7)*
- [x] Compute derived metrics into `fundamentals` (or a view): margins, YoY/QoQ growth, key ratios. *(D8: read time in `price_models/fundamental_metrics.py` + `rosmerta metrics`; not stored)*
- [x] Fix wrong stored fields: liabilities, broker revenue, debt definition, gross profit (D2–D5); back up and reload prod (D9).
- [x] Report filers whose companyfacts lag their filings (`check fundamentals --filings`, D6 a); parser follow-up: [[EDGAR filing fallback for lagging filers]] (Cycle 7).
- [x] Normalise units and handle restated periods so downstream analysis is consistent. *(checked: latest filing already wins and units are per tag; no change needed)*

# Dependencies
##### Depends on
- Overlaps with [[Fundamentals Gap Detection]] — coordinate so they don't double up.
##### Requires
- EDGAR (+ optional IB fallback); `fundamentals` schema changes for new columns.
# Links
##### Relevant Docs
- `price_retrival/edgar_api.py` (`XBRL_TAG_MAP`), `db/init.sql` (`fundamentals`, `v_latest_fundamentals`), Project Log 2026-03-19 (EDGAR gaps).
##### Prerequisite for
- [[Basic Valuation Model]] (richer, cleaner fundamentals to score on).
