---
FileType: 🚥 Dev Item
Type: Enhancement
Status: In Progress
Priority: 🟡
Bucket: data-quality
Cycle: "6"
DependsOn: 
StartDate: 2026-12-18
EndDate: 
tags: 
---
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
- [ ] Audit captured vs desired line-items across income statement / balance sheet / cash flow.
- [ ] Extend `XBRL_TAG_MAP` in `edgar_api.py`; log unmapped concepts to find gaps.
- [ ] Compute derived metrics into `fundamentals` (or a view): margins, YoY/QoQ growth, key ratios.
- [ ] Normalise units and handle restated periods so downstream analysis is consistent.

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
