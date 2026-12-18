---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Done
Priority: 🟡
Bucket: data-quality
Cycle: "5"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] **2026-12-18: scheduled into [[Cycle 5]]** as its main item (bg). Design: `project/design/fundamentals-quality.md` (proposed; needs bg's calls on D4 and D6).
> - **Found while writing it** (prod, read-only):
>   - **Quarterly cash flow is missing after Q1.** Operating cash flow is filled in Q2 50/499, Q3 12/513 and Q4 11/431 rows since 2021. 10-Qs report cash flow year-to-date, and `_deduplicate_facts` skips 6- and 9-month figures, so Q4 can't be derived either.
>   - **52/53-week fiscal calendars are mislabelled.** 21 stocks are affected (JNJ, KO, NVDA, AAPL, PFE, …), with 61 (fiscal year, label) groups holding two period ends. JNJ's quarter ending 2021-04-04 is stored as Q2. That breaks the Q4 derivation.
>   - 12 foreign filers have no EDGAR rows at all, and V never has `shares_outstanding`.
> - **Cycle scope:** the `check fundamentals` report first, then the fetcher fixes (label snapping, YTD de-cumulation), then a prod reload once bg decides on D4.
> - The "IB fallback" step below is proposed to be dropped (design D7): IB refuses fundamentals for this account (error 10358).

# Summary
Milestone **M4** + the carried-over EDGAR threads. The fundamentals data has *lots of gaps* (noted 2026-03-19). Build a diagnostic that flags missing quarters per stock (e.g. "AMGN missing Q2/Q3 2022"), improve the XBRL tag mapping so fewer concepts fall through, and handle the **Q4-only-in-annual** reporting case (many filers report Q4 only inside the 10-K, so Q4 = annual − (Q1+Q2+Q3)). Add an IB fallback path for gaps EDGAR can't fill.

# Development Plan
- [x] `check fundamentals [--list <watchlist>]` — report expected vs present `(period_end, period_type)` per stock; a gap-analysis SQL under `db/scripts/`. *Phase 1 done 2026-12-18: `price_retrival/fundamentals_check.py` + `rosmerta check fundamentals` (18 tests; Python, not SQL, following `check gaps`). Prod baseline since 2021: 45 missing quarters (44 are underived Q4s at 52/53-week filers), 1,429 empty field groups (cash flow filled in 32% of quarters), 18 label clashes (61 all-time), 6 stale, 12 no data. Details in the design doc's Findings.*
- [x] **Phase 2, fetcher fixes** (2026-12-18, code only): quarter labels snap 52/53-week period ends to the previous month end (D3); 6/9-month facts are de-cumulated into Q2/Q3 within one start date (D2); 17-week quarters count. `tests/test_edgar_quarters.py` (34). Checked without writing on 10 stocks: quarterly operating cash flow 5–6 → 23–24 per stock since 2021, label clashes to 0, missing Q4s now derived. V's EPS/shares are per-class facts companyfacts doesn't carry: not fixable here.
- [x] **Phase 3, reload prod** (2026-12-18; bg: D4 a, D6 a): `bulk fundamentals --replace` (CSV backup, then per-stock delete and re-save in one transaction), run over `core` (84 replaced, 12 empty, 0 failed) and `holdings`, after a pg_dump backup in `db_exports/`. `check fundamentals` since 2021: stocks with findings 95 → 27, cash flow filled 32% → 100%, missing quarters 45 → 1, label clashes 18 → 4 (company quirks: CEG, FDX, INCY). Score coverage and backtest essentially unchanged (only momentum has an edge). **The main checkout must have the new fetcher before the next weekly fundamentals step (due 2026-12-25)**, or its upsert would add old-label rows back.
- [ ] Extend `XBRL_TAG_MAP` in `edgar_api.py` for concepts currently missed; log unmapped tags encountered. *Out of this item's scope per the design (belongs to Better financials coverage and processing); e.g. MS revenue.*
- [x] Derive Q4 from annual − sum(Q1..Q3) when only the annual figure is filed. *Already existed; it now works for 52/53-week filers and for cash flow, after the phase-2 fixes.*
- [ ] ~~IB fallback for still-missing quarters (`--source ib`), mirroring the dividends fallback pattern.~~ *Dropped (design D7): IB refuses fundamentals for this account (error 10358).*

# Dependencies
##### Depends on
- Nothing hard.
##### Requires
- `fundamentals` table, EDGAR + IB.
# Links
##### Relevant Docs
- `price_retrival/edgar_api.py` (`XBRL_TAG_MAP`), `db/scripts/`, Project Log M4 + 2026-03-19 entry.
##### Prerequisite for
- [[Basic Valuation Model]] (needs clean, gap-free fundamentals to score on).
