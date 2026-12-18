# Fundamentals gap detection and quarterly repair — design

Status: **done 2026-12-18**. All three phases were built and run the same day: the report,
the fetcher fixes, and the prod reload (bg: D4 a, D6 a). Results are under *Findings*. Board item:
`RosmertaProject/vault/Dev-Items/Fundamentals Gap Detection.md` (Cycle 5). Builds on
`price-models.md` (`ttm_table`, the D7 filing lag) and follows `check gaps`
(`price_retrival/gaps.py`) for the report's shape. Related, not overlapping:
`Better financials coverage and processing` (wider tag coverage and derived metrics, later).

## Goal

Make the stored EDGAR fundamentals trustworthy at the quarterly level, and make the holes
visible. Two parts:

1. **`rosmerta check fundamentals`**: a read-only report of what's missing per stock: quarters,
   key fields within a quarter, a stale latest period, and stocks with no EDGAR data at all.
2. **Fix the two fetcher bugs** that cause most of the holes (found while writing this, see
   *What exists now*): quarters mislabelled for 52/53-week fiscal calendars, and
   year-to-date cash flow thrown away. Then reload prod.

The price models, the fair-value band and the valuation score all read these rows. Value is
the score's weakest pillar (slightly negative IC in the 2026-12-17 backtest), and P/FCF covers
only 56 of 96 `core` stocks, so its inputs are the obvious first thing to check.

What it is **not**: a new data source. IB's fundamentals feed is refused for this account
(error 10358), so the board item's "IB fallback" step is dropped (D7).

## Non-goals (first cut)

- Wider XBRL tag coverage, derived metrics, unit normalisation: those belong to
  `Better financials coverage and processing`.
- Foreign filers (20-F, IFRS taxonomy): see D6.
- Changing `ttm_table`'s fallback logic. It can stay as a safety net once the stored data is
  fixed (see *Out of scope / later*).

## What exists now (prod, checked 2026-12-18, `core` + `holdings` = 97 stocks, read-only)

**Pipeline.** `EdgarFundamentalsFetcher.get_fundamentals` (`price_retrival/edgar_api.py`) pulls
companyfacts, and `_deduplicate_facts` sorts each duration fact by length:
- ≤ 115 days → a quarter;
- \> 300 days from a 10-K → FY;
- **anything in between (6- and 9-month YTD) is skipped**.

`_determine_fiscal_quarter` labels a quarter from its period-end **month** relative to the
modal FY-end month. `_derive_q4_records` makes Q4 = FY − (Q1+Q2+Q3) when all three quarters
exist. Rows upsert on `uq_fundamental (stock_id, period_end, period_type)`. All 6,680 universe
rows have `source = 'edgar'` and go back to 2007-09-29.

**Coverage.** 85 of 97 stocks have fundamentals. Fill rates since 2021 by label:

| Label | Rows | Revenue | Net income | Op. cash flow | Capex | FCF | Shares |
|---|---|---|---|---|---|---|---|
| FY | 444 | 434 | 444 | 444 | 398 | 398 | 434 |
| Q1 | 463 | 449 | 463 | 460 | 404 | 404 | 449 |
| Q2 | 499 | 488 | 498 | **50** | 73 | **49** | 491 |
| Q3 | 513 | 503 | 513 | **12** | 36 | **12** | 505 |
| Q4 | 431 | 420 | 431 | **11** | 33 | **11** | 421 |

The income statement is near-complete. **Quarterly cash flow exists for Q1 only.**

**Surprise 1: cash flow is YTD in 10-Qs, and YTD is discarded.** Companies tag Q2 and Q3 cash
flow as 6- and 9-month figures, so `_deduplicate_facts` drops them. Q4 can't be derived
either, because the derivation needs Q2 and Q3. That's 409 Q4 rows with revenue but no
operating cash flow. It's why `ttm_table` falls back to "annual + quarters since − same
quarters a year earlier" for cash flow, as `CLAUDE.md` notes.

**Surprise 2: 52/53-week fiscal calendars are mislabelled.** 21 of the 85 stocks end periods in
the first days of a month:
- AAPL, AMD, COST, CRL, DE, DHR, DIS, EXEL, ILMN, INTC, JNJ;
- KO, MU, NUE, NVDA, PEP, PFE, SBUX, SMG, TMO, ZTS.

Labelling by month then shifts by one:
- **JNJ:** the quarter ending 2021-04-04 is stored as **Q2**, 2021-07-04 as Q3, and 2021-10-03
  as **Q4**. The FY ending 2021-01-03 is stored as **FY2021** but is fiscal 2020.
- **KO 2022:** 2022-04-01 is labelled Q2, and *both* 2022-07-01 and 2022-09-30 are Q3.
- **NVDA FY2023:** two Q2s (2022-05-01 and 2022-07-31).

In total, 61 (fiscal year, label) groups across 22 stocks carry two different period ends.
Q4 derivation then either skips the year (it thinks Q4 exists) or subtracts the wrong
quarters. `CLAUDE.md`'s note that "EDGAR labels drift, e.g. KO" is really this bug: EDGAR
isn't drifting. `ttm_table` already matches quarters by `period_end` and ignores labels, which
is why the price models still mostly work.

**Other holes:**
- **No EDGAR data at all (12):** ALC, ASML, AZN, BNTX, GSK, NVO, NVS, RHHBY, SQM, TECK, TSM, TTE.
  All are foreign filers. `fetch_log` records them as `success` with nothing stored.
- **Missing quarters:** 39 of 422 stock-calendar-years in 2021–25 have fewer than 4 distinct
  quarter ends.
- **Stale latest period:** median 79 days old. DUK, PLD and SO are over 200 days old.
- **V:** 93 rows, but `shares_outstanding` is never filled, so V is unscored in
  `valuation_score`. Probably its share classes; not investigated yet (D5).

## Decisions

### D1: fix at ingestion or at read time → **at ingestion** (recommended, load-bearing)

- **(a) Ingestion (recommended).** The fetcher stores true single-quarter values with correct
  labels, so every reader benefits: `ttm_table`, `dividend_analysis` payout and FCF coverage,
  `Asset`, and any future model.
  - Fits the project rule that the DB is the vendor-agnostic source of truth (store normalised
    values, map vendor quirks at ingestion).
  - Costs a reload of prod (D4).
- **(b) Read time.** Keep YTD facts and fix up in `ttm_table`. No reload, but every reader has
  to know the quirk. Only `market_comparison` would get it right.

This is the hardest choice to undo: once stored quarters mean "single quarter, correctly
labelled", readers will rely on it.

### D2: how to get Q2/Q3 cash flow → **de-cumulate YTD facts by shared start date** (recommended)

Keep 6- and 9-month facts in `_deduplicate_facts` as a separate `YTD` class, keyed by
`(start, end)`. A company's YTD facts within one fiscal year share their `start`, so:
- Q2 = H1 − Q1
- Q3 = 9M − H1
- Q4 = FY − 9M

Each subtraction only happens when both facts have the same `start`. A true single-quarter fact
always wins over a derived one. Derived values get a marker (D3) so they can be told apart.

- Alternative: subtract quarters already stored. It's simpler, but it inherits D3's label bug
  and can't fill Q2 when only YTD figures exist.
- Alternative: store YTD in new columns. That pushes the quirk to readers, and D1 rejects that.

This also gives `_derive_q4_records` the Q1–Q3 it needs for cash flow. Where there's a 9M YTD
fact, Q4 = FY − 9M is more robust anyway, because it doesn't need all three quarters.

### D3: quarter labels → **snap period ends to the nearest month end before labelling** (recommended)

In `_detect_fy_end_month` and `_determine_fiscal_quarter`, treat a period end in the first
~10 days of a month as the end of the previous month. This also gives FY its fiscal year:
JNJ's 2021-01-03 becomes fiscal 2020. `period_end` itself is stored unchanged, because it's
the real date. Only `period_type` and `fiscal_year` change.

- Alternative: label from each fact's `start` date (months since the fiscal-year start).
  It's exact, but only duration facts have a start, and balance-sheet rows need labels too.
  Snapping covers both.
- Alternative: EDGAR's `fy`/`fp` fields. They describe the *filing*, not the fact, so a
  10-Q's prior-year comparatives carry the current year. Not reliable.

Add a `derived` marker too: a nullable `basis` text column (`reported`, `ytd_diff`,
`fy_minus_q`). It needs a migration plus the matching change to the create bundle, per the
schema rule. **Optional**: skip it if bg would rather not change the schema, and log the basis
instead.

### D4: reloading prod (**needs your call**)

Fixing labels changes `period_type` on existing rows. The upsert key includes `period_type`,
so a re-fetch would **add** correctly labelled rows next to the old wrong ones rather than
replace them. Options:

- **(a) Per-stock delete-and-replace (recommended).** In one transaction per stock, delete its
  `source = 'edgar'` rows, then insert the re-fetched set. Back up first with a CSV export of
  `fundamentals` to `db_exports/` (gitignored). Run it as
  `bulk fundamentals --list core,holdings --force` with a new `--replace` flag, so the normal
  weekly upsert behaviour doesn't change. That's about 85 companyfacts requests, a minute or
  two at EDGAR's 10 req/s.
- **(b) A one-off SQL migration** to relabel in place, then a normal forced re-fetch to fill
  cash flow. No delete, but the relabelling logic would be duplicated in SQL.
- **(c) Leave old rows.** Not viable: every relabelled period end would then have two rows
  with different labels. That keeps the Q4 derivation and the label-based report wrong.

It rewrites every stored fundamentals row in prod, so it's bg's call. If bg says (a), I'd do
it with `check fundamentals` run before and after, and the counts recorded here.

### D5: what `check fundamentals` reports → **period-end based, independent of labels** (recommended)

Built like `gaps.py`: loaders read, and a pure detector works on DataFrames, with FakeDB tests.

- **Expected quarters** per stock: from the first to the last stored period end, step ~91 days
  (tolerance ±20) on the stock's own cadence. That works before and after the D3 fix.
- **Kinds of finding:**
  - `missing_quarter`: no row near an expected quarter end.
  - `missing_fields`: a field group empty in a quarter, with groups revenue, net income,
    operating cash flow / capex / FCF, shares and EPS.
  - `label_clash`: two period ends under one (fiscal year, label). Zero once D3 is fixed.
  - `stale`: latest period end older than 135 days, i.e. one quarter plus the 45-day filing
    lag.
  - `no_data`: in the watchlist but no EDGAR rows. Reported separately, as with the foreign
    filers in `refresh run`.
- **CLI:** `rosmerta check fundamentals [--list core,holdings] [--since 2021] [--detail|--summary]`,
  with Rich output, lazy imports and read-only access.
- **V's shares:** one targeted look at V's companyfacts during phase 2. If it's a share-class
  tag (`dei:EntityCommonStockSharesOutstanding` per class), sum the classes in `XBRL_TAG_MAP`
  handling.

### D6: foreign filers (**needs your call**)

The 12 no-data stocks file 20-F (annual, IFRS taxonomy) and 6-K (no XBRL). EDGAR companyfacts
has their `ifrs-full` facts, but **annual only**, so TTM would be stale by up to a year.
Options:
- **(a) Out of scope (recommended).** `check fundamentals` lists them as `no_data`, and the
  score keeps leaving them unscored, as now.
- **(b) Annual IFRS ingestion** in a follow-up item: a mapping of `ifrs-full` tags plus
  currency conversion. Several report in non-USD currencies (e.g. ASML EUR, NVO DKK, NVS CHF,
  GSK GBP), which touches
  `Cross currency and timezone support`.

These are 12% of the universe and mostly healthcare names bg follows (AZN, GSK, NVO, NVS), so
it's a real scope question.

### D7: the board item's IB fallback → **drop** (recommended)

IB refuses fundamentals for this account (error 10358, found during the dividends work).
Remove the step from the item rather than leaving it open.

## Out of scope / later

- `ttm_table`'s cash-flow fallback can stay. After the reload it should mostly report a
  `quarters` basis. Simplifying it is a later clean-up once the stored data has proven out.
- Wider tags and unmapped-tag logging: `Better financials coverage and processing`.
- A gap count in `refresh status` (the same optional idea as for price gaps).

## Build plan

1. **Report first (read-only, useful on its own).**
   - `price_retrival/fundamentals_check.py`: loaders plus a pure detector.
   - `rosmerta check fundamentals`.
   - `tests/test_fundamentals_check.py` with synthetic cases: a normal calendar year, a
     52-week calendar, a two-Q3 clash, a missing quarter, YTD-only cash flow, no data.
   - Run it on prod and record the baseline here under *Findings*.
2. **Fetcher fixes.**
   - D3 snapping in `_detect_fy_end_month` / `_determine_fiscal_quarter`.
   - D2 YTD de-cumulation in `_deduplicate_facts` plus `get_fundamentals`.
   - `_derive_q4_records` prefers FY − 9M.
   - Optional `basis` column (migration + create bundle).
   - Unit tests on synthetic companyfacts payloads (JNJ-like, KO-like, cash-flow-YTD), no
     network.
   - Check with `fetch fundamentals JNJ --no-db` and `KO --no-db` against the stored rows.
3. **Reload prod (after D4).**
   - Back up, run the replace pass, then re-run `check fundamentals`.
   - Re-run the coverage table above, `rosmerta score` coverage, and the value-pillar and
     fair-value backtests. Record before and after under *Findings*.
   - Update `CLAUDE.md`: the "labels drift" note and the `ttm_table` cash-flow wording.

Phases 1 and 2 are code-only and safe. Phase 3 touches prod data and waits for D4.

## Findings

### Phase 1 baseline: `check fundamentals` on prod (2026-12-18, before any fetcher fix)

**Built:** `price_retrival/fundamentals_check.py` (`load_members`, `load_rows`, then pure
`find_issues` / `summarise` / `field_coverage` / `expected_gaps`), `rosmerta check
fundamentals`, and `tests/test_fundamentals_check.py` (18 tests). Two departures from D5:
- **Missing quarters:** a step between stored quarter ends is rounded to whole quarters
  (≥ 137 days means one or more are missing), not "91 ± 20 days". The first run showed PEP
  and COST, whose fiscal years run 12/12/12/16 weeks, have real 112–119-day quarters, and
  ±20 flagged 11 of them falsely.
- **`--summary` is the default.** Missing cash flow alone produces ~1,400 findings, so the
  default view is one line per stock. Add `--detail`, `--kind` or `--symbol` for the rows.

`core` + `holdings` = 97 stocks, periods ending since 2021:

| Kind | Findings | Notes |
|---|---|---|
| `missing_quarter` | 45 | 44 sit on an FY row (Q4 never derived), all among the 21 52/53-week filers: the D3 bug. The other is DOW 2026-06-30, with no row near it. |
| `missing_fields` | 1,429 | Nearly all `cash_flow` (Q2–Q4). |
| `label_clash` | 18 | 61 with `--since 0`, matching the hand count above. |
| `stale` | 6 | DUK, PLD, SO (262 days), CEG (171), A (140), DE (138). |
| `no_data` | 12 | The foreign filers listed above. |

Field groups filled in stored quarters (1,906 quarters): revenue 98%, net income 100%,
**cash flow 32%**, shares 98%, EPS 98%. 95 of the 97 stocks have at least one finding.

Outliers worth a phase-2 look:
- **V:** shares and EPS empty in every quarter. That's the share-class question from D5.
- **MS:** revenue empty in every quarter. Banks tag net revenue differently
  (probably `RevenuesNetOfInterestExpense`). That belongs to `XBRL_TAG_MAP`, so it may sit
  under `Better financials coverage and processing` rather than here.
- **OKLO:** no revenue (pre-revenue) and patchy shares/EPS. That's real, not a fetch bug.

### Phase 2: fetcher fixes (2026-12-18, code only; prod not reloaded)

**Built** in `price_retrival/edgar_api.py`, tested in `tests/test_edgar_quarters.py` (34 tests;
suite 525):
- **D3:** `snap_month_end` (≤ 10th of a month → previous month end), used by
  `_detect_fy_end_month` and `_determine_fiscal_quarter`. `period_end` stays unchanged.
- **D2:** `_deduplicate_facts` now goes through `_classify_facts`, which keeps 6/9-month facts
  by `(start, end)`, and then `_decumulate`, which takes consecutive differences within one start
  date. Reported quarters win. EPS is excluded (`NO_DECUMULATE`). A windowed fetch reads 400
  days earlier so the chain keeps its Q1.
- **Single quarters up to 125 days** (was 115), so 17-week Q4s in 53-week years count.

Departures from the plan:
- **Q4:** `_derive_q4_records` is unchanged. Q4 = FY − (Q1+Q2+Q3) equals FY − 9M once Q2/Q3
  come from the same chain, so the separate "FY − 9M" path wasn't needed.
- **No `basis` column yet** (D3 optional, still open below).

**Checked against EDGAR without writing** (a full-history fetch compared with stored rows since
2021):

| Stock | Quarters stored → fetched | Op. cash flow filled | Label clashes | Relabelled |
|---|---|---|---|---|
| JNJ | 20 → 23 | 6 → 23 | 0 → 0 | 9 |
| KO | 21 → 23 | 6 → 23 | 1 → 0 | 8 |
| NVDA | 22 → 23 | 6 → 23 | 2 → 0 | 3 |
| DE | 21 → 24 | 6 → 24 | 1 → 0 | 6 |
| PEP | 23 → 23 | 6 → 23 | 0 → 0 | 0 |
| AAPL | 22 → 23 | 5 → 23 | 0 → 0 | 2 |
| COST | 23 → 24 | 5 → 24 | 0 → 0 | 0 |
| GOOGL | 23 → 23 | 6 → 23 | 0 → 0 | 0 |
| V | 23 → 23 | 5 → 23 | 0 → 0 | 0 |
| MSFT | 23 → 23 | 23 → 23 | 0 → 0 | 0 |

JNJ's four de-cumulated 2021 quarters sum to its FY operating cash flow (23.41B). The extra
quarters are the Q4s that couldn't be derived before, plus a few periods filed since the last
fetch.

**V:** its companyfacts has no company-level `EarningsPerShareBasic`/`Diluted` and only 2
cover-page share counts. V reports EPS and shares per class (A/B/C) as dimensioned facts,
which companyfacts leaves out. No `XBRL_TAG_MAP` change can fix that; it would need the filing's
XBRL instance or another source. V stays unscored.

### Phase 3: prod reload (2026-12-18)

**bg's calls:** D4 (a) per-stock delete-and-replace, and D6 (a) foreign filers out of scope.
The D3 `basis` column wasn't answered, so it was left out (no schema change).

**Built:** `bulk fundamentals --replace [--backup-dir]`. It writes a CSV backup of the whole
table, then for each stock deletes its `source = 'edgar'` rows and inserts the re-fetched set
in one transaction (`_save_fundamentals_to_db(replace=True)`). It refuses `--start`/`--end` and
implies `--force`. A stock that fetches nothing keeps its rows. Tested in
`tests/test_fundamentals_replace.py` (6); suite 531.

**Run:**
- **Backups** in the main checkout's `db_exports/` (gitignored):
  `fundamentals-pre-reload-20261218-180200.dump` (pg_dump `-Fc` of the table) and the CLI's
  CSVs `fundamentals-backup-20261218-180249.csv` / `-180342.csv`.
- **Passes:**
  - `core`: 84 replaced, 12 empty (the foreign filers, untouched), 0 failed, 6,769 periods.
  - `holdings`: 4 replaced, 1 empty, 0 failed, 246 periods.

**Before → after** (`check fundamentals`, `core` + `holdings`, since 2021):

| | Before | After |
|---|---|---|
| Stocks with findings | 95 / 97 | 27 / 97 |
| `missing_quarter` | 45 | 1 (DOW 2026-06-30) |
| `missing_fields` | 1,429 | 130 |
| `label_clash` | 18 (61 all-time) | 4 (25 all-time) |
| `stale` | 6 | 5 (DE caught up) |
| `no_data` | 12 | 12 (D6: out of scope) |
| Cash flow filled, stored quarters | 603 / 1,906 (32%) | 1,949 / 1,953 (100%) |

- **The 4 remaining clashes are company quirks,** not the 52/53-week bug: a CEG stub period
  around its 2022 spin-off, FDX quarters ending on two patterns in 2025, and one INCY period
  ending 2024-05-31. All-time clashes left are older history of the same kind.
- **Stale:** DUK, PLD and SO still end at 2026-03-31 after a fresh fetch, so the newer
  periods aren't in companyfacts under the tags mapped. Worth a look later; not a fetcher bug
  found here.
- **Remaining `missing_fields`:** V (shares/EPS, per-class), MS (revenue tag), OKLO
  (pre-revenue) and similar.

**Downstream:**
- **Multiples coverage over `core`:** P/E 70 → 70, P/S 82 → 82, P/FCF 63 → 63 of 96.
  `ttm_table`'s fallback was already filling in cash flow from annual data, so coverage is set by
  positive denominators; TTM cash flow now comes from real quarters.
- **Score:** 83 of 97 scored, as before.
- **Score backtest** (2020→, after; before from `valuation-model.md`): composite IC +0.024 at 63
  bars (≈ 0.025 before), value still slightly negative (−0.011 at 63), momentum +0.057, t 2.58
  (≈ 0.06, t 2.6). **The cleaner fundamentals didn't change the finding that only momentum shows
  an edge.**

## Open questions

- **D4:** ~~reload prod~~: answered (a) and done 2026-12-18.
- **D6:** ~~foreign filers~~: answered (a), out of scope.
- **D3 (minor):** the `basis` column is still open; left out for now.
- **D7:** dropping the IB fallback step was recommended. bg hasn't objected, so the board item
  shows it as dropped.

## Links

- Board: `RosmertaProject/vault/Dev-Items/Fundamentals Gap Detection.md`; Cycle 5 note.
- Code: `price_retrival/edgar_api.py` (`_deduplicate_facts`, `_determine_fiscal_quarter`,
  `_derive_q4_records`, `_save_fundamentals_to_db`); `price_models/market_comparison.py`
  (`ttm_table`, `_ttm_flow`, `known_from`, `clean_shares`); `price_retrival/gaps.py` (pattern).
- Docs: `price-models.md` (D7 filing lag, TTM), `valuation-model.md` (value-pillar coverage
  and backtest).
