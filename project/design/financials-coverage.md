# Better financials coverage and processing — design

Status: **done 2026-12-18.** All four phases were built and prod reloaded (bg: D4 b, D6 a
with a Cycle 7 follow-up, D9 back up and reload, then "build D8"). Results are under
*Findings*. Board item:
`RosmertaProject/vault/Dev-Items/Better financials coverage and processing.md` (Cycle 6, main
item). It picks up where `fundamentals-quality.md` stopped: that work fixed quarter labels and
year-to-date cash flow and reloaded prod, and its *Findings* left four leads (MS revenue, the
DUK/PLD/SO stale tails, unmapped tags, derived metrics). Probing those found three bugs that
change numbers the models already use, so the first cut puts correctness before coverage.

## Goal

Stored EDGAR fundamentals that are **right before they are wide**:

1. Fix the fields that are wrong today: `total_liabilities` (a fallback stores total assets),
   revenue for brokers and banks (IBKR stores commissions only, MS stores nothing), and
   `total_debt` (long-term debt only, which drops short-term borrowings, commercial paper and,
   for some filers, the current portion).
2. Fill fields that can be derived from data we already fetch (`gross_profit`).
3. Make the remaining gaps visible: filers whose EDGAR summary lags their filings (DUK, PLD,
   SO), and which XBRL concepts a company uses for a column we leave empty.
4. Derived metrics (margins, growth, returns) only after the inputs are right, and computed at
   read time.

The value pillar is the score's weakest (slightly negative IC), and three of its four multiples
(P/S, P/FCF, EV/sales) read these fields. EV/sales reads `total_debt` directly
(`market_comparison.py:1089`).

## Non-goals (first cut)

- Foreign filers (20-F, IFRS taxonomy): out of scope, as decided in `fundamentals-quality.md` D6.
- V's per-class EPS and shares (dimensioned facts, absent from companyfacts).
- A second data source. IB's fundamentals feed is refused for this account (error 10358).
- New stored ratio columns (D8).

## What exists now (prod, checked 2026-12-18, `core` + `holdings`, EDGAR rows since 2021, read-only)

85 stocks with EDGAR rows (the other 12 are foreign filers). Quarterly fill rates:

| Field | Quarters filled | Note |
|---|---|---|
| revenue, net income, EPS, assets, equity, OCF, shares | 97–100% | |
| `total_liabilities` | 99% | **but 847 rows / 31 stocks hold total assets** (D2) |
| `operating_income` | 81% | financials 50%, real estate 48%, materials 51% |
| `total_debt` | 82% | 8 stocks never filled (incl. F, IBKR); definition too narrow (D4) |
| `cost_of_revenue` | 66% | |
| `gross_profit` / `gross_margin` | 28% | most filers don't tag GrossProfit; derivable (D5) |
| `cash_and_equivalents`, capex, FCF | 88–92% | |
| bank / insurer columns | 1–44% | as expected, filled for financials only |

Specific findings:

- **`total_liabilities` = `total_assets`** in 847 rows for 31 stocks (AAL, ABBV, ABT, ADSK, ALB,
  AMD, AMGN, AMZN, AWK, BDX, CTVA, DHR, DIS, DOW, DUK, FDX, FMC, GILD, HON, ILMN, INTC, JAZZ,
  KO, LLY, MRK, OKLO, ORCL, T, TMO, UPS, VZ). `XBRL_TAG_MAP['total_liabilities']` falls back to
  `LiabilitiesAndStockholdersEquity`. The comment says "subtract equity", but nothing does. KO
  and AMZN don't tag `Liabilities` at all. Nothing downstream reads the column yet, so the
  damage is limited to the DB and anyone querying it.
- **Revenue for financials:**
  - IBKR stores **2.44 bn** for FY2025: `RevenueFromContractWithCustomerExcludingAssessedTax`
    is first in the list and covers commissions only. Its net revenue
    (`RevenuesNetOfInterestExpense`) is **6.21 bn**, so P/S is about 2.5× too high.
  - MS stores no revenue. It tags only `RevenuesNetOfInterestExpense` (70.6 bn for FY2025),
    which isn't mapped.
  - BAC is right (`Revenues`, 113.1 bn).
- **`total_debt`** takes `LongTermDebt`, then `LongTermDebtAndCapitalLeaseObligations`, then
  `LongTermDebtNoncurrent`, first match per period.
  - Short-term borrowings and commercial paper are never included.
  - When a filer moves from `LongTermDebt` (which includes current maturities) to a noncurrent
    tag, the current portion silently drops out. KO did this in 2024, DUK in 2026.
  - F has no match since 2020, because Ford Credit's debt is tagged outside these concepts.
  - EV is therefore understated for leveraged names, and their EV/sales looks cheap.
- **DUK, PLD, SO stop at 2026-03-31.** Their 10-Qs for 2026-06-30 and 2026-09-30 are filed with
  XBRL (submissions API), but companyfacts has **no us-gaap fact** after 2026-04-01 for any of
  them. This isn't a tag problem: the EDGAR summary lags these filers (DUK and SO file
  combined multi-registrant reports, PLD a combined Inc./LP report).
- **Unmapped concepts:** a company has 340–920 us-gaap concepts in companyfacts, and the map
  uses ~25 per column set. Logging every unmapped one would be ~600 lines per company.
- **Derived ratios:**
  - `_compute_ratios` already stores gross/operating/net margin, ROE and D/E at fetch time,
    from the same flawed inputs.
  - `pe_ratio` is always NULL; the price models compute multiples at read time.
  - Growth exists at read time: `valuation_score.growth_table` over `ttm_table`.
- **Restatements:** `_classify_facts` keeps the latest-filed value per period, so restatements
  already win. **Units:** each tag's unit lists are merged, which is safe because a tag carries
  one kind of unit. No change proposed for either.

## Decisions

### D1: order of work → **correctness first, then visibility, then derived metrics** (recommended)

Fix D2–D5 in the fetcher, reload, then build the reports (D6, D7). Derived metrics (D8) come
last, and they're the first thing cut if the holiday fortnight runs short (Cycle 6 cut order).

### D2: `total_liabilities` → **`Liabilities`, else assets-side total − total equity incl. NCI** (recommended)

Drop `LiabilitiesAndStockholdersEquity` from the tag list. When `Liabilities` is absent for a
period, derive `LiabilitiesAndStockholdersEquity − StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest`
(falling back to `StockholdersEquity` when NCI equity isn't tagged; that overstates liabilities
by the NCI, which is usually small). This is the same pattern as FCF = OCF − capex.
Tested on synthetic facts. KO, AMZN and the other 29 get real liabilities.

### D3: revenue for brokers and banks → **put `RevenuesNetOfInterestExpense` first** (recommended)

Options:
- **(a)** Add it at the top of `XBRL_TAG_MAP['revenue']`. Only financial filers use the
  concept, and for them it is the headline "net revenues". Merging is per period, so a filer
  that switches tags keeps both halves.
- **(b)** Make the fetcher sector-aware via `stock_tags`. This couples the fetcher to our tags;
  rejected.
- **(c)** Take the largest revenue-like concept per period. This is fragile: gross interest
  income can exceed net revenue.

**Recommend (a)**, with a build-time check of which of the 85 stocks carry the concept, so that
no non-financial changes unexpectedly.

### D4: what `total_debt` means (**needs your call**)

- **(a)** Keep it as is: long-term only, first match.
- **(b)** **Total borrowings**, the usual EV definition:
  - long-term debt including current maturities: `LongTermDebt`, else
    `LongTermDebtNoncurrent + LongTermDebtCurrent` (or the `…CapitalLeaseObligations` pair);
  - plus `ShortTermBorrowings` and `CommercialPaper` when tagged for that period;
  - `DebtLongtermAndShorttermCombinedAmount` wins when present.
  - Leases are excluded.
- **(c)** (b) plus finance and operating lease liabilities (the "lease-adjusted" view).

**Recommend (b).** It fixes the KO/DUK current-portion drop and adds short-term funding, which
is part of EV. (c) makes EV/sales jump for retailers and airlines, which have heavy operating
leases, and it isn't how the peers' multiples are usually quoted. F will likely still be empty
(segment-specific tags), and that is reported rather than guessed. **Effect:** EV and EV/sales
rise for leveraged names, D/E rises, and the value pillar's EV/sales ranks move.

### D5: `gross_profit` → **derive revenue − cost of revenue when GrossProfit isn't tagged** (recommended)

- Fill it in only when both inputs exist for the period.
- Skip it when the cost tag is `CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization`,
  since excluding D&A would overstate the margin.
- Banks, REITs and utilities mostly have no cost-of-revenue line, so they stay NULL, which is
  correct.
- `gross_margin` then follows. Expected quarter fill: from 28% to about 60%.

### D6: filers whose companyfacts lag their filings (DUK, PLD, SO) (**needs your call**)

- **(a)** **Report it:** `check fundamentals` gains a kind `behind_filings`. It compares the
  latest 10-Q/10-K report date in the submissions API with the newest stored period (one
  extra SEC request per stock, within the 10 req/s limit).
- **(b)** (a) plus a fallback that reads the missing quarters from each filing's XBRL instance
  document (the `*_htm.xml` in the filing archive), through the same classify / de-cumulate
  pipeline. This is a real parser (contexts, units, dimensions to skip), about a day of work.
- **(c)** Leave it. The three are utilities/REITs, two quarters behind.

**Recommend (a) now, and (b) as its own backlog item** if the lag persists into 2027. It might
be a temporary SEC backlog for combined filings, and (a) will show whether it clears.

### D7: unmapped-tag visibility → **a curated candidate report, not fetch-time logging** (recommended)

`rosmerta check edgar-tags SYMBOL [--column C]`: read-only, one companyfacts request. For each
stored column it prints:
- which mapped tags hit, with fact count and date range;
- the curated candidate concepts present that the map doesn't use (e.g.
  `RevenuesNetOfInterestExpense`, `DebtCurrent`, `InterestExpense`).

The candidate list lives next to `XBRL_TAG_MAP` as `CANDIDATE_TAGS`. That gives a five-second
answer to "why is X empty for Y" instead of 600 log lines per fetch. Fetch-time logging is
limited to one INFO line per stock naming the columns that came back all-empty.

### D8: derived metrics → **read time, in `price_models`, after D2–D5** (recommended)

- Keep the stored margins as they are; a reload recomputes them from the fixed inputs.
- Add a read-time `fundamental_metrics(ttm)` next to `growth_table`:
  - TTM gross / operating / net / FCF margin;
  - ROE and ROA on average equity / assets;
  - net debt / EBITDA-proxy (operating income + D&A isn't stored, so it would be operating
    income only, and labelled as such);
  - interest cover, once `InterestExpense` is mapped.
- This matches "fetchers persist, models compute" and needs no schema change. Whether any of
  them joins the score is a later decision (`valuation-model.md`), not part of this item.

### D9: reloading prod after D2–D5 (**needs your call**)

These fixes change stored values, so they need the same per-stock replace as the 2026-12-18
reload: `bulk fundamentals --list core --replace` then `--list holdings`. That writes a CSV
backup first and takes one transaction per stock. A `pg_dump` of the table goes first too.

- **(a)** Reload both lists once D2–D5 are merged.
- **(b)** Reload only the affected stocks (the 31 in D2, the financials, and those whose debt
  changes).

**Recommend (a).** The 2026-12-18 reload took about a minute per list, and this leaves one consistent basis.

### D10: gross profit consistency (2026-12-23, built)

D5 trusted the first cost tag and mixed tagged with derived figures. Traced over all 85 EDGAR stocks:

- **Largest cost tag wins.** CAT tags a small sub-item `CostOfGoodsAndServicesSold` (0.05 of 44.75 bn
  in 2025), so its full-year margin came out near 100% and Q4 above revenue.
- **Within a fiscal year, tagged and derived figures must agree** to 10% of revenue. If most periods
  disagree, the cost line is partial (CRL, EXEL) and nothing is derived that year. If one does, that
  tagged figure is stale (HON Q3 2025, revenue restated) and is replaced.
- **Q4 in a mixed year comes from costs**, not from subtracting tagged quarters from a derived year
  (AMGN, ABT, TMO, GILD, A).
- **Gross profit above positive revenue is left empty.** Negative stays: ALB, MU and MRNA had some.

Compared with prod: 188 of 6,797 periods change, 33 of them to empty; revenue and net income change
nowhere. Since 2021 only CAT and HON change by more than a rounding. No figure above revenue remains.

**Prod reloaded 2026-12-23** with `--replace` for `core` and `holdings`, after a `pg_dump` and CSV
backups in `db_exports/`. A before/after comparison matched the above: only `gross_profit` and
`gross_margin` changed, no row was lost, and A gained its new fiscal year. HON Q4 2024 went from 37% to
57%, because its full year is restated and its quarters aren't.

Known and left: CVS's margin steps from about 20% to 45% in 2023, when its cost tag stopped covering
health-care costs. Derived Q4s of restated years were wrong in every column, not only this one: see
D11.

### D11: one basis per fiscal year (2026-12-27, built)

Q4 = full year − (Q1 + Q2 + Q3) took the latest filing for each, so a year restated for a spin-off was
subtracted from quarters that weren't (MMM 2022 $0.01bn, DD 2023 −$2.6bn), a lone restated quarter
threw it the other way (HON 2025), and MA's quarters came from a different tag to its year.
`price_retrival/edgar_basis.py` settles each year before extraction:

- **Revenue says which basis a filing is on.** The year is replayed as it stood after each filing and
  the newest *coherent* version wins: a Q4 some 10-K reports fits; or all three quarters were restated
  (or none, nor the year) and Q4's share of the year is within 6 points of the company's usual share.
- **A tag that has quarters but never the year** is set aside when another tag has both.
- **Costs never restated to match go empty.** Net income and cash flow keep their latest version,
  because a spin-off doesn't change those totals. EPS always uses the latest filing (split-adjusted).
- **No coherent version:** the year stays as first reported. If its Q4 is impossible, Q4 stores only
  the balance sheet, net income and cash flow (VTRS 2019).
- **A derived Q4 cost below zero is left empty** (CAT's cost of revenue).
- **Full-year rows keep the latest restated figures**, so a year's quarters may not add up to its FY
  row. Growth between two fiscal year ends compares those rows (`market_comparison.growth_pair`).

Rejected: storing the settled full year too. It made the year after a restatement look like a fall
(BDX 2026: −10.9% instead of +4.9%). Also rejected: preferring an older basis with more columns filled,
which did the same to HON's 2025.

Checked offline on 85 stocks (6,799 periods, facts of 2026-12-23): no row lost, no full-year figure
changed, 214 quarterly revenues changed. Derived Q4s that match a Q4 the company itself reports went
from 1,457 to 1,518 of 1,618. Odd Q4 revenues (under half or over twice the other quarters) went from
47 to 20: seasonal (SMG), lumpy (MRNA, SMR, IBKR 2016) or start-up years.

**Prod reloaded 2026-12-27** with `--replace` for `core` and `holdings`, after a `pg_dump` and CSV
backups in `db_exports/`. It matched the offline run: no row lost or added, no full-year figure
changed, 214 quarterly revenues changed, and impossible Q4s went from 18 to 0.

Known and left: between year ends, a trailing sum can still span two bases until the company restates
the quarters. It affects HON after its 2026 spin-off, and BAC, which restated 2024 as a whole only.
HON has no quarterly operating income on its new basis for 2024 and 2025.

## Out of scope / later

- The D6 (b) filing-instance parser, if the companyfacts lag doesn't clear.
- F's debt (Ford Credit segment tags), V's per-class figures, the 12 foreign filers.
- More bank and insurer fields beyond what's mapped. MS and IBKR get revenue from D3, and
  `operating_income` stays NULL for banks, which is correct (they don't report it).
- Whether any D8 metric joins the valuation score.

## Build plan

1. **Fetcher fixes** (D2–D5) in `price_retrival/edgar_api.py`:
   - liabilities derivation;
   - revenue tag order;
   - debt as a component sum with a fallback chain;
   - gross profit derivation;
   - tests in `tests/test_edgar_quarters.py` style on synthetic companyfacts;
   - a no-write comparison against prod for ~10 stocks (IBKR, MS, KO, AMZN, DUK, F, BAC, AAPL,
     PLD, LLY): before / after values per field.
2. **Reload** (D9) after bg's OK: `pg_dump`, then `--replace` for both lists. Then
   `check fundamentals` before/after, multiples coverage, and the score backtest.
3. **Visibility:** `check edgar-tags` (D7) and the `behind_filings` kind (D6 a), with tests.
4. **Derived metrics** (D8), only if there's time; it's the first cut.
5. Docs: CLAUDE.md (edgar_api notes, `check` commands), this doc's *Findings*, the board.

## Findings

### Phase 1: fetcher fixes (2026-12-18, commit cf07ae9)

- **Built:**
  - D2: `LiabilitiesAndStockholdersEquity` is out of the liabilities list.
  - D3: `RevenuesNetOfInterestExpense` is first for revenue.
  - D4 (b): `total_debt` is now total borrowings via `total_debt_from`.
  - D5: `gross_profit` is derived from a cost line that includes D&A.
  - All through `COMPONENT_TAGS` + `derive_fields` in `edgar_api.py`; components are fetched
    like any column but never stored.
  - Two rules worth knowing: `ShortTermBorrowings` wins over `CommercialPaper`, which it often
    includes, and `DebtCurrent` replaces the current-portion and short-term lines.
  - Tests: `tests/test_edgar_derived.py` (17).
- **No-write comparison over all 85 EDGAR stocks** (fixed fetcher vs stored rows, all
  history):
  - **revenue:** 2 stocks changed, IBKR and MS (MS 55 periods filled). No non-financial
    changed, so D3 is safe.
  - **total_liabilities:** 37 stocks, 2,561 periods corrected. FMC's latest is almost equal to
    its assets because its equity really is about zero (−0.02 bn at 2026-09-30).
  - **total_debt:** 74 stocks changed, 199 periods filled. Latest-quarter examples, old → new
    in bn: KO 36.6 → 41.6, DUK 80.5 → 90.2, VZ 142.3 → 166.2, T 150.1 → 159.6, MRK 49.7 → 53.8.
    BAC and PLD are unchanged. F and IBKR are still empty.
  - **gross_profit:** 48 stocks, 2,446 periods filled.
  - net_income and OCF are unchanged everywhere (control).

### Phase 2: prod reload (2026-12-18, 23:19–23:21)

- **Backups** in the main checkout's `db_exports/`:
  - `fundamentals-pre-financials-reload-20261218-231927.dump` (`pg_dump -Fc -t fundamentals`);
  - the CLI's CSVs `fundamentals-backup-20261218-231940.csv` and `-232047.csv`.
- **Passes:**
  - `core`: 84 replaced, 12 empty (foreign filers), 0 failed, 6,769 periods.
  - `holdings`: 4 replaced, 1 empty, 0 failed, 246 periods.
- **After** (quarters since 2021):

| | Before | After |
|---|---|---|
| `total_liabilities` = `total_assets` | 847 rows / 31 stocks | **0** |
| `gross_profit` filled | 28% | **67%** |
| `total_debt` filled | 82% | 84% (and wider) |
| revenue filled | 98% | 99% (MS) |
| `check fundamentals` findings | 27 / 97 stocks, 130 `missing_fields` | 26 / 97, 107 |

- **Downstream:**
  - **`core` multiples:** P/E 70, P/S 83 (was 82, MS joins), P/FCF 63, EV/sales 66 of 96.
  - **IBKR:** P/S is 5.15 (it was about 2.5× higher on commissions-only revenue).
  - **MS:** now has P/S 3.28 and EV/sales 6.40.
  - **Score:** 83 of 97 scored, as before.
  - **Score backtest (2020→, IC at 63 bars):** composite +0.028 (was +0.024), value −0.008
    (was −0.011), momentum +0.057 (t 2.58, unchanged), growth +0.020.
  - **Momentum is still the only pillar with an edge.** The corrected debt and revenue nudged
    value up, but it's still not positive.

### Phase 3: visibility (2026-12-18)

- **`rosmerta check edgar-tags SYMBOL [--column C] [--all]`** (D7) uses
  `edgar_api.tag_coverage`, a pure function on companyfacts, plus `CANDIDATE_TAGS`. It lists
  mapped, component and candidate concepts with fact counts and date ranges.
  - F's debt shows only `LongTermDebtNoncurrent` until 2020, plus lease liabilities.
  - MS shows `RevenuesNetOfInterestExpense` mapped, with `NoninterestIncome` and
    `InterestAndDividendIncomeOperating` as candidates.
- **`check fundamentals --filings`** (D6 a, opt-in because it needs the network) adds
  `behind_filings` from `latest_periodic_filing` (SEC submissions API).
  - On prod it flags **4 stocks:** DUK, PLD and SO (stored to 2026-03-31, 10-Qs filed through
    2026-09-30) and **CEG** (stored to 2026-06-30). CEG wasn't in the original list; it's another
    combined filer.
  - Follow-up: `Dev-Items/EDGAR filing fallback for lagging filers.md` in **Cycle 7** (bg).
- Tests: `tests/test_financials_visibility.py` (5). Suite 589.

### Phase 4: derived metrics at read time (D8, 2026-12-18)

- **`price_models/fundamental_metrics.py`:**
  - `metrics_table(fundamentals)` gives per stock and period end: TTM gross, operating, net and
    FCF margin; ROE and ROA on average balances (period end and a year earlier); net debt and
    net debt ÷ TTM operating income; OCF ÷ net income; YoY revenue and operating-income growth.
  - `metrics_snapshot(data, as_of)` is point in time (`known_from`, max age 450 days), with
    `<metric>_rank` percentiles (lower is better for the debt pair).
  - It needed `ttm_table(…, flow_fields, stock_fields)` to accept extra fields (the defaults are
    unchanged), and `FUNDAMENTAL_COLUMNS` gained `gross_profit`, `operating_income` and
    `total_assets`.
- **`rosmerta metrics [--lists] [--symbol] [--sort] [--as-of]`** is the read-only table.
- **Not in the score:** joining it is a `valuation-model.md` decision.
- **Interest cover** waits for `InterestExpense` to be mapped.
- **On prod** (as of 2026-12-18):
  - KO: operating margin 30.0%, ROE 42.6%, net debt 28.1 bn = 1.8× operating income.
  - NVDA: operating margin 66.1%, revenue +93%.
  - DUK: net debt / operating income 9.8. Utilities are leveraged, and this ratio uses
    operating income, not EBITDA.
  - For brokers (IBKR, MS), OCF / net income is meaningless because client funds move OCF;
    the CLI footer says so.
- Tests: `tests/test_fundamental_metrics.py` (7). Suite 596.

### Follow-up: filing fallback for lagging filers (D6 b, Cycle 7, 2026-12-19)

- **Lag check:** it had **not** cleared.
  - companyfacts still ended 2026-03-31 for DUK, PLD and SO, and 2026-06-30 for CEG, though
    all four had filed Q3 10-Qs.
  - The frames API was missing them too, since it's built from the same data.
- **Built:** `price_retrival/edgar_filings.py`.
  - It finds the periodic filings past companyfacts' newest period and reads each one's
    extracted instance (`*_htm.xml`).
  - It parses undimensioned us-gaap/dei facts into companyfacts' shape and merges them before
    the normal pipeline.
  - `get_fundamentals(fill_from_filings=True)` is the default.
  - Validation: parsed facts equal companyfacts for the same filing on AAPL's 10-K (461/461)
    and KO's 10-Q (632/632, after keeping the most precise of duplicated facts).
  - Tests: `tests/test_edgar_filings.py` (9). Suite 641.
- **Prod** (after a `pg_dump`, `db_exports/fundamentals-pre-financials-reload-20261219-121742.dump`;
  the file name comes from the reused backup script):
  - `fetch fundamentals` for DUK, PLD and SO added Q2 and Q3 2026; for CEG it added Q3.
  - `check fundamentals --filings` then showed **0** `behind_filings`, and `stale` went from
    5 to 1. The 1 is Agilent, whose FY 2026 10-K isn't filed yet.

## Open questions

- **D4:** ~~debt definition~~: answered (b), total borrowings. Done.
- **D6:** ~~stale filers~~: answered (a), report only. The parser is the Cycle 7 item.
- **D9:** ~~reload~~: answered, back up and reload. Done 2026-12-18.
- **D8:** ~~build or drop~~: bg said build. Done (phase 4). Whether any metric joins the score
  is still open (`valuation-model.md`).

## Links

- Board: `RosmertaProject/vault/Dev-Items/Better financials coverage and processing.md`; Cycle 6
  note.
- Code: `price_retrival/edgar_api.py` (`XBRL_TAG_MAP`, `_extract_facts`, `_classify_facts`,
  `_compute_ratios`, `_save_fundamentals_to_db`); `price_retrival/fundamentals_check.py`;
  `price_models/market_comparison.py` (`FUNDAMENTAL_COLUMNS`, `multiples_panels`: EV at line
  1089); `price_models/valuation_score.py` (`VALUE_MULTIPLES`, `growth_table`).
- Docs: `fundamentals-quality.md` (*Findings*, D4 reload pattern, D6 foreign filers),
  `valuation-model.md` (value pillar), `price-models.md` (TTM, filing lag).
