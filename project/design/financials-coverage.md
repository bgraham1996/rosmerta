# Better financials coverage and processing — design

Status: **proposed 2026-12-18, awaiting bg's review.** Nothing is built yet. Board item:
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

## Open questions

- **D4:** which debt definition: (a) as is, (b) total borrowings, or (c) lease-adjusted?
  Recommend (b).
- **D6:** the stale filers: report only, or also build the filing parser now? Recommend
  report only.
- **D9:** reload both lists once the fixes are in? Recommend yes.
- D2, D3, D5, D7 and D8 are recommendations. Say if any should go differently.

## Links

- Board: `RosmertaProject/vault/Dev-Items/Better financials coverage and processing.md`; Cycle 6
  note.
- Code: `price_retrival/edgar_api.py` (`XBRL_TAG_MAP`, `_extract_facts`, `_classify_facts`,
  `_compute_ratios`, `_save_fundamentals_to_db`); `price_retrival/fundamentals_check.py`;
  `price_models/market_comparison.py` (`FUNDAMENTAL_COLUMNS`, `multiples_panels`: EV at line
  1089); `price_models/valuation_score.py` (`VALUE_MULTIPLES`, `growth_table`).
- Docs: `fundamentals-quality.md` (*Findings*, D4 reload pattern, D6 foreign filers),
  `valuation-model.md` (value pillar), `price-models.md` (TTM, filing lag).
