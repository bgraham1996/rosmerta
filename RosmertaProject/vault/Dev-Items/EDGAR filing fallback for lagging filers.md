---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Done
Priority: 🟡
Bucket: data-quality
Cycle: "7"
DependsOn: "[[Better financials coverage and processing]]"
StartDate: 2026-12-19
EndDate: 2026-12-19
tags: 
---
> [!info] 2026-12-19: **Done.** `price_retrival/edgar_filings.py`, on by default in `get_fundamentals`.
> - When companyfacts' newest period is more than 20 days behind the newest 10-Q/10-K, it reads each newer filing's `*_htm.xml` instance. It parses undimensioned us-gaap/dei facts into companyfacts' shape and merges them before the normal pipeline.
> - **Validation:** it matches companyfacts exactly on AAPL's 10-K (461/461 facts) and KO's 10-Q (632/632, after keeping the most precise duplicate).
> - **Prod** (after a `pg_dump`): DUK, PLD and SO gained Q2 + Q3 2026, and CEG gained Q3. `check fundamentals --filings` now shows 0 `behind_filings`, and stale went from 5 to 1 (Agilent, whose 10-K isn't filed yet).
> - 9 tests; suite 641.
> [!todo] 2026-12-19: **lag check done: it has not cleared, so the parser is needed.** Read-only probes:
>
> | Stock | Newest 10-Q (submissions) | companyfacts newest period | Newest fact filed |
> |---|---|---|---|
> | DUK | 2026-09-30, filed 11-05 | 2026-03-31 | 2026-05-05 |
> | PLD | 2026-09-30, filed 10-28 | 2026-03-31 | 2026-04-30 |
> | SO | 2026-09-30, filed 11-05 | 2026-03-31 | 2026-04-30 |
> | CEG | 2026-09-30, filed 11-09 | 2026-06-30 | 2026-08-06 |
>
> - **The frames API is no help.** For `Assets`, CY2026Q2/Q3 has none of them, except CEG in Q2. Frames is built from the same aggregated data, so it isn't a way round the lag.
> - **The parser is feasible.** Every one of the four 10-Qs has an extracted XBRL instance in its archive folder: `duk-20260930_htm.xml`, `pld-20260930_htm.xml`, `so-20260930_htm.xml`, `ceg-20260930_htm.xml`. All are inline-XBRL filings (`isInlineXBRL=1`).
> - **AAPL is current** in companyfacts (FY 2026-09-26, filed 11-03), so the lag is specific to these filers. DUK, SO and PLD file combined multi-registrant reports, as does CEG with its generation subsidiary.
> [!info] **2026-12-18: filed for [[Cycle 7]]** (bg), as the follow-up to `project/design/financials-coverage.md` D6. Cycle 6 only *reports* the lag (`rosmerta check fundamentals --filings` → `behind_filings`).

# Summary
EDGAR's companyfacts summary lags some combined filers. On 2026-12-18 there were 4 such stocks:
- DUK, PLD and SO had nothing after 2026-03-31, two quarters behind;
- CEG had nothing after 2026-06-30.

All four had filed their 10-Qs with XBRL. A fresh fetch can't catch up, so their multiples and the score run on old figures. Read the missing quarters from each filing's XBRL instance document instead.

# Development Plan
- [x] First re-run `rosmerta check fundamentals --filings`. If the lag has cleared on its own (a temporary SEC backlog), close this as Won't Do. *(2026-12-19: not cleared; see the note at the top.)*
- [x] For a stock flagged `behind_filings`, list the newer 10-Q/10-K filings from the submissions API and fetch each one's XBRL instance (`*_htm.xml`) from the filing archive.
- [x] Parse the facts the fetcher maps, using contexts (period start/end), units and decimals. Skip dimensioned contexts (segments, classes), which companyfacts leaves out too.
- [x] Feed them through the existing classify → de-cumulate → derive pipeline (`_classify_facts`, `derive_fields`), so the labels, Q4 derivation and derived columns behave the same.
- [x] Only fill periods newer than the companyfacts data, and record the source (e.g. `source = 'edgar_filing'`, or a note in `fetch_log`). *Decided: rows stay `source = 'edgar'`. They're the same XBRL facts companyfacts will publish once it catches up, and the fetch logs which filings it used.*
- [x] Tests on a small saved instance document (no network); then run it on prod for the flagged stocks.

# Dependencies
##### Depends on
- [[Better financials coverage and processing]] (the `behind_filings` report and `derive_fields`).
##### Requires
- SEC filing archive access (same User-Agent and 10 req/s limit as companyfacts).

# Links
##### Relevant Docs
- `project/design/financials-coverage.md` (D6), `price_retrival/edgar_api.py` (`latest_periodic_filing`, `_classify_facts`), `price_retrival/fundamentals_check.py` (`behind_filings`).
##### Prerequisite for
- Up-to-date fundamentals for utilities/REITs that file combined reports.
