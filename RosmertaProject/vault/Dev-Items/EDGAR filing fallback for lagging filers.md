---
FileType: 🚥 Dev Item
Type: Enhancement
Status: In Progress
Priority: 🟡
Bucket: data-quality
Cycle: "7"
DependsOn: "[[Better financials coverage and processing]]"
StartDate: 2026-12-19
EndDate: 
tags: 
---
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
- [ ] For a stock flagged `behind_filings`, list the newer 10-Q/10-K filings from the submissions API and fetch each one's XBRL instance (`*_htm.xml`) from the filing archive.
- [ ] Parse the facts the fetcher maps, using contexts (period start/end), units and decimals. Skip dimensioned contexts (segments, classes), which companyfacts leaves out too.
- [ ] Feed them through the existing classify → de-cumulate → derive pipeline (`_classify_facts`, `derive_fields`), so the labels, Q4 derivation and derived columns behave the same.
- [ ] Only fill periods newer than the companyfacts data, and record the source (e.g. `source = 'edgar_filing'`, or a note in `fetch_log`).
- [ ] Tests on a small saved instance document (no network); then run it on prod for the flagged stocks.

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
