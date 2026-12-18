---
FileType: 🚥 Dev Item
Type: Enhancement
Status: Planned
Priority: 🟡
Bucket: data-quality
Cycle: "7"
DependsOn: "[[Better financials coverage and processing]]"
StartDate: 
EndDate: 
tags: 
---
> [!info] **2026-12-18: filed for [[Cycle 7]]** (bg), as the follow-up to `project/design/financials-coverage.md` D6. Cycle 6 only *reports* the lag (`rosmerta check fundamentals --filings` → `behind_filings`).

# Summary
EDGAR's companyfacts summary lags some combined filers. On 2026-12-18 there were 4 such stocks:
- DUK, PLD and SO had nothing after 2026-03-31, two quarters behind;
- CEG had nothing after 2026-06-30.

All four had filed their 10-Qs with XBRL. A fresh fetch can't catch up, so their multiples and the score run on old figures. Read the missing quarters from each filing's XBRL instance document instead.

# Development Plan
- [ ] First re-run `rosmerta check fundamentals --filings`. If the lag has cleared on its own (a temporary SEC backlog), close this as Won't Do.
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
