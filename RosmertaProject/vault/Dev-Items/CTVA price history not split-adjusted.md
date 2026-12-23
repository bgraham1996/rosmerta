---
FileType: 🚥 Dev Item
Type: Bug
Status: Backlog
Priority: 🟡
Bucket: ingestion
Cycle:
DependsOn:
StartDate:
EndDate:
tags:
---
> [!info] 2026-12-23: filed from [[Feature Generation Workflow]] phase 3 (bg agreed). Fix before training any model. First noticed in [[Benchmark and peer-average series]].

# Summary
CTVA's stored hourly bars drop from $86.64 (2026-07-16 close) to $15.54 (2026-07-17 open) and stay near $15.6 afterwards: an 82% one-day fall that isn't a real loss. It looks like a corporate action (split or spin-off, factor about 5.6): bars before 17 July are on the old price basis and later ones on the new basis. The stored dividends already look like they're on the new basis for every year ($0.0233 in 2019), which suggests IB's history has been re-adjusted and only our older bars are out of date. Not confirmed against IB yet.

It distorts CTVA's returns, volatility, stretch and valuation multiples, the universe average on that day, and every price feature in `v1` whose window covers it.

# Development Plan
- [ ] Confirm the event, its date and factor. Compare IB's current daily history before 2026-07-17 with ours (`fetch price CTVA --bar-size '1 day' --no-db`).
- [ ] If IB's history is adjusted, back up CTVA's bars, then refetch from its first bar (an upsert on the same timestamps). If it isn't, decide how to adjust.
- [ ] Check share counts are on the same basis: `clean_shares` only knows whole-number split ratios.
- [ ] Re-check with `market_comparison.suspect_moves`. It also lists MRNA +178% (2026-08-19), BNTX +63% (2020-03-17) and OKLO −54% (2024-05-10); decide whether each is real.
- [ ] Consider a warning in the nightly refresh when a new bar implies a move over 50%, so the next one is caught the same day.

# Dependencies
##### Requires
- IB Gateway. A prod write (refetch), so back up first.

# Links
##### Relevant Docs
- `price_models/market_comparison.py` (`suspect_moves`, `clean_shares`), `project/design/feature-sets.md` (*As built*, phase 3 findings).
##### Prerequisite for
- [[XGBoost Model]].
