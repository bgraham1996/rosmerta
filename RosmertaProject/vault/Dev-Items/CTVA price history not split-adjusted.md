---
FileType: 🚥 Dev Item
Type: Bug
Status: Done
Priority: 🟡
Bucket: ingestion
Cycle:
DependsOn:
StartDate:
EndDate: 2026-12-23
tags:
---
> [!info] 2026-12-23: **fixed in prod** (bg approved). The last step, stopping it happening again, was built the same day (`price_retrival/price_basis.py`): every fetch compares the bars it shares with the stored ones, and replaces the whole history when IB has rescaled it.
> - Nothing happened in July. Corteva spun off its seed business (Vylor) on 2026-10-01, and IB then rescaled CTVA's whole history by 5.571 (volume the other way). Our prices had stopped at mid-July 2026, and the catch-up fetched only newer bars, already rescaled. 17 July is where the two fetches meet.
> - All 11,458 stored bars before 2026-07-17 match IB's at exactly 5.571×, with none missing on either side; later bars already agree.
> - All 109 stocks in `core`, `holdings` and `benchmarks` were checked for 6–16 July: **CTVA is the only one affected** (the rest are within 0.07%).
> - Backup: `db_exports/ctva_bars_pre_spinoff_fix_2026-12-23.csv` (12,218 bars).
> - **The fix doesn't repair CTVA's multiples.** Q3 results still include the seed business while the price no longer does, so P/E, P/S and FCF yield look far too cheap until filings show the smaller company. Shares × rescaled prices also understates its past market cap.
> [!info] 2026-12-23: filed from [[Feature Generation Workflow]] phase 3 (bg agreed). Fix before training any model. First noticed in [[Benchmark and peer-average series]].

# Summary
CTVA's stored hourly bars drop from $86.64 (2026-07-16 close) to $15.54 (2026-07-17 open) and stay near $15.6 afterwards: an 82% one-day fall that isn't a real loss. It looks like a corporate action (split or spin-off, factor about 5.6): bars before 17 July are on the old price basis and later ones on the new basis. The stored dividends already look like they're on the new basis for every year ($0.0233 in 2019), which suggests IB's history has been re-adjusted and only our older bars are out of date. Not confirmed against IB yet.

It distorts CTVA's returns, volatility, stretch and valuation multiples, the universe average on that day, and every price feature in `v1` whose window covers it.

# Development Plan
- [x] Confirm the event, its date and factor. Compare IB's current daily history before 2026-07-17 with ours (`fetch price CTVA --bar-size '1 day' --no-db`).
- [x] *(done 2026-12-23: 11,458 bars rewritten; checked against the backup and IB's daily bars)* If IB's history is adjusted, back up CTVA's bars, then refetch from its first bar (an upsert on the same timestamps). If it isn't, decide how to adjust.
- [ ] Check share counts are on the same basis: `clean_shares` only knows whole-number split ratios.
- [x] *(CTVA no longer listed)* Re-check with `market_comparison.suspect_moves`. It also lists MRNA +178% (2026-08-19), BNTX +63% (2020-03-17) and OKLO −54% (2024-05-10); decide whether each is real.
- [x] Stop it happening again: the nightly fetch only adds newer bars, so any future split or spin-off leaves the same break. Compare a few already-stored bars with IB on each fetch, and refetch the full history when they differ.

# Dependencies
##### Requires
- IB Gateway. A prod write (refetch), so back up first.

# Links
##### Relevant Docs
- `price_models/market_comparison.py` (`suspect_moves`, `clean_shares`), `project/design/feature-sets.md` (*As built*, phase 3 findings).
##### Prerequisite for
- [[XGBoost Model]].
