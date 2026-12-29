---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: analysis
Cycle: "8"
DependsOn: Futures OHLCV storage and retrieval
StartDate: 2026-12-29
EndDate: 2026-12-29
tags: 
---
> [!success] 2026-12-29: **Done** (bg agreed). `Asset` and `Market` read futures at every timeframe, and five markets are stored. Left out on purpose: updating futures in the nightly refresh (D9 b), `ES.c2`, and a futures universe for `features/`; see the design doc.
> [!todo] 2026-12-29: **phase 1 built** (branch `futures-analysis-phase1`): daily closes by session, the right bars per day, and clear messages instead of empty tables. ES 1-month volatility now reads 27.3%; stocks are unchanged.
> - **bg decided:** store hourly bars rolled up from the one-minute ones (D2), one manual ES catch-up on 2026-12-30 (D9), and add Nasdaq, Dow, one European and one UK market in a `futures` watchlist (D8, D10: `NQ`, `YM`, `FESX`, `FTSE`).
> - Hourly bars for the new markets (D11).
> [!todo] 2026-12-29: **phase 2 built** (branch `futures-hourly-rollup`): `futures continuous` now stores hourly bars rolled up from the one-minute ones. The prod run is left for 2026-12-30, with the ES catch-up.
> [!todo] 2026-12-29: **phase 3 built** (branch `futures-navigation`): contracts, rolls and the active contract from a root, and contract terms on `Asset`.
> [!todo] 2026-12-29: **new-markets code built** (branch `futures-new-markets`): `NQ`, `YM`, `FESX` and `FTSE` are defined and tested. Live IB checks passed the same day; the download is left (144 requests).
> [!info] 2026-12-29: **ES caught up and hourly bars stored** in prod. Every timeframe now works for `ES.c1`.
> [!info] 2026-12-29: **four new markets and the `futures` watchlist stored** in prod. The plan is complete.
> [!info] 2026-12-29: **design proposed** in `project/design/futures-analysis.md`.
> - **Found on prod:** ES has only one-minute bars, so hourly to monthly requests come back empty with no error. From minute bars, daily closes split sessions at midnight UTC (1-month volatility reads 20.1% instead of 27.3%).
> - **bg (2026-12-29):** it stays in [[Cycle 8]]; if it isn't done when the cycle ends on 2027-01-03, it moves to the backlog.
> [!info] 2026-12-21: scheduled into [[Cycle 8]] (bg), first on the cut list. `ES.c1` and its stored roll schedule (`futures_roll`) are solid now, but nothing in the analysis layer reads them. The feature-set design leaves room for a futures universe later.
# Summary
Decide and build how `data_models.Asset` / `Market` consume futures once contracts + candles exist in the DB (see [[Futures asset data retrival and storage]]). Deferred — deliberately not part of the near-term storage slice.

# Development Plan
- [x] *(shared `Asset`, bg 2026-12-29)* Decide: shared `Asset` path (a futures contract is "just another stock_id with price_hourly") vs a parallel `Future`/`FuturesMarket` class.
- [x] Session/timeframe handling for ~24h futures in `utils/bars.py` (resampling rules differ from equity RTH). *Resampling done 2026-12-19; daily closes and offset growth 2026-12-29.*
- [x] Root → contract navigation at the analysis layer. *Done 2026-12-29; a term structure is out of scope for now (design D6).*
- [x] Hourly bars for ES, rolled up from the one-minute ones (phase 2). *Run on prod 2026-12-29: 13,538 hourly bars for `ES.c1`.*
- [x] Add `NQ`, `YM`, `FESX` and `FTSE`, and the `futures` watchlist (phase 5). *Downloaded 2026-12-29: 36 contracts, 8 rolls each.*
- [x] Tests against FakeDB (`tests/test_futures_analysis.py` covers phases 1 and 3, `tests/test_rollup.py` phase 2).

# Dependencies
##### Depends on
- [[Futures OHLCV storage and retrieval]].
##### Requires
- `data_models.py`, `utils/bars.py`.
# Links
##### Relevant Docs
- Parent: [[Futures asset data retrival and storage]]. `data_models.py`, `utils/bars.py`.
