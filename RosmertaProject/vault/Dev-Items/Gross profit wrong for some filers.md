---
FileType: 🚥 Dev Item
Type: Bug
Status: Done
Priority: 🟡
Bucket: ingestion
Cycle:
DependsOn:
StartDate: 2026-12-23
EndDate: 2026-12-23
tags:
---
> [!info] 2026-12-23: **fixed, and prod reloaded the same day** (bg approved). Causes and rules: `project/design/financials-coverage.md` D10. The reload changed 188 gross profit values over 21 stocks and nothing else (plus two new periods for A). None is above revenue now.
> HON Q4 2024 got worse (37% → 57%): that year is restated, so it belongs to [[Restated years break derived Q4 figures]].
> [!info] 2026-12-23: filed from [[Feature Generation Workflow]] phase 3 (bg agreed). Fix before training any model.

# Summary
Stored gross profit is higher than revenue, which is impossible, in at least one period for seven stocks: CAT (5 periods), EXEL (5), CRL (5), IBM (2), DD (2), LLY (1), VZ (1). CAT is the only one with a case after 2021 (Q4 of 2022 to 2025).

**CAT's cause:** it stopped tagging `GrossProfit` in 2020, so we derive it as revenue − cost. `cost_of_revenue_incl_da` tries `CostOfGoodsAndServicesSold` first, and in its 10-Ks CAT uses that tag for a small sub-item, not total cost ($413M against $59.4B of revenue in 2022). The full-year figure then comes out near revenue (99%), and Q4, derived as FY − (Q1+Q2+Q3), at 2–3 times revenue. The right total is probably under `CostOfRevenue`, which CAT also tags. So CAT's full-year figures are wrong too, even where they stay under 100%.

**EXEL's cause isn't traced:** 2020 Q2 and Q3 show 65–69% while the full year shows 96%, so the quarters and the year seem to use different cost lines.

It feeds `gross_margin` in `rosmerta metrics` and the `v1` feature set. The valuation score doesn't use it.

# Development Plan
- [x] CAT: when several cost tags exist for a period, take the total rather than the first match (e.g. the largest), and check that no other stock changes for the worse.
- [x] Trace EXEL, CRL, IBM, DD, LLY and VZ with `check edgar-tags SYMBOL --column gross_profit`.
- [x] Never store a gross profit above revenue when revenue is positive: leave it empty instead. Negative gross profit is legitimate (ALB, MU).
- [x] Add an `implausible` kind to `check fundamentals` for stored rows like these.
- [x] Tests in `tests/test_edgar_derived.py`, then reload with `bulk fundamentals --list core|holdings --replace` (it backs up to CSV first).

# Dependencies
##### Requires
- EDGAR (no Gateway). A prod reload.

# Links
##### Relevant Docs
- `price_retrival/edgar_api.py` (`COMPONENT_TAGS`, `derive_fields`), `price_models/fundamental_metrics.py`, `project/design/financials-coverage.md`.
##### Prerequisite for
- [[XGBoost Model]].
