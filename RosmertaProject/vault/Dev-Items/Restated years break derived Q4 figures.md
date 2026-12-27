---
FileType: 🚥 Dev Item
Type: Bug
Status: Done
Priority: 🟡
Bucket: ingestion
Cycle:
DependsOn:
StartDate: 2026-12-27
EndDate: 2026-12-27
tags:
---
> [!info] 2026-12-27: fetcher fixed and tested (`edgar_basis.py`, design D11). **Merged, and prod reloaded the same day** (bg approved): 18 impossible Q4s before, none after.
> Found 2026-12-23 while fixing [[Gross profit wrong for some filers]].

# Summary
Q4 is derived as full year − (Q1 + Q2 + Q3), taking the latest filing for each. When a company restates a year for a spin-off or disposal, the full year is on the new basis and the quarters may not be, so Q4 is nonsense in **every** column.

Examples of derived Q4 revenue: MMM 2022 $0.011bn, MA 2022 −$3.7bn, DD 2023 −$2.6bn, IBM 2019 and 2020 about $2bn, PFE 2018 and 2019 under $2bn. HON is hit in three years running: Q4 revenue of $5.8bn (2023), $9.2bn (2024) and $14.3bn (2025), and a 57% gross margin in Q4 2024 where about 38% is right. A rough scan (Q4 under half or over twice the other quarters' average, since 2015) lists 34 rows, but some are real: SMG is seasonal, MRNA and SMR are lumpy.

Trailing-year sums that end on that Q4 still add up to the restated year. The next three quarters' don't, so those TTM multiples and growth figures are wrong.

# Development Plan
- [x] Keep facts by filing, and derive Q4 only from a full year and quarters on the same basis (e.g. as first reported).
- [x] When they can't be matched, leave Q4 empty rather than store it.
- [x] Add these rows to the `implausible` kind of `check fundamentals`.
- [x] Merge, then reload prod for `core` and `holdings`.

# Links
##### Relevant Docs
- `price_retrival/edgar_api.py` (`_derive_q4_records`), `price_retrival/edgar_basis.py`, `project/design/financials-coverage.md` D10 and D11.
##### Prerequisite for
- [[XGBoost Model]].
