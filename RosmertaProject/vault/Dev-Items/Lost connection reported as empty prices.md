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
> [!info] 2026-12-27: found during a price catch-up that ran across the Gateway's nightly restart.

# Summary
When the Gateway drops or refuses a connection mid-run, each ticker comes back `empty` ("No data returned") instead of `error`. The refresh then marks its `prices` step as successful. On 2026-12-27 the Gateway restarted at 23:45 and six stocks (T, TECK, TMO, TSM, TTE, TWST) were skipped that way. The staleness check caught it only because they were already several days old.

# Development Plan
- [ ] Return `error` with the reason when the connection fails or drops, and keep `empty` for a real empty answer.
- [ ] Retry the failed tickers once at the end of the list; the restart takes about 30 seconds.
- [ ] Test both with a fake fetcher.

# Links
##### Relevant Docs
- `price_retrival/ib_api.py`, `price_retrival/bulk_fetch.py` (`_fetch_single_ticker`), `workflows/refresh_data/scheduled.py` (`step_prices`).
