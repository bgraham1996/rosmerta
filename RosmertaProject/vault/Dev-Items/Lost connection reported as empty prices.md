---
FileType: 🚥 Dev Item
Type: Bug
Status: Done
Priority: 🟡
Bucket: ingestion
Cycle:
DependsOn:
StartDate: 2026-12-28
EndDate: 2026-12-28
tags:
---
> [!info] 2026-12-27: found during a price catch-up that ran across the Gateway's nightly restart.

# Summary
When the Gateway drops or refuses a connection mid-run, each ticker comes back `empty` ("No data returned") instead of `error`. The refresh then marks its `prices` step as successful. On 2026-12-27 the Gateway restarted at 23:45 and six stocks (T, TECK, TMO, TSM, TTE, TWST) were skipped that way. The staleness check caught it only because they were already several days old.

# Development Plan
- [x] Return `error` with the reason when the connection fails or drops, and keep `empty` for a real empty answer.
- [x] Retry the failed tickers once at the end of the list; the restart takes about 30 seconds.
- [x] Test both (`tests/test_lost_connection.py`).
- [x] Merge to `main` (`2f940f6`).

# Links
##### Relevant Docs
- `price_retrival/ib_api.py`, `price_retrival/bulk_fetch.py` (`_fetch_single_ticker`), `workflows/refresh_data/scheduled.py` (`step_prices`).
