---
FileType: 🚥 Dev Item
Type: Enhancement
Status: In Progress
Priority: 🔴
Bucket: ingestion
Cycle: "8"
DependsOn: "[[Scheduled data refresh]]"
StartDate: 2026-12-29
EndDate:
tags:
---
> [!info] **2026-12-29: trades now run first** in `refresh run`, before the Gateway check and prices (merged locally, `0e43e5c`). Next: watch the nights with the Gateway up.
> - **A soft throttle is now a warning** (branch `gateway-read-only`): the run still passes and the next one tries again. Any other Flex error still fails it, and so does 4 days without a successful trades step.
> - **The "Read-only API" box** (see below) is unrelated to Flex, but the annoyance was real and is fixed on the same branch: see [[Headless IB]].
> [!info] **2026-12-29 board sync: the timing data is in, and it points at the start time.** From `refresh.jsonl`:
> - **Started at 22:35: worked 7 of 7** with a valid token (12-16, 12-21 to 12-25, 12-28). The Gateway was down each time, so prices were skipped and trades ran straight away.
> - **Started at 22:43–22:44, after the price step: failed 2 of 2** (12-15, 12-18), on every retry until about 22:55.
> - **The Gateway being up isn't enough to cause it:** trades also worked with it up on 12-11 (13:33), 12-14 (11:50) and 12-15 (20:31), the last two after a price step.
> - The 12-17 failure was the expired token.
> - **Likely simplest fix:** run trades *before* prices in `refresh run`. Two failures is a small sample, so the first nights with the Gateway up will be the test.
> [!info] 2026-12-21: filed while planning [[Cycle 8]] (bg agreed). It blocks [[Scheduled data refresh]] from closing.

# Summary
The scheduled refresh's trades step (one Flex Web Service attempt, `price_retrival/trades_api.py`) failed on 3 of the last 4 weeknights. Once was the expired token (renewed 2026-12-17). The other two, 2026-12-15 and 2026-12-18, were IB's soft throttle, "Statement could not be generated at this time", on every one of the 7 retries over about 10 minutes. A manual run at 11:11 UK on 12-18 worked first time.

**Not the read-only API.** bg noticed that "Read-only API" is ticked again after every `gateway start`, even after unticking it. That's IBC applying `ReadOnlyApi=yes` from `~/ibc/config.ini` at each start, which [[Headless IB]] set on purpose (design `headless-ib.md` D4) because the account is live. Flex is a separate HTTPS web service with its own token and never goes through the Gateway, so the setting can't affect it.

**Likely cause (to check):** 22:35 UK is 17:35 New York, right after the US close. That's when IB runs its end-of-day statement processing, and Flex often refuses to generate statements then.

# Development Plan
- [x] *(2026-12-29, from `refresh.jsonl`; no manual requests needed)* Confirm the timing theory: collect the times of Flex successes and soft failures (refresh.jsonl, `rosmerta.log`, manual runs). Try one manual request in the evening window and one in the morning, at least 15 minutes after any other attempt.
- [x] Run the trades step before prices.
- [ ] Watch a few nights with the Gateway up.
- [ ] If that isn't enough, move the trades step out of the 22:35 run: a separate morning launchd job (e.g. 07:30 UK, which needs no Gateway), or a second attempt at the end of the evening run, keeping one SendRequest per ~15 minutes.
- [x] Decide how a soft throttle counts: a warning that the next run retries, with the staleness check (trades ≤ 4 days) as the real alarm, rather than failing the whole night.
- [x] Update `ops/launchd/README.md`, CLAUDE.md (refresh section) and tests in `tests/` for the scheduled step.

# Dependencies
##### Depends on
- [[Scheduled data refresh]] (the job it runs in).
##### Requires
- `IB_FLEX_TOKEN` / `IB_FLEX_TRADES_QUERY_ID`; never more than one SendRequest per ~15 minutes, or IB locks the token.

# Links
##### Relevant Docs
- `workflows/refresh_data/scheduled.py`, `price_retrival/trades_api.py` (`_FLEX_FATAL_ERRORS`, retry loop), `ops/launchd/`, `ops/ibc/README.md` (`ReadOnlyApi`).
